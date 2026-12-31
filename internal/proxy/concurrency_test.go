package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wowqhb/audio2text_realtime/internal/realtimeclient"
)

// TestConcurrentClientsIsolation 验证多个客户端同时连接时互不干扰：
// 每个客户端有独立的上游连接与会话，PCM 透传与 WAV 转码（各自独立的 ffmpeg 进程）混合并发，
// 每个客户端都收到属于自己会话的识别结果并能正常退出。
func TestConcurrentClientsIsolation(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}

	const numClients = 10
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	var mu sync.Mutex
	counter := 0
	closedSessions := make(map[string]bool)
	upstreamErrs := make(chan error, numClients*2)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		mu.Lock()
		counter++
		id := fmt.Sprintf("sess-%d", counter)
		mu.Unlock()

		send := func(v any) {
			data, _ := json.Marshal(v)
			_ = c.WriteMessage(websocket.TextMessage, data)
		}

		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if mt != websocket.TextMessage {
				continue
			}
			var env struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal(data, &env)

			switch env.Type {
			case "session.create":
				var create struct {
					Session struct {
						Audio struct {
							Input struct {
								Format struct {
									Type string `json:"type"`
									Rate int    `json:"rate"`
								} `json:"format"`
							} `json:"input"`
						} `json:"audio"`
					} `json:"session"`
				}
				if err := json.Unmarshal(data, &create); err != nil {
					upstreamErrs <- fmt.Errorf("session %s: invalid create json: %v", id, err)
				} else if f := create.Session.Audio.Input.Format; f.Type != "pcm" || f.Rate != 16000 {
					upstreamErrs <- fmt.Errorf("session %s: format=%s rate=%d, want pcm/16000", id, f.Type, f.Rate)
				}
				send(map[string]any{
					"type": "session.created", "event_id": "evt_created",
					"session": map[string]any{"id": id},
				})
			case "session.close":
				send(map[string]any{
					"type":     "conversation.item.input_audio_transcription.completed",
					"event_id": "evt_completed", "item_id": "item-" + id, "content_index": 0,
					"transcript": "transcript:" + id,
				})
				send(map[string]any{"type": "session.closed", "event_id": "evt_closed"})
				mu.Lock()
				closedSessions[id] = true
				mu.Unlock()
			}
		}
	}))
	defer upstream.Close()

	proxyURL := startTranscodeProxy(t, upstream, "ffmpeg")

	var wg sync.WaitGroup
	clientErrs := make(chan error, numClients)
	transcripts := make(chan string, numClients)

	for i := 0; i < numClients; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			pcm := makeSinePCM(16000, 0.08, 440+float64(i*20))
			format := "pcm"
			audio := pcm
			if i%2 == 1 {
				format = "wav"
				audio = buildWAV(1, 16, 16000, pcm)
			}
			res, err := realtimeclient.Run(context.Background(), realtimeclient.Options{
				URL:      proxyURL,
				Identity: fmt.Sprintf("user-%d", i),
				Inputs: []realtimeclient.AudioInput{{
					Name:   fmt.Sprintf("audio-%d", i),
					Format: format,
					Audio:  audio,
				}},
				ChunkMs:       20,
				Speed:         0,
				Timeout:       10 * time.Second,
				TurnDetection: "vad",
				Logf:          func(string, ...any) {},
			})
			if err != nil {
				clientErrs <- fmt.Errorf("client %d (%s): %w", i, format, err)
				return
			}
			if len(res.Transcripts) != 1 {
				clientErrs <- fmt.Errorf("client %d (%s): transcripts=%v", i, format, res.Transcripts)
				return
			}
			transcripts <- res.Transcripts[0]
		}()
	}
	wg.Wait()
	close(clientErrs)
	close(transcripts)

	for err := range clientErrs {
		t.Error(err)
	}

	seen := make(map[string]bool)
	for tr := range transcripts {
		if seen[tr] {
			t.Errorf("duplicate transcript received by multiple clients: %q", tr)
		}
		seen[tr] = true
	}
	if len(seen) != numClients {
		t.Fatalf("got %d unique transcripts, want %d", len(seen), numClients)
	}

	mu.Lock()
	gotSessions, gotClosed := counter, len(closedSessions)
	mu.Unlock()
	if gotSessions != numClients || gotClosed != numClients {
		t.Fatalf("upstream sessions=%d closed=%d, want %d", gotSessions, gotClosed, numClients)
	}

	select {
	case err := <-upstreamErrs:
		t.Fatal(err)
	default:
	}
	// 每个客户端应收到自己会话的结果
	for tr := range seen {
		if !strings.HasPrefix(tr, "transcript:sess-") {
			t.Errorf("unexpected transcript %q", tr)
		}
	}
}
