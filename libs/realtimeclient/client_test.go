package realtimeclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wowqhb/audio2text_realtime/libs/proxy"
)

type mockState struct {
	mu         sync.Mutex
	apiKey     string
	rawCreate  string
	events     []string
	audioBytes int
	commits    int
	closes     int
	closeCode  int
}

func (s *mockState) record(ev string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
}

type mockBehavior struct {
	rejectCreate          bool // 返回 error 事件
	failSession           bool // 返回 session.failed 事件
	omitClosed            bool // 收到 session.close 后不返回 session.closed
	upstreamKey           string
	completedOnCommit     bool // 收到 commit 时返回 completed 识别结果（多音频分段流程）
	omitCompletedCommit   int  // 第 N 次 commit（1-based）不返回 completed，用于模拟失败/超时
	emptyTranscriptCommit int  // 第 N 次 commit（1-based）返回空 transcript
}

func newMockUpstream(t *testing.T, beh mockBehavior) (*httptest.Server, *mockState) {
	t.Helper()
	if beh.upstreamKey == "" {
		beh.upstreamKey = "real-key"
	}
	state := &mockState{}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state.mu.Lock()
		state.apiKey = r.Header.Get("X-Api-Key")
		state.mu.Unlock()
		if r.Header.Get("X-Api-Key") != beh.upstreamKey {
			http.Error(w, "bad api key", http.StatusUnauthorized)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()

		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				var ce *websocket.CloseError
				if asCloseError(err, &ce) {
					state.mu.Lock()
					state.closeCode = ce.Code
					state.mu.Unlock()
				}
				return
			}
			if mt != websocket.TextMessage {
				t.Errorf("upstream got non-text message type=%d", mt)
				return
			}
			var env struct {
				Type    string `json:"type"`
				EventID string `json:"event_id"`
				Audio   string `json:"audio"`
			}
			if err := json.Unmarshal(data, &env); err != nil {
				t.Errorf("upstream invalid json: %v", err)
				return
			}
			state.record(env.Type)

			switch env.Type {
			case "session.create":
				state.mu.Lock()
				state.rawCreate = string(data)
				state.mu.Unlock()
				switch {
				case beh.rejectCreate:
					writeJSON(t, c, map[string]any{
						"type": "error", "event_id": "evt_err",
						"error": map[string]any{
							"type": "invalid_request_error", "code": "invalid_value",
							"message": "bad model", "param": "model",
						},
					})
				case beh.failSession:
					writeJSON(t, c, map[string]any{
						"type": "session.failed", "event_id": "evt_failed",
						"error": map[string]any{
							"type": "server_error", "code": "internal_error", "message": "boom",
						},
					})
				default:
					writeJSON(t, c, map[string]any{
						"type": "session.created", "event_id": "evt_created",
						"session": map[string]any{"id": "sess-1"},
					})
				}
			case "input_audio_buffer.append":
				audio, err := base64.StdEncoding.DecodeString(env.Audio)
				if err != nil {
					t.Errorf("invalid base64 audio: %v", err)
					return
				}
				state.mu.Lock()
				state.audioBytes += len(audio)
				first := state.audioBytes == len(audio)
				state.mu.Unlock()
				if first {
					writeJSON(t, c, map[string]any{
						"type":     "conversation.item.input_audio_transcription.partial",
						"event_id": "evt_partial", "item_id": "item-1", "content_index": 0,
						"partial_transcript": "测",
					})
				}
			case "input_audio_buffer.commit":
				state.mu.Lock()
				state.commits++
				n := state.commits
				state.mu.Unlock()
				if beh.completedOnCommit {
					if beh.omitCompletedCommit == n {
						continue
					}
					transcript := fmt.Sprintf("text-%d", n)
					if beh.emptyTranscriptCommit == n {
						transcript = ""
					}
					writeJSON(t, c, map[string]any{
						"type":     "conversation.item.input_audio_transcription.completed",
						"event_id": fmt.Sprintf("evt_completed_%d", n),
						"item_id":  fmt.Sprintf("item-%d", n), "content_index": 0,
						"transcript": transcript,
					})
				}
			case "session.close":
				state.mu.Lock()
				state.closes++
				state.mu.Unlock()
				if !beh.completedOnCommit {
					writeJSON(t, c, map[string]any{
						"type":     "conversation.item.input_audio_transcription.completed",
						"event_id": "evt_completed", "item_id": "item-1", "content_index": 0,
						"transcript": "测试文本",
					})
				}
				if !beh.omitClosed {
					writeJSON(t, c, map[string]any{
						"type": "session.closed", "event_id": "evt_closed",
					})
				}
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv, state
}

func asCloseError(err error, target **websocket.CloseError) bool {
	ce, ok := err.(*websocket.CloseError)
	if ok {
		*target = ce
	}
	return ok
}

func writeJSON(t *testing.T, c *websocket.Conn, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Errorf("marshal: %v", err)
		return
	}
	_ = c.WriteMessage(websocket.TextMessage, data)
}

func startProxy(t *testing.T, upstream *httptest.Server) string {
	t.Helper()
	h, err := proxy.New("ws"+strings.TrimPrefix(upstream.URL, "http"), "real-key", "ffmpeg", proxy.DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	t.Cleanup(proxySrv.Close)
	return "ws" + strings.TrimPrefix(proxySrv.URL, "http") + proxy.DefaultPath
}

func waitState(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal("timeout waiting for mock upstream state")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRunVADNormalFlow(t *testing.T) {
	upstream, state := newMockUpstream(t, mockBehavior{})
	wsURL := startProxy(t, upstream)

	audio := make([]byte, 3200) // 16000Hz * 2B * 20ms = 640B/包 => 5 包
	res, err := Run(context.Background(), Options{
		URL:           wsURL,
		Identity:      "user-alice",
		Inputs:        []AudioInput{{Audio: audio}},
		ChunkMs:       20,
		Speed:         0,
		Timeout:       5 * time.Second,
		TurnDetection: "vad",
		Logf:          t.Logf,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if res.SessionID != "sess-1" {
		t.Errorf("SessionID = %q, want sess-1", res.SessionID)
	}
	if len(res.Transcripts) != 1 || res.Transcripts[0] != "测试文本" {
		t.Errorf("Transcripts = %v", res.Transcripts)
	}
	if len(res.Inputs) != 1 || len(res.Inputs[0].Transcripts) != 1 || res.Inputs[0].Transcripts[0] != "测试文本" {
		t.Errorf("Inputs = %+v", res.Inputs)
	}
	if res.AudioBytes != len(audio) || res.ChunksSent != 5 {
		t.Errorf("AudioBytes=%d ChunksSent=%d", res.AudioBytes, res.ChunksSent)
	}

	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.closeCode != 0
	})
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.apiKey != "real-key" {
		t.Errorf("upstream X-Api-Key = %q, want real-key", state.apiKey)
	}
	if state.audioBytes != len(audio) {
		t.Errorf("upstream audio bytes = %d, want %d", state.audioBytes, len(audio))
	}
	if state.closes != 1 {
		t.Errorf("upstream session.close count = %d, want 1", state.closes)
	}
	if state.closeCode != websocket.CloseNormalClosure {
		t.Errorf("client websocket close code = %d, want 1000", state.closeCode)
	}
	if !strings.Contains(state.rawCreate, `"turn_detection":{"type":"server_vad","silence_duration_ms":800}`) {
		t.Errorf("session.create missing server_vad turn_detection: %s", state.rawCreate)
	}
	if !strings.Contains(state.rawCreate, `"model":"seed-asr-realtime-2.5-261225"`) {
		t.Errorf("session.create missing model: %s", state.rawCreate)
	}
	wantEvents := []string{
		"session.create", "input_audio_buffer.append", "input_audio_buffer.append",
		"input_audio_buffer.append", "input_audio_buffer.append", "input_audio_buffer.append", "session.close",
	}
	if strings.Join(state.events, ",") != strings.Join(wantEvents, ",") {
		t.Errorf("upstream event order = %v, want %v", state.events, wantEvents)
	}
}

func TestRunManualCommitFlow(t *testing.T) {
	upstream, state := newMockUpstream(t, mockBehavior{})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:           wsURL,
		Identity:      "user-bob",
		Inputs:        []AudioInput{{Audio: make([]byte, 1280)}}, // 2 包
		ChunkMs:       20,
		Speed:         0,
		Timeout:       5 * time.Second,
		TurnDetection: "manual",
		ManualCommit:  true,
		Logf:          t.Logf,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.closeCode != 0
	})
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.commits != 1 {
		t.Errorf("commit count = %d, want 1", state.commits)
	}
	if strings.Contains(state.rawCreate, "turn_detection") {
		t.Errorf("manual mode should omit turn_detection: %s", state.rawCreate)
	}
	wantEvents := []string{
		"session.create", "input_audio_buffer.append", "input_audio_buffer.append",
		"input_audio_buffer.commit", "session.close",
	}
	if strings.Join(state.events, ",") != strings.Join(wantEvents, ",") {
		t.Errorf("upstream event order = %v, want %v", state.events, wantEvents)
	}
}

func TestRunCreateRejected(t *testing.T) {
	upstream, _ := newMockUpstream(t, mockBehavior{rejectCreate: true})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-carol",
		Inputs:   []AudioInput{{Audio: make([]byte, 640)}},
		ChunkMs:  20,
		Speed:    0,
		Timeout:  2 * time.Second,
		Logf:     t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "bad model") {
		t.Fatalf("expected create rejection error containing 'bad model', got %v", err)
	}
}

func TestRunSessionFailed(t *testing.T) {
	upstream, _ := newMockUpstream(t, mockBehavior{failSession: true})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-dave",
		Inputs:   []AudioInput{{Audio: make([]byte, 640)}},
		ChunkMs:  20,
		Speed:    0,
		Timeout:  2 * time.Second,
		Logf:     t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected session failed error containing 'boom', got %v", err)
	}
}

func TestRunTimeoutWaitingClosed(t *testing.T) {
	upstream, _ := newMockUpstream(t, mockBehavior{omitClosed: true})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-eve",
		Inputs:   []AudioInput{{Audio: make([]byte, 640)}},
		ChunkMs:  20,
		Speed:    0,
		Timeout:  300 * time.Millisecond,
		Logf:     t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "timeout waiting for session.closed") {
		t.Fatalf("expected timeout error, got %v", err)
	}
}

func TestRunNonPCMFormatSendsRawBytes(t *testing.T) {
	// 直连模拟上游（不经过代理），只验证客户端行为
	upstream, state := newMockUpstream(t, mockBehavior{upstreamKey: "user-frank"})
	wsURL := "ws" + strings.TrimPrefix(upstream.URL, "http")

	// 非 pcm 格式：客户端原样发送文件字节（长度可为奇数），由服务A转码
	audio := []byte("fake-webm-bytes-odd-length!")
	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-frank",
		Inputs:   []AudioInput{{Format: "webm", Audio: audio}},
		Speed:    0,
		Timeout:  5 * time.Second,
		Logf:     t.Logf,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.closeCode != 0
	})
	state.mu.Lock()
	defer state.mu.Unlock()
	if !strings.Contains(state.rawCreate, `"format":{"type":"webm","rate":16000}`) {
		t.Errorf("session.create should keep format webm: %s", state.rawCreate)
	}
	if state.audioBytes != len(audio) {
		t.Errorf("upstream got %d audio bytes, want %d", state.audioBytes, len(audio))
	}
}

func TestRunMultiInputsCommitBarrierAndClose(t *testing.T) {
	upstream, state := newMockUpstream(t, mockBehavior{completedOnCommit: true})
	wsURL := startProxy(t, upstream)

	res, err := Run(context.Background(), Options{
		URL:           wsURL,
		Identity:      "user-multi",
		Inputs:        []AudioInput{{Name: "first", Audio: make([]byte, 1280)}, {Name: "second", Audio: make([]byte, 640)}},
		ChunkMs:       20,
		Speed:         0,
		Timeout:       3 * time.Second,
		TurnDetection: "vad", // 多音频应自动切换为 manual
		Logf:          t.Logf,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(res.Inputs) != 2 {
		t.Fatalf("Inputs len = %d, want 2", len(res.Inputs))
	}
	if got := res.Inputs[0].Transcripts; len(got) != 1 || got[0] != "text-1" {
		t.Errorf("input 0 transcripts = %v, want [text-1]", got)
	}
	if got := res.Inputs[1].Transcripts; len(got) != 1 || got[0] != "text-2" {
		t.Errorf("input 1 transcripts = %v, want [text-2]", got)
	}
	if strings.Join(res.Transcripts, ",") != "text-1,text-2" {
		t.Errorf("Transcripts = %v", res.Transcripts)
	}
	if res.Inputs[0].AudioBytes != 1280 || res.Inputs[1].AudioBytes != 640 {
		t.Errorf("input bytes = %d, %d", res.Inputs[0].AudioBytes, res.Inputs[1].AudioBytes)
	}

	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.closeCode != 0
	})
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.commits != 2 {
		t.Errorf("commit count = %d, want 2", state.commits)
	}
	if state.closes != 1 {
		t.Errorf("session.close count = %d, want 1", state.closes)
	}
	if state.closeCode != websocket.CloseNormalClosure {
		t.Errorf("closeCode = %d, want 1000", state.closeCode)
	}
	if strings.Contains(state.rawCreate, "turn_detection") {
		t.Errorf("multi-audio manual mode should omit turn_detection: %s", state.rawCreate)
	}
	wantEvents := []string{
		"session.create", "input_audio_buffer.append", "input_audio_buffer.append",
		"input_audio_buffer.commit", "input_audio_buffer.append", "input_audio_buffer.commit", "session.close",
	}
	if strings.Join(state.events, ",") != strings.Join(wantEvents, ",") {
		t.Errorf("upstream event order = %v, want %v", state.events, wantEvents)
	}
}

func TestRunMultiInputsFailWithoutClosingSession(t *testing.T) {
	upstream, state := newMockUpstream(t, mockBehavior{completedOnCommit: true, omitCompletedCommit: 2})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-multi-fail",
		Inputs:   []AudioInput{{Name: "first", Audio: make([]byte, 640)}, {Name: "second", Audio: make([]byte, 640)}},
		ChunkMs:  20,
		Speed:    0,
		Timeout:  300 * time.Millisecond,
		Logf:     t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "timeout waiting for transcription.completed") {
		t.Fatalf("expected timeout waiting transcript, got %v", err)
	}
	if !strings.Contains(err.Error(), "second") {
		t.Errorf("error should mention failing audio: %v", err)
	}

	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.commits == 2
	})
	time.Sleep(50 * time.Millisecond)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closes != 0 {
		t.Errorf("session.close must not be sent when audio fails, got closes=%d", state.closes)
	}
}

func TestRunMultiInputsEmptyTranscriptFails(t *testing.T) {
	upstream, state := newMockUpstream(t, mockBehavior{completedOnCommit: true, emptyTranscriptCommit: 1})
	wsURL := startProxy(t, upstream)

	_, err := Run(context.Background(), Options{
		URL:      wsURL,
		Identity: "user-multi-empty",
		Inputs:   []AudioInput{{Name: "first", Audio: make([]byte, 640)}, {Name: "second", Audio: make([]byte, 640)}},
		ChunkMs:  20,
		Speed:    0,
		Timeout:  2 * time.Second,
		Logf:     t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "text is empty") {
		t.Fatalf("expected empty transcript error, got %v", err)
	}
	waitState(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.commits == 1
	})
	time.Sleep(50 * time.Millisecond)
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closes != 0 {
		t.Errorf("session.close must not be sent when audio fails, got closes=%d", state.closes)
	}
}

func TestRunRejectMixedFormats(t *testing.T) {
	_, err := Run(context.Background(), Options{
		URL:      "ws://127.0.0.1:1/",
		Identity: "user-mix",
		Inputs: []AudioInput{
			{Format: "pcm", Audio: make([]byte, 640)},
			{Format: "webm", Audio: []byte("x")},
		},
		Timeout: time.Second,
		Logf:    t.Logf,
	})
	if err == nil || !strings.Contains(err.Error(), "cannot mix pcm and non-pcm") {
		t.Fatalf("expected mixed format error, got %v", err)
	}
}

func TestFormatFromPath(t *testing.T) {
	cases := map[string]string{
		"a.webm": "webm",
		"a.WAV":  "wav",
		"a.mp3":  "mp3",
		"a.ogg":  "ogg",
		"a.m4a":  "m4a",
		"a.pcm":  "pcm",
		"a.raw":  "pcm",
		"a.bin":  "pcm",
	}
	for path, want := range cases {
		if got := FormatFromPath(path); got != want {
			t.Errorf("FormatFromPath(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestRunRejectsOutOfRangeRateAndChunk(t *testing.T) {
	cases := []struct {
		name    string
		opts    Options
		wantErr string
	}{
		{
			name:    "huge rate",
			opts:    Options{URL: "ws://127.0.0.1:1/", Rate: 1 << 30, Inputs: []AudioInput{{Audio: make([]byte, 2)}}, Timeout: time.Second},
			wantErr: "invalid rate",
		},
		{
			name:    "negative rate",
			opts:    Options{URL: "ws://127.0.0.1:1/", Rate: -1, Inputs: []AudioInput{{Audio: make([]byte, 2)}}, Timeout: time.Second},
			wantErr: "invalid rate",
		},
		{
			name:    "huge chunk-ms",
			opts:    Options{URL: "ws://127.0.0.1:1/", ChunkMs: 1 << 30, Inputs: []AudioInput{{Audio: make([]byte, 2)}}, Timeout: time.Second},
			wantErr: "invalid chunk-ms",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Run(context.Background(), tc.opts)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}
