package proxy

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wowqhb/audio2text_realtime/libs/realtimeclient"
)

func buildWAV(channels, bits uint16, rate uint32, pcm []byte) []byte {
	var buf bytes.Buffer
	buf.WriteString("RIFF")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(36+len(pcm)))
	buf.WriteString("WAVE")

	buf.WriteString("fmt ")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(16))
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1)) // PCM
	_ = binary.Write(&buf, binary.LittleEndian, channels)
	_ = binary.Write(&buf, binary.LittleEndian, rate)
	_ = binary.Write(&buf, binary.LittleEndian, rate*uint32(channels)*uint32(bits)/8)
	_ = binary.Write(&buf, binary.LittleEndian, channels*bits/8)
	_ = binary.Write(&buf, binary.LittleEndian, bits)

	buf.WriteString("data")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(pcm)))
	buf.Write(pcm)
	return buf.Bytes()
}

func makeSinePCM(rate int, seconds float64, freq float64) []byte {
	n := int(float64(rate) * seconds)
	pcm := make([]byte, n*2)
	for i := 0; i < n; i++ {
		v := int16(math.Sin(2*math.Pi*freq*float64(i)/float64(rate)) * 10000)
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(v))
	}
	return pcm
}

type transcodeMock struct {
	mu         sync.Mutex
	rawCreate  string
	audioBytes int
	appendCnt  int
	orders     []string
	created    bool
	closed     bool
}

type mockSnapshot struct {
	rawCreate  string
	audioBytes int
	appendCnt  int
	orders     []string
	created    bool
	closed     bool
}

func (m *transcodeMock) snapshot() mockSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return mockSnapshot{
		rawCreate:  m.rawCreate,
		audioBytes: m.audioBytes,
		appendCnt:  m.appendCnt,
		orders:     append([]string(nil), m.orders...),
		created:    m.created,
		closed:     m.closed,
	}
}

func startTranscodeMock(t *testing.T, completedOnCommit ...bool) (*httptest.Server, *transcodeMock) {
	t.Helper()
	respondOnCommit := len(completedOnCommit) > 0 && completedOnCommit[0]
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	m := &transcodeMock{}
	commits := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "real-key" {
			http.Error(w, "bad api key", http.StatusUnauthorized)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		write := func(v any) {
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
				Type    string `json:"type"`
				EventID string `json:"event_id"`
				Audio   string `json:"audio"`
			}
			_ = json.Unmarshal(data, &env)
			m.mu.Lock()
			m.orders = append(m.orders, env.Type)
			switch env.Type {
			case "session.create":
				m.rawCreate = string(data)
			case "input_audio_buffer.append":
				audio, err := base64.StdEncoding.DecodeString(env.Audio)
				if err == nil {
					m.audioBytes += len(audio)
				}
				m.appendCnt++
			}
			m.mu.Unlock()

			switch env.Type {
			case "session.create":
				m.mu.Lock()
				m.created = true
				m.mu.Unlock()
				write(map[string]any{
					"type": "session.created", "event_id": "evt_created",
					"session": map[string]any{"id": "sess-transcode"},
				})
			case "input_audio_buffer.commit":
				commits++
				if respondOnCommit {
					write(map[string]any{
						"type":     "conversation.item.input_audio_transcription.completed",
						"event_id": fmt.Sprintf("evt_completed_%d", commits), "item_id": fmt.Sprintf("item-%d", commits), "content_index": 0,
						"transcript": fmt.Sprintf("transcoded text %d", commits),
					})
				}
			case "session.close":
				if !respondOnCommit {
					write(map[string]any{
						"type":     "conversation.item.input_audio_transcription.completed",
						"event_id": "evt_completed", "item_id": "item-1", "content_index": 0,
						"transcript": "transcoded ok",
					})
				}
				write(map[string]any{"type": "session.closed", "event_id": "evt_closed"})
				m.mu.Lock()
				m.closed = true
				m.mu.Unlock()
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv, m
}

func startTranscodeProxy(t *testing.T, upstream *httptest.Server, ffmpegBin string) string {
	t.Helper()
	h, err := New("ws"+strings.TrimPrefix(upstream.URL, "http"), "real-key", ffmpegBin, DefaultPath, func(token string) bool {
		return true
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	proxySrv := httptest.NewServer(h)
	t.Cleanup(proxySrv.Close)
	return "ws" + strings.TrimPrefix(proxySrv.URL, "http") + DefaultPath
}

func dialProxyTest(t *testing.T, wsURL string) *websocket.Conn {
	t.Helper()
	hdr := http.Header{}
	hdr.Set("X-Api-Key", "user-transcode")
	c, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func sendText(t *testing.T, c *websocket.Conn, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := c.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func createEventJSON(formatType string, rate int) map[string]any {
	return map[string]any{
		"type":     "session.create",
		"event_id": "evt_create_1",
		"session": map[string]any{
			"type": "transcription",
			"audio": map[string]any{
				"input": map[string]any{
					"format":        map[string]any{"type": formatType, "rate": rate},
					"transcription": map[string]any{"model": "seed-asr-realtime-2.5-261225", "delay": "high"},
					"turn_detection": map[string]any{
						"type": "server_vad", "silence_duration_ms": 800,
					},
				},
			},
		},
		"extension": map[string]any{"request": map[string]any{"mode": "transcribe"}},
	}
}

func sendAudioChunks(t *testing.T, c *websocket.Conn, audio []byte, chunkSize int) {
	t.Helper()
	seq := 0
	for off := 0; off < len(audio); off += chunkSize {
		end := off + chunkSize
		if end > len(audio) {
			end = len(audio)
		}
		seq++
		sendText(t, c, map[string]any{
			"type":     "input_audio_buffer.append",
			"event_id": fmt.Sprintf("evt_append_%d", seq),
			"audio":    base64.StdEncoding.EncodeToString(audio[off:end]),
		})
	}
}

func waitMock(t *testing.T, m *transcodeMock, fn func(mockSnapshot) bool) mockSnapshot {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s := m.snapshot()
		if fn(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting mock state: created=%v closed=%v audio=%d orders=%v",
				s.created, s.closed, s.audioBytes, s.orders)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func readUntilClosed(t *testing.T, c *websocket.Conn, timeout time.Duration) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	defer c.SetReadDeadline(time.Time{})
	for {
		_, data, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("read while waiting session.closed: %v", err)
		}
		var env struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(data, &env)
		if env.Type == "session.closed" {
			return
		}
	}
}

// TestTranscodeWAV 验证客户端发送 WAV，由代理转码为 PCM16 并改写信 session.create。
func TestTranscodeWAV(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, "ffmpeg")
	c := dialProxyTest(t, wsURL)

	// 0.12s 8kHz 正弦波 WAV，转码后应为 16kHz 约 3840 字节 PCM
	pcm := makeSinePCM(8000, 0.12, 440)
	wav := buildWAV(1, 16, 8000, pcm)

	start := time.Now()
	sendText(t, c, createEventJSON("wav", 16000))
	// 等 session.created 再发音频
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatalf("read session.created: %v", err)
	}
	_ = c.SetReadDeadline(time.Time{})

	sendAudioChunks(t, c, wav, 300)
	sendText(t, c, map[string]any{"type": "session.close", "event_id": "evt_close_1"})

	readUntilClosed(t, c, 5*time.Second)
	elapsed := time.Since(start)

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	if !strings.Contains(st.rawCreate, `"format":{"rate":16000,"type":"pcm"}`) &&
		!strings.Contains(st.rawCreate, `"format":{"type":"pcm","rate":16000}`) {
		t.Fatalf("upstream session.create format not rewritten: %s", st.rawCreate)
	}
	if !strings.Contains(st.rawCreate, `"model":"seed-asr-realtime-2.5-261225"`) ||
		!strings.Contains(st.rawCreate, `"mode":"transcribe"`) ||
		!strings.Contains(st.rawCreate, `"server_vad"`) {
		t.Fatalf("upstream session.create lost fields: %s", st.rawCreate)
	}
	if st.audioBytes < 3000 || st.audioBytes > 4800 {
		t.Fatalf("upstream pcm bytes = %d, want ~3840", st.audioBytes)
	}
	if st.audioBytes%2 != 0 {
		t.Fatalf("upstream pcm bytes %d not aligned to PCM16", st.audioBytes)
	}
	// 实时节奏：0.12s 音频应至少耗时约 80ms 以上
	if elapsed < 80*time.Millisecond {
		t.Fatalf("transcoded audio sent too fast: elapsed=%s", elapsed)
	}
	// 顺序：create 之后才能 append，close 必须在所有 append 之后
	if len(st.orders) < 2 || st.orders[0] != "session.create" || st.orders[len(st.orders)-1] != "session.close" {
		t.Fatalf("unexpected event order: %v", st.orders)
	}
	// 校验 PCM 长度对应的实时性：16kHz PCM 3840 字节 = 120ms，耗时不应短于 80ms
}

// TestTranscodeWebM 验证客户端直接发送 WebM(Opus) 文件字节，由代理解码为 PCM16。
func TestTranscodeWebM(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed")
	}
	dir := t.TempDir()
	webmPath := filepath.Join(dir, "sample.webm")
	cmd := exec.Command(ffmpeg, "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=0.12",
		"-ar", "48000", "-ac", "1", "-c:a", "libopus", webmPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("cannot generate webm with ffmpeg: %v: %s", err, out)
	}
	webm, err := os.ReadFile(webmPath)
	if err != nil {
		t.Fatal(err)
	}

	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, "ffmpeg")
	c := dialProxyTest(t, wsURL)

	sendText(t, c, createEventJSON("webm", 16000))
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatalf("read session.created: %v", err)
	}
	_ = c.SetReadDeadline(time.Time{})

	sendAudioChunks(t, c, webm, 2048)
	sendText(t, c, map[string]any{"type": "session.close", "event_id": "evt_close_1"})
	readUntilClosed(t, c, 5*time.Second)

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	if !strings.Contains(st.rawCreate, `"pcm"`) {
		t.Fatalf("upstream session.create format not rewritten: %s", st.rawCreate)
	}
	// 0.12s * 16000Hz * 2B = 3840 字节
	if st.audioBytes < 3000 || st.audioBytes > 4800 {
		t.Fatalf("upstream pcm bytes = %d, want ~3840", st.audioBytes)
	}
}

// TestPCMNoTranscode 验证 pcm 格式完全透传，即使 ffmpeg 不存在也不受影响。
func TestPCMNoTranscode(t *testing.T) {
	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, "/nonexistent/ffmpeg")
	c := dialProxyTest(t, wsURL)

	pcm := makeSinePCM(16000, 0.04, 440)
	sendText(t, c, createEventJSON("pcm", 16000))
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatalf("read session.created: %v", err)
	}
	_ = c.SetReadDeadline(time.Time{})

	sendAudioChunks(t, c, pcm, 640)
	sendText(t, c, map[string]any{"type": "session.close", "event_id": "evt_close_1"})
	readUntilClosed(t, c, 5*time.Second)

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	if st.audioBytes != len(pcm) {
		t.Fatalf("pcm passthrough bytes = %d, want %d", st.audioBytes, len(pcm))
	}
	if !strings.Contains(st.rawCreate, `"pcm"`) {
		t.Fatalf("session.create format should stay pcm: %s", st.rawCreate)
	}
}

// TestTranscodeFFmpegUnavailable 验证 ffmpeg 不可用时向客户端返回 error 事件。
func TestTranscodeFFmpegUnavailable(t *testing.T) {
	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, "/nonexistent/ffmpeg")
	c := dialProxyTest(t, wsURL)

	sendText(t, c, createEventJSON("webm", 16000))

	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, data, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read error event: %v", err)
	}
	var ev struct {
		Type  string `json:"type"`
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(data, &ev)
	if ev.Type != "error" || ev.Error.Code != "transcode_error" {
		t.Fatalf("unexpected event: %s", data)
	}

	st := waitMock(t, mock, func(s mockSnapshot) bool { return true })
	if st.created {
		t.Fatal("upstream should not receive session.create when transcode setup fails")
	}
}

// TestTranscodeManualCommitOrder 验证手动分句：commit 必须在所有转码 PCM 发送完之后到达上游。
func TestTranscodeManualCommitOrder(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, "ffmpeg")
	c := dialProxyTest(t, wsURL)

	pcm := makeSinePCM(8000, 0.08, 440)
	wav := buildWAV(1, 16, 8000, pcm)

	create := createEventJSON("wav", 16000)
	sendText(t, c, create)
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatalf("read session.created: %v", err)
	}
	_ = c.SetReadDeadline(time.Time{})

	sendAudioChunks(t, c, wav, 400)
	sendText(t, c, map[string]any{"type": "input_audio_buffer.commit", "event_id": "evt_commit_1"})
	sendText(t, c, map[string]any{"type": "session.close", "event_id": "evt_close_1"})
	readUntilClosed(t, c, 5*time.Second)

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	foundCreate, commitIdx, lastAppendIdx := false, -1, -1
	for i, ev := range st.orders {
		switch ev {
		case "session.create":
			foundCreate = true
		case "input_audio_buffer.commit":
			commitIdx = i
		case "input_audio_buffer.append":
			lastAppendIdx = i
		}
	}
	if !foundCreate || commitIdx < 0 || lastAppendIdx < 0 {
		t.Fatalf("missing events in order: %v", st.orders)
	}
	if commitIdx < lastAppendIdx {
		t.Fatalf("commit reached upstream before transcoded PCM finished: %v", st.orders)
	}
	if st.audioBytes < 2000 || st.audioBytes > 3500 {
		t.Fatalf("upstream pcm bytes = %d, want ~2560", st.audioBytes)
	}
}

// TestMultiAudioClientTranscodeIntegration 端到端验证：
// 客户端在一个会话内依次发送多个 WAV 文件，每个文件经代理独立启动的 ffmpeg 转码为 PCM，
// commit 等待到该音频的文字结果后再发送下一个，全部成功后才发送 session.close。
func TestMultiAudioClientTranscodeIntegration(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	upstream, mock := startTranscodeMock(t, true)
	wsURL := startTranscodeProxy(t, upstream, "ffmpeg")

	wav1 := buildWAV(1, 16, 8000, makeSinePCM(8000, 0.08, 440))
	wav2 := buildWAV(1, 16, 8000, makeSinePCM(8000, 0.08, 880))

	res, err := realtimeclient.Run(context.Background(), realtimeclient.Options{
		URL:      wsURL,
		Identity: "user-multi-transcode",
		Inputs: []realtimeclient.AudioInput{
			{Name: "one.wav", Format: "wav", Audio: wav1},
			{Name: "two.wav", Format: "wav", Audio: wav2},
		},
		ChunkMs: 20,
		Speed:   0,
		Timeout: 10 * time.Second,
		Logf:    func(string, ...any) {},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Inputs) != 2 {
		t.Fatalf("Inputs len = %d, want 2", len(res.Inputs))
	}
	if got := res.Inputs[0].Transcripts; len(got) != 1 || got[0] != "transcoded text 1" {
		t.Errorf("input 0 transcripts = %v", got)
	}
	if got := res.Inputs[1].Transcripts; len(got) != 1 || got[0] != "transcoded text 2" {
		t.Errorf("input 1 transcripts = %v", got)
	}

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	// 每个 0.08s WAV 转 16kHz PCM 约 2560 字节，两段合计约 5120 字节
	if st.audioBytes < 4000 || st.audioBytes > 6500 {
		t.Fatalf("upstream pcm bytes = %d, want ~5120", st.audioBytes)
	}
	// 顺序必须为：create, append(音频1)..., commit, append(音频2)..., commit, close
	commitIdxs := []int{}
	lastAppendBeforeFirstCommit := -1
	for i, ev := range st.orders {
		switch ev {
		case "input_audio_buffer.commit":
			commitIdxs = append(commitIdxs, i)
		case "input_audio_buffer.append":
			if len(commitIdxs) == 0 {
				lastAppendBeforeFirstCommit = i
			}
		}
	}
	if len(commitIdxs) != 2 {
		t.Fatalf("commit count = %d, orders=%v", len(commitIdxs), st.orders)
	}
	if lastAppendBeforeFirstCommit < 0 || lastAppendBeforeFirstCommit > commitIdxs[0] {
		t.Fatalf("first audio appends should precede first commit: %v", st.orders)
	}
	if st.orders[len(st.orders)-1] != "session.close" || st.orders[len(st.orders)-2] != "input_audio_buffer.commit" {
		t.Fatalf("last events should be commit then session.close: %v", st.orders)
	}
	for i := commitIdxs[0] + 1; i < commitIdxs[1]; i++ {
		if st.orders[i] != "input_audio_buffer.append" {
			t.Fatalf("between commits expect appends only, got %v", st.orders)
		}
	}
}

// TestTranscodeM4AMoovAtEnd 验证 moov 位于文件尾部的 m4a（非 faststart、超过 ffmpeg avio 缓冲）
// 无法通过不可回跳的 pipe 解码时，代理会用落盘的临时文件重试并正常转出 PCM。
func TestTranscodeM4AMoovAtEnd(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not installed")
	}
	dir := t.TempDir()
	rawPath := filepath.Join(dir, "noise.rgb")
	jpgPath := filepath.Join(dir, "cover.jpg")
	m4aPath := filepath.Join(dir, "cover.m4a")

	// 用随机噪声图片作为封面，使 m4a 足够大（> ffmpeg 内部缓冲，约 64KB），
	// 从而复现 pipe 输入时 ffmpeg 报 "partial file" 且不产出 PCM 的场景。
	const w, h = 320, 240
	raw := make([]byte, w*h*3)
	if _, err := rand.New(rand.NewSource(1)).Read(raw); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rawPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	runFF := func(args ...string) {
		cmd := exec.Command(ffmpeg, append([]string{"-v", "error", "-y"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Skipf("cannot generate m4a fixture with ffmpeg: %v: %s", err, out)
		}
	}
	runFF("-f", "rawvideo", "-pix_fmt", "rgb24", "-s", "320x240", "-i", rawPath,
		"-frames:v", "1", "-c:v", "mjpeg", "-q:v", "1", jpgPath)
	runFF("-f", "lavfi", "-i", "sine=frequency=440:duration=0.3", "-i", jpgPath,
		"-map", "0:a", "-map", "1:v", "-frames:v", "1",
		"-c:a", "aac", "-b:a", "64k", "-c:v", "copy", "-disposition:v", "attached_pic", m4aPath)

	m4a, err := os.ReadFile(m4aPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(m4a) < 64*1024 {
		t.Skipf("generated m4a too small (%d bytes) to exercise pipe partial file", len(m4a))
	}

	upstream, mock := startTranscodeMock(t)
	wsURL := startTranscodeProxy(t, upstream, ffmpeg)
	c := dialProxyTest(t, wsURL)

	sendText(t, c, createEventJSON("m4a", 16000))
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatalf("read session.created: %v", err)
	}
	_ = c.SetReadDeadline(time.Time{})

	sendAudioChunks(t, c, m4a, 4096)
	sendText(t, c, map[string]any{"type": "session.close", "event_id": "evt_close_1"})
	readUntilClosed(t, c, 5*time.Second)

	st := waitMock(t, mock, func(s mockSnapshot) bool { return s.closed })
	// 0.3s * 16000Hz * 2B ≈ 9600 字节
	if st.audioBytes < 8000 || st.audioBytes > 11000 {
		t.Fatalf("upstream pcm bytes = %d, want ~9600", st.audioBytes)
	}
}
