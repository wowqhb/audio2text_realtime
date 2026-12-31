// Package realtimeclient 实现实时语音识别（Realtime）协议测试客户端。
//
// 它按照火山引擎实时语音识别协议，通过服务A（websocket 中转）完成一次完整会话：
// session.create -> session.created -> input_audio_buffer.append ->（手动分句可选 commit）
// -> session.close -> 等待 session.closed -> 正常关闭 WebSocket（1000）。
package realtimeclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	headerAPIKey = "X-Api-Key"
	writeWait    = 5 * time.Second
)

// Options 一次测试会话的参数。
type Options struct {
	// URL 服务A websocket 地址，例如 ws://127.0.0.1:8080/。
	URL string
	// Identity 客户端自定义身份串，通过 X-Api-Key 发送给服务A。
	Identity string
	// Model 识别模型，默认 seed-asr-realtime-2.5-261225。
	Model string
	// Format 音频格式（session.create 中的 format.type），默认 pcm。
	// 非 pcm（如 webm/wav/mp3/ogg）时客户端直接发送文件原始字节，
	// 由服务A 用 ffmpeg 解码为 PCM16 并负责实时节奏转发。
	Format string
	// Rate 采样率（pcm 的实际采样率，也是服务A 转码输出/重采样的目标采样率），默认 16000。
	Rate int
	// Delay 延迟档位：low / medium / high，默认 high。
	Delay string
	// Mode 识别模式：transcribe / smart，默认 transcribe。
	Mode string
	// TurnDetection 分句模式：vad / manual，默认 vad。
	TurnDetection string
	// SilenceDurationMs VAD 静音分句时长，默认 800。
	SilenceDurationMs int
	// ManualCommit manual 模式下，session.close 前是否发送 input_audio_buffer.commit。
	ManualCommit bool
	// Audio 原始 PCM 音频（s16le 单声道）。
	Audio []byte
	// ChunkMs 每包音频时长（毫秒），默认 40（建议 20~100）。
	ChunkMs int
	// Speed 发送速率倍率：1 表示按实时节奏发送，0 表示不限速全速发送。
	Speed float64
	// Timeout 握手及等待 session.created / session.closed 的超时时间，默认 30s。
	Timeout time.Duration
	// Logf 日志输出函数，默认写到标准 log。
	Logf func(format string, args ...any)
}

// Result 会话结果汇总。
type Result struct {
	SessionID   string
	Transcripts []string
	AudioBytes  int
	ChunksSent  int
}

func (o *Options) applyDefaults() {
	if o.URL == "" {
		o.URL = "ws://127.0.0.1:8080/"
	}
	if o.Identity == "" {
		o.Identity = "test-client"
	}
	if o.Model == "" {
		o.Model = "seed-asr-realtime-2.5-261225"
	}
	if o.Format == "" {
		o.Format = "pcm"
	}
	if o.Rate == 0 {
		o.Rate = 16000
	}
	if o.Delay == "" {
		o.Delay = "high"
	}
	if o.Mode == "" {
		o.Mode = "transcribe"
	}
	if o.TurnDetection == "" {
		o.TurnDetection = "vad"
	}
	if o.SilenceDurationMs == 0 {
		o.SilenceDurationMs = 800
	}
	if o.ChunkMs == 0 {
		o.ChunkMs = 40
	}
	if o.Timeout == 0 {
		o.Timeout = 30 * time.Second
	}
	if o.Logf == nil {
		o.Logf = log.Printf
	}
}

func (o *Options) validate() error {
	if o.TurnDetection != "vad" && o.TurnDetection != "manual" {
		return fmt.Errorf("invalid turn detection %q, want vad or manual", o.TurnDetection)
	}
	if o.Mode != "transcribe" && o.Mode != "smart" {
		return fmt.Errorf("invalid mode %q, want transcribe or smart", o.Mode)
	}
	if o.Rate <= 0 {
		return fmt.Errorf("invalid rate %d", o.Rate)
	}
	if o.ChunkMs <= 0 {
		return fmt.Errorf("invalid chunk-ms %d", o.ChunkMs)
	}
	return nil
}

type createEvent struct {
	Type      string          `json:"type"`
	EventID   string          `json:"event_id"`
	Session   sessionConfig   `json:"session"`
	Extension extensionConfig `json:"extension"`
}

type sessionConfig struct {
	Type  string      `json:"type"`
	Audio audioConfig `json:"audio"`
}

type audioConfig struct {
	Input audioInput `json:"input"`
}

type audioInput struct {
	Format        formatConfig        `json:"format"`
	Transcription transcriptionConfig `json:"transcription"`
	TurnDetection *turnDetection      `json:"turn_detection,omitempty"`
}

type formatConfig struct {
	Type string `json:"type"`
	Rate int    `json:"rate"`
}

type transcriptionConfig struct {
	Model string `json:"model"`
	Delay string `json:"delay"`
}

type turnDetection struct {
	Type              string `json:"type"`
	SilenceDurationMs int    `json:"silence_duration_ms"`
}

type extensionConfig struct {
	Request requestConfig `json:"request"`
}

type requestConfig struct {
	Mode string `json:"mode"`
}

type simpleEvent struct {
	Type    string `json:"type"`
	EventID string `json:"event_id"`
}

type appendEvent struct {
	Type    string `json:"type"`
	EventID string `json:"event_id"`
	Audio   string `json:"audio"`
}

// Run 执行一次完整会话测试。成功返回时会话已按正常流程完成并关闭连接。
func Run(ctx context.Context, opts Options) (*Result, error) {
	opts.applyDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}
	logf := opts.Logf

	isPCM := strings.EqualFold(opts.Format, "pcm")

	if len(opts.Audio) == 0 {
		return nil, fmt.Errorf("audio is empty")
	}
	// PCM16 每个样本 2 字节，末尾不足一个样本的字节不能发送
	if isPCM && len(opts.Audio)%2 != 0 {
		logf("WARN audio length %d is odd, trimming last byte to keep PCM16 sample alignment", len(opts.Audio))
		opts.Audio = opts.Audio[:len(opts.Audio)-1]
	}

	header := http.Header{}
	header.Set(headerAPIKey, opts.Identity)

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = opts.Timeout

	conn, resp, err := dialer.DialContext(ctx, opts.URL, header)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			return nil, fmt.Errorf("dial %s: %w (status=%s body=%s)", opts.URL, err, resp.Status, strings.TrimSpace(string(body)))
		}
		return nil, fmt.Errorf("dial %s: %w", opts.URL, err)
	}
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	defer conn.Close()

	logf("CONNECTED url=%s identity=%q status=%s X-Tt-Logid=%s",
		opts.URL, opts.Identity, resp.Status, resp.Header.Get("X-Tt-Logid"))

	// 连接取消时主动关闭连接，唤醒阻塞中的读操作。
	sessionDone := make(chan struct{})
	defer close(sessionDone)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-sessionDone:
		}
	}()

	createdCh := make(chan struct{}, 1)
	closedCh := make(chan struct{}, 1)
	failedCh := make(chan error, 1)
	errorCh := make(chan error, 8)
	readErrCh := make(chan error, 1)

	var mu sync.Mutex
	var sessionID string
	var transcripts []string

	// 读协程：持续读取并处理服务端事件。
	go func() {
		for {
			mt, data, err := conn.ReadMessage()
			if err != nil {
				select {
				case readErrCh <- err:
				default:
				}
				return
			}
			if mt != websocket.TextMessage {
				logf("RECV (non-text message type=%d, %d bytes)", mt, len(data))
				continue
			}
			logf("RECV %s", truncate(string(data), 4000))

			var env simpleEvent
			if err := json.Unmarshal(data, &env); err != nil {
				logf("WARN invalid json event: %v", err)
				continue
			}

			switch env.Type {
			case "session.created":
				var ev struct {
					Session struct {
						ID string `json:"id"`
					} `json:"session"`
				}
				_ = json.Unmarshal(data, &ev)
				mu.Lock()
				sessionID = ev.Session.ID
				mu.Unlock()
				select {
				case createdCh <- struct{}{}:
				default:
				}
			case "session.closed":
				select {
				case closedCh <- struct{}{}:
				default:
				}
			case "conversation.item.input_audio_transcription.completed":
				var ev struct {
					Transcript string `json:"transcript"`
				}
				_ = json.Unmarshal(data, &ev)
				mu.Lock()
				transcripts = append(transcripts, ev.Transcript)
				mu.Unlock()
			case "session.failed":
				select {
				case failedCh <- parseErrorEvent(data):
				default:
				}
			case "error":
				select {
				case errorCh <- parseErrorEvent(data):
				default:
				}
			}
		}
	}()

	// 1. 发送 session.create
	create := createEvent{
		Type:    "session.create",
		EventID: "evt_create_1",
		Session: sessionConfig{
			Type: "transcription",
			Audio: audioConfig{
				Input: audioInput{
					Format: formatConfig{Type: opts.Format, Rate: opts.Rate},
					Transcription: transcriptionConfig{
						Model: opts.Model,
						Delay: opts.Delay,
					},
				},
			},
		},
		Extension: extensionConfig{
			Request: requestConfig{Mode: opts.Mode},
		},
	}
	if opts.TurnDetection == "vad" {
		create.Session.Audio.Input.TurnDetection = &turnDetection{
			Type:              "server_vad",
			SilenceDurationMs: opts.SilenceDurationMs,
		}
	}
	if err := sendJSON(conn, logf, create); err != nil {
		return nil, fmt.Errorf("send session.create: %w", err)
	}

	// 2. 等待 session.created
	waitCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
	err = waitEvent(waitCtx, createdCh, failedCh, errorCh, readErrCh,
		"session.created", func(e error) error { return fmt.Errorf("session.create rejected: %w", e) })
	cancel()
	if err != nil {
		return nil, err
	}
	mu.Lock()
	logf("SESSION CREATED id=%s", sessionID)
	mu.Unlock()

	// 3. 发送音频：pcm 由客户端按节奏发送；其他格式直接发送原始字节，由服务A转码并控制节奏
	var chunkBytes int
	var chunkDur time.Duration
	var start time.Time
	if isPCM {
		chunkBytes = opts.Rate * 2 * opts.ChunkMs / 1000
		if chunkBytes < 1 {
			chunkBytes = 1
		}
		if opts.Speed > 0 {
			chunkDur = time.Duration(float64(time.Duration(opts.ChunkMs)*time.Millisecond) / opts.Speed)
			start = time.Now()
		}
	} else {
		chunkBytes = 4096
		logf("AUDIO format=%s: sending raw bytes, proxy will transcode to PCM16 and pace realtime", opts.Format)
	}

	sentBytes := 0
	chunks := 0
	for offset := 0; offset < len(opts.Audio); offset += chunkBytes {
		end := offset + chunkBytes
		if end > len(opts.Audio) {
			end = len(opts.Audio)
		}
		chunk := opts.Audio[offset:end]
		ev := appendEvent{
			Type:    "input_audio_buffer.append",
			EventID: fmt.Sprintf("evt_append_%d", chunks+1),
			Audio:   base64.StdEncoding.EncodeToString(chunk),
		}
		if err := sendJSON(conn, logf, ev); err != nil {
			return nil, fmt.Errorf("send audio chunk %d: %w", chunks+1, err)
		}
		sentBytes += len(chunk)
		chunks++
		logf("SENT input_audio_buffer.append event_id=%s bytes=%d", ev.EventID, len(chunk))

		if chunks%10 == 0 || end == len(opts.Audio) {
			logf("PROGRESS audio=%d/%d bytes chunks=%d", sentBytes, len(opts.Audio), chunks)
		}

		if isPCM && opts.Speed > 0 {
			wake := start.Add(time.Duration(chunks) * chunkDur)
			if d := time.Until(wake); d > 0 {
				timer := time.NewTimer(d)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
			}
		}

		// 提前发现会话失败或连接断开
		select {
		case err := <-failedCh:
			return nil, fmt.Errorf("session failed: %w", err)
		case err := <-readErrCh:
			return nil, fmt.Errorf("connection closed while streaming audio: %w", err)
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
	}

	// 4. 手动分句模式：发送 commit
	if opts.TurnDetection == "manual" && opts.ManualCommit {
		commit := simpleEvent{Type: "input_audio_buffer.commit", EventID: "evt_commit_1"}
		if err := sendJSON(conn, logf, commit); err != nil {
			return nil, fmt.Errorf("send commit: %w", err)
		}
	}

	// 5. 发送 session.close，停止上传，继续接收剩余结果
	if err := sendJSON(conn, logf, simpleEvent{Type: "session.close", EventID: "evt_close_1"}); err != nil {
		return nil, fmt.Errorf("send session.close: %w", err)
	}

	// 6. 等待 session.closed（必须收到后再关闭连接，否则可能丢失结果）
	waitCtx, cancel = context.WithTimeout(ctx, opts.Timeout)
	err = waitEvent(waitCtx, closedCh, failedCh, nil, readErrCh,
		"session.closed", nil)
	cancel()
	if err != nil {
		return nil, err
	}
	logf("SESSION CLOSED")

	// 7. 正常关闭 WebSocket
	closeMsg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "normal closure")
	_ = conn.WriteControl(websocket.CloseMessage, closeMsg, time.Now().Add(2*time.Second))
	logf("CLOSE websocket sent code=%d", websocket.CloseNormalClosure)

	mu.Lock()
	res := &Result{
		SessionID:   sessionID,
		Transcripts: append([]string(nil), transcripts...),
		AudioBytes:  sentBytes,
		ChunksSent:  chunks,
	}
	mu.Unlock()
	return res, nil
}

// waitEvent 等待指定事件；failedCh 中的会话失败总是视为错误。
func waitEvent(ctx context.Context, want <-chan struct{}, failedCh <-chan error, errorCh <-chan error,
	readErrCh <-chan error, wantName string, onErrorEvent func(error) error) error {
	for {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				return fmt.Errorf("timeout waiting for %s", wantName)
			}
			return ctx.Err()
		case <-want:
			return nil
		case err := <-failedCh:
			return fmt.Errorf("session failed: %w", err)
		case err := <-errorCh:
			if onErrorEvent != nil {
				return onErrorEvent(err)
			}
			// 非创建阶段：error 事件不终止会话，记录后继续等待
			continue
		case err := <-readErrCh:
			// 可能事件与连接关闭同时到达，优先检查是否已收到目标事件
			select {
			case <-want:
				return nil
			default:
			}
			return fmt.Errorf("connection closed while waiting for %s: %w", wantName, err)
		}
	}
}

func parseErrorEvent(data []byte) error {
	var ev struct {
		Error struct {
			Type    string `json:"type"`
			Code    string `json:"code"`
			Message string `json:"message"`
			Param   string `json:"param"`
		} `json:"error"`
	}
	if err := json.Unmarshal(data, &ev); err != nil {
		return fmt.Errorf("unknown error event: %s", truncate(string(data), 512))
	}
	if ev.Error.Message == "" && ev.Error.Code == "" {
		return fmt.Errorf("unknown error event: %s", truncate(string(data), 512))
	}
	msg := fmt.Sprintf("%s: %s", ev.Error.Code, ev.Error.Message)
	if ev.Error.Type != "" {
		msg = ev.Error.Type + ": " + msg
	}
	if ev.Error.Param != "" {
		msg += fmt.Sprintf(" (param=%s)", ev.Error.Param)
	}
	return fmt.Errorf("%s", msg)
}

func sendJSON(conn *websocket.Conn, logf func(string, ...any), v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	// 音频事件由调用方单独打印摘要，避免输出大段 base64
	if _, ok := v.(appendEvent); !ok {
		logf("SEND %s", string(data))
	}
	if err := conn.SetWriteDeadline(time.Now().Add(writeWait)); err != nil {
		return err
	}
	return conn.WriteMessage(websocket.TextMessage, data)
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "...(truncated)"
}
