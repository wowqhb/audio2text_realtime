// Package realtimeclient 实现实时语音识别（Realtime）协议测试客户端。
//
// 它按照火山引擎实时语音识别协议，通过服务A（websocket 中转）完成一次完整会话：
// session.create -> session.created -> input_audio_buffer.append ->（手动分句 commit）
// -> session.close -> 等待 session.closed -> 正常关闭 WebSocket（1000）。
//
// 支持在一个会话内依次发送多个音频：每个音频发送后通过 input_audio_buffer.commit
// 建立分段边界，并等待该音频的 conversation.item.input_audio_transcription.completed
// 文字结果；只有所有音频都成功转换出文字后，才发送 session.close 关闭会话。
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

	// 防止异常参数导致分片长度计算溢出（进而产生负数切片下标 panic）
	maxRate    = 192000
	maxChunkMs = 60000
)

// AudioInput 单个待识别音频。
type AudioInput struct {
	// Name 展示/日志用名称，默认 audio-<序号>。
	Name string
	// Format 音频格式（pcm/wav/webm/mp3/ogg 等），默认 pcm。
	// 非 pcm 时客户端直接发送原始字节，由服务A 用 ffmpeg 解码为 PCM16。
	Format string
	// Audio 音频数据：pcm 为 s16le 单声道原始字节，其他格式为文件原始字节。
	Audio []byte
}

// Options 一次测试会话的参数。
type Options struct {
	// URL 服务A websocket 地址，例如 ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime。
	URL string
	// Identity 客户端自定义身份串，通过 X-Api-Key 发送给服务A。
	Identity string
	// Model 识别模型，默认 seed-asr-realtime-2.5-261225。
	Model string
	// Rate 采样率（pcm 的实际采样率，也是服务A 转码输出/重采样的目标采样率），默认 16000。
	Rate int
	// Delay 延迟档位：low / medium / high，默认 high。
	Delay string
	// Mode 识别模式：transcribe / smart，默认 transcribe。
	Mode string
	// TurnDetection 分句模式：vad / manual，默认 vad。
	// 传入多个音频时（Inputs 长度 > 1）会自动切换为 manual，以便按音频分段等待识别结果。
	TurnDetection string
	// SilenceDurationMs VAD 静音分句时长，默认 800。
	SilenceDurationMs int
	// ManualCommit manual 模式下（单音频），session.close 前是否发送 input_audio_buffer.commit。
	ManualCommit bool
	// Inputs 待识别的音频列表，按顺序在同一个会话内发送。
	// pcm 与其他非 pcm 格式不能混合（同一会话要么全部透传 pcm，要么全部由服务A转码）。
	Inputs []AudioInput
	// ChunkMs 每包音频时长（毫秒），默认 40（建议 20~100）。
	ChunkMs int
	// Speed 发送速率倍率：1 表示按实时节奏发送，0 表示不限速全速发送（仅 pcm 生效）。
	Speed float64
	// Timeout 握手及等待 session.created / 识别结果 / session.closed 的超时时间，默认 30s。
	Timeout time.Duration
	// Logf 日志输出函数，默认写到标准 log。
	Logf func(format string, args ...any)
}

// InputResult 单个音频的识别结果。
type InputResult struct {
	Name        string
	Format      string
	AudioBytes  int
	ChunksSent  int
	Transcripts []string
}

// Result 会话结果汇总。
type Result struct {
	SessionID   string
	Inputs      []InputResult
	Transcripts []string
	AudioBytes  int
	ChunksSent  int
}

func (o *Options) applyDefaults() {
	if o.URL == "" {
		o.URL = "ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime"
	}
	if o.Identity == "" {
		o.Identity = "test-client"
	}
	if o.Model == "" {
		o.Model = "seed-asr-realtime-2.5-261225"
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
	// 复制一份，避免修改调用方传入的切片
	inputs := make([]AudioInput, len(o.Inputs))
	copy(inputs, o.Inputs)
	for i := range inputs {
		if inputs[i].Name == "" {
			inputs[i].Name = fmt.Sprintf("audio-%d", i+1)
		}
		if strings.TrimSpace(inputs[i].Format) == "" {
			inputs[i].Format = "pcm"
		}
	}
	o.Inputs = inputs
}

func (o *Options) validate() error {
	if o.TurnDetection != "vad" && o.TurnDetection != "manual" {
		return fmt.Errorf("invalid turn detection %q, want vad or manual", o.TurnDetection)
	}
	if o.Mode != "transcribe" && o.Mode != "smart" {
		return fmt.Errorf("invalid mode %q, want transcribe or smart", o.Mode)
	}
	if o.Rate <= 0 || o.Rate > maxRate {
		return fmt.Errorf("invalid rate %d (want 1..%d)", o.Rate, maxRate)
	}
	if o.ChunkMs <= 0 || o.ChunkMs > maxChunkMs {
		return fmt.Errorf("invalid chunk-ms %d (want 1..%d)", o.ChunkMs, maxChunkMs)
	}
	if len(o.Inputs) == 0 {
		return fmt.Errorf("no audio input provided")
	}
	for _, in := range o.Inputs {
		if len(in.Audio) == 0 {
			return fmt.Errorf("audio input %q is empty", in.Name)
		}
	}
	_, err := resolveSessionFormat(o.Inputs)
	return err
}

// resolveSessionFormat 计算 session.create 使用的音频格式，并校验格式能否混用。
func resolveSessionFormat(inputs []AudioInput) (string, error) {
	hasPCM := false
	hasOther := false
	firstOther := ""
	for _, in := range inputs {
		if strings.EqualFold(in.Format, "pcm") {
			hasPCM = true
			continue
		}
		hasOther = true
		if firstOther == "" {
			firstOther = in.Format
		}
	}
	if hasPCM && hasOther {
		return "", fmt.Errorf("cannot mix pcm and non-pcm audio formats in one session")
	}
	if hasOther {
		return firstOther, nil
	}
	return "pcm", nil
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

// transcriptQueue 保存服务端返回的 completed 识别结果，供主协程按需消费（不阻塞读协程）。
type transcriptQueue struct {
	mu     sync.Mutex
	items  []string
	notify chan struct{}
}

func newTranscriptQueue() *transcriptQueue {
	return &transcriptQueue{notify: make(chan struct{}, 1)}
}

func (q *transcriptQueue) push(s string) {
	q.mu.Lock()
	q.items = append(q.items, s)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *transcriptQueue) pop() (string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return "", false
	}
	s := q.items[0]
	q.items = q.items[1:]
	if len(q.items) > 0 {
		select {
		case q.notify <- struct{}{}:
		default:
		}
	}
	return s, true
}

func (q *transcriptQueue) drain() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := append([]string(nil), q.items...)
	q.items = nil
	return out
}

// Run 执行一次完整会话测试。成功返回时会话已按正常流程完成并关闭连接。
// 传入多个音频时：每个音频依次发送并 commit，等待该音频识别出非空文字后才发送下一个；
// 所有音频都成功转换文字后才发送 session.close 关闭会话。任一音频失败会中止且不关闭会话。
func Run(ctx context.Context, opts Options) (*Result, error) {
	opts.applyDefaults()
	if err := opts.validate(); err != nil {
		return nil, err
	}
	logf := opts.Logf

	sessionFormat, err := resolveSessionFormat(opts.Inputs)
	if err != nil {
		return nil, err
	}

	multi := len(opts.Inputs) > 1
	turnDetectionMode := opts.TurnDetection
	if multi && turnDetectionMode != "manual" {
		turnDetectionMode = "manual"
		logf("MULTI-AUDIO: %d inputs, switching turn detection to manual (commit barrier per audio)", len(opts.Inputs))
	}

	// PCM16 每个样本 2 字节，末尾不足一个样本的字节不能发送
	for i := range opts.Inputs {
		in := &opts.Inputs[i]
		if strings.EqualFold(in.Format, "pcm") && len(in.Audio)%2 != 0 {
			logf("WARN audio %q length %d is odd, trimming last byte to keep PCM16 sample alignment", in.Name, len(in.Audio))
			in.Audio = in.Audio[:len(in.Audio)-1]
		}
		if len(in.Audio) == 0 {
			return nil, fmt.Errorf("audio input %q is empty", in.Name)
		}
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
	transcriptsQ := newTranscriptQueue()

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
				transcriptsQ.push(ev.Transcript)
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
					Format: formatConfig{Type: sessionFormat, Rate: opts.Rate},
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
	if turnDetectionMode == "vad" {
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

	// 3. 逐个音频发送；多音频时每个音频 commit 后等待其识别结果成功再继续
	inputResults := make([]InputResult, len(opts.Inputs))
	appendSeq := 0

	for idx, in := range opts.Inputs {
		inputIsPCM := strings.EqualFold(in.Format, "pcm")
		logf("AUDIO %d/%d name=%q format=%s bytes=%d", idx+1, len(opts.Inputs), in.Name, in.Format, len(in.Audio))

		var chunkBytes int
		var chunkDur time.Duration
		var start time.Time
		if inputIsPCM {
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
			logf("AUDIO format=%s: sending raw bytes, proxy will transcode to PCM16 and pace realtime", in.Format)
		}

		// 3.1 发送该音频的 append 事件
		sentBytes := 0
		chunks := 0
		for offset := 0; offset < len(in.Audio); offset += chunkBytes {
			end := offset + chunkBytes
			if end > len(in.Audio) {
				end = len(in.Audio)
			}
			chunk := in.Audio[offset:end]
			appendSeq++
			ev := appendEvent{
				Type:    "input_audio_buffer.append",
				EventID: fmt.Sprintf("evt_append_%d", appendSeq),
				Audio:   base64.StdEncoding.EncodeToString(chunk),
			}
			if err := sendJSON(conn, logf, ev); err != nil {
				return nil, fmt.Errorf("audio %q: send chunk %d: %w", in.Name, chunks+1, err)
			}
			sentBytes += len(chunk)
			chunks++
			logf("SENT input_audio_buffer.append event_id=%s bytes=%d", ev.EventID, len(chunk))

			if chunks%10 == 0 || end == len(in.Audio) {
				logf("PROGRESS audio %d/%d name=%q bytes=%d/%d chunks=%d",
					idx+1, len(opts.Inputs), in.Name, sentBytes, len(in.Audio), chunks)
			}

			if inputIsPCM && opts.Speed > 0 {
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
				return nil, fmt.Errorf("audio %q: session failed: %w", in.Name, err)
			case err := <-readErrCh:
				return nil, fmt.Errorf("audio %q: connection closed while streaming: %w", in.Name, err)
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}
		}

		inputResults[idx] = InputResult{
			Name:       in.Name,
			Format:     in.Format,
			AudioBytes: sentBytes,
			ChunksSent: chunks,
		}

		// 3.2 多音频：commit 分段并等待该音频的识别文字，成功后才会处理下一个音频
		if multi {
			commit := simpleEvent{Type: "input_audio_buffer.commit", EventID: fmt.Sprintf("evt_commit_%d", idx+1)}
			if err := sendJSON(conn, logf, commit); err != nil {
				return nil, fmt.Errorf("audio %q: send commit: %w", in.Name, err)
			}
			waitCtx, cancel := context.WithTimeout(ctx, opts.Timeout)
			what := fmt.Sprintf("transcription.completed for audio %q", in.Name)
			transcript, werr := waitTranscript(waitCtx, transcriptsQ, failedCh, errorCh, readErrCh, what)
			cancel()
			if werr != nil {
				return nil, fmt.Errorf("audio %q: %w", in.Name, werr)
			}
			if strings.TrimSpace(transcript) == "" {
				return nil, fmt.Errorf("audio %q: transcription completed but text is empty", in.Name)
			}
			logf("TRANSCRIBED audio %d/%d name=%q text=%q", idx+1, len(opts.Inputs), in.Name, transcript)
			inputResults[idx].Transcripts = []string{transcript}
		}
	}

	// 4. 单音频 + 手动分句：关闭前按需发送 commit
	if !multi && turnDetectionMode == "manual" && opts.ManualCommit {
		commit := simpleEvent{Type: "input_audio_buffer.commit", EventID: "evt_commit_1"}
		if err := sendJSON(conn, logf, commit); err != nil {
			return nil, fmt.Errorf("send commit: %w", err)
		}
	}

	// 5. 所有音频都发送（多音频时都已识别成功）后，发送 session.close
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

	// 7. 收集剩余识别结果
	if multi {
		if leftovers := transcriptsQ.drain(); len(leftovers) > 0 {
			logf("WARN received %d extra transcript(s) after all inputs completed: %q", len(leftovers), leftovers)
			last := len(inputResults) - 1
			inputResults[last].Transcripts = append(inputResults[last].Transcripts, leftovers...)
		}
	} else {
		inputResults[0].Transcripts = transcriptsQ.drain()
	}

	// 8. 正常关闭 WebSocket
	closeMsg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "normal closure")
	_ = conn.WriteControl(websocket.CloseMessage, closeMsg, time.Now().Add(2*time.Second))
	logf("CLOSE websocket sent code=%d", websocket.CloseNormalClosure)

	mu.Lock()
	sid := sessionID
	mu.Unlock()

	res := &Result{SessionID: sid, Inputs: inputResults}
	for _, ir := range inputResults {
		res.Transcripts = append(res.Transcripts, ir.Transcripts...)
		res.AudioBytes += ir.AudioBytes
		res.ChunksSent += ir.ChunksSent
	}
	return res, nil
}

// waitTranscript 等待一个 completed 识别结果；会话失败、服务端 error、断连或超时返回错误。
func waitTranscript(ctx context.Context, q *transcriptQueue, failedCh <-chan error, errorCh <-chan error,
	readErrCh <-chan error, what string) (string, error) {
	for {
		if s, ok := q.pop(); ok {
			return s, nil
		}
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				return "", fmt.Errorf("timeout waiting for %s", what)
			}
			return "", ctx.Err()
		case <-q.notify:
		case err := <-failedCh:
			return "", fmt.Errorf("session failed: %w", err)
		case err := <-errorCh:
			return "", fmt.Errorf("server error while waiting for %s: %w", what, err)
		case err := <-readErrCh:
			if s, ok := q.pop(); ok {
				return s, nil
			}
			return "", fmt.Errorf("connection closed while waiting for %s: %w", what, err)
		}
	}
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
