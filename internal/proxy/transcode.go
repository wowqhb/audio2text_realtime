package proxy

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	defaultAudioRate = 16000
	transcodeChunkMs = 40
	maxFFmpegStderr  = 4096
)

var errTranscoderStopped = errors.New("transcoder stopped")

// limitedBuffer 只保留前 limit 字节，避免 ffmpeg stderr 无限增长。
type limitedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if remain := b.limit - b.buf.Len(); remain > 0 {
		if len(p) > remain {
			b.buf.Write(p[:remain])
		} else {
			b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.buf.String())
}

// transcoder 负责把一个会话内客户端发送的非 PCM 音频（WebM/MP3/OGG/WAV 等）
// 通过 ffmpeg 解码为 PCM16 单声道，并按实时节奏包装成 input_audio_buffer.append 事件发给上游。
type transcoder struct {
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	stdout     io.ReadCloser
	upstream   *wsConn
	identity   string
	rate       int
	frameBytes int
	stderr     *limitedBuffer

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	waitOnce sync.Once
	waitErr  error

	errMu sync.Mutex
	err   error
}

// startTranscoder 解析客户端的 session.create：
//   - 若音频格式为 pcm（或无法识别格式），返回 (nil, 原消息, nil)，走纯透传；
//   - 否则启动 ffmpeg 转码，并返回改写为 pcm 格式后的 session.create。
func (h *Handler) startTranscoder(identity string, createJSON []byte, upstream *wsConn) (*transcoder, []byte, error) {
	var root map[string]any
	dec := json.NewDecoder(bytes.NewReader(createJSON))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, createJSON, fmt.Errorf("parse session.create: %w", err)
	}

	session, _ := root["session"].(map[string]any)
	audio, _ := session["audio"].(map[string]any)
	input, _ := audio["input"].(map[string]any)
	format, _ := input["format"].(map[string]any)
	if format == nil {
		return nil, createJSON, nil
	}

	formatType, _ := format["type"].(string)
	formatType = strings.ToLower(strings.TrimSpace(formatType))
	if formatType == "" || formatType == "pcm" {
		return nil, createJSON, nil
	}

	rate := decodeRate(format["rate"])
	if rate <= 0 {
		rate = defaultAudioRate
	}
	if rate < 8000 || rate > 192000 {
		return nil, createJSON, fmt.Errorf("unsupported audio rate %d", rate)
	}

	ffmpegBin := h.ffmpegBin
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	args := []string{
		"-v", "error",
		"-nostdin",
		"-i", "pipe:0",
		"-vn",
		"-f", "s16le",
		"-acodec", "pcm_s16le",
		"-ac", "1",
		"-ar", strconv.Itoa(rate),
		"pipe:1",
	}
	cmd := exec.Command(ffmpegBin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, createJSON, fmt.Errorf("ffmpeg stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, createJSON, fmt.Errorf("ffmpeg stdout pipe: %w", err)
	}
	stderr := &limitedBuffer{limit: maxFFmpegStderr}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return nil, createJSON, fmt.Errorf("start ffmpeg (%s): %w", ffmpegBin, err)
	}

	// 改写 session.create：上游看到的是 PCM16 单声道音频
	format["type"] = "pcm"
	format["rate"] = rate
	rewritten, err := json.Marshal(root)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, createJSON, fmt.Errorf("rewrite session.create: %w", err)
	}

	frameBytes := rate * 2 * transcodeChunkMs / 1000
	if frameBytes < 2 {
		frameBytes = 2
	}
	frameBytes &^= 1

	t := &transcoder{
		cmd:        cmd,
		stdin:      stdin,
		stdout:     stdout,
		upstream:   upstream,
		identity:   identity,
		rate:       rate,
		frameBytes: frameBytes,
		stderr:     stderr,
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	go t.pump()

	log.Printf("proxy: transcode start identity=%q input_format=%s output=pcm rate=%d",
		identity, formatType, rate)
	return t, rewritten, nil
}

func decodeRate(v any) int {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		if err == nil {
			return int(i)
		}
		f, err := n.Float64()
		if err == nil {
			return int(f)
		}
	case float64:
		return int(n)
	case int:
		return n
	}
	return 0
}

// WriteInput 把客户端上传的压缩音频字节写入 ffmpeg stdin。
func (t *transcoder) WriteInput(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	_, err := t.stdin.Write(data)
	return err
}

// Finish 关闭 ffmpeg stdin，等待剩余 PCM 全部按节奏发送给上游后返回。
func (t *transcoder) Finish() error {
	_ = t.stdin.Close()
	<-t.done
	if pumpErr := t.getErr(); pumpErr != nil {
		// pump 异常退出时 ffmpeg 可能阻塞在写入 stdout 上，先杀掉再回收
		if t.cmd.Process != nil {
			_ = t.cmd.Process.Kill()
		}
		_ = t.waitProcess()
		return pumpErr
	}
	waitErr := t.waitProcess()
	if waitErr != nil {
		msg := t.stderr.String()
		if msg != "" {
			return fmt.Errorf("ffmpeg exited: %w: %s", waitErr, msg)
		}
		return fmt.Errorf("ffmpeg exited: %w", waitErr)
	}
	if msg := t.stderr.String(); msg != "" {
		log.Printf("proxy: ffmpeg stderr identity=%q: %s", t.identity, msg)
	}
	return nil
}

// Abort 立即终止转码（用户断开或发生错误时调用）。
func (t *transcoder) Abort() {
	t.stopOnce.Do(func() { close(t.stop) })
	_ = t.stdin.Close()
	if t.cmd.Process != nil {
		_ = t.cmd.Process.Kill()
	}
	<-t.done
	_ = t.waitProcess()
}

func (t *transcoder) waitProcess() error {
	t.waitOnce.Do(func() { t.waitErr = t.cmd.Wait() })
	return t.waitErr
}

func (t *transcoder) setErr(err error) {
	t.errMu.Lock()
	defer t.errMu.Unlock()
	if t.err == nil {
		t.err = err
	}
}

func (t *transcoder) getErr() error {
	t.errMu.Lock()
	defer t.errMu.Unlock()
	return t.err
}

// pump 从 ffmpeg stdout 读取 PCM，切成 40ms 帧并按实时节奏发送给上游。
func (t *transcoder) pump() {
	defer close(t.done)

	buf := make([]byte, t.frameBytes)
	filled := 0
	totalSent := 0
	start := time.Now()
	seq := 0

	emit := func(chunk []byte) error {
		if len(chunk)%2 != 0 {
			chunk = chunk[:len(chunk)-1]
		}
		if len(chunk) == 0 {
			return nil
		}
		if err := t.waitPace(totalSent+len(chunk), start); err != nil {
			return err
		}
		totalSent += len(chunk)
		seq++
		ev := map[string]string{
			"type":     "input_audio_buffer.append",
			"event_id": fmt.Sprintf("evt_proxy_append_%d", seq),
			"audio":    base64.StdEncoding.EncodeToString(chunk),
		}
		data, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		if err := t.upstream.writeMessage(websocket.TextMessage, data); err != nil {
			return fmt.Errorf("write upstream: %w", err)
		}
		return nil
	}

	for {
		n, readErr := t.stdout.Read(buf[filled:])
		if n > 0 {
			filled += n
			if filled == len(buf) {
				if err := emit(buf[:filled]); err != nil {
					t.setErr(err)
					return
				}
				filled = 0
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if filled > 0 {
					if err := emit(buf[:filled]); err != nil {
						t.setErr(err)
					}
				}
				return
			}
			if errors.Is(readErr, os.ErrClosed) || errors.Is(readErr, io.ErrClosedPipe) {
				return
			}
			t.setErr(fmt.Errorf("read ffmpeg stdout: %w", readErr))
			return
		}
	}
}

// waitPace 按实时节奏限制 PCM 发送速度：已发送 totalBytes 字节应在 start 之后的对应时长内发完。
func (t *transcoder) waitPace(totalBytes int, start time.Time) error {
	due := start.Add(time.Duration(totalBytes) * time.Second / time.Duration(t.rate*2))
	if d := time.Until(due); d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-t.stop:
			return errTranscoderStopped
		case <-timer.C:
		}
	}
	return nil
}
