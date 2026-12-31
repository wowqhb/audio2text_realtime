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

// transcodeConfig 是会话级别的转码配置（由 session.create 决定）。
// 同一会话内每次 commit（分段）后的新音频会按该配置启动新的 ffmpeg 进程。
type transcodeConfig struct {
	format string
	rate   int
}

// transcoder 负责把一个分段内客户端发送的非 PCM 音频（WebM/MP3/OGG/WAV 等）
// 通过 ffmpeg 解码为 PCM16 单声道，并按实时节奏包装成 input_audio_buffer.append 事件发给上游。
type transcoder struct {
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	stdout     io.ReadCloser
	upstream   *wsConn
	identity   string
	ffmpegBin  string
	rate       int
	frameBytes int
	stderr     *limitedBuffer

	// spool 把本段音频同步落盘为临时文件：moov 在文件尾部的 m4a/mp4 等需要随机访问的容器
	// 通过不可回跳的 pipe 交给 ffmpeg 时会解码失败（partial file），此时用该文件作为输入重试。
	spool      *os.File
	spoolPath  string
	inputBytes int
	emitted    int // 已转发给上游的 PCM 字节数，仅由 pump 协程写入，Finish 在 done 关闭后读取

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	waitOnce sync.Once
	waitErr  error

	errMu sync.Mutex
	err   error
}

// parseTranscodeConfig 解析客户端的 session.create：
//   - 若音频格式为 pcm（或无法识别格式），返回 (nil, 原消息, nil)，走纯透传；
//   - 否则返回会话级转码配置，并返回改写为 pcm 格式后的 session.create。
//
// 这里不启动 ffmpeg，所有音频真正到达（append）时再按需启动，支持同一会话内
// commit 分段后的多段音频各自用独立的 ffmpeg 进程解码。
func (h *Handler) parseTranscodeConfig(createJSON []byte) (*transcodeConfig, []byte, error) {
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
	if _, err := exec.LookPath(ffmpegBin); err != nil {
		return nil, createJSON, fmt.Errorf("ffmpeg not available (%s): %w", ffmpegBin, err)
	}

	// 改写 session.create：上游看到的是 PCM16 单声道音频
	format["type"] = "pcm"
	format["rate"] = rate
	rewritten, err := json.Marshal(root)
	if err != nil {
		return nil, createJSON, fmt.Errorf("rewrite session.create: %w", err)
	}
	return &transcodeConfig{format: formatType, rate: rate}, rewritten, nil
}

func transcodeFFmpegArgs(rate int, input string) []string {
	return []string{
		"-v", "error",
		"-nostdin",
		"-i", input,
		"-vn",
		"-f", "s16le",
		"-acodec", "pcm_s16le",
		"-ac", "1",
		"-ar", strconv.Itoa(rate),
		"pipe:1",
	}
}

// newTranscoder 为一个新的音频分段启动 ffmpeg 进程。
func (h *Handler) newTranscoder(identity string, cfg *transcodeConfig, upstream *wsConn) (*transcoder, error) {
	ffmpegBin := h.ffmpegBin
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	spool, err := os.CreateTemp("", "audio2text-segment-*")
	if err != nil {
		return nil, fmt.Errorf("create transcode spool: %w", err)
	}
	spoolPath := spool.Name()
	cleanup := func() {
		_ = spool.Close()
		_ = os.Remove(spoolPath)
	}

	cmd := exec.Command(ffmpegBin, transcodeFFmpegArgs(cfg.rate, "pipe:0")...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("ffmpeg stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		cleanup()
		return nil, fmt.Errorf("ffmpeg stdout pipe: %w", err)
	}
	stderr := &limitedBuffer{limit: maxFFmpegStderr}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		cleanup()
		return nil, fmt.Errorf("start ffmpeg (%s): %w", ffmpegBin, err)
	}

	frameBytes := cfg.rate * 2 * transcodeChunkMs / 1000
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
		ffmpegBin:  ffmpegBin,
		rate:       cfg.rate,
		frameBytes: frameBytes,
		stderr:     stderr,
		spool:      spool,
		spoolPath:  spoolPath,
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	go t.pump()

	log.Printf("proxy: transcode start identity=%q input_format=%s output=pcm rate=%d",
		identity, cfg.format, cfg.rate)
	return t, nil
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

// WriteInput 把客户端上传的压缩音频字节写入 ffmpeg stdin，同时写入临时文件备份。
func (t *transcoder) WriteInput(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	if t.spool != nil {
		if _, err := t.spool.Write(data); err != nil {
			log.Printf("proxy: transcode spool write failed identity=%q: %v", t.identity, err)
			_ = t.spool.Close()
			t.spool = nil
			_ = os.Remove(t.spoolPath)
			t.spoolPath = ""
		} else {
			t.inputBytes += len(data)
		}
	}
	_, err := t.stdin.Write(data)
	return err
}

func (t *transcoder) cleanupSpool() {
	if t.spool != nil {
		_ = t.spool.Close()
		t.spool = nil
	}
	if t.spoolPath != "" {
		_ = os.Remove(t.spoolPath)
		t.spoolPath = ""
	}
}

// Finish 关闭 ffmpeg stdin，等待剩余 PCM 全部按节奏发送给上游后返回。
func (t *transcoder) Finish() error {
	defer t.cleanupSpool()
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
	stderrMsg := t.stderr.String()
	// moov 位于文件尾部的 m4a/mp4 等输入无法在不可回跳的 pipe 上解码：
	// ffmpeg 读取 moov 后回跳读取 mdat 失败，仅输出 "partial file" 且不产出任何 PCM。
	// 此时用 spool 的完整文件作为输入重试。
	if t.inputBytes > 0 && t.emitted == 0 && strings.Contains(stderrMsg, "partial file") {
		log.Printf("proxy: transcode pipe decode failed (partial file), retry from spooled file identity=%q", t.identity)
		return t.finishFromSpool()
	}
	if waitErr != nil {
		if stderrMsg != "" {
			return fmt.Errorf("ffmpeg exited: %w: %s", waitErr, stderrMsg)
		}
		return fmt.Errorf("ffmpeg exited: %w", waitErr)
	}
	if stderrMsg != "" {
		log.Printf("proxy: ffmpeg stderr identity=%q: %s", t.identity, stderrMsg)
	}
	return nil
}

// finishFromSpool 以落盘的完整音频文件作为 ffmpeg 输入重新解码（可随机访问，支持 moov 在文件尾部）。
func (t *transcoder) finishFromSpool() error {
	if t.spoolPath == "" {
		return errors.New("transcode spool file unavailable")
	}
	if t.spool != nil {
		if err := t.spool.Close(); err != nil {
			return fmt.Errorf("close transcode spool: %w", err)
		}
		t.spool = nil
	}

	cmd := exec.Command(t.ffmpegBin, transcodeFFmpegArgs(t.rate, t.spoolPath)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("ffmpeg stdout pipe: %w", err)
	}
	stderr := &limitedBuffer{limit: maxFFmpegStderr}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		return fmt.Errorf("start ffmpeg from file (%s): %w", t.ffmpegBin, err)
	}

	rt := &transcoder{
		cmd:        cmd,
		stdout:     stdout,
		upstream:   t.upstream,
		identity:   t.identity,
		ffmpegBin:  t.ffmpegBin,
		rate:       t.rate,
		frameBytes: t.frameBytes,
		stderr:     stderr,
		stop:       t.stop,
		done:       make(chan struct{}),
	}
	go rt.pump()

	<-rt.done
	if pumpErr := rt.getErr(); pumpErr != nil {
		if rt.cmd.Process != nil {
			_ = rt.cmd.Process.Kill()
		}
		_ = rt.waitProcess()
		return pumpErr
	}
	waitErr := rt.waitProcess()
	msg := stderr.String()
	if waitErr != nil {
		if msg != "" {
			return fmt.Errorf("ffmpeg exited: %w: %s", waitErr, msg)
		}
		return fmt.Errorf("ffmpeg exited: %w", waitErr)
	}
	if msg != "" {
		log.Printf("proxy: ffmpeg stderr identity=%q: %s", rt.identity, msg)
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
	t.cleanupSpool()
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
	defer recoverPanic("transcoder pump", func(r any) {
		t.setErr(fmt.Errorf("panic in transcoder pump: %v", r))
		if t.cmd.Process != nil {
			_ = t.cmd.Process.Kill()
		}
	})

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
		t.emitted += len(chunk)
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
