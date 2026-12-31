// testclient 是服务A的端到端流程测试工具：
// 连接 ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime，从创建会话开始，依次发送一个或多个音频，
// 所有音频都成功识别出文字后才发送 session.close 关闭会话，并按正常退出流程结束。
// 支持直接发送 WebM/MP3/OGG/WAV 等原始文件字节，由服务A（proxy）用 ffmpeg 转码为 PCM。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/wowqhb/audio2text_realtime/internal/realtimeclient"
)

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	urlFlag := flag.String("url", "ws://127.0.0.1:8080/doubao/api/v3/speech-to-text/realtime", "服务A websocket 地址")
	identity := flag.String("identity", "test-client", "X-Api-Key 身份标识（服务A 转发上游时会替换为配置中的 api_key）")
	var audioFiles stringList
	flag.Var(&audioFiles, "audio", "音频文件路径，可重复指定多个（也支持写在命令末尾的位置参数）：WebM/WAV/MP3/OGG/PCM 等；不传则生成静音")
	formatFlag := flag.String("format", "", "强制指定所有音频的格式（默认按扩展名推断，如 webm/wav/mp3/ogg/pcm）")
	rate := flag.Int("rate", 16000, "采样率（PCM 实际采样率 / 服务A 转码目标采样率 / 生成静音采样率）")
	seconds := flag.Float64("seconds", 2.0, "未指定任何音频时生成的静音时长（秒）")
	model := flag.String("model", "seed-asr-realtime-2.5-261225", "识别模型")
	delay := flag.String("delay", "high", "延迟档位 low/medium/high")
	mode := flag.String("mode", "transcribe", "识别模式 transcribe/smart")
	turnDetection := flag.String("turn-detection", "vad", "分句模式 vad/manual（多个音频时自动使用 manual 以按音频分段等待结果）")
	silenceMs := flag.Int("silence-ms", 800, "VAD 静音分句时长（毫秒）")
	manualCommit := flag.Bool("manual-commit", true, "单音频 manual 模式下，session.close 前是否发送 input_audio_buffer.commit")
	chunkMs := flag.Int("chunk-ms", 40, "PCM 每包音频时长（毫秒，建议 20~100）；非 PCM 由服务A固定按 40ms PCM 帧转发")
	speed := flag.Float64("speed", 1.0, "PCM 发送速率倍率：1=实时，0=不限速（非 PCM 由服务A按实时节奏转发）")
	timeout := flag.Duration("timeout", 30*time.Second, "握手及等待 session.created / 每个音频识别结果 / session.closed 的超时时间")
	flag.Parse()

	// 命令行末尾的位置参数也作为音频文件
	audioFiles = append(audioFiles, flag.Args()...)

	rateVal := *rate
	if rateVal <= 0 || rateVal > 192000 {
		log.Fatalf("rate must be in range 1..192000, got %d", rateVal)
	}
	var inputs []realtimeclient.AudioInput
	if len(audioFiles) > 0 {
		for i, path := range audioFiles {
			raw, err := os.ReadFile(path)
			if err != nil {
				log.Fatalf("read audio file %q: %v", path, err)
			}
			if len(raw) == 0 {
				log.Fatalf("audio file %q is empty", path)
			}
			format := *formatFlag
			if format == "" {
				format = realtimeclient.FormatFromPath(path)
			}
			inputs = append(inputs, realtimeclient.AudioInput{
				Name:   path,
				Format: format,
				Audio:  raw,
			})
			log.Printf("AUDIO %d/%d file=%s format=%s bytes=%d rate=%d", i+1, len(audioFiles), path, format, len(raw), rateVal)
		}
	} else {
		const maxSilenceSeconds = 300.0
		if math.IsNaN(*seconds) || math.IsInf(*seconds, 0) || *seconds <= 0 || *seconds > maxSilenceSeconds {
			log.Fatalf("seconds must be in range (0, %.0f], got %v", maxSilenceSeconds, *seconds)
		}
		// rateVal 已限制在 1..192000，seconds 已限制在 (0, 300]，不会溢出 int 或生成过大的切片
		audio := make([]byte, int(float64(rateVal)*2**seconds))
		inputs = append(inputs, realtimeclient.AudioInput{
			Name:   "silence",
			Format: "pcm",
			Audio:  audio,
		})
		log.Printf("AUDIO generated silence=%.2fs bytes=%d rate=%d", *seconds, len(audio), rateVal)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	started := time.Now()
	res, err := realtimeclient.Run(ctx, realtimeclient.Options{
		URL:               *urlFlag,
		Identity:          *identity,
		Model:             *model,
		Rate:              rateVal,
		Delay:             *delay,
		Mode:              *mode,
		TurnDetection:     *turnDetection,
		SilenceDurationMs: *silenceMs,
		ManualCommit:      *manualCommit,
		Inputs:            inputs,
		ChunkMs:           *chunkMs,
		Speed:             *speed,
		Timeout:           *timeout,
	})
	if err != nil {
		log.Printf("TEST FAILED after %s: %v", time.Since(started).Round(time.Millisecond), err)
		os.Exit(1)
	}

	fmt.Println("===== 会话测试结果 =====")
	fmt.Printf("session_id: %s\n", res.SessionID)
	fmt.Printf("inputs: %d\n", len(res.Inputs))
	for i, in := range res.Inputs {
		fmt.Printf("[%d] %s (format=%s, bytes=%d, chunks=%d)\n", i+1, in.Name, in.Format, in.AudioBytes, in.ChunksSent)
		for _, tr := range in.Transcripts {
			fmt.Printf("    transcript: %s\n", tr)
		}
	}
	fmt.Printf("total_audio_bytes: %d, total_chunks_sent: %d\n", res.AudioBytes, res.ChunksSent)
	fmt.Printf("total_transcripts: %d\n", len(res.Transcripts))
	fmt.Printf("elapsed: %s\n", time.Since(started).Round(time.Millisecond))
	fmt.Println("result: OK (all audios transcribed, then normal exit: session.create -> session.created -> audio -> commit/... -> session.close -> session.closed -> ws close 1000)")
}
