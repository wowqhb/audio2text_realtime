// testclient 是服务A的端到端流程测试工具：
// 连接 ws://127.0.0.1:8080，从创建会话开始，发送音频，按正常退出流程结束并验证 session.closed。
// 支持直接发送 WebM/MP3/OGG/WAV 等原始文件字节，由服务A（proxy）用 ffmpeg 转码为 PCM。
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wowqhb/audio2text_realtime/internal/realtimeclient"
)

func main() {
	urlFlag := flag.String("url", "ws://127.0.0.1:8080/", "服务A websocket 地址")
	identity := flag.String("identity", "test-client", "X-Api-Key 身份标识（服务A 转发上游时会替换为配置中的 api_key）")
	audioPath := flag.String("audio", "", "音频文件路径（WebM/WAV/MP3/OGG/PCM 等，非 PCM 由服务A用 ffmpeg 转码）；不传则生成静音")
	formatFlag := flag.String("format", "", "音频格式（默认按文件扩展名推断，如 webm/wav/mp3/ogg/pcm）")
	rate := flag.Int("rate", 16000, "采样率（PCM 实际采样率 / 服务A 转码目标采样率 / 生成静音采样率）")
	seconds := flag.Float64("seconds", 2.0, "未指定音频文件时生成的静音时长（秒）")
	model := flag.String("model", "seed-asr-realtime-2.5-261225", "识别模型")
	delay := flag.String("delay", "high", "延迟档位 low/medium/high")
	mode := flag.String("mode", "transcribe", "识别模式 transcribe/smart")
	turnDetection := flag.String("turn-detection", "vad", "分句模式 vad/manual")
	silenceMs := flag.Int("silence-ms", 800, "VAD 静音分句时长（毫秒）")
	manualCommit := flag.Bool("manual-commit", true, "manual 模式下发送 session.close 前是否发送 input_audio_buffer.commit")
	chunkMs := flag.Int("chunk-ms", 40, "PCM 每包音频时长（毫秒，建议 20~100）；非 PCM 由服务A固定按 40ms PCM 帧转发")
	speed := flag.Float64("speed", 1.0, "PCM 发送速率倍率：1=实时，0=不限速（非 PCM 由服务A按实时节奏转发）")
	timeout := flag.Duration("timeout", 30*time.Second, "握手及等待 session.created / session.closed 的超时时间")
	flag.Parse()

	rateVal := *rate
	format := *formatFlag
	var audio []byte
	if *audioPath != "" {
		raw, err := os.ReadFile(*audioPath)
		if err != nil {
			log.Fatalf("read audio file: %v", err)
		}
		if raw == nil {
			log.Fatalf("audio file is empty")
		}
		audio = raw
		if format == "" {
			format = realtimeclient.FormatFromPath(*audioPath)
		}
		log.Printf("AUDIO file=%s format=%s bytes=%d rate=%d", *audioPath, format, len(audio), rateVal)
	} else {
		if *seconds <= 0 {
			log.Fatalf("seconds must be > 0")
		}
		format = "pcm"
		audio = make([]byte, int(float64(rateVal)*2**seconds))
		log.Printf("AUDIO generated silence=%.2fs bytes=%d rate=%d", *seconds, len(audio), rateVal)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	started := time.Now()
	res, err := realtimeclient.Run(ctx, realtimeclient.Options{
		URL:               *urlFlag,
		Identity:          *identity,
		Model:             *model,
		Format:            format,
		Rate:              rateVal,
		Delay:             *delay,
		Mode:              *mode,
		TurnDetection:     *turnDetection,
		SilenceDurationMs: *silenceMs,
		ManualCommit:      *manualCommit,
		Audio:             audio,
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
	fmt.Printf("audio_format: %s\n", format)
	fmt.Printf("audio_bytes: %d, chunks_sent: %d\n", res.AudioBytes, res.ChunksSent)
	fmt.Printf("transcripts: %d\n", len(res.Transcripts))
	for _, t := range res.Transcripts {
		fmt.Printf("  - %s\n", t)
	}
	fmt.Printf("elapsed: %s\n", time.Since(started).Round(time.Millisecond))
	fmt.Println("result: OK (normal exit: session.create -> session.created -> audio -> session.close -> session.closed -> ws close 1000)")
}
