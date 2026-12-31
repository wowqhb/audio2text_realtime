package realtimeclient

import (
	"path/filepath"
	"strings"
)

// FormatFromPath 根据音频文件扩展名推断 session.create 中的 format.type。
// 非 pcm 格式由服务A（proxy）用 ffmpeg 解码为 PCM，客户端只需原样发送文件字节。
// 无法识别的扩展名按 raw PCM 处理。
func FormatFromPath(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".wav":
		return "wav"
	case ".mp3":
		return "mp3"
	case ".ogg", ".oga", ".opus":
		return "ogg"
	case ".webm":
		return "webm"
	case ".mkv":
		return "mkv"
	case ".m4a", ".mp4":
		return "m4a"
	case ".flac":
		return "flac"
	case ".aac":
		return "aac"
	case ".amr":
		return "amr"
	case ".pcm", ".raw":
		return "pcm"
	default:
		return "pcm"
	}
}
