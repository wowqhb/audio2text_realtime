package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config 服务配置。
type Config struct {
	Websocket WebsocketConfig `yaml:"websocket"`
}

// WebsocketConfig websocket 服务及上游配置。
type WebsocketConfig struct {
	// Listen 服务A监听地址，默认 ":8080"。
	Listen string `yaml:"listen"`
	// Path 服务A对外提供的 websocket URI，默认 "/doubao/api/v3/speech-to-text/realtime"，
	// 映射到 doubao.realtime.ws_url。
	Path string `yaml:"path"`
	// FFmpeg ffmpeg 可执行文件路径，用于把客户端非 PCM 音频转码为 PCM，默认 "ffmpeg"。
	FFmpeg string `yaml:"ffmpeg"`
	// Doubao 火山引擎实时语音识别上游配置。
	Doubao DoubaoConfig `yaml:"doubao"`
}

type DoubaoConfig struct {
	Realtime RealtimeConfig `yaml:"realtime"`
}

type RealtimeConfig struct {
	// WSURL 火山引擎实时语音识别 websocket 地址。
	WSURL string `yaml:"ws_url"`
	// APIKey 火山引擎的 API Key（上游鉴权用，不会暴露给客户端）。
	APIKey string `yaml:"api_key"`
}

// Load 读取并校验配置文件。
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	cfg.applyDefaults()

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	w := &c.Websocket
	w.Doubao.Realtime.WSURL = strings.TrimSpace(w.Doubao.Realtime.WSURL)
	w.Doubao.Realtime.APIKey = strings.TrimSpace(w.Doubao.Realtime.APIKey)
	w.Listen = strings.TrimSpace(w.Listen)
	if w.Listen == "" {
		w.Listen = ":8080"
	}
	w.Path = strings.TrimSpace(w.Path)
	if w.Path == "" {
		w.Path = "/doubao/api/v3/speech-to-text/realtime"
	}
	w.FFmpeg = strings.TrimSpace(w.FFmpeg)
	if w.FFmpeg == "" {
		w.FFmpeg = "ffmpeg"
	}
}

// Validate 校验必填项。
func (c *Config) Validate() error {
	w := c.Websocket
	if w.Doubao.Realtime.WSURL == "" {
		return fmt.Errorf("websocket.doubao.realtime.ws_url is required")
	}
	if w.Doubao.Realtime.APIKey == "" {
		return fmt.Errorf("websocket.doubao.realtime.api_key is required")
	}
	if !strings.HasPrefix(w.Path, "/") {
		return fmt.Errorf("websocket.path must start with '/', got %q", w.Path)
	}
	return nil
}
