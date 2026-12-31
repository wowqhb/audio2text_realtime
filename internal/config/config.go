package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config 服务配置。
type Config struct {
	Server ServerConfig `yaml:"server"`
	Doubao DoubaoConfig `yaml:"doubao"`
}

type ServerConfig struct {
	// Listen 服务A监听地址，默认 ":8080"。
	Listen string `yaml:"listen"`
	// FFmpeg ffmpeg 可执行文件路径，用于把客户端非 PCM 音频转码为 PCM，默认 "ffmpeg"。
	FFmpeg string `yaml:"ffmpeg"`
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
	c.Doubao.Realtime.WSURL = strings.TrimSpace(c.Doubao.Realtime.WSURL)
	c.Doubao.Realtime.APIKey = strings.TrimSpace(c.Doubao.Realtime.APIKey)
	c.Server.Listen = strings.TrimSpace(c.Server.Listen)
	if c.Server.Listen == "" {
		c.Server.Listen = ":8080"
	}
	c.Server.FFmpeg = strings.TrimSpace(c.Server.FFmpeg)
	if c.Server.FFmpeg == "" {
		c.Server.FFmpeg = "ffmpeg"
	}
}

// Validate 校验必填项。
func (c *Config) Validate() error {
	if c.Doubao.Realtime.WSURL == "" {
		return fmt.Errorf("doubao.realtime.ws_url is required")
	}
	if c.Doubao.Realtime.APIKey == "" {
		return fmt.Errorf("doubao.realtime.api_key is required")
	}
	return nil
}
