package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadNestedWebsocketConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := `
websocket:
  listen: ":9090"
  path: "/doubao/api/v3/speech-to-text/realtime"
  ffmpeg: "/usr/bin/ffmpeg"
  doubao:
    realtime:
      ws_url: "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime"
      api_key: "test-key"
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	w := cfg.Websocket
	if w.Listen != ":9090" || w.Path != "/doubao/api/v3/speech-to-text/realtime" || w.FFmpeg != "/usr/bin/ffmpeg" {
		t.Errorf("websocket = %+v", w)
	}
	if w.Doubao.Realtime.WSURL != "wss://openspeech.bytedance.com/api/v3/speech-to-text/realtime" || w.Doubao.Realtime.APIKey != "test-key" {
		t.Errorf("doubao realtime = %+v", w.Doubao.Realtime)
	}
}

func TestLoadDefaultsAndValidate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := `
websocket:
  doubao:
    realtime:
      ws_url: "wss://example.com/ws"
      api_key: "k"
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	w := cfg.Websocket
	if w.Listen != ":8080" || w.Path != "/doubao/api/v3/speech-to-text/realtime" || w.FFmpeg != "ffmpeg" {
		t.Errorf("defaults not applied: %+v", w)
	}

	// 缺少 doubao 配置应报错
	bad := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(bad, []byte("websocket:\n  listen: \":8080\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(bad); err == nil {
		t.Fatal("expected validation error for missing doubao config")
	}
}
