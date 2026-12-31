package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wowqhb/audio2text_realtime/libs/config"
	"github.com/wowqhb/audio2text_realtime/libs/proxy"
)

func main() {
	configPath := flag.String("config", "config.yaml", "配置文件路径")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	handler, err := proxy.New(cfg.Websocket.Doubao.Realtime.WSURL, cfg.Websocket.Doubao.Realtime.APIKey, cfg.Websocket.FFmpeg, cfg.Websocket.Path, func(token string) bool {
		return true
	})
	if err != nil {
		log.Fatalf("init proxy: %v", err)
	}

	server := &http.Server{
		Addr:              cfg.Websocket.Listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("server listening on %s, uri=%s -> upstream=%s", cfg.Websocket.Listen, cfg.Websocket.Path, cfg.Websocket.Doubao.Realtime.WSURL)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	handler.CloseAll()
	if !handler.Wait(shutdownCtx) {
		log.Printf("wait connections timeout")
	}
	log.Printf("bye")
}
