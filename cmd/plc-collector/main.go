package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/plcreader"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/transport"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/worker"
)

func main() {
	file := flag.String("config", "configs/collector.example.json", "collector JSON config path")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load(*file)
	if err != nil {
		log.Error("configuration invalid", "error", err)
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "PLC unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	httpSrv := &http.Server{Addr: cfg.HTTPListen, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("health server failed", "error", err)
			cancel()
		}
	}()

	reader := plcreader.New(cfg.ConnectionString)
	defer func() {
		if err := reader.Close(); err != nil {
			log.Warn("close PLC reader", "error", err)
		}
	}()
	sender := transport.NewSender(cfg.VectorURL, cfg.VectorFallbackURL)
	log.Info("collector starting", "source", cfg.Source, "tag_count", len(cfg.Tags), "poll_interval", cfg.PollInterval)
	w := worker.Worker{
		Config: cfg, Reader: reader, Publisher: sender, Log: log,
		OnPoll: func(ok bool) { ready.Store(ok) },
	}
	w.Run(ctx)
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := httpSrv.Shutdown(stopCtx); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}
