package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/transport"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/worker"
)

func main() {
	file := flag.String("config", "configs/collector.example.json", "collector JSON config path")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load(*file)
	if err != nil {
		log.Error("configuration invalid", "path", *file, "error", err)
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", cfg.HTTPListen)
	if err != nil {
		log.Error("cannot listen on httpListen", "address", cfg.HTTPListen, "error", err)
		os.Exit(1)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	reader := plcreader.New(cfg.ConnectionString)
	defer func() {
		if err := reader.Close(); err != nil {
			log.Warn("close PLC reader", "error", err)
		}
	}()
	probes := newProbeServer(reader.Status)
	httpSrv := &http.Server{Handler: probes.handler(), ReadHeaderTimeout: 3 * time.Second}
	go func() {
		if err := httpSrv.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Error("health server failed", "error", err)
			cancel()
		}
	}()

	sender := transport.NewSender(cfg.VectorURL, cfg.VectorFallbackURL)
	log.Info("collector starting", "source", cfg.Source, "tag_count", len(cfg.Tags), "poll_interval", cfg.PollInterval)
	w := worker.Worker{
		Config: cfg, Reader: reader, Publisher: sender, Log: log,
		OnReady: probes.markReady,
	}
	w.Run(ctx)
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := httpSrv.Shutdown(stopCtx); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}
