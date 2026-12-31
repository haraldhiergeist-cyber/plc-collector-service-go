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
)

func main() {
	file := flag.String(
		"config",
		"configs/collector.example.json",
		"collector JSON config path",
	)
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// Initiale Konfiguration laden und validieren.
	cfg, err := config.Load(*file)
	if err != nil {
		log.Error("configuration invalid",
			"path", *file,
			"error", err,
		)
		os.Exit(1)
	}

	// HTTP-Server wird nur einmal gestartet.
	// Er bleibt bei einem Hot-Reload erhalten.
	listener, err := net.Listen("tcp", cfg.HTTPListen)
	if err != nil {
		log.Error("cannot listen on httpListen",
			"address", cfg.HTTPListen,
			"error", err,
		)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer cancel()

	// Runtime verwaltet die interne SPS-Verbindung.
	// Der Status-Endpunkt verwendet immer den aktuellen Zustand.
	runtime := &collectorRuntime{active: cfg.Active}
	probes := newProbeServer(runtime.status)

	httpSrv := &http.Server{
		Handler:           probes.handler(),
		ReadHeaderTimeout: 3 * time.Second,
	}

	go func() {
		if err := httpSrv.Serve(listener); err != nil &&
			err != http.ErrServerClosed {
			log.Error("health server failed", "error", err)
			cancel()
		}
	}()

	log.Info("collector starting",
		"source", cfg.Source,
		"tag_count", len(cfg.Tags),
		"poll_interval", cfg.PollInterval,
		"active", cfg.Active,
	)

	// Verwaltet PLC-Reader und Worker dynamisch.
	//
	// active=false:
	//   Keine SPS-Verbindung, kein Polling.
	//
	// active=true:
	//   SPS-Verbindung und Polling aktivieren.
	//
	// Konfiguration geändert:
	//   Interne Worker-Sitzung neu laden.
	//
	// Der HTTP-Server und der Prozess laufen weiter.
	runCollector(
		ctx,
		*file,
		cfg,
		runtime,
		probes,
		log,
	)

	// HTTP-Server beim Beenden sauber herunterfahren.
	stopCtx, stopCancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer stopCancel()

	if err := httpSrv.Shutdown(stopCtx); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}

	log.Info("collector stopped")
}
