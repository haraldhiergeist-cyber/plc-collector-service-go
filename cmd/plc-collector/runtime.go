package main

import (
	"context"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/transport"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/worker"
)

const configCheckInterval = 2 * time.Second

// collectorRuntime owns the current PLC session. The HTTP server is deliberately
// outside this lifecycle, so health/status remain available while inactive.
type collectorRuntime struct {
	mu          sync.RWMutex
	active      bool
	reader      *plcreader.Reader
	lastSuccess time.Time
}

type runtimeSnapshot struct {
	plcreader.ConnectionStatus
	active      bool
	lastSuccess time.Time
}

func (r *collectorRuntime) status() runtimeSnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s := runtimeSnapshot{active: r.active, lastSuccess: r.lastSuccess}
	// Between sessions /status remains DISABLED even if the new
	// configuration already requests an active connection.
	if !r.active || r.reader == nil {
		s.State = plcreader.Disabled
	} else {
		s.ConnectionStatus = r.reader.Status()
	}
	return s
}

func (r *collectorRuntime) setSession(active bool, reader *plcreader.Reader) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active = active
	r.reader = reader
	r.lastSuccess = time.Time{}
}

func (r *collectorRuntime) recordSuccess(reader *plcreader.Reader, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A poll may finish while its session is being retired.
	if r.reader == reader && r.active {
		r.lastSuccess = at
	}
}

type runningSession struct {
	cancel context.CancelFunc
	done   chan struct{}
	reader *plcreader.Reader
}

// stop cancels in-flight reads and outbound sends, waits for the worker and
// then closes the old PLC connection before a replacement session starts.
func (s *runningSession) stop(log *slog.Logger) {
	if s == nil {
		return
	}
	s.cancel()
	<-s.done
	if err := s.reader.Close(); err != nil {
		log.Warn("close previous PLC reader", "error", err)
	}
}

// runCollector reloads only when the validated config has changed. Kubernetes
// updates mounted ConfigMaps asynchronously; the existing Pod need not restart.
func runCollector(ctx context.Context, path string, initial config.Config, state *collectorRuntime, probes *probeServer, log *slog.Logger) {
	start := func(cfg config.Config) *runningSession {
		if !cfg.Active {
			state.setSession(false, nil)
			probes.markReady()
			log.Info("collector inactive; PLC polling disabled", "source", cfg.Source)
			return nil
		}
		reader := plcreader.New(cfg.ConnectionString)
		state.setSession(true, reader)
		sender := transport.NewSender(cfg.VectorURL, cfg.VectorFallbackURL)
		sessionCtx, cancel := context.WithCancel(ctx)
		s := &runningSession{cancel: cancel, done: make(chan struct{}), reader: reader}
		go func() {
			defer close(s.done)
			w := worker.Worker{
				Config: cfg, Reader: reader, Publisher: sender, Log: log,
				OnReady: probes.markReady,
				OnPoll: func(at time.Time, duration time.Duration, success bool) {
					probes.metrics.observe(duration, success)
					if success {
						state.recordSuccess(reader, at)
					}
				},
			}
			w.Run(sessionCtx)
		}()
		log.Info("collector session started", "source", cfg.Source, "tags", len(cfg.Tags), "poll_interval", cfg.PollInterval)
		return s
	}

	current := initial
	session := start(current)
	defer func() {
		session.stop(log)
		state.setSession(false, nil)
	}()

	ticker := time.NewTicker(configCheckInterval)
	defer ticker.Stop()
	lastError := ""
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			next, err := config.Load(path)
			if err != nil {
				if err.Error() != lastError {
					log.Error("configuration reload rejected; keeping previous configuration", "error", err)
					lastError = err.Error()
				}
				continue
			}
			lastError = ""
			if reflect.DeepEqual(next, current) {
				continue
			}
			// A fresh worker generation prevents stale tags, queues, and HTTP
			// sends from being mixed with the new PLC configuration.
			state.setSession(next.Active, nil)
			session.stop(log)
			current = next
			log.Info("collector configuration reloaded", "active", current.Active, "tags", len(current.Tags))
			session = start(current)
		}
	}
}
