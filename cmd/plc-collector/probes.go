package main

import (
	"encoding/json"
	"net/http"
	"sync/atomic"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
)

type probeServer struct {
	ready  atomic.Bool
	status func() plcreader.ConnectionStatus
}

func newProbeServer(status func() plcreader.ConnectionStatus) *probeServer {
	return &probeServer{status: status}
}

func (p *probeServer) markReady() {
	p.ready.Store(true)
}

func (p *probeServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !p.ready.Load() {
			http.Error(w, "collector initializing", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.status())
	})
	return mux
}
