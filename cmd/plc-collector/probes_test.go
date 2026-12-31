package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/worker"
)

func TestProbes(t *testing.T) {
	status := plcreader.ConnectionStatus{State: plcreader.Connecting}
	probes := newProbeServer(func() runtimeSnapshot { return runtimeSnapshot{ConnectionStatus: status, active: true} })
	handler := probes.handler()
	checkCode(t, handler, "/healthz", http.StatusOK)
	checkCode(t, handler, "/readyz", http.StatusServiceUnavailable)
	probes.markReady()

	for _, want := range []plcreader.ConnectionStatus{
		{State: plcreader.Connecting},
		{State: plcreader.Connected, Connected: true},
		{State: plcreader.Disconnected, LastError: "connection refused"},
	} {
		t.Run(string(want.State), func(t *testing.T) {
			status = want
			checkCode(t, handler, "/healthz", http.StatusOK)
			checkCode(t, handler, "/readyz", http.StatusOK)
			response := checkCode(t, handler, "/status", http.StatusOK)
			if got := response.Header().Get("Content-Type"); got != "application/json" {
				t.Fatalf("Content-Type = %q, want application/json", got)
			}
			var body struct {
				State     plcreader.ConnectionState `json:"state"`
				Connected *bool                     `json:"connected"`
				LastError string                    `json:"lastError"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.State != want.State || body.Connected == nil || *body.Connected != want.Connected || body.LastError != want.LastError {
				t.Fatalf("unexpected response %s, want %+v", response.Body, want)
			}
		})
	}
}

type pollReader func(context.Context, []config.Tag) ([]contract.Reading, error)

func (read pollReader) Read(ctx context.Context, tags []config.Tag) ([]contract.Reading, error) {
	return read(ctx, tags)
}

func TestWorkerReadyBeforeFirstPLCRead(t *testing.T) {
	cfg, err := config.Load("../../configs/collector.example.json")
	if err != nil {
		t.Fatal(err)
	}
	probes := newProbeServer(func() runtimeSnapshot {
		return runtimeSnapshot{active: true, ConnectionStatus: plcreader.ConnectionStatus{State: plcreader.Disconnected, LastError: "connection refused"}}
	})
	handler := probes.handler()
	checkCode(t, handler, "/readyz", http.StatusServiceUnavailable)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := worker.Worker{
		Config: cfg,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Reader: pollReader(func(context.Context, []config.Tag) ([]contract.Reading, error) {
			checkCode(t, handler, "/readyz", http.StatusOK)
			cancel()
			return nil, errors.New("connection refused")
		}),
		OnReady: probes.markReady,
	}
	w.Run(ctx)
	checkCode(t, handler, "/readyz", http.StatusOK)
}

func checkCode(t *testing.T, handler http.Handler, path string, want int) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
	if response.Code != want {
		t.Fatalf("%s returned HTTP %d, want %d. Body: %s", path, response.Code, want, response.Body)
	}
	return response
}
