package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
)

type protectedLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *protectedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *protectedLogBuffer) contains(s string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Contains(b.b.String(), s)
}

func TestInactiveHotReloadKeepsHTTPReadyAndReloadsTags(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collector.json")
	makeConfig := func(tags string) string {
		return `{"active":false,"source":"demo","connectionString":"s7://192.0.2.10",` +
			`"vectorURL":"http://localhost:8080/","tags":` + tags + `}`
	}
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}

	oneTag := `[{"name":"temperature","address":"%DB90.DBW0:INT"}]`
	twoTags := `[{"name":"temperature","address":"%DB90.DBW0:INT"},` +
		`{"name":"pressure","address":"%DB90.DBW2:INT"}]`
	threeTags := `[{"name":"temperature","address":"%DB90.DBW0:INT"},` +
		`{"name":"pressure","address":"%DB90.DBW2:INT"},` +
		`{"name":"speed","address":"%DB90.DBW4:INT"}]`

	write(makeConfig(oneTag))
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Active {
		t.Fatal("explicit active=false was not loaded")
	}

	var logs protectedLogBuffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	state := &collectorRuntime{}
	probes := newProbeServer(state.status)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runCollector(ctx, path, cfg, state, probes, log)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("collector runtime did not shut down")
		}
	}()

	waitFor := func(description string, condition func() bool) {
		t.Helper()
		deadline := time.After(9 * time.Second)
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for !condition() {
			select {
			case <-deadline:
				t.Fatalf("timed out waiting for %s", description)
			case <-tick.C:
			}
		}
	}

	checkHTTP := func(path string) {
		t.Helper()
		response := httptest.NewRecorder()
		probes.handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != http.StatusOK {
			t.Fatalf("%s: HTTP %d: %s", path, response.Code, response.Body.String())
		}
	}

	waitFor("initial readiness", func() bool { return probes.ready.Load() })
	if got := state.status(); got.State != plcreader.Disabled || got.Connected {
		t.Fatalf("inactive PLC must remain disconnected, got %+v", got)
	}
	checkHTTP("/healthz")
	checkHTTP("/readyz")
	checkHTTP("/status")
	checkMetrics(t, probes.handler(), plcreader.Disabled, 0)

	write(makeConfig(twoTags))
	waitFor("reload with two tags", func() bool {
		return logs.contains("collector configuration reloaded") && logs.contains("tags=2")
	})
	if got := state.status(); got.State != plcreader.Disabled || got.Connected {
		t.Fatalf("tag change opened a disabled PLC connection: %+v", got)
	}

	write("{") // an invalid update must not replace the last valid configuration
	waitFor("rejected invalid reload", func() bool {
		return logs.contains("configuration reload rejected")
	})
	if got := state.status(); got.State != plcreader.Disabled || got.Connected {
		t.Fatalf("invalid config altered the disabled state: %+v", got)
	}
	checkHTTP("/readyz")

	write(makeConfig(threeTags))
	waitFor("valid reload after invalid file", func() bool { return logs.contains("tags=3") })
	checkMetrics(t, probes.handler(), plcreader.Disabled, 0)
	checkHTTP("/healthz")
	checkHTTP("/readyz")
}

var _ io.Writer = (*protectedLogBuffer)(nil)
