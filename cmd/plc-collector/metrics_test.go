package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
)

func checkMetrics(t *testing.T, handler http.Handler, state plcreader.ConnectionState, timestamp int) string {
	t.Helper()
	body := checkCode(t, handler, "/metrics", http.StatusOK).Body.String()
	active := 1
	if state == plcreader.Disabled {
		active = 0
	}
	want := []string{
		fmt.Sprintf("plc_collector_desired_active %d", active),
		fmt.Sprintf("plc_collector_last_successful_poll_timestamp_seconds %d", timestamp),
	}
	for _, candidate := range []plcreader.ConnectionState{plcreader.Connecting, plcreader.Connected, plcreader.Disconnected, plcreader.Disabled} {
		value := 0
		if candidate == state {
			value = 1
		}
		want = append(want, fmt.Sprintf("plc_collector_connection_state{state=%q} %d", candidate, value))
	}
	for _, line := range want {
		if !strings.Contains(body, "\n"+line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, body)
		}
	}
	if strings.Count(body, "\nplc_collector_connection_state{") != 4 {
		t.Fatalf("unexpected state series: %s", body)
	}
	return body
}

func TestMetricsConnectionTransitions(t *testing.T) {
	var s runtimeSnapshot
	calls := 0
	handler := newProbeServer(func() runtimeSnapshot { calls++; return s }).handler()
	for _, state := range []plcreader.ConnectionState{
		plcreader.Disabled, plcreader.Connecting, plcreader.Disconnected,
		plcreader.Connecting, plcreader.Connected, plcreader.Disconnected,
		plcreader.Connecting, plcreader.Connected, plcreader.Disabled,
	} {
		s = runtimeSnapshot{active: state != plcreader.Disabled, ConnectionStatus: plcreader.ConnectionStatus{State: state, Connected: state == plcreader.Connected}}
		if state == plcreader.Disconnected {
			s.LastError = "test-dial-error s7://secret@192.0.2.1 %DB1"
		}
		calls = 0
		body := checkMetrics(t, handler, state, 0)
		if calls != 1 {
			t.Fatalf("got %d snapshots per scrape", calls)
		}
		for _, sensitive := range []string{"test-dial-error", "secret", "192.0.2.1", "%DB1"} {
			if strings.Contains(body, sensitive) {
				t.Fatalf("leaked %q in metrics", sensitive)
			}
		}
	}
}

func TestMetricsSessionReplacement(t *testing.T) {
	runtime := &collectorRuntime{}
	p := newProbeServer(runtime.status)
	handler := p.handler()
	first, second := plcreader.New("s7://192.0.2.1"), plcreader.New("s7://192.0.2.2")
	defer first.Close()
	defer second.Close()
	runtime.setSession(true, first)
	checkMetrics(t, handler, plcreader.Connecting, 0)
	runtime.recordSuccess(first, time.Unix(123, 0))
	p.metrics.observe(250*time.Millisecond, true)
	p.metrics.observe(500*time.Millisecond, false)
	checkMetrics(t, handler, plcreader.Connecting, 123)
	runtime.setSession(true, nil)
	status := checkCode(t, handler, "/status", http.StatusOK)
	if status.Body.String() != "{\"state\":\"DISABLED\",\"connected\":false}\n" {
		t.Fatalf("unexpected status between sessions: %s", status.Body)
	}
	gap := checkCode(t, handler, "/metrics", http.StatusOK).Body.String()
	for _, line := range []string{
		`plc_collector_connection_state{state="DISABLED"} 1`,
		"plc_collector_desired_active 1",
		"plc_collector_last_successful_poll_timestamp_seconds 0",
	} {
		if !strings.Contains(gap, "\n"+line+"\n") {
			t.Fatalf("missing %q between sessions:\n%s", line, gap)
		}
	}
	runtime.setSession(true, second)
	runtime.recordSuccess(first, time.Unix(124, 0))
	checkMetrics(t, handler, plcreader.Connecting, 0)
	runtime.recordSuccess(second, time.Unix(125, 0))
	checkMetrics(t, handler, plcreader.Connecting, 125)
	runtime.setSession(false, nil)
	runtime.recordSuccess(second, time.Unix(126, 0))
	body := checkMetrics(t, handler, plcreader.Disabled, 0)
	for _, line := range []string{
		"# TYPE plc_collector_connection_state gauge",
		"# TYPE plc_collector_last_successful_poll_timestamp_seconds gauge",
		"# TYPE plc_collector_desired_active gauge",
		"# TYPE plc_collector_poll_errors_total counter",
		"plc_collector_poll_errors_total 1",
		"# TYPE plc_collector_poll_duration_seconds histogram",
		"plc_collector_poll_duration_seconds_bucket{le=\"0.25\"} 1",
		"plc_collector_poll_duration_seconds_count 2",
		"plc_collector_poll_duration_seconds_sum 0.75",
	} {
		if !strings.Contains(body, "\n"+line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, body)
		}
	}
}
