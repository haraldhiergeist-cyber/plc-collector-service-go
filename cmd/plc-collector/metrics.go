package main

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/plcreader"
)

type collectorMetrics struct {
	registry *prometheus.Registry
	errors   prometheus.Counter
	duration prometheus.Histogram
}

func newCollectorMetrics(status func() runtimeSnapshot) *collectorMetrics {
	m := &collectorMetrics{
		registry: prometheus.NewRegistry(),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "plc_collector_poll_errors_total", Help: "Number of failed PLC polls.",
		}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "plc_collector_poll_duration_seconds", Help: "Duration of completed PLC reads including connection setup, in seconds.",
		}),
	}
	m.registry.MustRegister(m.errors, m.duration, sessionGauges{status})
	return m
}

func (m *collectorMetrics) observe(duration time.Duration, success bool) {
	m.duration.Observe(duration.Seconds())
	if !success {
		m.errors.Inc()
	}
}

type sessionGauges struct {
	status func() runtimeSnapshot
}

var (
	connectionState    = prometheus.NewDesc("plc_collector_connection_state", "One for the current PLC connection state, zero otherwise.", []string{"state"}, nil)
	desiredActive      = prometheus.NewDesc("plc_collector_desired_active", "One if PLC polling is enabled in the configuration.", nil, nil)
	lastSuccessfulPoll = prometheus.NewDesc("plc_collector_last_successful_poll_timestamp_seconds", "Unix timestamp of the last successful poll in this session, or zero.", nil, nil)
)

func (g sessionGauges) Describe(ch chan<- *prometheus.Desc) {
	ch <- connectionState
	ch <- desiredActive
	ch <- lastSuccessfulPoll
}

func (g sessionGauges) Collect(ch chan<- prometheus.Metric) {
	// Sample once so a concurrent reconnect cannot produce two active states.
	s := g.status()
	for _, state := range []plcreader.ConnectionState{plcreader.Connecting, plcreader.Connected, plcreader.Disconnected, plcreader.Disabled} {
		ch <- prometheus.MustNewConstMetric(connectionState, prometheus.GaugeValue, boolValue(s.State == state), string(state))
	}
	ch <- prometheus.MustNewConstMetric(desiredActive, prometheus.GaugeValue, boolValue(s.active))
	var timestamp float64
	if !s.lastSuccess.IsZero() {
		timestamp = float64(s.lastSuccess.UnixNano()) / 1e9
	}
	ch <- prometheus.MustNewConstMetric(lastSuccessfulPoll, prometheus.GaugeValue, timestamp)
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
