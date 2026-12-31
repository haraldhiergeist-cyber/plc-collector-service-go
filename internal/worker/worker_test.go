package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/plc4x/plc4go/pkg/api/values"
	spivalues "github.com/apache/plc4x/plc4go/spi/values"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
)

type fakeReader struct{}

func (fakeReader) Read(context.Context, []config.Tag) ([]contract.Reading, error) {
	v := "22"
	return []contract.Reading{{Name: "temp", Address: "%DB1.DBW0:INT", DataType: "Short", Value: &v}}, nil
}

type fakeSender struct {
	mu      sync.Mutex
	batches int
}

func (*fakeSender) SendHeartbeat(context.Context, contract.Heartbeat) error { return nil }

func (f *fakeSender) Send(_ context.Context, batch []contract.Event) error {
	if len(batch) != 1 {
		return errors.New("unexpected batch size")
	}
	f.mu.Lock()
	f.batches++
	f.mu.Unlock()
	return nil
}
func TestWorkerPolls(t *testing.T) {
	sender := &fakeSender{}
	c := config.Config{Source: "s", PollInterval: "50ms", ReadTimeout: "100ms", PendingCycles: 5, Tags: []config.Tag{{Name: "temp", Address: "x"}}}
	w := Worker{Config: c, Reader: fakeReader{}, Publisher: sender, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	defer cancel()
	w.Run(ctx)
	sender.mu.Lock()
	count := sender.batches
	sender.mu.Unlock()
	if count == 0 {
		t.Fatal("expected at least one published batch")
	}
}

type readFunc func(context.Context, []config.Tag) ([]contract.Reading, error)

func (f readFunc) Read(ctx context.Context, tags []config.Tag) ([]contract.Reading, error) {
	return f(ctx, tags)
}

type publisherFuncs struct {
	readings  func(context.Context, []contract.Event) error
	heartbeat func(context.Context, contract.Heartbeat) error
}

func (p publisherFuncs) Send(ctx context.Context, batch []contract.Event) error {
	return p.readings(ctx, batch)
}

func (p publisherFuncs) SendHeartbeat(ctx context.Context, event contract.Heartbeat) error {
	return p.heartbeat(ctx, event)
}

func startWorker(t *testing.T, w Worker) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	synctest.Wait()
	return func() {
		cancel()
		<-done
	}
}

func testWorkerConfig() config.Config {
	return config.Config{
		Source: "plc-go-smoke", PollInterval: "100ms", ReadTimeout: "1s", PendingCycles: 4,
		ChangeDetection: config.ChangeDetection{Enabled: true},
		Tags: []config.Tag{
			{Name: "int", Address: "%DB90.DBW0:INT"},
			{Name: "bool", Address: "%DB90.DBX2.0:BOOL"},
			{Name: "real", Address: "%DB90.DBD4:REAL"},
		},
	}
}

func TestPollObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads, observations int
		w := Worker{
			Config: testWorkerConfig(), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Publisher: publisherFuncs{readings: func(context.Context, []contract.Event) error { return nil }},
			Reader: readFunc(func(ctx context.Context, _ []config.Tag) ([]contract.Reading, error) {
				reads++
				time.Sleep(10 * time.Millisecond)
				switch reads {
				case 1:
					return nil, nil
				case 2:
					return nil, errors.New("PLC offline")
				default:
					<-ctx.Done()
					return nil, ctx.Err()
				}
			}),
			OnPoll: func(at time.Time, duration time.Duration, success bool) {
				observations++
				if !at.Equal(time.Now()) || duration != 10*time.Millisecond || success != (observations == 1) {
					t.Errorf("poll %d: at=%v duration=%v success=%v", observations, at, duration, success)
				}
			},
		}
		stop := startWorker(t, w)
		time.Sleep(250 * time.Millisecond)
		stop()
		if reads != 3 || observations != 2 {
			t.Fatalf("got %d reads and %d observations, want two completed polls and one cancellation", reads, observations)
		}
	})
}

func TestWorkerPublishesChangesAndQuality(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testWorkerConfig()
		var batches [][]contract.Event
		poll := 0
		w := Worker{
			Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Reader: readFunc(func(context.Context, []config.Tag) ([]contract.Reading, error) {
				poll++
				if poll == 1 || poll == 6 || poll == 7 {
					return nil, errors.New("PLC offline")
				}
				i, b, r := int16(21), true, float32(20.25)
				if poll >= 4 {
					i, b, r = 22, false, 20.5
				}
				quality := contract.QualityGood
				if poll == 5 {
					quality = "UNCERTAIN"
				}
				return []contract.Reading{
					// Keep each wire value fixed to exercise the native comparison.
					{Name: "int", Address: cfg.Tags[0].Address, DataType: "Legacy", Value: new("21"), PLCValue: spivalues.NewPlcINT(i)},
					{Name: "bool", Address: cfg.Tags[1].Address, DataType: "Boolean", Value: new("true"), PLCValue: spivalues.NewPlcBOOL(b), Quality: quality},
					{Name: "real", Address: cfg.Tags[2].Address, DataType: "Legacy", Value: new("20.25"), PLCValue: spivalues.NewPlcREAL(r)},
				}, nil
			}),
			Publisher: publisherFuncs{readings: func(_ context.Context, events []contract.Event) error {
				batches = append(batches, events)
				return nil
			}},
		}
		stop := startWorker(t, w)
		time.Sleep(750 * time.Millisecond)
		synctest.Wait()
		stop()

		want := [][]string{
			{"int:GOOD", "bool:GOOD", "real:GOOD"},
			{"int:GOOD", "bool:GOOD", "real:GOOD"},
			{"bool:UNCERTAIN"},
			{"int:BAD", "bool:BAD", "real:BAD"},
			{"int:GOOD", "bool:GOOD", "real:GOOD"},
		}
		var got [][]string
		for _, batch := range batches {
			var summary []string
			for _, event := range batch {
				summary = append(summary, event.TagName+":"+event.Quality)
				if event.Quality == contract.QualityBad && event.ValueAsString != nil {
					t.Errorf("BAD event contains a value: %+v", event)
				}
			}
			got = append(got, summary)
		}
		if !slices.EqualFunc(got, want, slices.Equal[[]string]) {
			t.Fatalf("batches = %v, want %v", got, want)
		}
	})
}

func TestNativeComparisonAndDeadband(t *testing.T) {
	a := spivalues.NewPlcREAL(10)
	for _, tc := range []struct {
		a, b     values.PlcValue
		deadband float64
		equal    bool
	}{
		{a, spivalues.NewPlcINT(10), 1, false},
		{a, spivalues.NewPlcREAL(10.25), 0, false},
		{a, spivalues.NewPlcREAL(10.25), 0.25, true},
		{a, spivalues.NewPlcREAL(10.5), 0.25, false},
		{spivalues.NewPlcINT(10), spivalues.NewPlcINT(11), 2, false},
		{spivalues.NewPlcWORD(1), spivalues.NewPlcWORD(3), 0, false},
		{spivalues.NewPlcLREAL(math.NaN()), spivalues.NewPlcLREAL(math.NaN()), 0, true},
		{spivalues.NewPlcLREAL(math.NaN()), spivalues.NewPlcLREAL(0), 1, false},
	} {
		if got := samePLCValue(tc.a, tc.b, tc.deadband); got != tc.equal {
			t.Errorf("samePLCValue(%v, %v, %g) = %v, want %v", tc.a, tc.b, tc.deadband, got, tc.equal)
		}
	}
}

func TestWorkerBuffersChangesAndResynchronizesAfterOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testWorkerConfig()
		cfg.PendingCycles = 1
		var log bytes.Buffer
		var received []contract.Event
		var attempts atomic.Int32
		var available atomic.Bool
		w := Worker{
			Config: cfg, Log: slog.New(slog.NewTextHandler(&log, nil)),
			Reader: readFunc(func(context.Context, []config.Tag) ([]contract.Reading, error) {
				value := []string{"1", "2", "3", "4"}[min(attempts.Add(1), 4)-1]
				return []contract.Reading{{Name: "int", Value: &value}}, nil
			}),
			Publisher: publisherFuncs{readings: func(_ context.Context, events []contract.Event) error {
				if !available.Load() {
					return errors.New("Vector offline")
				}
				received = append(received, events...)
				return nil
			}},
		}
		stop := startWorker(t, w)
		defer stop()
		time.Sleep(550 * time.Millisecond)
		synctest.Wait()
		if polls := attempts.Load(); polls != 6 {
			t.Fatalf("during outage: %d polls, want 6", polls)
		}
		available.Store(true)
		time.Sleep(400 * time.Millisecond)
		synctest.Wait()
		stop()

		if !strings.Contains(log.String(), "dropped_events_total=2") ||
			!strings.Contains(log.String(), "queue_overflows_total=2") ||
			strings.Count(log.String(), "measurement events dropped") != 2 {
			t.Fatalf("wrong overflow logging: %s", &log)
		}
		var got []string
		for i, event := range received {
			got = append(got, *event.ValueAsString)
			if i > 0 && !event.Timestamp.After(received[i-1].Timestamp) {
				t.Errorf("events not in observation order: %v", received)
			}
		}
		if !slices.Equal(got, []string{"1", "2", "4"}) {
			t.Fatalf("sent values = %v, want [1 2 4]", got)
		}
	})
}

func TestWorkerHeartbeatCadencePollStatusAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testWorkerConfig()
		cfg.Heartbeat.Enabled = true
		cfg.Tags = []config.Tag{{Name: "temp", Address: "%DB1.DBW0:INT"}}
		start := time.Now()
		heartbeats := make(chan contract.Heartbeat, 4)
		var readings atomic.Int32
		var offline atomic.Bool
		w := Worker{
			Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Reader: readFunc(func(ctx context.Context, tags []config.Tag) ([]contract.Reading, error) {
				if offline.Load() {
					return nil, errors.New("PLC offline")
				}
				return fakeReader{}.Read(ctx, tags)
			}),
			Publisher: publisherFuncs{
				readings: func(_ context.Context, events []contract.Event) error {
					readings.Add(int32(len(events)))
					return nil
				},
				heartbeat: func(ctx context.Context, event contract.Heartbeat) error {
					select {
					case heartbeats <- event:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			},
		}
		stop := startWorker(t, w)
		defer stop()
		time.Sleep(10*time.Second + 50*time.Millisecond)
		synctest.Wait()
		if count := readings.Load(); count != 1 || len(heartbeats) != 2 {
			t.Fatalf("after 10s: %d readings and %d heartbeats, want 1 and 2", count, len(heartbeats))
		}
		offline.Store(true)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if len(heartbeats) != 3 {
			t.Fatalf("got %d heartbeats, want 3", len(heartbeats))
		}
		var instance string
		for i := range 3 {
			event := <-heartbeats
			if i == 0 {
				instance = event.InstanceID
			}
			if instance == "" || event.InstanceID != instance || event.Source != cfg.Source ||
				event.EventType != "heartbeat" || event.Sequence != uint64(i+1) ||
				!event.Timestamp.Equal(start.Add(time.Duration(i+1)*5*time.Second)) ||
				event.PLCConnected != (i < 2) || event.LastSuccessfulPoll == nil ||
				event.LastSuccessfulPoll.After(event.Timestamp) {
				t.Errorf("heartbeat %d = %+v", i, event)
			}
			if last := event.LastSuccessfulPoll; i == 2 && (last == nil || !last.Equal(start.Add(10*time.Second))) {
				t.Errorf("last successful poll after failure = %v, want %v", last, start.Add(10*time.Second))
			}
		}
		stop()
		defer startWorker(t, w)()
		time.Sleep(5*time.Second + time.Millisecond)
		synctest.Wait()
		if len(heartbeats) != 1 {
			t.Fatalf("got %d heartbeats after restart, want 1", len(heartbeats))
		}
		restarted := <-heartbeats
		if restarted.Sequence != 1 || restarted.InstanceID == "" || restarted.InstanceID == instance ||
			restarted.PLCConnected || restarted.LastSuccessfulPoll != nil {
			t.Fatalf("heartbeat after restart = %+v", restarted)
		}
	})
}

func TestHeartbeatContinuesWhileMeasurementQueueIsFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testWorkerConfig()
		cfg.PendingCycles = 1
		cfg.Heartbeat.Enabled = true
		cfg.Heartbeat.Interval = "250ms"
		cfg.ChangeDetection.Enabled = false
		var attempts []uint64
		var log bytes.Buffer
		w := Worker{
			Config: cfg, Reader: fakeReader{}, Log: slog.New(slog.NewTextHandler(&log, nil)),
			Publisher: publisherFuncs{
				readings: func(ctx context.Context, _ []contract.Event) error {
					<-ctx.Done()
					return ctx.Err()
				},
				heartbeat: func(_ context.Context, event contract.Heartbeat) error {
					attempts = append(attempts, event.Sequence)
					if event.Sequence == 1 {
						return errors.New("heartbeat HTTP failure")
					}
					return nil
				},
			},
		}
		stop := startWorker(t, w)
		time.Sleep(800 * time.Millisecond)
		synctest.Wait()
		stop()
		if !slices.Equal(attempts, []uint64{1, 2, 3}) ||
			!strings.Contains(log.String(), "measurement events dropped") ||
			!strings.Contains(log.String(), "heartbeat publish failed") {
			t.Fatalf("heartbeat attempts = %v, log:\n%s", attempts, &log)
		}
	})
}

func TestHeartbeatKeepsLatestTickDuringSlowPublish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testWorkerConfig()
		cfg.ReadTimeout = "30s"
		cfg.Heartbeat.Enabled = true
		cfg.Heartbeat.Interval = "1s"
		release := make(chan struct{})
		var attempts []contract.Heartbeat
		w := Worker{
			Config: cfg, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Reader: readFunc(func(ctx context.Context, _ []config.Tag) ([]contract.Reading, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}),
			Publisher: publisherFuncs{heartbeat: func(ctx context.Context, event contract.Heartbeat) error {
				attempts = append(attempts, event)
				if event.Sequence == 1 {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}},
		}
		stop := startWorker(t, w)
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()
		close(release)
		synctest.Wait()
		stop()
		if len(attempts) != 2 || attempts[0].Sequence != 1 || attempts[1].Sequence != 3 {
			t.Fatalf("heartbeat attempts = %+v, want sequences 1 and 3", attempts)
		}
		for _, event := range attempts {
			if event.PLCConnected || event.LastSuccessfulPoll != nil {
				t.Errorf("heartbeat claimed a successful poll during startup: %+v", event)
			}
		}
	})
}
