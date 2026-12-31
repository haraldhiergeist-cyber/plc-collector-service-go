package worker

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
)

type Reader interface {
	Read(context.Context, []config.Tag) ([]contract.Reading, error)
}

type Publisher interface {
	Send(context.Context, []contract.Event) error
	SendHeartbeat(context.Context, contract.Heartbeat) error
}

// Polling never waits for HTTP: a bounded queue isolates PLC reads from Vector.
// If the queue fills, complete poll-cycle batches are dropped and logged.
// This is explicitly a best-effort MVP, not guaranteed durable delivery.
type Worker struct {
	Config    config.Config
	Reader    Reader
	Publisher Publisher
	Log       *slog.Logger
	OnReady   func()
	OnPoll    func(finished time.Time, duration time.Duration, success bool)
}

func (w Worker) Run(ctx context.Context) {
	queue := &readingQueue{
		tags:    make(map[string]*tagState, len(w.Config.Tags)),
		pending: make(chan []sample, w.Config.PendingCycles),
	}
	var workers sync.WaitGroup
	workers.Go(func() { w.forward(ctx, queue) })
	defer workers.Wait()

	var status atomic.Pointer[pollStatus]
	if w.Config.Heartbeat.Enabled {
		w.startHeartbeat(ctx, &workers, &status)
	}
	var lastSuccessfulPoll time.Time
	var overflows, droppedEvents uint64

	poll := func() {
		start := time.Now()
		readCtx, cancel := context.WithTimeout(ctx, w.Config.ReadDuration())
		readings, err := w.Reader.Read(readCtx, w.Config.Tags)
		cancel()
		if ctx.Err() != nil {
			return
		}
		finished := time.Now()
		at := finished.UTC()
		if w.OnPoll != nil {
			w.OnPoll(at, finished.Sub(start), err == nil)
		}
		if err != nil {
			w.Log.Warn("PLC read failed", "error", err)
			readings = make([]contract.Reading, 0, len(w.Config.Tags))
			for _, tag := range w.Config.Tags {
				readings = append(readings, contract.Reading{
					Name: tag.Name, Address: tag.Address, DataType: tag.JavaDataType, Quality: contract.QualityBad,
				})
			}
		} else {
			lastSuccessfulPoll = at
		}
		if w.Config.Heartbeat.Enabled {
			status.Store(&pollStatus{connected: err == nil, lastSuccessfulPoll: lastSuccessfulPoll})
		}
		if lost, full := queue.offer(w.Config, readings, at); full {
			overflows++
			droppedEvents += uint64(lost)
			if lost > 0 {
				w.Log.Error("publisher queue full: measurement events dropped",
					"events", lost, "dropped_events_total", droppedEvents, "queue_overflows_total", overflows)
			}
		}
	}

	if w.OnReady != nil {
		w.OnReady()
	}
	poll() // initial read at startup
	ticker := time.NewTicker(w.Config.PollDuration())
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poll()
		}
	}
}

func (w Worker) forward(ctx context.Context, queue *readingQueue) {
	for {
		select {
		case <-ctx.Done():
			return
		case batch := <-queue.pending:
			events := make([]contract.Event, 0, len(batch))
			for _, current := range batch {
				events = append(events, current.event)
			}
			delay := 200 * time.Millisecond
			for {
				if err := w.Publisher.Send(ctx, events); err == nil {
					queue.acknowledge(batch)
					break
				} else {
					if ctx.Err() != nil {
						return
					}
					w.Log.Warn("publish failed; retrying batch", "error", err, "events", len(events))
				}
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				if delay < 5*time.Second {
					delay *= 2
					if delay > 5*time.Second {
						delay = 5 * time.Second
					}
				}
			}
		}
	}
}
