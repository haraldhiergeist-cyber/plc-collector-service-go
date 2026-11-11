package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/contract"
)

type Reader interface {
	Read(context.Context, []config.Tag) ([]contract.Reading, error)
}

type Publisher interface {
	Send(context.Context, []contract.Event) error
}

// Polling never waits for HTTP: a bounded queue isolates PLC reads from Vector.
// If the queue fills, complete poll-cycle batches are dropped and logged.
// This is explicitly a best-effort MVP, not guaranteed durable delivery.
type Worker struct {
	Config    config.Config
	Reader    Reader
	Publisher Publisher
	Log       *slog.Logger
	OnPoll    func(success bool)
}

func (w Worker) Run(ctx context.Context) {
	pending := make(chan []contract.Event, w.Config.PendingCycles)
	go w.forward(ctx, pending)
	defer close(pending)

	poll := func() {
		readCtx, cancel := context.WithTimeout(ctx, w.Config.ReadDuration())
		readings, err := w.Reader.Read(readCtx, w.Config.Tags)
		cancel()
		if w.OnPoll != nil {
			w.OnPoll(err == nil)
		}
		if err != nil {
			w.Log.Warn("PLC read failed", "error", err)
			return
		}
		events := make([]contract.Event, 0, len(readings))
		for _, reading := range readings {
			// This timestamp reflects event mapping, matching the old Java mapper.
			events = append(events, contract.FromReading(w.Config.Source, reading, time.Now()))
		}
		if len(events) == 0 {
			return
		}
		select {
		case pending <- events:
		default:
			w.Log.Error("publisher queue full: poll cycle discarded", "events", len(events))
		}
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

func (w Worker) forward(ctx context.Context, pending <-chan []contract.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case events, ok := <-pending:
			if !ok {
				return
			}
			delay := 200 * time.Millisecond
			for {
				if err := w.Publisher.Send(ctx, events); err == nil {
					break
				} else {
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
