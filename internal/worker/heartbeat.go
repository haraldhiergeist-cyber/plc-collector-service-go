package worker

import (
	"context"
	"crypto/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
)

type pollStatus struct {
	connected          bool
	lastSuccessfulPoll time.Time
}

func (w Worker) startHeartbeat(ctx context.Context, workers *sync.WaitGroup, status *atomic.Pointer[pollStatus]) {
	instanceID := rand.Text()
	pending := make(chan contract.Heartbeat, 1)
	ticker := time.NewTicker(w.Config.HeartbeatDuration())

	workers.Go(func() {
		defer ticker.Stop()
		var sequence uint64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sequence++
				snapshot := status.Load()
				event := contract.Heartbeat{
					EventType: "heartbeat", Source: w.Config.Source, InstanceID: instanceID,
					Sequence: sequence, Timestamp: time.Now().UTC(),
				}
				if snapshot != nil {
					event.PLCConnected = snapshot.connected
					if !snapshot.lastSuccessfulPoll.IsZero() {
						event.LastSuccessfulPoll = &snapshot.lastSuccessfulPoll
					}
				}
				select {
				case pending <- event:
				default:
					// Keep at most the latest unsent heartbeat during a slow HTTP call.
					select {
					case stale := <-pending:
						w.Log.Warn("pending heartbeat replaced", "sequence", stale.Sequence)
					default:
					}
					pending <- event
				}
			}
		}
	})
	workers.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-pending:
				if err := w.Publisher.SendHeartbeat(ctx, event); err != nil && ctx.Err() == nil {
					w.Log.Warn("heartbeat publish failed", "error", err, "sequence", event.Sequence)
				}
			}
		}
	})
}
