package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/contract"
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
