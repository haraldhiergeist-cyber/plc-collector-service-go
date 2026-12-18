package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
)

// Sender emits one HTTP request per poll cycle, with one JSON event per line.
// Vector's newline_delimited + bytes + Kafka raw_message pipeline preserves
// one Kafka record per event without adding Vector metadata to the payload.
type Sender struct {
	Primary  string
	Fallback string
	Client   *http.Client
}

func NewSender(primary, fallback string) *Sender {
	return &Sender{
		Primary: primary, Fallback: fallback,
		Client: &http.Client{Timeout: 1500 * time.Millisecond},
	}
}

func (s *Sender) Send(ctx context.Context, events []contract.Event) error {
	if len(events) == 0 {
		return nil
	}
	var data bytes.Buffer
	for _, event := range events {
		b, err := json.Marshal(event)
		if err != nil {
			return err
		}
		data.Write(b)
		data.WriteByte('\n')
	}
	return s.send(ctx, data.Bytes())
}

func (s *Sender) SendHeartbeat(ctx context.Context, heartbeat contract.Heartbeat) error {
	body, err := json.Marshal(heartbeat)
	if err != nil {
		return err
	}
	return s.send(ctx, append(body, '\n'))
}

func (s *Sender) send(ctx context.Context, body []byte) error {
	firstErr := s.post(ctx, s.Primary, body)
	if firstErr == nil {
		return nil
	}
	if s.Fallback == "" {
		return firstErr
	}
	if err := s.post(ctx, s.Fallback, body); err != nil {
		return errors.Join(firstErr, fmt.Errorf("fallback failed: %w", err))
	}
	return nil
}

func (s *Sender) post(ctx context.Context, endpoint string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	response, err := s.Client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("vector %s returned HTTP %d", endpoint, response.StatusCode)
	}
	return nil
}
