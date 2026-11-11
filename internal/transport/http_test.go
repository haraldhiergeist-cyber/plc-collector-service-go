package transport

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/contract"
)

func TestOneJSONLinePerTag(t *testing.T) {
	var received []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
			t.Errorf("wrong content type: %s", r.Header.Get("Content-Type"))
		}
		b := make([]byte, 4096)
		n, _ := r.Body.Read(b)
		received = append(received, b[:n]...)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	v := "12"
	events := []contract.Event{
		contract.FromReading("s", contract.Reading{Name: "x", Address: "a", DataType: "Short", Value: &v}, time.Unix(0, 0)),
		contract.FromReading("s", contract.Reading{Name: "y", Address: "b", DataType: "Short", Value: &v}, time.Unix(0, 0)),
	}
	if err := NewSender(srv.URL, "").Send(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(received)), "\n")
	if len(lines) != 2 {
		t.Fatalf("wanted two Kafka records, got %d: %s", len(lines), received)
	}
	for _, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatal(err)
		}
		if len(m) != 7 {
			t.Fatalf("wrong event fields: %v", m)
		}
	}
}

func TestFallback(t *testing.T) {
	seen := false
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { seen = true; w.WriteHeader(200) }))
	defer fallback.Close()
	failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer failed.Close()
	v := "1"
	err := NewSender(failed.URL, fallback.URL).Send(context.Background(), []contract.Event{contract.FromReading("s", contract.Reading{Name: "t", Value: &v}, time.Now())})
	if err != nil || !seen {
		t.Fatalf("fallback failed: %v", err)
	}
}
