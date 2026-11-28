package plcreader

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	plc4go "github.com/apache/plc4x/plc4go/pkg/api"
	"github.com/apache/plc4x/plc4go/pkg/api/model"
)

type testManager struct {
	plc4go.PlcDriverManager
	connect func(context.Context, string) (plc4go.PlcConnection, error)
}

func (m testManager) GetConnection(ctx context.Context, url string) (plc4go.PlcConnection, error) {
	return m.connect(ctx, url)
}

func (testManager) Close() error { return nil }

type testConnection struct {
	plc4go.PlcConnection
	closed  bool
	results <-chan model.PlcReadRequestResult
}

func (c *testConnection) IsConnected() bool { return !c.closed }

func (c *testConnection) Close() error {
	c.closed = true
	return nil
}

func (c *testConnection) ReadRequestBuilder() model.PlcReadRequestBuilder {
	return testReadBuilder{results: c.results}
}

type testReadBuilder struct {
	model.PlcReadRequestBuilder
	results <-chan model.PlcReadRequestResult
}

func (b testReadBuilder) Build() (model.PlcReadRequest, error) {
	return testReadRequest{results: b.results}, nil
}

type testReadRequest struct {
	model.PlcReadRequest
	results <-chan model.PlcReadRequestResult
}

func (r testReadRequest) Execute(context.Context) <-chan model.PlcReadRequestResult {
	return r.results
}

type testReadSuccess struct{ model.PlcReadRequestResult }

func (testReadSuccess) GetErr() error { return nil }

func (testReadSuccess) GetResponse() model.PlcReadResponse {
	return struct{ model.PlcReadResponse }{}
}

func TestReaderConnectionLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	firstResults := make(chan model.PlcReadRequestResult, 1)
	firstResults <- testReadSuccess{}
	first := &testConnection{results: firstResults}
	secondResults := make(chan model.PlcReadRequestResult, 1)
	secondResults <- testReadSuccess{}
	second := &testConnection{results: secondResults}
	refused := errors.New("connection refused")
	attempt := 0
	reader := &Reader{state: Connecting, manager: testManager{connect: func(ctx context.Context, _ string) (plc4go.PlcConnection, error) {
		attempt++
		switch attempt {
		case 1:
			return nil, refused
		case 2:
			close(started)
			select {
			case <-release:
				return first, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		default:
			return second, nil
		}
	}}}
	t.Cleanup(func() { _ = reader.Close() })
	checkStatus(t, reader.Status(), ConnectionStatus{State: Connecting})
	if _, err := reader.Read(ctx, nil); !errors.Is(err, refused) {
		t.Fatalf("first read error = %v, want %v", err, refused)
	}
	checkStatus(t, reader.Status(), ConnectionStatus{State: Disconnected, LastError: "connect: connection refused"})

	readDone := make(chan error, 1)
	go func() {
		_, err := reader.Read(ctx, nil)
		readDone <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("connection attempt did not start")
	}
	statusDuringConnect := make(chan ConnectionStatus, 1)
	go func() { statusDuringConnect <- reader.Status() }()
	select {
	case got := <-statusDuringConnect:
		checkStatus(t, got, ConnectionStatus{State: Connecting, LastError: "connect: connection refused"})
	case <-ctx.Done():
		t.Fatal("status blocked during connection attempt")
	}
	close(release)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	checkStatus(t, reader.Status(), ConnectionStatus{State: Connected, Connected: true})

	close(firstResults)
	if _, err := reader.Read(ctx, nil); err == nil || !first.closed {
		t.Fatalf("read after connection loss returned %v, closed = %v", err, first.closed)
	}
	checkStatus(t, reader.Status(), ConnectionStatus{State: Disconnected, LastError: "PLC read channel closed"})
	if _, err := reader.Read(ctx, nil); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	checkStatus(t, reader.Status(), ConnectionStatus{State: Connected, Connected: true})
	if err := reader.Close(); err != nil || !second.closed {
		t.Fatalf("Close returned %v, closed = %v", err, second.closed)
	}
	checkStatus(t, reader.Status(), ConnectionStatus{State: Disconnected})
}

func TestReaderConcurrentStatus(t *testing.T) {
	results := make(chan model.PlcReadRequestResult)
	close(results)
	reader := &Reader{state: Connecting, manager: testManager{connect: func(context.Context, string) (plc4go.PlcConnection, error) {
		return &testConnection{results: results}, nil
	}}}
	t.Cleanup(func() { _ = reader.Close() })
	var observers sync.WaitGroup
	for range 4 {
		observers.Go(func() {
			for range 1000 {
				status := reader.Status()
				switch status.State {
				case Connecting:
					if status.Connected {
						t.Errorf("inconsistent status: %+v", status)
						return
					}
				case Connected:
					if !status.Connected || status.LastError != "" {
						t.Errorf("inconsistent status: %+v", status)
						return
					}
				case Disconnected:
					if status.Connected || status.LastError != "PLC read channel closed" {
						t.Errorf("inconsistent status: %+v", status)
						return
					}
				default:
					t.Errorf("unexpected status: %+v", status)
					return
				}
			}
		})
	}
	for range 1000 {
		if _, err := reader.Read(t.Context(), nil); err == nil {
			t.Error("read unexpectedly succeeded")
			break
		}
	}
	observers.Wait()
}

func checkStatus(t *testing.T, got, want ConnectionStatus) {
	t.Helper()
	if got != want {
		t.Fatalf("status = %+v, want %+v", got, want)
	}
}
