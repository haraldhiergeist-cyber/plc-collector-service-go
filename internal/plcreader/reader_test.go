package plcreader

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	plc4go "github.com/apache/plc4x/plc4go/pkg/api"
	"github.com/apache/plc4x/plc4go/pkg/api/model"
	"github.com/apache/plc4x/plc4go/pkg/api/values"
	spimodel "github.com/apache/plc4x/plc4go/spi/model"
	spivalues "github.com/apache/plc4x/plc4go/spi/values"

	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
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
	closed    bool
	results   <-chan model.PlcReadRequestResult
	addresses map[string]string
}

func (c *testConnection) IsConnected() bool { return !c.closed }

func (c *testConnection) Close() error {
	c.closed = true
	return nil
}

func (c *testConnection) ReadRequestBuilder() model.PlcReadRequestBuilder {
	return testReadBuilder{results: c.results, addresses: c.addresses}
}

type testReadBuilder struct {
	model.PlcReadRequestBuilder
	results   <-chan model.PlcReadRequestResult
	addresses map[string]string
}

func (b testReadBuilder) AddTagAddress(name, address string) model.PlcReadRequestBuilder {
	b.addresses[name] = address
	return b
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

func TestDecodeValue(t *testing.T) {
	timestamp := time.Date(2026, 1, 2, 3, 4, 5, 6000000, time.UTC)
	list := spivalues.NewPlcList([]values.PlcValue{spivalues.NewPlcINT(1), spivalues.NewPlcINT(2)})
	structure := spivalues.NewPlcStruct(map[string]values.PlcValue{"state": spivalues.NewPlcBOOL(true)})
	raw := spivalues.NewPlcRawByteArray([]byte{42})

	for _, tc := range []struct {
		name     string
		input    values.PlcValue
		dataType string
		value    string
		wantNil  bool
	}{
		{name: "nil", dataType: "UNKNOWN", wantNil: true},
		{name: "PLC4Go NULL", input: spivalues.NewPlcNULL(), dataType: "UNKNOWN", value: "NULL"},
		{name: "BOOL", input: spivalues.NewPlcBOOL(false), dataType: "Boolean", value: "false"},
		{name: "SINT", input: spivalues.NewPlcSINT(-12), dataType: "Byte", value: "-12"},
		{name: "INT", input: spivalues.NewPlcINT(-1234), dataType: "Short", value: "-1234"},
		{name: "DINT", input: spivalues.NewPlcDINT(123456), dataType: "Integer", value: "123456"},
		{name: "LINT", input: spivalues.NewPlcLINT(-12345678910), dataType: "Long", value: "-12345678910"},
		{name: "USINT", input: spivalues.NewPlcUSINT(255), dataType: "Short", value: "255"},
		{name: "UINT", input: spivalues.NewPlcUINT(65535), dataType: "Integer", value: "65535"},
		{name: "UDINT", input: spivalues.NewPlcUDINT(4294967295), dataType: "Long", value: "4294967295"},
		{name: "ULINT", input: spivalues.NewPlcULINT(18446744073709551615), dataType: "BigInteger", value: "18446744073709551615"},
		{name: "REAL", input: spivalues.NewPlcREAL(23.75), dataType: "Float", value: "23.75"},
		{name: "LREAL", input: spivalues.NewPlcLREAL(42), dataType: "Double", value: "42.0"},
		{name: "WORD", input: spivalues.NewPlcWORD(3), dataType: "Boolean", value: "true"},
		{name: "STRING", input: spivalues.NewPlcSTRING(""), dataType: "String", value: ""},
		{name: "WSTRING", input: spivalues.NewPlcWSTRING("Grüße"), dataType: "String", value: "Grüße"},
		{name: "TIME", input: spivalues.NewPlcTIME(time.Second), dataType: "String", value: "PT1S"},
		{name: "TIME_OF_DAY", input: spivalues.NewPlcTIME_OF_DAY(timestamp), dataType: "Time", value: time.Date(0, 0, 0, 3, 4, 5, 6000000, time.UTC).Format(time.RFC3339Nano)},
		{name: "DATE_AND_TIME", input: spivalues.NewPlcDATE_AND_TIME(timestamp), dataType: "Instant", value: "2026-01-02T03:04:05.006Z"},
		{name: "raw bytes", input: raw, dataType: "UNKNOWN", value: raw.String()},
		{name: "list", input: list, dataType: "UNKNOWN", value: list.String()},
		{name: "single item list", input: spivalues.NewPlcList([]values.PlcValue{spivalues.NewPlcINT(-1234)}), dataType: "Short", value: "-1234"},
		{name: "struct", input: structure, dataType: "String", value: structure.GetString()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataType, value := decodeValue(tc.input)
			if dataType != tc.dataType {
				t.Errorf("dataType = %q, want %q", dataType, tc.dataType)
			}
			if tc.wantNil {
				if value != nil {
					t.Errorf("value = %q, want nil", *value)
				}
			} else if value == nil {
				t.Errorf("value = nil, want %q", tc.value)
			} else if *value != tc.value {
				t.Errorf("value = %q, want %q", *value, tc.value)
			}
		})
	}
}

func TestReaderMapsS7TagsToJSON(t *testing.T) {
	tags := []config.Tag{
		{Name: "setpoint", Address: "%DB90.DBW0:INT"},
		{Name: "enabled", Address: "%DB90.DBX2.0:BOOL"},
		{Name: "temperature", Address: "%DB90.DBD4:REAL"},
	}
	response := spimodel.NewDefaultPlcReadResponse(nil, map[string]model.PlcResponseCode{
		"temperature": model.PlcResponseCode_OK,
		"setpoint":    model.PlcResponseCode_OK,
		"enabled":     model.PlcResponseCode_OK,
	}, map[string]values.PlcValue{
		"temperature": spivalues.NewPlcREAL(23.75),
		"setpoint":    spivalues.NewPlcINT(-1234),
		"enabled":     spivalues.NewPlcBOOL(true),
	})
	results := make(chan model.PlcReadRequestResult, 1)
	results <- spimodel.NewDefaultPlcReadRequestResult(nil, response, nil)
	connection := &testConnection{results: results, addresses: make(map[string]string)}
	reader := &Reader{manager: testManager{connect: func(context.Context, string) (plc4go.PlcConnection, error) {
		return connection, nil
	}}}
	t.Cleanup(func() { _ = reader.Close() })

	readings, err := reader.Read(t.Context(), tags)
	if err != nil {
		t.Fatal(err)
	}
	wantAddresses := map[string]string{
		"setpoint": "%DB90.DBW0:INT", "enabled": "%DB90.DBX2.0:BOOL", "temperature": "%DB90.DBD4:REAL",
	}
	if !maps.Equal(connection.addresses, wantAddresses) {
		t.Errorf("requested tags = %v, want %v", connection.addresses, wantAddresses)
	}

	want := []map[string]string{
		{"tagName": "setpoint", "address": "%DB90.DBW0:INT", "dataType": "Short", "valueAsString": "-1234"},
		{"tagName": "enabled", "address": "%DB90.DBX2.0:BOOL", "dataType": "Boolean", "valueAsString": "true"},
		{"tagName": "temperature", "address": "%DB90.DBD4:REAL", "dataType": "Float", "valueAsString": "23.75"},
	}
	if len(readings) != len(want) {
		t.Fatalf("read %d tags, want %d", len(readings), len(want))
	}
	wantTypes := []values.PlcValueType{values.INT, values.BOOL, values.REAL}
	for i, reading := range readings {
		if reading.PLCValue == nil || reading.PLCValue.GetPlcValueType() != wantTypes[i] {
			t.Errorf("tag %s native value = %v, want type %v", reading.Name, reading.PLCValue, wantTypes[i])
		}
		encoded, err := json.Marshal(contract.FromReading("s7-test", reading, time.Time{}))
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]string
		if err := json.Unmarshal(encoded, &got); err != nil {
			t.Fatal(err)
		}
		for field, value := range want[i] {
			if got[field] != value {
				t.Errorf("event %d %s = %q, want %q", i, field, got[field], value)
			}
		}
	}
}

func TestReaderKeepsGoodTagsWhenOneTagFails(t *testing.T) {
	tags := []config.Tag{
		{Name: "missing", Address: "%DB90.DBW0:INT", JavaDataType: "Short"},
		{Name: "enabled", Address: "%DB90.DBX2.0:BOOL"},
	}
	response := spimodel.NewDefaultPlcReadResponse(nil, map[string]model.PlcResponseCode{
		"missing": model.PlcResponseCode_NOT_FOUND,
		"enabled": model.PlcResponseCode_OK,
	}, map[string]values.PlcValue{
		"missing": spivalues.NewPlcINT(42),
		"enabled": spivalues.NewPlcBOOL(true),
	})
	results := make(chan model.PlcReadRequestResult, 1)
	results <- spimodel.NewDefaultPlcReadRequestResult(nil, response, nil)
	connection := &testConnection{results: results, addresses: make(map[string]string)}
	reader := &Reader{connection: connection}

	readings, err := reader.Read(t.Context(), tags)
	if err != nil || len(readings) != 2 {
		t.Fatalf("Read = %v, %v", readings, err)
	}
	bad, good := readings[0], readings[1]
	if bad.Name != "missing" || bad.Quality != contract.QualityBad || bad.DataType != "Short" ||
		bad.Value != nil || bad.PLCValue != nil {
		t.Errorf("failed tag produced a reading with value: %+v", bad)
	}
	if good.Name != "enabled" || good.Value == nil || *good.Value != "true" {
		t.Errorf("valid tag was not read: %+v", good)
	}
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
