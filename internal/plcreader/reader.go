package plcreader

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	plc4go "github.com/apache/plc4x/plc4go/pkg/api"
	"github.com/apache/plc4x/plc4go/pkg/api/drivers"
	"github.com/apache/plc4x/plc4go/pkg/api/model"
	"github.com/apache/plc4x/plc4go/pkg/api/values"

	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-go/internal/contract"
)

// Reader keeps one long-lived connection to one PLC and reconnects after errors.
// PLC4Go 1.0.0 GetConnection(ctx, URL) connects before returning.
type Reader struct {
	manager plc4go.PlcDriverManager
	url     string

	// Read and Close own the connection lifecycle. Status only reads the
	// published snapshot, so it can respond while the driver is blocked.
	ioMu       sync.Mutex
	connection plc4go.PlcConnection
	closed     bool
	statusMu   sync.RWMutex
	state      ConnectionState
	lastError  string
}

type ConnectionState string

const (
	Connecting   ConnectionState = "CONNECTING"
	Connected    ConnectionState = "CONNECTED"
	Disconnected ConnectionState = "DISCONNECTED"
)

type ConnectionStatus struct {
	State     ConnectionState `json:"state"`
	Connected bool            `json:"connected"`
	LastError string          `json:"lastError,omitempty"`
}

func New(connectionString string) *Reader {
	manager := plc4go.NewPlcDriverManager()
	drivers.RegisterS7Driver(manager)
	drivers.RegisterModbusTcpDriver(manager)
	drivers.RegisterEipDriver(manager)
	drivers.RegisterLogixDriver(manager)
	return &Reader{manager: manager, url: connectionString, state: Connecting}
}

func (r *Reader) Status() ConnectionStatus {
	r.statusMu.RLock()
	defer r.statusMu.RUnlock()
	return ConnectionStatus{State: r.state, Connected: r.state == Connected, LastError: r.lastError}
}

func (r *Reader) setStatus(state ConnectionState, err error) {
	r.statusMu.Lock()
	defer r.statusMu.Unlock()
	r.state = state
	if err != nil {
		r.lastError = err.Error()
	} else if state == Connected {
		r.lastError = ""
	}
}

func (r *Reader) connect(ctx context.Context) error {
	if r.connection != nil {
		if r.connection.IsConnected() {
			return nil
		}
		r.drop(errors.New("PLC connection lost"))
	}
	r.setStatus(Connecting, nil)
	connection, err := r.manager.GetConnection(ctx, r.url)
	if err != nil {
		err = fmt.Errorf("connect: %w", err)
		r.setStatus(Disconnected, err)
		return err
	}
	r.connection = connection
	r.setStatus(Connected, nil)
	return nil
}

func (r *Reader) drop(err error) error {
	r.setStatus(Disconnected, err)
	if r.connection != nil {
		connection := r.connection
		r.connection = nil
		return connection.Close()
	}
	return nil
}

func (r *Reader) Close() error {
	r.ioMu.Lock()
	defer r.ioMu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	err := errors.Join(r.drop(nil), r.manager.Close())
	if err != nil {
		r.setStatus(Disconnected, err)
	}
	return err
}

func (r *Reader) Read(ctx context.Context, tags []config.Tag) ([]contract.Reading, error) {
	r.ioMu.Lock()
	defer r.ioMu.Unlock()
	if r.closed {
		return nil, errors.New("PLC reader is closed")
	}
	if err := r.connect(ctx); err != nil {
		return nil, err
	}
	builder := r.connection.ReadRequestBuilder()
	for _, tag := range tags {
		builder.AddTagAddress(tag.Name, tag.Address)
	}
	request, err := builder.Build()
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	resultCh := request.Execute(ctx)
	var result model.PlcReadRequestResult
	select {
	case <-ctx.Done():
		_ = r.drop(ctx.Err())
		return nil, ctx.Err()
	case value, ok := <-resultCh:
		if !ok {
			err := errors.New("PLC read channel closed")
			_ = r.drop(err)
			return nil, err
		}
		result = value
	}
	if result == nil {
		err := errors.New("PLC read result is nil")
		_ = r.drop(err)
		return nil, err
	}
	if err := result.GetErr(); err != nil {
		err = fmt.Errorf("PLC read: %w", err)
		_ = r.drop(err)
		return nil, err
	}
	response := result.GetResponse()
	if response == nil {
		err := errors.New("PLC response is nil")
		_ = r.drop(err)
		return nil, err
	}

	readings := make([]contract.Reading, 0, len(tags))
	for _, tag := range tags {
		code := response.GetResponseCode(tag.Name)
		if code != model.PlcResponseCode_OK {
			// Do not fabricate a GOOD event for a failed field. The v0 pilot
			// logs this via the read error; decide future BAD semantics separately.
			return nil, fmt.Errorf("tag %s returned %s", tag.Name, code.String())
		}
		dtype, value := decodeValue(response.GetValue(tag.Name))
		if tag.JavaDataType != "" {
			dtype = tag.JavaDataType
		}
		readings = append(readings, contract.Reading{Name: tag.Name, Address: tag.Address, DataType: dtype, Value: value})
	}
	return readings, nil
}

func decodeValue(v values.PlcValue) (string, *string) {
	if v == nil || v.IsNull() {
		return "UNKNOWN", nil
	}
	var dataType, value string
	switch {
	case v.IsBool():
		dataType, value = "Boolean", strconv.FormatBool(v.GetBool())
	case v.IsInt8():
		dataType, value = "Byte", strconv.FormatInt(int64(v.GetInt8()), 10)
	case v.IsInt16():
		dataType, value = "Short", strconv.FormatInt(int64(v.GetInt16()), 10)
	case v.IsInt32():
		dataType, value = "Integer", strconv.FormatInt(int64(v.GetInt32()), 10)
	case v.IsInt64():
		dataType, value = "Long", strconv.FormatInt(v.GetInt64(), 10)
	case v.IsUint8():
		dataType, value = "Short", strconv.FormatUint(uint64(v.GetUint8()), 10)
	case v.IsUint16():
		dataType, value = "Integer", strconv.FormatUint(uint64(v.GetUint16()), 10)
	case v.IsUint32():
		dataType, value = "Long", strconv.FormatUint(uint64(v.GetUint32()), 10)
	case v.IsUint64():
		dataType, value = "BigInteger", strconv.FormatUint(v.GetUint64(), 10)
	case v.IsFloat32():
		dataType, value = "Float", formatJavaFloat(float64(v.GetFloat32()), 32)
	case v.IsFloat64():
		dataType, value = "Double", formatJavaFloat(v.GetFloat64(), 64)
	case v.IsString():
		dataType, value = "String", v.GetString()
	case v.IsTime():
		dataType, value = "Time", v.GetTime().Format(time.RFC3339Nano)
	case v.IsDateTime():
		dataType, value = "Instant", v.GetDateTime().Format(time.RFC3339Nano)
	default:
		// Complex values and arrays need captured Java golden fixtures before parity is guaranteed.
		dataType, value = "UNKNOWN", v.String()
	}
	return dataType, &value
}

func formatJavaFloat(v float64, bitSize int) string {
	s := strconv.FormatFloat(v, 'g', -1, bitSize)
	if strings.ContainsAny(s, ".eE") {
		return s
	}
	if s == "NaN" || s == "+Inf" || s == "-Inf" {
		return s
	}
	return s + ".0"
}
