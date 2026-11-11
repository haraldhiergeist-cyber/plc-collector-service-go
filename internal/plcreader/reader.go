package plcreader

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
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
	manager    plc4go.PlcDriverManager
	connection plc4go.PlcConnection
	url        string
}

func New(connectionString string) *Reader {
	manager := plc4go.NewPlcDriverManager()
	drivers.RegisterS7Driver(manager)
	drivers.RegisterModbusTcpDriver(manager)
	drivers.RegisterEipDriver(manager)
	drivers.RegisterLogixDriver(manager)
	return &Reader{manager: manager, url: connectionString}
}

func (r *Reader) Connected() bool { return r.connection != nil && r.connection.IsConnected() }

func (r *Reader) connect(ctx context.Context) error {
	if r.Connected() {
		return nil
	}
	r.drop()
	connection, err := r.manager.GetConnection(ctx, r.url)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	r.connection = connection
	return nil
}

func (r *Reader) drop() {
	if r.connection != nil {
		_ = r.connection.Close()
		r.connection = nil
	}
}

func (r *Reader) Close() error {
	r.drop()
	return r.manager.Close()
}

func (r *Reader) Read(ctx context.Context, tags []config.Tag) ([]contract.Reading, error) {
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
		r.drop()
		return nil, ctx.Err()
	case value, ok := <-resultCh:
		if !ok {
			r.drop()
			return nil, errors.New("PLC read channel closed")
		}
		result = value
	}
	if result == nil || result.GetErr() != nil {
		r.drop()
		if result == nil {
			return nil, errors.New("PLC read result is nil")
		}
		return nil, fmt.Errorf("PLC read: %w", result.GetErr())
	}
	response := result.GetResponse()
	if response == nil {
		r.drop()
		return nil, errors.New("PLC response is nil")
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
