package worker

import (
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/apache/plc4x/plc4go/pkg/api/values"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/config"
	"github.com/haraldhiergeist-cyber/plc-collector-service-go/internal/contract"
)

type sample struct {
	event contract.Event
	value values.PlcValue
}

type tagState struct {
	observed sample
	queued   sample
	pending  int
	sent     sample
	sentOK   bool
	dropped  bool
}

type readingQueue struct {
	mu      sync.Mutex
	tags    map[string]*tagState
	pending chan []sample
}

// offer never waits for space. Only an accepted batch advances the queue tail.
// It returns the number of new events lost and whether the queue was full.
func (q *readingQueue) offer(cfg config.Config, readings []contract.Reading, at time.Time) (int, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	var batch []sample
	lost := 0
	for _, reading := range readings {
		state := q.tags[reading.Name]
		if reading.Quality == contract.QualityBad {
			if state == nil {
				continue // Wait for a valid initial state.
			}
			if reading.DataType == "" {
				reading.DataType = state.observed.event.DataType
			}
			reading.Value, reading.PLCValue = nil, nil
		}
		current := sample{contract.FromReading(cfg.Source, reading, at), reading.PLCValue}
		if state == nil {
			state = &tagState{}
			q.tags[reading.Name] = state
		}
		previous := state.observed
		state.observed = current

		baseline, known := state.sent, state.sentOK
		if state.pending > 0 {
			baseline, known = state.queued, true
		}
		periodic := !cfg.ChangeDetection.Enabled && current.event.Quality != contract.QualityBad
		deadband := cfg.ChangeDetection.Deadband
		if state.dropped {
			deadband = 0 // Resynchronize from a fresh poll after a drop.
		}
		if !periodic && known && sameSample(current, baseline, deadband) {
			state.dropped = false
			continue
		}
		batch = append(batch, current)
		if periodic || !state.dropped || !sameSample(current, previous, 0) {
			lost++
		}
	}
	if len(batch) == 0 {
		return 0, false
	}
	select {
	case q.pending <- batch:
		for _, current := range batch {
			state := q.tags[current.event.TagName]
			state.queued = current
			state.pending++
			state.dropped = false
		}
		return 0, false
	default:
		for _, current := range batch {
			q.tags[current.event.TagName].dropped = true
		}
		return lost, true
	}
}

func (q *readingQueue) acknowledge(batch []sample) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, current := range batch {
		state := q.tags[current.event.TagName]
		state.sent, state.sentOK = current, true
		state.pending--
		if state.pending == 0 {
			state.queued = sample{}
		}
	}
}

func sameSample(a, b sample, deadband float64) bool {
	if a.event.Quality != b.event.Quality || a.event.DataType != b.event.DataType || a.event.Address != b.event.Address {
		return false
	}
	if a.value == nil && b.value == nil {
		return reflect.DeepEqual(a.event.ValueAsString, b.event.ValueAsString)
	}
	return samePLCValue(a.value, b.value, deadband)
}

func samePLCValue(a, b values.PlcValue, deadband float64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	kind := a.GetPlcValueType()
	if kind != b.GetPlcValueType() {
		return false
	}
	switch kind {
	case values.REAL:
		return sameFloat(float64(a.GetFloat32()), float64(b.GetFloat32()), deadband)
	case values.LREAL:
		return sameFloat(a.GetFloat64(), b.GetFloat64(), deadband)
	case values.List:
		if a.GetLength() != b.GetLength() {
			return false
		}
		for i := range a.GetLength() {
			if !samePLCValue(a.GetIndex(i), b.GetIndex(i), 0) {
				return false
			}
		}
		return true
	case values.Struct:
		fields, other := a.GetStruct(), b.GetStruct()
		if len(fields) != len(other) {
			return false
		}
		for key, value := range fields {
			if otherValue, ok := other[key]; !ok || !samePLCValue(value, otherValue, 0) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a, b)
	}
}

func sameFloat(a, b, deadband float64) bool {
	return a == b || (math.IsNaN(a) && math.IsNaN(b)) || math.Abs(a-b) <= deadband
}
