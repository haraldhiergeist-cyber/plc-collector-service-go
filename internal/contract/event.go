package contract

import (
	"time"

	"github.com/apache/plc4x/plc4go/pkg/api/values"
)

const (
	QualityGood = "GOOD"
	QualityBad  = "BAD"
)

// Event must remain compatible with industrial-data-platform-contracts/PlcReadingEvent.java.
// Do not add or rename fields without a versioned downstream migration.
// The Java producer emits one Event per tag, not one Event per poll cycle.
type Event struct {
	Source        string    `json:"source"`
	TagName       string    `json:"tagName"`
	Address       string    `json:"address"`
	DataType      string    `json:"dataType"`
	ValueAsString *string   `json:"valueAsString"`
	Timestamp     time.Time `json:"timestamp"`
	Quality       string    `json:"quality"`
}

type Reading struct {
	Name     string
	Address  string
	DataType string
	Value    *string
	Quality  string
	PLCValue values.PlcValue `json:"-"`
}

type Heartbeat struct {
	EventType          string     `json:"eventType"`
	Source             string     `json:"source"`
	InstanceID         string     `json:"instanceId"`
	Sequence           uint64     `json:"sequence"`
	Timestamp          time.Time  `json:"timestamp"`
	PLCConnected       bool       `json:"plcConnected"`
	LastSuccessfulPoll *time.Time `json:"lastSuccessfulPoll"`
}

func FromReading(source string, r Reading, timestamp time.Time) Event {
	dataType := r.DataType
	if dataType == "" {
		dataType = "UNKNOWN"
	}
	quality := r.Quality
	if quality == "" {
		quality = QualityGood
	}
	return Event{
		Source: source, TagName: r.Name, Address: r.Address,
		DataType: dataType, ValueAsString: r.Value,
		Timestamp: timestamp.UTC(), Quality: quality,
	}
}
