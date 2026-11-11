package contract

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestJavaContractFields(t *testing.T) {
	value := "42"
	event := FromReading("plc-simulator-1", Reading{
		Name: "temperature", Address: "%DB90.DBW0:INT", DataType: "Integer", Value: &value,
	}, time.Date(2026, 11, 11, 16, 30, 0, 123000000, time.UTC))
	b, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatal(err)
	}
	keys := []string{"source", "tagName", "address", "dataType", "valueAsString", "timestamp", "quality"}
	if len(decoded) != len(keys) {
		t.Fatalf("expected 7 keys, got %v", decoded)
	}
	for _, key := range keys {
		if _, exists := decoded[key]; !exists {
			t.Fatalf("missing %s", key)
		}
	}
	if decoded["quality"] != "GOOD" || decoded["valueAsString"] != "42" || decoded["dataType"] != "Integer" {
		t.Fatalf("wrong contract: %s", b)
	}
	expected := map[string]any{
		"source": "plc-simulator-1", "tagName": "temperature", "address": "%DB90.DBW0:INT",
		"dataType": "Integer", "valueAsString": "42", "timestamp": "2026-11-11T16:30:00.123Z", "quality": "GOOD",
	}
	if !reflect.DeepEqual(decoded, expected) {
		t.Fatalf("got %v; want %v", decoded, expected)
	}
}

func TestNullIsJsonNull(t *testing.T) {
	b, err := json.Marshal(FromReading("source", Reading{Name: "n", Address: "a"}, time.Unix(0, 0)))
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]any
	if err := json.Unmarshal(b, &obj); err != nil {
		t.Fatal(err)
	}
	if obj["valueAsString"] != nil || obj["dataType"] != "UNKNOWN" {
		t.Fatalf("wrong null semantics: %s", b)
	}
}
