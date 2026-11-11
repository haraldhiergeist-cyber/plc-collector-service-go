package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAndValidate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	content := `{"source":"s7-001","connectionString":"s7://192.0.2.1","pollInterval":"100ms","readTimeout":"2s","vectorURL":"http://localhost:8080/","tags":[{"name":"a","address":"%DB90.DBW0:INT"}]}`
	if err := os.WriteFile(p, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.PendingCycles != 256 || c.HTTPListen != ":8081" {
		t.Fatalf("defaults missing: %+v", c)
	}
	c.PollInterval = "10ms"
	if err := c.Validate(); err == nil {
		t.Fatal("expected validation error for 10ms")
	}
}

func TestDuplicateTag(t *testing.T) {
	c := Config{Source: "s", ConnectionString: "s7://192.0.2.10", PollInterval: "100ms", ReadTimeout: "1s", VectorURL: "http://localhost:8080", HTTPListen: ":8080", PendingCycles: 5, Tags: []Tag{{Name: "x", Address: "%DB1.DBW0:INT"}, {Name: "x", Address: "%DB1.DBW2:INT"}}}
	if err := c.Validate(); err == nil {
		t.Fatal("duplicate tag accepted")
	}
}
