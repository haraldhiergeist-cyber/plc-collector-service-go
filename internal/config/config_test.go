package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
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
	if !c.ChangeDetection.Enabled || c.ChangeDetection.Deadband != 0 ||
		c.Heartbeat.Enabled || c.HeartbeatDuration() != 5*time.Second {
		t.Fatalf("wrong change detection or heartbeat defaults: %+v", c)
	}
	c.PollInterval = "10ms"
	if err := c.Validate(); err == nil {
		t.Fatal("expected validation error for 10ms")
	}
}

func TestLoadChangeDetectionAndHeartbeatOptions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options string
		valid   bool
	}{
		{"explicit options", `"changeDetection":{"enabled":false,"deadband":0.5},"heartbeat":{"enabled":true,"interval":"750ms"}`, true},
		{"negative deadband", `"changeDetection":{"deadband":-0.1}`, false},
		{"zero interval", `"heartbeat":{"interval":"0s"}`, false},
		{"invalid interval", `"heartbeat":{"interval":"later"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.json")
			content := `{"source":"s","connectionString":"s7://192.0.2.1","vectorURL":"http://localhost:8080","tags":[{"name":"a","address":"%DB90.DBW0:INT"}],` + tc.options + "}"
			if err := os.WriteFile(p, []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if !tc.valid {
				if err == nil {
					t.Fatal("expected a validation error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.ChangeDetection.Enabled || c.ChangeDetection.Deadband != 0.5 ||
				!c.Heartbeat.Enabled || c.HeartbeatDuration() != 750*time.Millisecond {
				t.Fatalf("wrong explicit options: %+v", c)
			}
		})
	}
}

func TestDuplicateTag(t *testing.T) {
	c := Config{Source: "s", ConnectionString: "s7://192.0.2.10", PollInterval: "100ms", ReadTimeout: "1s", VectorURL: "http://localhost:8080", HTTPListen: ":8080", PendingCycles: 5, Tags: []Tag{{Name: "x", Address: "%DB1.DBW0:INT"}, {Name: "x", Address: "%DB1.DBW2:INT"}}}
	if err := c.Validate(); err == nil {
		t.Fatal("duplicate tag accepted")
	}
}
