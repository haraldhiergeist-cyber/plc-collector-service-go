package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"strings"
	"time"
)

type Tag struct {
	Name         string `json:"name"`
	Address      string `json:"address"`
	JavaDataType string `json:"javaDataType,omitempty"`
}

type Config struct {
	Active            bool            `json:"active"`
	Source            string          `json:"source"`
	ConnectionString  string          `json:"connectionString"`
	PollInterval      string          `json:"pollInterval"`
	ReadTimeout       string          `json:"readTimeout"`
	VectorURL         string          `json:"vectorURL"`
	VectorFallbackURL string          `json:"vectorFallbackURL,omitempty"`
	HTTPListen        string          `json:"httpListen"`
	PendingCycles     int             `json:"pendingCycles"`
	Tags              []Tag           `json:"tags"`
	ChangeDetection   ChangeDetection `json:"changeDetection"`
	Heartbeat         Heartbeat       `json:"heartbeat"`
}

type ChangeDetection struct {
	Enabled  bool    `json:"enabled"`
	Deadband float64 `json:"deadband,omitempty"`
}

type Heartbeat struct {
	Enabled  bool   `json:"enabled"`
	Interval string `json:"interval"`
}

func Load(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, err
	}
	defer f.Close()
	c := Config{Active: true, ChangeDetection: ChangeDetection{Enabled: true}}
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, fmt.Errorf("decode configuration: %w", err)
	}
	var trailing any
	if err := d.Decode(&trailing); err != io.EOF {
		if err == nil {
			return c, errors.New("configuration contains a second JSON value")
		}
		return c, fmt.Errorf("invalid trailing content: %w", err)
	}
	if c.PollInterval == "" {
		c.PollInterval = "1s"
	}
	if c.ReadTimeout == "" {
		c.ReadTimeout = "5s"
	}
	if c.HTTPListen == "" {
		c.HTTPListen = ":8081"
	}
	if c.PendingCycles == 0 {
		c.PendingCycles = 256
	}
	if c.Heartbeat.Interval == "" {
		c.Heartbeat.Interval = "5s"
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.Source) == "" {
		return errors.New("source is required")
	}
	if strings.TrimSpace(c.ConnectionString) == "" {
		return errors.New("connectionString is required")
	}
	uri, err := url.Parse(c.ConnectionString)
	if err != nil || uri.Host == "" {
		return errors.New("connectionString must be a valid PLC4X URI")
	}
	switch uri.Scheme {
	case "s7", "modbus-tcp", "eip", "logix":
	default:
		return fmt.Errorf("unsupported driver %q (v0 supports s7, modbus-tcp, eip, logix)", uri.Scheme)
	}
	poll, err := time.ParseDuration(c.PollInterval)
	if err != nil || poll < 50*time.Millisecond {
		return errors.New("pollInterval must be at least 50ms")
	}
	timeout, err := time.ParseDuration(c.ReadTimeout)
	if err != nil || timeout <= 0 {
		return errors.New("readTimeout must be a positive duration")
	}
	if c.PendingCycles < 1 || c.PendingCycles > 100000 {
		return errors.New("pendingCycles must be between 1 and 100000")
	}
	if deadband := c.ChangeDetection.Deadband; deadband < 0 || math.IsNaN(deadband) || math.IsInf(deadband, 0) {
		return errors.New("changeDetection.deadband must be finite and non-negative")
	}
	if c.HeartbeatDuration() <= 0 {
		return errors.New("heartbeat.interval must be a positive duration")
	}
	if err := validateHTTP(c.VectorURL); err != nil {
		return fmt.Errorf("vectorURL: %w", err)
	}
	if c.VectorFallbackURL != "" {
		if err := validateHTTP(c.VectorFallbackURL); err != nil {
			return fmt.Errorf("vectorFallbackURL: %w", err)
		}
	}
	if c.HTTPListen == "" {
		return errors.New("httpListen is required")
	}
	if len(c.Tags) == 0 {
		return errors.New("at least one tag is required")
	}
	unique := make(map[string]bool)
	for _, t := range c.Tags {
		if t.Name == "" || t.Address == "" {
			return errors.New("tag name and address must not be empty")
		}
		if unique[t.Name] {
			return fmt.Errorf("duplicate tag name: %s", t.Name)
		}
		unique[t.Name] = true
	}
	return nil
}

func validateHTTP(v string) error {
	parsed, err := url.Parse(v)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("must be an http(s) URL with host")
	}
	return nil
}

func (c Config) PollDuration() time.Duration { d, _ := time.ParseDuration(c.PollInterval); return d }
func (c Config) ReadDuration() time.Duration { d, _ := time.ParseDuration(c.ReadTimeout); return d }

func (c Config) HeartbeatDuration() time.Duration {
	if c.Heartbeat.Interval == "" {
		return 5 * time.Second
	}
	d, _ := time.ParseDuration(c.Heartbeat.Interval)
	return d
}
