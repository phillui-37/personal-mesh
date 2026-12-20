package logagent

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/config"
)

const (
	defaultPollIntervalMS   = 5000
	defaultBatchSize        = 100
	defaultHTTPTimeoutMS    = 10000
	defaultMaxSpoolBytes    = 8 << 20 // 8 MiB bounded local spool
	defaultMaxReadBytesTick = 256 << 10
	defaultInitialTailBytes = 64 << 10
	minSpoolBytes           = 64 << 10
	maxSpoolBytes           = 128 << 20
)

var safeComponentRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// Config configures one opt-in per-device log worker. Each device owns its own
// allowlisted component->file mapping, local checkpoints, and bounded offline spool.
type Config struct {
	Enabled          bool              `json:"enabled,omitempty"`
	ServerURL        string            `json:"server_url,omitempty"`
	AuthTokenEnv     string            `json:"auth_token_env,omitempty"`
	DeviceID         string            `json:"device_id,omitempty"`
	StateDir         string            `json:"state_dir,omitempty"`
	Sources          map[string]string `json:"sources,omitempty"`
	MinLevel         string            `json:"min_level,omitempty"`
	PollIntervalMS   int               `json:"poll_interval_ms,omitempty"`
	BatchSize        int               `json:"batch_size,omitempty"`
	HTTPTimeoutMS    int               `json:"http_timeout_ms,omitempty"`
	MaxSpoolBytes    int64             `json:"max_spool_bytes,omitempty"`
	MaxReadBytesTick int64             `json:"max_read_bytes_per_tick,omitempty"`
	StartAtEnd       bool              `json:"start_at_end,omitempty"`
}

// LoadConfig loads and validates a standalone per-device log-worker JSON config.
func LoadConfig(path string) (Config, error) {
	cfg, err := config.LoadStrictJSON[Config](path)
	if err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(true); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ApplyDefaults populates safe positive defaults while keeping Enabled false (opt-in).
func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.MinLevel) == "" {
		c.MinLevel = "info"
	}
	if c.PollIntervalMS <= 0 {
		c.PollIntervalMS = defaultPollIntervalMS
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultBatchSize
	}
	if c.HTTPTimeoutMS <= 0 {
		c.HTTPTimeoutMS = defaultHTTPTimeoutMS
	}
	if c.MaxSpoolBytes <= 0 {
		c.MaxSpoolBytes = defaultMaxSpoolBytes
	}
	if c.MaxReadBytesTick <= 0 {
		c.MaxReadBytesTick = defaultMaxReadBytesTick
	}
}

// Validate checks bounds and safety invariants. When requireStandalone is true
// (standalone CLI mode), server_url, auth_token_env, device_id, and state_dir are required.
func (c Config) Validate(requireStandalone bool) error {
	if !c.Enabled && !requireStandalone {
		return nil
	}
	if strings.TrimSpace(c.MinLevel) != "" {
		if _, err := assistant.ParseLogLevel(c.MinLevel); err != nil {
			return fmt.Errorf("log_agent.min_level: %w", err)
		}
	}
	if c.PollIntervalMS < 200 || c.PollIntervalMS > 300000 {
		return errors.New("log_agent.poll_interval_ms must be between 200 and 300000")
	}
	if c.BatchSize < 1 || c.BatchSize > 500 {
		return errors.New("log_agent.batch_size must be between 1 and 500")
	}
	if c.HTTPTimeoutMS < 500 || c.HTTPTimeoutMS > 120000 {
		return errors.New("log_agent.http_timeout_ms must be between 500 and 120000")
	}
	if c.MaxSpoolBytes < minSpoolBytes || c.MaxSpoolBytes > maxSpoolBytes {
		return errors.New("log_agent.max_spool_bytes must be between 65536 and 134217728")
	}
	if c.MaxReadBytesTick < 4096 || c.MaxReadBytesTick > 16<<20 {
		return errors.New("log_agent.max_read_bytes_per_tick must be between 4096 and 16777216")
	}
	if rawURL := strings.TrimSpace(c.ServerURL); rawURL != "" {
		u, err := url.Parse(rawURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return errors.New("log_agent.server_url must be an absolute http or https URL")
		}
		if u.Scheme == "http" && !isLoopbackHost(u.Hostname()) {
			return errors.New("non-loopback log_agent.server_url must use https")
		}
	} else if requireStandalone {
		return errors.New("log_agent.server_url is required")
	}
	if requireStandalone {
		if strings.TrimSpace(c.DeviceID) == "" {
			return errors.New("log_agent.device_id is required")
		}
		if strings.TrimSpace(c.StateDir) == "" {
			return errors.New("log_agent.state_dir is required")
		}
		if strings.TrimSpace(c.AuthTokenEnv) == "" {
			return errors.New("log_agent.auth_token_env is required")
		}
	}
	for comp, path := range c.Sources {
		normComp := strings.ToLower(strings.TrimSpace(comp))
		if !safeComponentRe.MatchString(normComp) || strings.Contains(normComp, "..") {
			return fmt.Errorf("log_agent.sources key %q must be a safe component name", comp)
		}
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("log_agent.sources[%q] path must not be empty", comp)
		}
	}
	return nil
}

func (c Config) PollInterval() time.Duration {
	if c.PollIntervalMS <= 0 {
		return defaultPollIntervalMS * time.Millisecond
	}
	return time.Duration(c.PollIntervalMS) * time.Millisecond
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
