package companion

import (
	"errors"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/logagent"
	"github.com/phillui-37/personal-mesh/pkg/config"
)

type Config struct {
	ListenAddr       string           `json:"listen_addr"`
	AllowNonLoopback bool             `json:"allow_non_loopback,omitempty"`
	ServerURL        string           `json:"server_url"`
	AuthTokenEnv     string           `json:"auth_token_env,omitempty"`
	OwnerID          string           `json:"owner_id"`
	DeviceID         string           `json:"device_id"`
	Actor            string           `json:"actor,omitempty"`
	StateDir         string           `json:"state_dir"`
	SyncIntervalMS   int              `json:"sync_interval_ms,omitempty"`
	HTTPTimeoutMS    int              `json:"http_timeout_ms,omitempty"`
	LogLevel         string           `json:"log_level,omitempty"`
	LogAgent         *logagent.Config `json:"log_agent,omitempty"`
}

// LoadConfig applies defaults and validates strict JSON without resolving secrets.
func LoadConfig(path string) (Config, error) {
	cfg, err := config.LoadStrictJSON[Config](path)
	if err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.ListenAddr) == "" {
		c.ListenAddr = "127.0.0.1:18090"
	}
	if strings.TrimSpace(c.AuthTokenEnv) == "" {
		c.AuthTokenEnv = "COMPANION_AUTH_TOKEN"
	}
	if strings.TrimSpace(c.Actor) == "" {
		c.Actor = "user"
	}
	if c.SyncIntervalMS <= 0 {
		c.SyncIntervalMS = 5000
	}
	if c.HTTPTimeoutMS <= 0 {
		c.HTTPTimeoutMS = 10000
	}
	if strings.TrimSpace(c.LogLevel) == "" {
		c.LogLevel = "info"
	}
	if c.LogAgent != nil {
		if strings.TrimSpace(c.LogAgent.ServerURL) == "" {
			c.LogAgent.ServerURL = c.ServerURL
		}
		if strings.TrimSpace(c.LogAgent.DeviceID) == "" {
			c.LogAgent.DeviceID = c.DeviceID
		}
		if strings.TrimSpace(c.LogAgent.StateDir) == "" {
			c.LogAgent.StateDir = c.StateDir
		}
		c.LogAgent.ApplyDefaults()
	}
}

func (c Config) Validate() error {
	if c.AllowNonLoopback {
		return errors.New("companiond must bind to loopback; allow_non_loopback is not supported")
	}
	if err := config.ValidateBindAddr(c.ListenAddr, false); err != nil {
		return err
	}
	required := map[string]string{
		"server_url": c.ServerURL,
		"owner_id":   c.OwnerID,
		"device_id":  c.DeviceID,
		"state_dir":  c.StateDir,
	}
	for key, value := range required {
		if strings.TrimSpace(value) == "" {
			return errors.New(key + " is required")
		}
	}
	u, err := url.Parse(c.ServerURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return errors.New("server_url must be an absolute http or https URL with a hostname")
	}
	if u.Scheme == "http" && !isLoopbackHostname(u.Hostname()) {
		return errors.New("non-loopback server_url must use https")
	}
	if c.SyncIntervalMS <= 0 || c.HTTPTimeoutMS <= 0 {
		return errors.New("sync_interval_ms and http_timeout_ms must be positive")
	}
	if _, err := assistant.ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	if c.LogAgent != nil {
		if err := c.LogAgent.Validate(false); err != nil {
			return err
		}
	}
	return nil
}

func isLoopbackHostname(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

func (c Config) SyncInterval() time.Duration {
	return time.Duration(c.SyncIntervalMS) * time.Millisecond
}
