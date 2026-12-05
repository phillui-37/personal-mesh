package hub

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const (
	DefaultNodeTTLSeconds      = 30
	DefaultConnectTimeoutMs    = 1500
	DefaultTTFTTimeoutMs       = 60000
	DefaultIdleStreamTimeoutMs = 30000
	DefaultClusterTokenEnv     = "HUB_CLUSTER_TOKEN"
	DefaultClientTokenEnv      = "HUB_CLIENT_TOKEN"
	FallbackHubTokenEnv        = "HUB_TOKEN"
)

// Config defines strict JSON configuration for model-hub.
type Config struct {
	ListenAddr          string                   `json:"listen_addr"`
	AllowNonLoopback    bool                     `json:"allow_non_loopback,omitempty"`
	NodeTTLSeconds      int                      `json:"node_ttl_seconds,omitempty"`
	ConnectTimeoutMs    int                      `json:"connect_timeout_ms,omitempty"`
	TTFTTimeoutMs           int                      `json:"ttft_timeout_ms,omitempty"`
	IdleStreamTimeoutMs     int                      `json:"idle_stream_timeout_ms,omitempty"`
	ClusterTokenEnv         string                   `json:"cluster_token_env,omitempty"`
	ClusterPreviousTokenEnv string                   `json:"cluster_previous_token_env,omitempty"`
	ClientTokenEnv          string                   `json:"client_token_env,omitempty"`
	RequireAuth             *bool                    `json:"require_auth,omitempty"`
	Pools                   map[string]PoolConfig    `json:"pools,omitempty"`
	CloudProviders          map[string]CloudProvider `json:"cloud_providers,omitempty"`
	LogLevel                string                   `json:"log_level,omitempty"`
	TLS                     *config.TLSConfig        `json:"tls,omitempty"`
	ClientTLS               *config.TLSConfig        `json:"client_tls,omitempty"`
	AllowInsecureRelayHTTP  bool                     `json:"allow_insecure_relay_http,omitempty"`
}

var tokenEnvNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// PoolConfig defines ordered local and/or cloud routing targets for a named pool.
type PoolConfig struct {
	Nodes        []PoolTarget `json:"nodes,omitempty"`
	CloudTargets []PoolTarget `json:"cloud_targets,omitempty"`
}

// PoolTarget identifies one candidate target inside a routing pool.
type PoolTarget struct {
	NodeID   string `json:"node_id,omitempty"`
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model"`
}

// CloudProvider configures an explicit remote OpenAI-compatible upstream.
type CloudProvider struct {
	BaseURL   string `json:"base_url"`
	APIKeyEnv string `json:"api_key_env,omitempty"`
}

// ResolvedSecrets holds runtime secrets loaded from files or env vars (never from JSON config or CLI flags).
type ResolvedSecrets struct {
	ClusterToken         string
	PreviousClusterToken string
	ClientToken          string
	CloudAPIKeys         map[string]string
}

// All returns all non-empty secret literals for registration with the redacting logger.
func (s ResolvedSecrets) All() []string {
	out := make([]string, 0, 2+len(s.CloudAPIKeys))
	if s.ClusterToken != "" {
		out = append(out, s.ClusterToken)
	}
	if s.PreviousClusterToken != "" {
		out = append(out, s.PreviousClusterToken)
	}
	if s.ClientToken != "" {
		out = append(out, s.ClientToken)
	}
	for _, v := range s.CloudAPIKeys {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

// LoadConfig loads and validates strict JSON hub configuration from disk.
func LoadConfig(path string) (Config, error) {
	cfg, err := config.LoadStrictJSON[Config](path)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// DecodeConfig decodes and validates strict JSON hub configuration from bytes.
func DecodeConfig(raw []byte) (Config, error) {
	cfg, err := config.DecodeStrictJSON[Config](raw)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// AuthRequired reports whether bearer authentication is enforced (defaults to true).
func (c Config) AuthRequired() bool {
	if c.RequireAuth == nil {
		return true
	}
	return *c.RequireAuth
}

// NodeTTL returns the configured heartbeat TTL duration.
func (c Config) NodeTTL() time.Duration {
	sec := c.NodeTTLSeconds
	if sec <= 0 {
		sec = DefaultNodeTTLSeconds
	}
	return time.Duration(sec) * time.Second
}

// ConnectTimeout returns the short TCP connect / probe timeout.
func (c Config) ConnectTimeout() time.Duration {
	ms := c.ConnectTimeoutMs
	if ms <= 0 {
		ms = DefaultConnectTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// TTFTTimeout returns the cold-load time-to-first-byte response header timeout.
func (c Config) TTFTTimeout() time.Duration {
	ms := c.TTFTTimeoutMs
	if ms <= 0 {
		ms = DefaultTTFTTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// IdleStreamTimeout returns the maximum idle gap allowed between SSE stream chunks.
func (c Config) IdleStreamTimeout() time.Duration {
	ms := c.IdleStreamTimeoutMs
	if ms <= 0 {
		ms = DefaultIdleStreamTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// Validate checks bind address rules, timeout bounds, cloud provider URLs, and namespace invariants.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("listen_addr is required")
	}
	if err := config.ValidateBindAddr(c.ListenAddr, c.AllowNonLoopback); err != nil {
		return err
	}
	if c.NodeTTLSeconds < 0 || c.ConnectTimeoutMs < 0 || c.TTFTTimeoutMs < 0 || c.IdleStreamTimeoutMs < 0 {
		return errors.New("timeouts and ttl must be non-negative")
	}
	for name, prov := range c.CloudProviders {
		if strings.TrimSpace(name) == "" {
			return errors.New("cloud provider name cannot be empty")
		}
		if err := ValidateHTTPURL(prov.BaseURL); err != nil {
			return fmt.Errorf("cloud_providers.%s.base_url: %w", name, err)
		}
		if !IsSecureOrLoopbackHTTP(prov.BaseURL) {
			return fmt.Errorf("cloud_providers.%s.base_url: non-loopback cleartext HTTP is forbidden", name)
		}
	}
	if err := ValidatePools(c.Pools, c.CloudProviders); err != nil {
		return err
	}
	if _, err := ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	if err := c.TLS.ValidateServer(); err != nil {
		return fmt.Errorf("tls: %w", err)
	}
	if err := c.ClientTLS.ValidateClient(); err != nil {
		return fmt.Errorf("client_tls: %w", err)
	}
	if err := validateOptionalTokenEnv(c.ClusterPreviousTokenEnv); err != nil {
		return fmt.Errorf("cluster_previous_token_env: %w", err)
	}
	return nil
}

func validateOptionalTokenEnv(name string) error {
	if name != "" && !tokenEnvNamePattern.MatchString(name) {
		return errors.New("environment variable name must match [A-Za-z_][A-Za-z0-9_]*")
	}
	return nil
}

// ResolveClusterToken reads and validates a cluster token using file-first injection.
func ResolveClusterToken(envKey string, required bool) (string, error) {
	if path := os.Getenv(envKey + "_FILE"); path != "" {
		return ReadClusterTokenFile(path)
	}
	token := os.Getenv(envKey)
	if token != "" {
		if err := ValidateClusterToken(token); err != nil {
			return "", fmt.Errorf("%s: %w", envKey, err)
		}
		return token, nil
	}
	if required {
		return "", fmt.Errorf("required cluster secret %s (or %s_FILE) is not set", envKey, envKey)
	}
	return "", nil
}

// ValidatePools enforces explicit pool namespace boundaries including the pool/local-* hard invariant.
func ValidatePools(pools map[string]PoolConfig, cloudProviders map[string]CloudProvider) error {
	for name, pool := range pools {
		switch {
		case strings.HasPrefix(name, contracts.PoolLocalPrefix):
			if len(pool.CloudTargets) > 0 {
				return fmt.Errorf("pool %q violates local-only invariant: cloud_targets are forbidden in pool/local-*", name)
			}
			for i, t := range pool.Nodes {
				if strings.TrimSpace(t.Model) == "" {
					return fmt.Errorf("pool %q nodes[%d]: model is required", name, i)
				}
				if strings.TrimSpace(t.Provider) != "" {
					return fmt.Errorf("pool %q nodes[%d]: cloud provider is forbidden in pool/local-*", name, i)
				}
			}
		case strings.HasPrefix(name, contracts.PoolCloudPrefix):
			if len(pool.Nodes) > 0 {
				return fmt.Errorf("pool %q violates cloud-only namespace: local nodes are forbidden in pool/cloud-*", name)
			}
			for i, t := range pool.CloudTargets {
				if err := validateCloudTarget(name, i, t, cloudProviders); err != nil {
					return err
				}
			}
		case strings.HasPrefix(name, contracts.PoolHybridPrefix):
			for i, t := range pool.Nodes {
				if strings.TrimSpace(t.Model) == "" {
					return fmt.Errorf("pool %q nodes[%d]: model is required", name, i)
				}
			}
			for i, t := range pool.CloudTargets {
				if err := validateCloudTarget(name, i, t, cloudProviders); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("pool %q must start with %q, %q, or %q", name, contracts.PoolLocalPrefix, contracts.PoolCloudPrefix, contracts.PoolHybridPrefix)
		}
	}
	return nil
}

func validateCloudTarget(poolName string, idx int, t PoolTarget, providers map[string]CloudProvider) error {
	if strings.TrimSpace(t.Provider) == "" {
		return fmt.Errorf("pool %q cloud_targets[%d]: provider is required", poolName, idx)
	}
	if strings.TrimSpace(t.Model) == "" {
		return fmt.Errorf("pool %q cloud_targets[%d]: model is required", poolName, idx)
	}
	if providers != nil {
		if _, ok := providers[t.Provider]; !ok {
			return fmt.Errorf("pool %q cloud_targets[%d]: unknown cloud provider %q", poolName, idx, t.Provider)
		}
	}
	return nil
}

// ResolveSecrets loads hub tokens and cloud provider API keys via file-first secret injection.
func (c Config) ResolveSecrets() (ResolvedSecrets, error) {
	secrets := ResolvedSecrets{
		CloudAPIKeys: make(map[string]string, len(c.CloudProviders)),
	}

	clusterEnv := strings.TrimSpace(c.ClusterTokenEnv)
	if clusterEnv == "" {
		clusterEnv = DefaultClusterTokenEnv
	}
	clusterToken, err := ResolveClusterToken(clusterEnv, false)
	if err != nil {
		return ResolvedSecrets{}, err
	}
	if clusterToken == "" && clusterEnv == DefaultClusterTokenEnv {
		clusterToken, err = ResolveClusterToken(FallbackHubTokenEnv, false)
		if err != nil {
			return ResolvedSecrets{}, err
		}
	}
	if c.AuthRequired() && clusterToken == "" {
		return ResolvedSecrets{}, fmt.Errorf("required cluster secret %s (or %s_FILE / %s) is not set", clusterEnv, clusterEnv, FallbackHubTokenEnv)
	}
	secrets.ClusterToken = clusterToken
	if err := validateOptionalTokenEnv(c.ClusterPreviousTokenEnv); err != nil {
		return ResolvedSecrets{}, err
	}
	if c.ClusterPreviousTokenEnv != "" {
		previousToken, err := ResolveClusterToken(c.ClusterPreviousTokenEnv, false)
		if err != nil {
			return ResolvedSecrets{}, err
		}
		secrets.PreviousClusterToken = previousToken
	}

	clientEnv := strings.TrimSpace(c.ClientTokenEnv)
	if clientEnv == "" {
		clientEnv = DefaultClientTokenEnv
	}
	clientToken, err := config.ResolveSecret(clientEnv, false)
	if err != nil {
		return ResolvedSecrets{}, err
	}
	secrets.ClientToken = clientToken

	for name, prov := range c.CloudProviders {
		if strings.TrimSpace(prov.APIKeyEnv) == "" {
			continue
		}
		key, err := config.ResolveSecret(prov.APIKeyEnv, true)
		if err != nil {
			return ResolvedSecrets{}, fmt.Errorf("cloud provider %q: %w", name, err)
		}
		secrets.CloudAPIKeys[name] = key
	}

	return secrets, nil
}

// IsSecureOrLoopbackHTTP reports whether a URL is HTTPS or loopback-only HTTP.
func IsSecureOrLoopbackHTTP(rawURL string) bool {
	if err := ValidateHTTPURL(rawURL); err != nil {
		return false
	}
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	if strings.EqualFold(u.Hostname(), "localhost") {
		return true
	}
	ip := net.ParseIP(u.Hostname())
	return ip != nil && ip.IsLoopback()
}

// ValidateHTTPURL validates that rawURL is a syntactically valid http or https URL with a host.
func ValidateHTTPURL(rawURL string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("invalid url %q: %w", rawURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("url %q must use http or https with non-empty host", rawURL)
	}
	return nil
}

// ParseLogLevel parses an optional slog level string ("debug", "info", "warn", "error").
func ParseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid log_level %q", raw)
	}
}
