package edge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/open-personal-ai/framework/adapters/guards"
	"github.com/open-personal-ai/framework/internal/hub"
	"github.com/open-personal-ai/framework/pkg/config"
	"github.com/open-personal-ai/framework/pkg/contracts"
)

const (
	DefaultRouterListenAddr    = "127.0.0.1:14000"
	DefaultHeartbeatIntervalMs = 10000
	DefaultCacheGraceSeconds   = 300
	maxGuardDurationMs         = int64(math.MaxInt64 / int64(time.Millisecond))
)

// Config defines strict JSON configuration for model-edge.
type Config struct {
	NodeID                  string                    `json:"node_id"`
	LANGroup                string                    `json:"lan_group,omitempty"`
	LANEndpoint             string                    `json:"lan_endpoint,omitempty"`
	RelayEndpoint           string                    `json:"relay_endpoint,omitempty"`
	HubURL                  string                    `json:"hub_url,omitempty"`
	RouterListenAddr        string                    `json:"router_listen_addr,omitempty"`
	AllowNonLoopbackRouter  bool                      `json:"allow_non_loopback_router,omitempty"`
	IngressListenAddr       string                    `json:"ingress_listen_addr,omitempty"`
	AllowNonLoopbackIngress bool                      `json:"allow_non_loopback_ingress,omitempty"`
	RequireIngressAuth      *bool                     `json:"require_ingress_auth,omitempty"`
	IngressAllowedModels    IngressModelAllowlist     `json:"ingress_allowed_models,omitzero"`
	LocalBackendURL         string                    `json:"local_backend_url,omitempty"`
	AllowNonLoopbackBackend bool                      `json:"allow_non_loopback_backend,omitempty"`
	ClusterTokenEnv         string                    `json:"cluster_token_env,omitempty"`
	ClusterPreviousTokenEnv string                    `json:"cluster_previous_token_env,omitempty"`
	IngressTLS              *config.TLSConfig         `json:"ingress_tls,omitempty"`
	ClientTLS               *config.TLSConfig         `json:"client_tls,omitempty"`
	AllowInsecureLANHTTP    bool                      `json:"allow_insecure_lan_http,omitempty"`
	MaxInflight             int                       `json:"max_inflight,omitempty"`
	TTLSeconds              int                       `json:"ttl_seconds,omitempty"`
	HeartbeatIntervalMs     int                       `json:"heartbeat_interval_ms,omitempty"`
	CacheGraceSeconds       int                       `json:"cache_grace_seconds,omitempty"`
	CacheFile               string                    `json:"cache_file,omitempty"`
	ConnectTimeoutMs        int                       `json:"connect_timeout_ms,omitempty"`
	TTFTTimeoutMs           int                       `json:"ttft_timeout_ms,omitempty"`
	IdleStreamTimeoutMs     int                       `json:"idle_stream_timeout_ms,omitempty"`
	Models                  []contracts.ModelInfo     `json:"models,omitempty"`
	Pools                   map[string]hub.PoolConfig `json:"pools,omitempty"`
	Guard                   GuardConfig               `json:"guard,omitempty"`
	LogLevel                string                    `json:"log_level,omitempty"`
}

// IngressModelAllowlist is unrestricted when nil and denies all models when empty.
type IngressModelAllowlist []string

func (a *IngressModelAllowlist) UnmarshalJSON(data []byte) error {
	var elements []json.RawMessage
	if err := json.Unmarshal(data, &elements); err != nil {
		return errors.New("ingress_allowed_models must be an array of model ID strings")
	}
	if elements == nil {
		return errors.New("ingress_allowed_models cannot be null")
	}
	models := make(IngressModelAllowlist, len(elements))
	for i, elem := range elements {
		if len(elem) < 2 || elem[0] != '"' {
			return fmt.Errorf("ingress_allowed_models must be an array of model ID strings (element %d is not a string)", i)
		}
		if !validIngressModelUnicode(elem) {
			return fmt.Errorf("ingress_allowed_models[%d] contains invalid Unicode", i)
		}
		if err := json.Unmarshal(elem, &models[i]); err != nil {
			return fmt.Errorf("ingress_allowed_models[%d]: %w", i, err)
		}
	}
	if err := models.validate(); err != nil {
		return err
	}
	*a = models
	return nil
}

func (a IngressModelAllowlist) validate() error {
	seen := make(map[string]struct{}, len(a))
	for i, model := range a {
		if model == "" || strings.TrimSpace(model) != model {
			return fmt.Errorf("ingress_allowed_models[%d] must be a non-empty model ID string without leading or trailing whitespace", i)
		}
		if _, ok := seen[model]; ok {
			return fmt.Errorf("ingress_allowed_models[%d] duplicates an earlier model ID", i)
		}
		seen[model] = struct{}{}
	}
	return nil
}

// GuardConfig selects and configures the node's local admission guard.
type GuardConfig struct {
	Type                string   `json:"type,omitempty"` // "", "static", "file", "process"
	State               string   `json:"state,omitempty"`
	Reason              string   `json:"reason,omitempty"`
	FilePath            string   `json:"file_path,omitempty"`
	BlockedProcesses    []string `json:"blocked_processes,omitempty"`
	BusyReason          string   `json:"busy_reason,omitempty"`
	FailClosedOnMissing *bool    `json:"fail_closed_on_missing,omitempty"`
	MissingReason       string   `json:"missing_reason,omitempty"`
	MaxAgeMs            *int     `json:"max_age_ms,omitempty"`
	MaxFutureSkewMs     *int     `json:"max_future_skew_ms,omitempty"`
	filePathPresent      bool
	missingReasonPresent bool
}

func (g *GuardConfig) UnmarshalJSON(data []byte) error {
	return g.unmarshalObject(data, make(map[string]struct{}))
}

func (g *GuardConfig) unmarshalObject(data []byte, seenPolicy map[string]struct{}) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	next := *g
	dec := json.NewDecoder(bytes.NewReader(data))
	token, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '{' {
		return errors.New("guard must be a JSON object")
	}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("guard object key must be a string")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return err
		}
		var field string
		switch {
		case strings.EqualFold(key, "type"):
			field = "type"
		case strings.EqualFold(key, "state"):
			field = "state"
		case strings.EqualFold(key, "reason"):
			field = "reason"
		case strings.EqualFold(key, "file_path"):
			field = "file_path"
		case strings.EqualFold(key, "fail_closed_on_missing"):
			field = "fail_closed_on_missing"
		case strings.EqualFold(key, "missing_reason"):
			field = "missing_reason"
		case strings.EqualFold(key, "max_age_ms"):
			field = "max_age_ms"
		case strings.EqualFold(key, "max_future_skew_ms"):
			field = "max_future_skew_ms"
		case strings.EqualFold(key, "blocked_processes"):
			field = "blocked_processes"
		case strings.EqualFold(key, "busy_reason"):
			field = "busy_reason"
		default:
			return fmt.Errorf("unknown guard field %q", key)
		}
		if _, dup := seenPolicy[field]; dup {
			return fmt.Errorf("duplicate guard field %q", key)
		}
		seenPolicy[field] = struct{}{}

		switch field {
		case "type":
			err = json.Unmarshal(raw, &next.Type)
		case "state":
			err = json.Unmarshal(raw, &next.State)
		case "reason":
			err = json.Unmarshal(raw, &next.Reason)
		case "file_path":
			next.filePathPresent = true
			err = json.Unmarshal(raw, &next.FilePath)
		case "missing_reason":
			next.missingReasonPresent = true
			err = json.Unmarshal(raw, &next.MissingReason)
		case "blocked_processes":
			err = json.Unmarshal(raw, &next.BlockedProcesses)
		case "busy_reason":
			err = json.Unmarshal(raw, &next.BusyReason)
		case "fail_closed_on_missing":
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return fmt.Errorf("%s cannot be null", key)
			}
			var value bool
			if err = json.Unmarshal(raw, &value); err == nil {
				next.FailClosedOnMissing = &value
			}
		case "max_age_ms":
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return fmt.Errorf("%s cannot be null", key)
			}
			var value int
			if err = json.Unmarshal(raw, &value); err == nil {
				next.MaxAgeMs = &value
			}
		case "max_future_skew_ms":
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return fmt.Errorf("%s cannot be null", key)
			}
			var value int
			if err = json.Unmarshal(raw, &value); err == nil {
				next.MaxFutureSkewMs = &value
			}
		}
		if err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if len(bytes.TrimSpace(data[dec.InputOffset():])) != 0 {
		return errors.New("unexpected trailing JSON value")
	}
	*g = next
	return nil
}

// ResolvedSecrets holds runtime tokens loaded via file-first secret injection.
type ResolvedSecrets struct {
	ClusterToken         string
	PreviousClusterToken string
}

// All returns non-empty secrets for redacting logger registration.
func (s ResolvedSecrets) All() []string {
	out := make([]string, 0, 2)
	if s.ClusterToken != "" {
		out = append(out, s.ClusterToken)
	}
	if s.PreviousClusterToken != "" {
		out = append(out, s.PreviousClusterToken)
	}
	return out
}

// LoadConfig reads and strictly validates edge JSON configuration from disk.
func LoadConfig(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return DecodeConfig(raw)
}

// DecodeConfig decodes and strictly validates edge JSON configuration from bytes.
func DecodeConfig(raw []byte) (Config, error) {
	if err := validateSingleDocumentGuardPolicies(raw); err != nil {
		return Config{}, err
	}
	cfg, err := config.DecodeStrictJSON[Config](raw)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func validateSingleDocumentGuardPolicies(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	token, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '{' {
		return errors.New("config must be a JSON object")
	}
	docSeenPolicy := make(map[string]struct{})
	const allowlistKey = "ingress_allowed_models"
	seenAllowlist := false
	for dec.More() {
		token, err = dec.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("config object key must be a string")
		}
		if strings.EqualFold(key, allowlistKey) {
			if key != allowlistKey {
				return fmt.Errorf("config key %q must be spelled %q", key, allowlistKey)
			}
			if seenAllowlist {
				return fmt.Errorf("duplicate config key %q", allowlistKey)
			}
			seenAllowlist = true
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return err
		}
		if strings.EqualFold(key, "guard") {
			var scratchGuard GuardConfig
			if err := scratchGuard.unmarshalObject(value, docSeenPolicy); err != nil {
				return err
			}
		}
	}
	if _, err := dec.Token(); err != nil {
		return err
	}
	if len(bytes.TrimSpace(raw[dec.InputOffset():])) != 0 {
		return errors.New("unexpected trailing JSON value")
	}
	return nil
}

// EffectiveRouterAddr returns the configured router listen address or the default 127.0.0.1:14000.
func (c Config) EffectiveRouterAddr() string {
	if strings.TrimSpace(c.RouterListenAddr) == "" {
		return DefaultRouterListenAddr
	}
	return strings.TrimSpace(c.RouterListenAddr)
}

// IngressAuthRequired reports whether bearer authentication is required on the LAN ingress guard shim.
func (c Config) IngressAuthRequired() bool {
	if c.RequireIngressAuth == nil {
		return true
	}
	return *c.RequireIngressAuth
}

// EffectiveMaxInflight returns the local node concurrency limit (defaults to 1).
func (c Config) EffectiveMaxInflight() int {
	if c.MaxInflight <= 0 {
		return 1
	}
	return c.MaxInflight
}

// EffectiveTTLSeconds returns the advertised heartbeat TTL (defaults to 30s).
func (c Config) EffectiveTTLSeconds() int {
	if c.TTLSeconds <= 0 {
		return hub.DefaultNodeTTLSeconds
	}
	return c.TTLSeconds
}

// HeartbeatInterval returns the periodic heartbeat and directory sync interval.
func (c Config) HeartbeatInterval() time.Duration {
	ms := c.HeartbeatIntervalMs
	if ms <= 0 {
		ms = DefaultHeartbeatIntervalMs
	}
	return time.Duration(ms) * time.Millisecond
}

// CacheGrace returns how long cached same-LAN peers remain usable while the hub is unreachable.
func (c Config) CacheGrace() time.Duration {
	sec := c.CacheGraceSeconds
	if sec <= 0 {
		sec = DefaultCacheGraceSeconds
	}
	return time.Duration(sec) * time.Second
}

// ConnectTimeout returns the short TCP connect timeout for LAN probing and failover.
func (c Config) ConnectTimeout() time.Duration {
	ms := c.ConnectTimeoutMs
	if ms <= 0 {
		ms = hub.DefaultConnectTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// TTFTTimeout returns the cold-load response header timeout.
func (c Config) TTFTTimeout() time.Duration {
	ms := c.TTFTTimeoutMs
	if ms <= 0 {
		ms = hub.DefaultTTFTTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// IdleStreamTimeout returns the maximum idle gap allowed between SSE chunks.
func (c Config) IdleStreamTimeout() time.Duration {
	ms := c.IdleStreamTimeoutMs
	if ms <= 0 {
		ms = hub.DefaultIdleStreamTimeoutMs
	}
	return time.Duration(ms) * time.Millisecond
}

// Validate checks bind addresses, loopback backend invariant, URLs, guard settings, and pool namespaces.
func (c Config) Validate() error {
	if err := c.IngressAllowedModels.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.NodeID) == "" {
		return errors.New("node_id is required")
	}
	if err := config.ValidateBindAddr(c.EffectiveRouterAddr(), c.AllowNonLoopbackRouter); err != nil {
		return fmt.Errorf("router_listen_addr: %w", err)
	}
	if strings.TrimSpace(c.IngressListenAddr) != "" {
		if err := config.ValidateBindAddr(c.IngressListenAddr, c.AllowNonLoopbackIngress); err != nil {
			return fmt.Errorf("ingress_listen_addr: %w", err)
		}
	}
	if strings.TrimSpace(c.HubURL) != "" {
		if err := hub.ValidateHTTPURL(c.HubURL); err != nil {
			return fmt.Errorf("hub_url: %w", err)
		}
		if !c.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(c.HubURL) {
			return errors.New("hub_url: non-loopback cleartext HTTP requires allow_insecure_lan_http: true")
		}
	}
	if strings.TrimSpace(c.LANEndpoint) != "" {
		if err := hub.ValidateHTTPURL(c.LANEndpoint); err != nil {
			return fmt.Errorf("lan_endpoint: %w", err)
		}
		if !c.AllowInsecureLANHTTP && !hub.IsSecureOrLoopbackHTTP(c.LANEndpoint) {
			return errors.New("lan_endpoint: non-loopback cleartext HTTP requires allow_insecure_lan_http: true")
		}
	}
	if strings.TrimSpace(c.RelayEndpoint) != "" {
		if err := hub.ValidateHTTPURL(c.RelayEndpoint); err != nil {
			return fmt.Errorf("relay_endpoint: %w", err)
		}
	}
	if strings.TrimSpace(c.LocalBackendURL) != "" {
		if err := validateBackendURL(c.LocalBackendURL, c.AllowNonLoopbackBackend); err != nil {
			return fmt.Errorf("local_backend_url: %w", err)
		}
	}
	if c.MaxInflight < 0 || c.TTLSeconds < 0 || c.HeartbeatIntervalMs < 0 || c.CacheGraceSeconds < 0 ||
		c.ConnectTimeoutMs < 0 || c.TTFTTimeoutMs < 0 || c.IdleStreamTimeoutMs < 0 {
		return errors.New("numeric limits and timeouts must be non-negative")
	}
	if err := hub.ValidatePools(c.Pools, nil); err != nil {
		return err
	}
	if err := c.Guard.Validate(); err != nil {
		return fmt.Errorf("guard: %w", err)
	}
	if _, err := hub.ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	if err := c.IngressTLS.ValidateServer(); err != nil {
		return fmt.Errorf("ingress_tls: %w", err)
	}
	if err := c.ClientTLS.ValidateClient(); err != nil {
		return fmt.Errorf("client_tls: %w", err)
	}
	if strings.TrimSpace(c.IngressListenAddr) != "" && config.ValidateBindAddr(c.IngressListenAddr, false) != nil && !c.IngressTLS.ServerEnabled() && !c.AllowInsecureLANHTTP {
		return errors.New("non-loopback ingress requires ingress_tls or allow_insecure_lan_http: true")
	}
	if err := validatePreviousTokenEnv(c.ClusterPreviousTokenEnv); err != nil {
		return err
	}
	return nil
}

var tokenEnvNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validatePreviousTokenEnv(name string) error {
	if name != "" && !tokenEnvNamePattern.MatchString(name) {
		return errors.New("cluster_previous_token_env must match [A-Za-z_][A-Za-z0-9_]*")
	}
	return nil
}

func validateBackendURL(rawURL string, allowNonLoopback bool) error {
	if err := hub.ValidateHTTPURL(rawURL); err != nil {
		return err
	}
	if allowNonLoopback {
		return nil
	}
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return err
	}
	host := u.Hostname()
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("raw local inference backend %q must be loopback unless allow_non_loopback_backend is true", rawURL)
	}
	return nil
}

// Validate checks GuardConfig fields.
func (g GuardConfig) Validate() error {
	guardType := strings.ToLower(strings.TrimSpace(g.Type))
	if guardType != "file" && (g.filePathPresent || g.FilePath != "" || g.FailClosedOnMissing != nil || g.missingReasonPresent || g.MissingReason != "" || g.MaxAgeMs != nil || g.MaxFutureSkewMs != nil) {
		return errors.New("file guard options require type file")
	}
	switch guardType {
	case "", "static":
		return nil
	case "file":
		if strings.TrimSpace(g.FilePath) == "" {
			return errors.New("file_path is required for file guard")
		}
		if g.MaxAgeMs != nil && (int64(*g.MaxAgeMs) < 0 || int64(*g.MaxAgeMs) > maxGuardDurationMs) {
			return errors.New("max_age_ms must be non-negative and within time.Duration range")
		}
		if g.MaxFutureSkewMs != nil {
			if int64(*g.MaxFutureSkewMs) < 0 || int64(*g.MaxFutureSkewMs) > maxGuardDurationMs {
				return errors.New("max_future_skew_ms must be non-negative and within time.Duration range")
			}
			if g.MaxAgeMs == nil || *g.MaxAgeMs <= 0 {
				return errors.New("max_future_skew_ms requires positive max_age_ms")
			}
		}
		return nil
	case "process":
		return nil
	default:
		return fmt.Errorf("unsupported guard type %q", g.Type)
	}
}

// BuildGuard instantiates a guards.Guard from GuardConfig.
func (g GuardConfig) BuildGuard() (guards.Guard, error) {
	return g.BuildGuardWithClock(nil)
}

func (g GuardConfig) BuildGuardWithClock(now func() time.Time) (guards.Guard, error) {
	if err := g.Validate(); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(g.Type)) {
	case "", "static":
		st := contracts.GuardReady
		if strings.TrimSpace(g.State) != "" {
			st = contracts.GuardState(strings.ToLower(strings.TrimSpace(g.State)))
		}
		return guards.NewStaticGuard(st, g.Reason).WithClock(now), nil
	case "file":
		opts := make([]guards.FileGuardOption, 0, 5)
		if now != nil {
			opts = append(opts, guards.WithFileClock(now))
		}
		if g.FailClosedOnMissing != nil && *g.FailClosedOnMissing {
			opts = append(opts, guards.WithFailClosedOnMissing(g.MissingReason))
		}
		if g.MaxAgeMs != nil && *g.MaxAgeMs > 0 {
			opts = append(opts, guards.WithMaxAge(time.Duration(*g.MaxAgeMs)*time.Millisecond))
		}
		if g.MaxFutureSkewMs != nil {
			opts = append(opts, guards.WithMaxFutureSkew(time.Duration(*g.MaxFutureSkewMs)*time.Millisecond))
		}
		return guards.NewFileGuard(g.FilePath, opts...), nil
	case "process":
		opts := []guards.ProcessGuardOption{guards.WithBusyReason(g.BusyReason)}
		if now != nil {
			opts = append(opts, guards.WithProcessClock(now))
		}
		return guards.NewProcessGuard(g.BlockedProcesses, opts...), nil
	default:
		return nil, fmt.Errorf("unsupported guard type %q", g.Type)
	}
}

// ResolveSecrets loads the cluster bearer token via file-first secret injection.
func (c Config) ResolveSecrets() (ResolvedSecrets, error) {
	envKey := strings.TrimSpace(c.ClusterTokenEnv)
	if envKey == "" {
		envKey = hub.DefaultClusterTokenEnv
	}
	token, err := hub.ResolveClusterToken(envKey, false)
	if err != nil {
		return ResolvedSecrets{}, err
	}
	if token == "" && envKey == hub.DefaultClusterTokenEnv {
		token, err = hub.ResolveClusterToken(hub.FallbackHubTokenEnv, false)
		if err != nil {
			return ResolvedSecrets{}, err
		}
	}
	needToken := (c.IngressListenAddr != "" && c.IngressAuthRequired()) || strings.TrimSpace(c.HubURL) != ""
	if needToken && token == "" {
		return ResolvedSecrets{}, fmt.Errorf("required cluster secret %s (or %s_FILE / %s) is not set", envKey, envKey, hub.FallbackHubTokenEnv)
	}
	secrets := ResolvedSecrets{ClusterToken: token}
	if err := validatePreviousTokenEnv(c.ClusterPreviousTokenEnv); err != nil {
		return ResolvedSecrets{}, err
	}
	if c.ClusterPreviousTokenEnv != "" {
		previousToken, err := hub.ResolveClusterToken(c.ClusterPreviousTokenEnv, false)
		if err != nil {
			return ResolvedSecrets{}, err
		}
		secrets.PreviousClusterToken = previousToken
	}
	return secrets, nil
}
