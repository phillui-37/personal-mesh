package assistant

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type PersonaDreamDigestConfig struct {
	Enabled        bool   `json:"enabled,omitempty"`
	OwnerID        string `json:"owner_id,omitempty"`
	TelegramChatID string `json:"telegram_chat_id,omitempty"`
	StateDir       string `json:"-"`
}

// CronJobConfig configures a scheduled signal emitted by assistant-core.
type CronJobConfig struct {
	Name            string          `json:"name"`
	IntervalSeconds int             `json:"interval_seconds"`
	Enabled         *bool           `json:"enabled,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
}

// IsEnabled reports whether the cron job is active (nil defaults to true).
func (j CronJobConfig) IsEnabled() bool {
	return j.Enabled == nil || *j.Enabled
}

// RoutineDAGAllowlist distinguishes an omitted legacy policy from an explicit
// empty list (deny all). Never silently interpret JSON null as a legacy policy.
type RoutineDAGAllowlist []string

func (a *RoutineDAGAllowlist) UnmarshalJSON(data []byte) error {
	var dags []string
	if err := json.Unmarshal(data, &dags); err != nil || dags == nil {
		return errors.New("consumers.routine_allowed_dags must be an array of DAG names")
	}
	*a = dags
	return nil
}

// ConsumerEndpoints configures optional downstream consumer adapters wired into assistant-core.
type ConsumerEndpoints struct {
	DaguBaseURL          string              `json:"dagu_base_url,omitempty"`
	DaguTokenEnv         string              `json:"dagu_token_env,omitempty"`
	DaguPollSeconds      int                 `json:"dagu_poll_seconds,omitempty"`
	RoutineDaguTokenEnv  string              `json:"routine_dagu_token_env,omitempty"`
	RoutineAllowedDAGs   RoutineDAGAllowlist `json:"routine_allowed_dags,omitzero"`
	ComfyUIBaseURL       string              `json:"comfyui_base_url,omitempty"`
	ComfyUIGuardURL      string              `json:"comfyui_guard_url,omitempty"`
	ComfyUIWorkerID      string              `json:"comfyui_worker_id,omitempty"`
	ComfyUITokenEnv      string              `json:"comfyui_token_env,omitempty"`
	TelegramAPIBase      string              `json:"telegram_api_base,omitempty"`
	TelegramTokenEnv     string              `json:"telegram_token_env,omitempty"`
	ReplyEmailWebhookURL string              `json:"reply_email_webhook_url,omitempty"`
	ReplyEmailWebhookEnv string              `json:"reply_email_webhook_token_env,omitempty"`
	ReplyWebhookURL      string              `json:"reply_webhook_url,omitempty"`
	ReplyWebhookEnv      string              `json:"reply_webhook_token_env,omitempty"`
	QuietHoursStart      string              `json:"quiet_hours_start,omitempty"`
	QuietHoursEnd        string              `json:"quiet_hours_end,omitempty"`
	QuietHoursTimezone   string              `json:"quiet_hours_timezone,omitempty"`
}

// ProactiveApprovalsConfig controls proactive approval outreach (scoped to self-evolve proposals and GitHub approvals).
type ProactiveApprovalsConfig struct {
	GitHubEnabled        *bool  `json:"github_enabled,omitempty"`
	SelfEvolveEnabled    *bool  `json:"self_evolve_enabled,omitempty"`
	SelfEvolveDigestTime string `json:"self_evolve_digest_time,omitempty"` // HH:MM local time (default "09:00")
	ApprovalTTLHours     int    `json:"approval_ttl_hours,omitempty"`      // 1..168 (default 24)
	ReminderHours        *int   `json:"reminder_hours,omitempty"`          // 0..72 (nil defaults to 4; 0 disables reminder)
	UrgentBypassQuiet    *bool  `json:"urgent_bypass_quiet,omitempty"`
}

func (c ProactiveApprovalsConfig) IsGitHubEnabled() bool {
	return c.GitHubEnabled == nil || *c.GitHubEnabled
}

func (c ProactiveApprovalsConfig) IsSelfEvolveEnabled() bool {
	return c.SelfEvolveEnabled == nil || *c.SelfEvolveEnabled
}

func (c ProactiveApprovalsConfig) IsUrgentBypassQuiet() bool {
	return c.UrgentBypassQuiet == nil || *c.UrgentBypassQuiet
}

func (c ProactiveApprovalsConfig) EffectiveReminderHours() int {
	if c.ReminderHours == nil {
		return 4
	}
	return *c.ReminderHours
}

// ProactiveChatConfig controls proactive hybrid companion chat outreach.
type ProactiveChatConfig struct {
	Enabled                 bool   `json:"enabled,omitempty"`
	Model                   string `json:"model,omitempty"`                     // empty = triage_model
	DailyCap                int    `json:"daily_cap,omitempty"`                 // 1..6 (default 2)
	MinIdleMinutes          int    `json:"min_idle_minutes,omitempty"`          // 15..1440 (default 180)
	MinGapHours             int    `json:"min_gap_hours,omitempty"`             // 1..48 (default 4)
	MaxJitterMins           *int   `json:"max_jitter_mins,omitempty"`           // 0..120 (nil defaults to 25)
	MaxUnanswered           int    `json:"max_unanswered,omitempty"`            // 1..5 (default 1)
	UnansweredCooldownHours *int   `json:"unanswered_cooldown_hours,omitempty"` // 0..168 (nil defaults to 48; 0 = strict stop until reply)
	EvalBackoffMinutes      *int   `json:"eval_backoff_minutes,omitempty"`      // 10..360 (nil defaults to 60)
	TriggerOpenThread       *bool  `json:"trigger_open_thread,omitempty"`       // nil defaults to true
	TriggerInfoSources      *bool  `json:"trigger_info_sources,omitempty"`      // nil defaults to true
	TriggerDiaryFollowup    *bool  `json:"trigger_diary_followup,omitempty"`    // nil defaults to true
	TriggerAmbient          *bool  `json:"trigger_ambient,omitempty"`           // nil defaults to true
	AllowStickers           *bool  `json:"allow_stickers,omitempty"`            // nil defaults to true
}

func (c ProactiveChatConfig) EffectiveMaxJitterMins() int {
	if c.MaxJitterMins == nil {
		return 25
	}
	return *c.MaxJitterMins
}

func (c ProactiveChatConfig) EffectiveUnansweredCooldownHours() int {
	if c.UnansweredCooldownHours == nil {
		return 48
	}
	return *c.UnansweredCooldownHours
}

func (c ProactiveChatConfig) EffectiveEvalBackoffMinutes() int {
	if c.EvalBackoffMinutes == nil {
		return 60
	}
	return *c.EvalBackoffMinutes
}

func (c ProactiveChatConfig) IsTriggerOpenThread() bool {
	return c.TriggerOpenThread == nil || *c.TriggerOpenThread
}

func (c ProactiveChatConfig) IsTriggerInfoSources() bool {
	return c.TriggerInfoSources == nil || *c.TriggerInfoSources
}

func (c ProactiveChatConfig) IsTriggerDiaryFollowup() bool {
	return c.TriggerDiaryFollowup == nil || *c.TriggerDiaryFollowup
}

func (c ProactiveChatConfig) IsTriggerAmbient() bool {
	return c.TriggerAmbient == nil || *c.TriggerAmbient
}

func (c ProactiveChatConfig) IsAllowStickers() bool {
	return c.AllowStickers == nil || *c.AllowStickers
}

// TelegramReactionsConfig controls bidirectional Telegram emoji reaction handling.
type TelegramReactionsConfig struct {
	InboundEnabled  *bool `json:"inbound_enabled,omitempty"`
	OutboundEnabled *bool `json:"outbound_enabled,omitempty"`
}

func (c TelegramReactionsConfig) IsInboundEnabled() bool {
	return c.InboundEnabled == nil || *c.InboundEnabled
}

func (c TelegramReactionsConfig) IsOutboundEnabled() bool {
	return c.OutboundEnabled == nil || *c.OutboundEnabled
}

// ProactiveConfig configures channel delivery priority, proactive approvals, proactive chat, and Telegram reactions.
type ProactiveConfig struct {
	ControlTowerDigestTime string                   `json:"control_tower_digest_time,omitempty"` // HH:MM local time, disabled when omitted
	ChannelOrder           []string                 `json:"channel_order,omitempty"`             // default ["telegram", "web"]; "web" locked last
	Timezone               string                   `json:"timezone,omitempty"`                  // IANA timezone; falls back to consumers.quiet_hours_timezone then UTC
	TelegramChatID         string                   `json:"telegram_chat_id,omitempty"`
	Approvals              ProactiveApprovalsConfig `json:"approvals,omitempty"`
	Chat                   ProactiveChatConfig      `json:"chat,omitempty"`
	TelegramReactions      TelegramReactionsConfig  `json:"telegram_reactions,omitempty"`
}

// EffectiveTimezone returns the effective IANA timezone name for proactive scheduling and quiet hours.
func (p ProactiveConfig) EffectiveTimezone(consumers ConsumerEndpoints) string {
	if tz := strings.TrimSpace(p.Timezone); tz != "" {
		return tz
	}
	if tz := strings.TrimSpace(consumers.QuietHoursTimezone); tz != "" {
		return tz
	}
	return "UTC"
}

type DeviceTokenConfig struct {
	contracts.DeviceProfile
	DeviceID     string            `json:"device_id"`
	OwnerID      string            `json:"owner_id"`
	TokenEnv     string            `json:"token_env"`
	Role         string            `json:"role,omitempty"`
	CodeWorker   bool              `json:"code_worker,omitempty"`
	WorkerLabels map[string]string `json:"worker_labels,omitempty"` // Dagu labels used to match selectors during detach.
}

// TelegramPollerConfig configures outbound-only Telegram Bot API long-polling.
type TelegramPollerConfig struct {
	Enabled            bool    `json:"enabled,omitempty"`
	APIBase            string  `json:"api_base,omitempty"`
	TokenEnv           string  `json:"token_env,omitempty"`
	AccountID          string  `json:"account_id,omitempty"`
	AllowedUserIDs     []int64 `json:"allowed_user_ids,omitempty"`
	PollTimeoutSeconds int     `json:"poll_timeout_seconds,omitempty"`
}

// GitHubReleaseDAGConfig maps a published GitHub Release on an exact repository to a Dagu DAG
// (for example, triggering a self-hosted signing/publishing pipeline without storing signing keys on GitHub).
type GitHubReleaseDAGConfig struct {
	DAG           string            `json:"dag"`
	ExtraParams   map[string]string `json:"extra_params,omitempty"`
	TrustedActors []string          `json:"trusted_actors,omitempty"`
}

// GitHubWebhookConfig configures fail-closed HMAC-SHA256 GitHub webhook ingress into Lane 2.
type GitHubWebhookConfig struct {
	PublicURL             string                            `json:"public_url,omitempty"`
	Enabled               bool                              `json:"enabled,omitempty"`
	SecretEnv             string                            `json:"secret_env,omitempty"`
	AllowedRepos          []string                          `json:"allowed_repos,omitempty"`
	AllowedEvents         []string                          `json:"allowed_events,omitempty"`
	ReleaseDAGs           map[string]GitHubReleaseDAGConfig `json:"release_dags,omitempty"`
	HoldAllNonOwnerIssues bool                              `json:"hold_all_non_owner_issues,omitempty"`
}

// GitHubPublisherConfig configures the approval-bound deterministic GitHub REST action publisher.
type GitHubPublisherConfig struct {
	Enabled      bool     `json:"enabled,omitempty"`
	APIBase      string   `json:"api_base,omitempty"`
	TokenEnv     string   `json:"token_env,omitempty"`
	AllowedRepos []string `json:"allowed_repos,omitempty"`
}

// InfoSourcesConfig configures personal information source crawling (Blog/RSS + X)
// into the shared memory ledger.
type InfoSourcesConfig struct {
	Enabled           bool     `json:"enabled,omitempty"`
	SourcesFile       string   `json:"sources_file,omitempty"`
	XBearerTokenEnv   string   `json:"x_bearer_token_env,omitempty"`
	XFeedBaseURL      string   `json:"x_feed_base_url,omitempty"`
	XFeedFallbackURLs []string `json:"x_feed_fallback_urls,omitempty"`
	XAPIBaseURL       string   `json:"x_api_base_url,omitempty"`
	OwnerID           string   `json:"owner_id,omitempty"`
	DefaultScope      string   `json:"default_scope,omitempty"`
	MaxItemsPerSource int      `json:"max_items_per_source,omitempty"`
}

// WebSearchConfig configures the optional read-only Lane 1 web_search skill
// backed by Magpie's local gateway CLI (`magpie tool web_search --json`).
type WebSearchConfig struct {
	Enabled        bool   `json:"enabled,omitempty"`
	Provider       string `json:"provider,omitempty"`         // "magpie_cli" (default)
	MagpieBin      string `json:"magpie_bin,omitempty"`       // path to magpie binary (default "magpie")
	GatewayURL     string `json:"gateway_url,omitempty"`      // optional MAGPIE_GATEWAY override (defaults to model_hub_url)
	DefaultCount   int    `json:"default_count,omitempty"`    // 1..10 (default 4)
	TimeoutSeconds int    `json:"timeout_seconds,omitempty"`  // 1..30 (default 15)
	MaxResultBytes int    `json:"max_result_bytes,omitempty"` // 256..12000 (default 4000)
}

// VisionConfig configures inbound image/sticker recognition via an ordered model
// fallback chain (e.g. primary local Mac Ollama Qwen4 -> fallback group/workhorse).
type VisionConfig struct {
	Enabled        bool     `json:"enabled,omitempty"`
	Models         []string `json:"models,omitempty"`           // ordered fallback chain (defaults to ["group/workhorse"])
	TimeoutSeconds int      `json:"timeout_seconds,omitempty"`  // per-model attempt timeout 1..45 (default 15)
	MaxImageBytes  int      `json:"max_image_bytes,omitempty"`  // download cap 1024..10485760 (default 4 MiB)
	MaxOutputBytes int      `json:"max_output_bytes,omitempty"` // description cap 256..6000 (default 2000)
}

// ImageGenConfig configures async Lane 2 image generation with ComfyUI primary (B)
// and Magpie CLI fallback (A) when the primary GPU worker is offline or gaming-guarded.
type ImageGenConfig struct {
	Enabled             bool   `json:"enabled,omitempty"`
	ComfyUIGatewayURL   string `json:"comfyui_gateway_url,omitempty"`
	ComfyUIURL          string `json:"comfyui_url,omitempty"`
	ComfyUIGuardURL     string `json:"comfyui_guard_url,omitempty"`
	ComfyUITokenEnv     string `json:"comfyui_token_env,omitempty"`
	ComfyUIWorkflow     string `json:"comfyui_workflow_file,omitempty"`
	MagpieFallback      bool   `json:"magpie_fallback,omitempty"`
	MagpieBin           string `json:"magpie_bin,omitempty"`
	MagpieGatewayURL    string `json:"magpie_gateway_url,omitempty"`
	MagpieModel         string `json:"magpie_model,omitempty"`
	MagpieFallbackModel string `json:"magpie_fallback_model,omitempty"`
	TimeoutSeconds      int    `json:"timeout_seconds,omitempty"`
}

// MemoryRetrievalConfig tunes recency decay weighting for memory grep/BM25/RRF retrieval.
type MemoryRetrievalConfig struct {
	DecayHalfLifeDays float64 `json:"decay_half_life_days,omitempty"` // 7..365 (default 45)
	DecayFloor        float64 `json:"decay_floor,omitempty"`          // 0.1..1.0 (default 0.35)
}

func (c MemoryRetrievalConfig) EffectiveDecayHalfLifeDays() float64 {
	hl, _ := ClampMemoryDecayParams(c.DecayHalfLifeDays, c.DecayFloor)
	return hl
}

func (c MemoryRetrievalConfig) EffectiveDecayFloor() float64 {
	_, fl := ClampMemoryDecayParams(c.DecayHalfLifeDays, c.DecayFloor)
	return fl
}

// MemoryTagsConfig controls reuse-first assistant auto-tagging and per-owner active tag cap.
type MemoryTagsConfig struct {
	AssistantAutoTag *bool `json:"assistant_auto_tag,omitempty"` // nil defaults to true
	MaxActiveTags    int   `json:"max_active_tags,omitempty"`    // 20..1000 (default 200)
}

func (c MemoryTagsConfig) IsAssistantAutoTag() bool {
	return c.AssistantAutoTag == nil || *c.AssistantAutoTag
}

func (c MemoryTagsConfig) EffectiveMaxActiveTags() int {
	if c.MaxActiveTags <= 0 {
		return DefaultMaxActiveMemoryTags
	}
	if c.MaxActiveTags < 20 {
		return 20
	}
	if c.MaxActiveTags > 1000 {
		return 1000
	}
	return c.MaxActiveTags
}

// Config defines strict fail-fast configuration for assistant-core.
type Config struct {
	ListenAddr              string                   `json:"listen_addr"`
	AllowNonLoopback        bool                     `json:"allow_non_loopback,omitempty"`
	AuthTokenEnv            string                   `json:"auth_token_env,omitempty"`
	ModelHubURL             string                   `json:"model_hub_url"`
	ModelHubTokenEnv        string                   `json:"model_hub_token_env,omitempty"`
	DreamModel              string                   `json:"dream_model,omitempty"`
	DreamMinIntervalSeconds int                      `json:"dream_min_interval_seconds,omitempty"`
	DreamMinSignals         int                      `json:"dream_min_signals,omitempty"`
	DefaultModel            string                   `json:"default_model,omitempty"`
	TriageModel             string                   `json:"triage_model,omitempty"`
	FallbackModel           string                   `json:"fallback_model,omitempty"`
	DeepModel               string                   `json:"deep_model,omitempty"`
	IssueGuardModels        []string                 `json:"issue_guard_models,omitempty"`
	MemoryDisabled          bool                     `json:"memory_disabled,omitempty"`
	PersonaDisabled         bool                     `json:"persona_disabled,omitempty"`
	DiaryDisabled           bool                     `json:"diary_disabled,omitempty"`
	PersonaFile             string                   `json:"persona_file,omitempty"`
	TwoLaneEnabled          bool                     `json:"two_lane_enabled,omitempty"`
	TelegramPoller          TelegramPollerConfig     `json:"telegram_poller,omitempty"`
	GitHubWebhook           GitHubWebhookConfig      `json:"github_webhook,omitempty"`
	GitHubPublisher         GitHubPublisherConfig    `json:"github_publisher,omitempty"`
	InfoSources             InfoSourcesConfig        `json:"info_sources,omitempty"`
	WebSearch               WebSearchConfig          `json:"web_search,omitempty"`
	Vision                  VisionConfig             `json:"vision,omitempty"`
	ImageGen                ImageGenConfig           `json:"image_gen,omitempty"`
	PersonaDigest           PersonaDreamDigestConfig `json:"persona_digest,omitempty"`
	Notifications           NotificationsConfig      `json:"notifications,omitempty"`
	Proactive               ProactiveConfig          `json:"proactive,omitempty"`
	MemoryRetrieval         MemoryRetrievalConfig    `json:"memory_retrieval,omitempty"`
	MemoryTags              MemoryTagsConfig         `json:"memory_tags,omitempty"`
	Cockpit                 CockpitConfig            `json:"cockpit,omitempty"`
	Housekeep               HousekeepConfig          `json:"housekeep,omitempty"`
	DatabaseURLEnv          string                   `json:"database_url_env,omitempty"`
	PollIntervalMS          int                      `json:"poll_interval_ms,omitempty"`
	DispatchIntervalMS      int                      `json:"dispatch_interval_ms,omitempty"`
	MaxOutboxAttempts       int                      `json:"max_outbox_attempts,omitempty"`
	LogLevel                string                   `json:"log_level,omitempty"`
	DebugLogBodies          bool                     `json:"debug_log_bodies,omitempty"`
	Consumers               ConsumerEndpoints        `json:"consumers,omitempty"`
	Calendar                CalendarConfig           `json:"calendar,omitempty"`
	CronJobs                []CronJobConfig          `json:"cron_jobs,omitempty"`
	DeviceTokens            []DeviceTokenConfig      `json:"device_tokens,omitempty"`
	StateDir                string                   `json:"state_dir,omitempty"`
	HandoffRoutes           []RoutePolicy            `json:"handoff_routes,omitempty"`
	DaguBaseURL             string                   `json:"dagu_base_url,omitempty"`
	DaguTokenEnv            string                   `json:"dagu_token_env,omitempty"`
	RouteProbeURLs          map[string]string        `json:"route_probe_urls,omitempty"`
	RouteProbeTokenEnvs     map[string]string        `json:"route_probe_token_envs,omitempty"`
	RoutineTickIntervalMs   int                      `json:"routine_tick_interval_ms,omitempty"`
}

// LoadConfig applies defaults and validates strict JSON without resolving secrets.
func LoadConfig(path string) (Config, error) {
	cfg, err := config.LoadStrictJSON[Config](path)
	if err != nil {
		return Config{}, err
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

// ApplyDefaults fills optional fields with safe defaults.
func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.ListenAddr) == "" {
		c.ListenAddr = "127.0.0.1:18080"
	}
	if strings.TrimSpace(c.AuthTokenEnv) == "" && len(c.DeviceTokens) == 0 {
		c.AuthTokenEnv = "ASSISTANT_AUTH_TOKEN"
	}
	if strings.TrimSpace(c.ModelHubTokenEnv) == "" {
		c.ModelHubTokenEnv = "HUB_TOKEN"
	}
	if strings.TrimSpace(c.DreamModel) == "" {
		c.DreamModel = "pool/local-strong"
	}
	if strings.TrimSpace(c.DefaultModel) == "" {
		c.DefaultModel = "pool/local-fast"
	}
	if strings.TrimSpace(c.TriageModel) == "" {
		c.TriageModel = c.DefaultModel
	}
	if strings.TrimSpace(c.DeepModel) == "" {
		c.DeepModel = c.DefaultModel
	}
	if c.PollIntervalMS <= 0 {
		c.PollIntervalMS = 500
	}
	if c.DispatchIntervalMS <= 0 {
		c.DispatchIntervalMS = 500
	}
	if c.MaxOutboxAttempts <= 0 {
		c.MaxOutboxAttempts = 5
	}
	if strings.TrimSpace(c.LogLevel) == "" {
		c.LogLevel = "info"
	}
	if c.WebSearch.Enabled {
		if strings.TrimSpace(c.WebSearch.Provider) == "" {
			c.WebSearch.Provider = "magpie_cli"
		}
		if strings.TrimSpace(c.WebSearch.MagpieBin) == "" {
			c.WebSearch.MagpieBin = "magpie"
		}
		if c.WebSearch.DefaultCount == 0 {
			c.WebSearch.DefaultCount = defaultWebSearchCount
		}
		if c.WebSearch.TimeoutSeconds == 0 {
			c.WebSearch.TimeoutSeconds = defaultWebSearchTimeout
		}
		if c.WebSearch.MaxResultBytes == 0 {
			c.WebSearch.MaxResultBytes = defaultWebSearchMaxBytes
		}
	}
	if c.Vision.Enabled {
		if len(c.Vision.Models) == 0 {
			c.Vision.Models = []string{"group/workhorse"}
		}
		if c.Vision.TimeoutSeconds == 0 {
			c.Vision.TimeoutSeconds = defaultVisionTimeoutSec
		}
		if c.Vision.MaxImageBytes == 0 {
			c.Vision.MaxImageBytes = defaultVisionMaxBytes
		}
		if c.Vision.MaxOutputBytes == 0 {
			c.Vision.MaxOutputBytes = defaultVisionOutputCap
		}
	}
	if c.ImageGen.Enabled {
		if strings.TrimSpace(c.ImageGen.MagpieBin) == "" {
			c.ImageGen.MagpieBin = "magpie"
		}
		if c.ImageGen.TimeoutSeconds == 0 {
			c.ImageGen.TimeoutSeconds = defaultImageGenTimeout
		}
	}
	if len(c.Proactive.ChannelOrder) == 0 {
		c.Proactive.ChannelOrder = []string{"telegram", "web"}
	}
	if strings.TrimSpace(c.Proactive.Approvals.SelfEvolveDigestTime) == "" {
		c.Proactive.Approvals.SelfEvolveDigestTime = "09:00"
	}
	if c.Proactive.Approvals.ApprovalTTLHours <= 0 {
		c.Proactive.Approvals.ApprovalTTLHours = 24
	}
	if c.Proactive.Chat.DailyCap <= 0 {
		c.Proactive.Chat.DailyCap = 2
	}
	if c.Proactive.Chat.MinIdleMinutes <= 0 {
		c.Proactive.Chat.MinIdleMinutes = 180
	}
	if c.Proactive.Chat.MinGapHours <= 0 {
		c.Proactive.Chat.MinGapHours = 4
	}
	if c.Proactive.Chat.MaxUnanswered <= 0 {
		c.Proactive.Chat.MaxUnanswered = 1
	}
	if c.MemoryRetrieval.DecayHalfLifeDays <= 0 {
		c.MemoryRetrieval.DecayHalfLifeDays = DefaultMemoryDecayHalfLifeDays
	}
	if c.MemoryRetrieval.DecayFloor <= 0 {
		c.MemoryRetrieval.DecayFloor = DefaultMemoryDecayFloor
	}
	if c.MemoryTags.MaxActiveTags <= 0 {
		c.MemoryTags.MaxActiveTags = DefaultMaxActiveMemoryTags
	}
}

// Validate verifies required configuration and enforces loopback-by-default binding.
func (c Config) Validate() error {
	if err := config.ValidateBindAddr(c.ListenAddr, c.AllowNonLoopback); err != nil {
		return err
	}
	if strings.TrimSpace(c.ModelHubURL) == "" {
		return errors.New("model_hub_url is required")
	}
	if _, err := ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	if fb := strings.TrimSpace(c.FallbackModel); fb != "" {
		if len(fb) > 128 || strings.ContainsAny(fb, " \t\r\n\x00;\"'`$") {
			return errors.New("fallback_model is invalid")
		}
	}
	if c.PollIntervalMS <= 0 {
		return errors.New("poll_interval_ms must be positive")
	}
	if c.DispatchIntervalMS <= 0 {
		return errors.New("dispatch_interval_ms must be positive")
	}
	if c.MaxOutboxAttempts <= 0 {
		return errors.New("max_outbox_attempts must be positive")
	}
	for i, job := range c.CronJobs {
		if strings.TrimSpace(job.Name) == "" {
			return fmt.Errorf("cron_jobs[%d].name is required", i)
		}
		if job.IntervalSeconds <= 0 {
			return fmt.Errorf("cron_jobs[%d].interval_seconds must be positive", i)
		}
	}
	for route, probeURL := range c.RouteProbeURLs {
		parsed, err := url.Parse(strings.TrimSpace(probeURL))
		if strings.TrimSpace(route) == "" || err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("route_probe_urls entry for %q requires a route and http:// or https:// URL", route)
		}
	}
	for route, env := range c.RouteProbeTokenEnvs {
		if strings.TrimSpace(route) == "" || strings.TrimSpace(env) == "" {
			return errors.New("route_probe_token_envs requires non-empty route keys and env names")
		}
	}
	deviceIDs := make(map[string]struct{}, len(c.DeviceTokens))
	tokenEnvs := make(map[string]struct{}, len(c.DeviceTokens))
	for i, deviceToken := range c.DeviceTokens {
		deviceID := strings.TrimSpace(deviceToken.DeviceID)
		ownerID := strings.TrimSpace(deviceToken.OwnerID)
		tokenEnv := strings.TrimSpace(deviceToken.TokenEnv)
		role := strings.TrimSpace(deviceToken.Role)
		if role != "" && role != "user" && role != "worker" && role != "dispatcher" && role != "verifier" && role != "scheduler" {
			return fmt.Errorf("device_tokens[%d].role is unsupported", i)
		}
		if deviceID == "" || ownerID == "" || tokenEnv == "" {
			return fmt.Errorf("device_tokens[%d] requires device_id, owner_id, and token_env", i)
		}
		if deviceID == "@routine" {
			return fmt.Errorf("device_tokens[%d].device_id is reserved", i)
		}
		if _, exists := deviceIDs[deviceID]; exists {
			return fmt.Errorf("device_tokens[%d].device_id duplicates another device_id", i)
		}
		if _, exists := tokenEnvs[tokenEnv]; exists {
			return fmt.Errorf("device_tokens[%d].token_env duplicates another token_env", i)
		}
		deviceIDs[deviceID] = struct{}{}
		tokenEnvs[tokenEnv] = struct{}{}
	}
	if c.TelegramPoller.Enabled {
		if strings.TrimSpace(c.TelegramPoller.TokenEnv) == "" && strings.TrimSpace(c.Consumers.TelegramTokenEnv) == "" {
			return errors.New("telegram_poller requires token_env or consumers.telegram_token_env")
		}
		if len(c.TelegramPoller.AllowedUserIDs) == 0 {
			return errors.New("telegram_poller requires at least one allowed_user_id")
		}
		for _, uid := range c.TelegramPoller.AllowedUserIDs {
			if uid <= 0 {
				return errors.New("telegram_poller.allowed_user_ids must be positive")
			}
		}
	}
	staticGitHubRequired := !c.Cockpit.Enabled || c.StateDir == ""
	if c.GitHubWebhook.Enabled {
		if strings.TrimSpace(c.GitHubWebhook.SecretEnv) == "" {
			return errors.New("github_webhook requires secret_env")
		}
		if len(c.GitHubWebhook.AllowedRepos) == 0 && staticGitHubRequired {
			return errors.New("github_webhook requires at least one allowed_repo")
		}
	}
	for repoKey, rcfg := range c.GitHubWebhook.ReleaseDAGs {
		rk := strings.TrimSpace(repoKey)
		parts := strings.Split(rk, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.Contains(rk, "*") || strings.Contains(rk, "..") {
			return fmt.Errorf("github_webhook.release_dags key %q must be an exact owner/repo slug", repoKey)
		}
		dagName := strings.TrimSpace(rcfg.DAG)
		if dagName == "" || strings.ContainsAny(dagName, " \t\r\n/\\;\"'`$") {
			return fmt.Errorf("github_webhook.release_dags[%q].dag is invalid", repoKey)
		}
		for k, v := range rcfg.ExtraParams {
			kk := strings.TrimSpace(k)
			if kk == "" || strings.ContainsAny(kk, " =\t\r\n;\"'`$") {
				return fmt.Errorf("github_webhook.release_dags[%q].extra_params key %q is invalid", repoKey, k)
			}
			if strings.ContainsAny(v, " \t\r\n;\"'`$") {
				return fmt.Errorf("github_webhook.release_dags[%q].extra_params[%q] contains unsafe characters", repoKey, k)
			}
		}
		for _, actor := range rcfg.TrustedActors {
			if !isSafeGitHubActor(actor) {
				return fmt.Errorf("github_webhook.release_dags[%q].trusted_actors entry %q is invalid", repoKey, actor)
			}
		}
	}
	if c.GitHubPublisher.Enabled {
		if strings.TrimSpace(c.GitHubPublisher.TokenEnv) == "" && staticGitHubRequired {
			return errors.New("github_publisher requires token_env")
		}
		if len(c.GitHubPublisher.AllowedRepos) == 0 && staticGitHubRequired {
			return errors.New("github_publisher requires at least one allowed_repo")
		}
	}
	if err := c.Notifications.Validate(); err != nil {
		return err
	}
	if err := c.Calendar.Validate(); err != nil {
		return err
	}
	for i, dag := range c.Consumers.RoutineAllowedDAGs {
		if !capabilityID.MatchString(dag) || !validCapabilityKey("dagu", "routine:"+dag) {
			return fmt.Errorf("consumers.routine_allowed_dags[%d] must be an exact DAG name", i)
		}
	}
	if tz := strings.TrimSpace(c.Consumers.QuietHoursTimezone); tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return fmt.Errorf("consumers.quiet_hours_timezone %q is invalid: %w", tz, err)
		}
	}
	if tz := strings.TrimSpace(c.Proactive.Timezone); tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return fmt.Errorf("proactive.timezone %q is invalid: %w", tz, err)
		}
	}
	if len(c.Proactive.ChannelOrder) > 0 {
		if _, err := ValidateProactiveChannelOrder(c.Proactive.ChannelOrder); err != nil {
			return fmt.Errorf("proactive.channel_order: %w", err)
		}
	}
	if dt := strings.TrimSpace(c.Proactive.Approvals.SelfEvolveDigestTime); dt != "" && !hhmmRe.MatchString(dt) {
		return errors.New("proactive.approvals.self_evolve_digest_time must be HH:MM (24-hour)")
	}
	if dt := strings.TrimSpace(c.Proactive.ControlTowerDigestTime); dt != "" && !hhmmRe.MatchString(dt) {
		return errors.New("proactive.control_tower_digest_time must be HH:MM (24-hour)")
	}
	if c.Proactive.Approvals.ApprovalTTLHours < 0 || c.Proactive.Approvals.ApprovalTTLHours > 168 {
		return errors.New("proactive.approvals.approval_ttl_hours must be between 1 and 168")
	}
	if c.Proactive.Approvals.ReminderHours != nil && (*c.Proactive.Approvals.ReminderHours < 0 || *c.Proactive.Approvals.ReminderHours > 72) {
		return errors.New("proactive.approvals.reminder_hours must be between 0 and 72")
	}
	if c.Proactive.Chat.DailyCap < 0 || c.Proactive.Chat.DailyCap > 10 {
		return errors.New("proactive.chat.daily_cap must be between 1 and 10")
	}
	if c.Proactive.Chat.MinIdleMinutes < 0 || c.Proactive.Chat.MinIdleMinutes > 1440 {
		return errors.New("proactive.chat.min_idle_minutes must be between 15 and 1440")
	}
	if c.Proactive.Chat.MinGapHours < 0 || c.Proactive.Chat.MinGapHours > 48 {
		return errors.New("proactive.chat.min_gap_hours must be between 1 and 48")
	}
	if c.Proactive.Chat.MaxJitterMins != nil && (*c.Proactive.Chat.MaxJitterMins < 0 || *c.Proactive.Chat.MaxJitterMins > 120) {
		return errors.New("proactive.chat.max_jitter_mins must be between 0 and 120")
	}
	if c.Proactive.Chat.MaxUnanswered < 0 || c.Proactive.Chat.MaxUnanswered > 5 {
		return errors.New("proactive.chat.max_unanswered must be between 1 and 5")
	}
	if c.Proactive.Chat.UnansweredCooldownHours != nil && (*c.Proactive.Chat.UnansweredCooldownHours < 0 || *c.Proactive.Chat.UnansweredCooldownHours > 168) {
		return errors.New("proactive.chat.unanswered_cooldown_hours must be between 0 and 168")
	}
	if c.Proactive.Chat.EvalBackoffMinutes != nil && (*c.Proactive.Chat.EvalBackoffMinutes < 10 || *c.Proactive.Chat.EvalBackoffMinutes > 360) {
		return errors.New("proactive.chat.eval_backoff_minutes must be between 10 and 360")
	}
	if cm := strings.TrimSpace(c.Proactive.Chat.Model); cm != "" {
		if len(cm) > 128 || strings.ContainsAny(cm, " \t\r\n\x00;\"'`$") {
			return errors.New("proactive.chat.model is invalid")
		}
	}
	if c.MemoryRetrieval.DecayHalfLifeDays != 0 && (c.MemoryRetrieval.DecayHalfLifeDays < MinMemoryDecayHalfLifeDays || c.MemoryRetrieval.DecayHalfLifeDays > MaxMemoryDecayHalfLifeDays) {
		return errors.New("memory_retrieval.decay_half_life_days must be between 7 and 365")
	}
	if c.MemoryRetrieval.DecayFloor != 0 && (c.MemoryRetrieval.DecayFloor < MinMemoryDecayFloor || c.MemoryRetrieval.DecayFloor > MaxMemoryDecayFloor) {
		return errors.New("memory_retrieval.decay_floor must be between 0.1 and 1.0")
	}
	if c.MemoryTags.MaxActiveTags != 0 && (c.MemoryTags.MaxActiveTags < 20 || c.MemoryTags.MaxActiveTags > 1000) {
		return errors.New("memory_tags.max_active_tags must be between 20 and 1000")
	}
	if c.PersonaDigest.Enabled {
		if strings.TrimSpace(c.PersonaDigest.OwnerID) == "" || strings.TrimSpace(c.PersonaDigest.TelegramChatID) == "" {
			return errors.New("persona_digest requires owner_id and telegram_chat_id")
		}
	}
	if err := ValidateCockpitConfig(c.Cockpit); err != nil {
		return err
	}
	if c.WebSearch.Enabled {
		prov := strings.ToLower(strings.TrimSpace(c.WebSearch.Provider))
		if prov != "" && prov != "magpie_cli" {
			return fmt.Errorf("web_search.provider %q is unsupported", c.WebSearch.Provider)
		}
		if strings.TrimSpace(c.WebSearch.MagpieBin) == "" || strings.ContainsAny(c.WebSearch.MagpieBin, "\x00\r\n") {
			return errors.New("web_search.magpie_bin is invalid")
		}
		if gw := strings.TrimSpace(c.WebSearch.GatewayURL); gw != "" {
			parsed, err := url.Parse(gw)
			if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
				return errors.New("web_search.gateway_url must be a valid http:// or https:// URL")
			}
		}
		if c.WebSearch.DefaultCount < 1 || c.WebSearch.DefaultCount > maxWebSearchCount {
			return fmt.Errorf("web_search.default_count must be between 1 and %d", maxWebSearchCount)
		}
		if c.WebSearch.TimeoutSeconds < 1 || c.WebSearch.TimeoutSeconds > maxWebSearchTimeout {
			return fmt.Errorf("web_search.timeout_seconds must be between 1 and %d", maxWebSearchTimeout)
		}
		if c.WebSearch.MaxResultBytes < minWebSearchMaxBytes || c.WebSearch.MaxResultBytes > maxWebSearchMaxBytes {
			return fmt.Errorf("web_search.max_result_bytes must be between %d and %d", minWebSearchMaxBytes, maxWebSearchMaxBytes)
		}
	}
	if c.Vision.Enabled {
		if len(c.Vision.Models) == 0 {
			return errors.New("vision requires at least one model")
		}
		for _, m := range c.Vision.Models {
			if strings.TrimSpace(m) == "" {
				return errors.New("vision.models must not contain empty entries")
			}
		}
		if c.Vision.TimeoutSeconds < 1 || c.Vision.TimeoutSeconds > maxVisionTimeoutSec {
			return fmt.Errorf("vision.timeout_seconds must be between 1 and %d", maxVisionTimeoutSec)
		}
		if c.Vision.MaxImageBytes < 1024 || c.Vision.MaxImageBytes > maxVisionMaxBytes {
			return fmt.Errorf("vision.max_image_bytes must be between 1024 and %d", maxVisionMaxBytes)
		}
		if c.Vision.MaxOutputBytes < 256 || c.Vision.MaxOutputBytes > maxVisionOutputCap {
			return fmt.Errorf("vision.max_output_bytes must be between 256 and %d", maxVisionOutputCap)
		}
	}
	if c.ImageGen.Enabled {
		hasComfy := strings.TrimSpace(c.ImageGen.ComfyUIGatewayURL) != "" || strings.TrimSpace(c.ImageGen.ComfyUIURL) != ""
		if !hasComfy && !c.ImageGen.MagpieFallback {
			return errors.New("image_gen requires comfyui_gateway_url, comfyui_url, or magpie_fallback=true")
		}
		for label, rawURL := range map[string]string{
			"image_gen.comfyui_gateway_url": c.ImageGen.ComfyUIGatewayURL,
			"image_gen.comfyui_url":         c.ImageGen.ComfyUIURL,
			"image_gen.comfyui_guard_url":   c.ImageGen.ComfyUIGuardURL,
			"image_gen.magpie_gateway_url":  c.ImageGen.MagpieGatewayURL,
		} {
			if trimmed := strings.TrimSpace(rawURL); trimmed != "" {
				parsed, err := url.Parse(trimmed)
				if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
					return fmt.Errorf("%s must be a valid http:// or https:// URL", label)
				}
			}
		}
		if c.ImageGen.MagpieFallback && (strings.TrimSpace(c.ImageGen.MagpieBin) == "" || strings.ContainsAny(c.ImageGen.MagpieBin, "\x00\r\n")) {
			return errors.New("image_gen.magpie_bin is invalid")
		}
		if c.ImageGen.TimeoutSeconds < 1 || c.ImageGen.TimeoutSeconds > maxImageGenTimeout {
			return fmt.Errorf("image_gen.timeout_seconds must be between 1 and %d", maxImageGenTimeout)
		}
	}
	return nil
}

// ParseLogLevel converts a configured level string into slog.Level.
func ParseLogLevel(level string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unsupported log_level %q", level)
	}
}

// PollInterval returns the signal polling interval duration.
func (c Config) PollInterval() time.Duration {
	return time.Duration(c.PollIntervalMS) * time.Millisecond
}

// DispatchInterval returns the outbox dispatch polling interval duration.
func (c Config) DispatchInterval() time.Duration {
	return time.Duration(c.DispatchIntervalMS) * time.Millisecond
}

func isSafeGitHubActor(actor string) bool {
	a := strings.TrimSpace(actor)
	if a == "" {
		return false
	}
	base := strings.TrimSuffix(a, "[bot]")
	if len(base) == 0 || len(base) > 39 {
		return false
	}
	if base[0] == '-' || base[len(base)-1] == '-' {
		return false
	}
	for i := 0; i < len(base); i++ {
		ch := base[i]
		isAlphaNum := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
		if !isAlphaNum && ch != '-' {
			return false
		}
	}
	return true
}
