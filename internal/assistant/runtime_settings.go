package assistant

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"
)

const runtimeSettingsGlobalScope = "global"

var (
	ErrRuntimeSettingsInvalid   = errors.New("assistant: invalid runtime settings")
	ErrRuntimeSettingsForbidden = errors.New("assistant: server-only setting cannot be modified from Cockpit")

	hhmmRe = regexp.MustCompile(`^([01]\d|2[0-3]):[0-5]\d$`)

	serverOnlyTopLevelFields = []string{
		"listen_addr",
		"allow_non_loopback",
		"database_url_env",
		"auth_token_env",
		"state_dir",
		"persona_file",
		"device_tokens",
		"model_hub_url",
		"model_hub_token_env",
		"dagu_base_url",
		"dagu_token_env",
		"route_probe_token_envs",
		"two_lane_enabled",
	}

	serverOnlyNestedFields = map[string][]string{
		"cockpit":          {"log_dir"},
		"web_search":       {"magpie_bin", "provider", "gateway_url"},
		"image_gen":        {"magpie_bin", "comfyui_workflow_file", "comfyui_token_env", "magpie_gateway_url"},
		"info_sources":     {"sources_file", "x_bearer_token_env", "x_api_base_url"},
		"telegram_poller":  {"token_env", "api_base"},
		"consumers":        {"dagu_base_url", "dagu_token_env", "comfyui_token_env", "telegram_api_base", "telegram_token_env", "reply_email_webhook_token_env", "reply_webhook_token_env", "reply_webhook_url", "reply_email_webhook_url"},
		"github_webhook":   {"secret_env", "public_url", "enabled"},
		"github_publisher": {"token_env", "api_base"},
	}

	allowedGitHubWebhookEvents = []string{
		"issues",
		"issue_comment",
		"pull_request",
		"pull_request_review",
		"check_suite",
		"release",
		"push",
	}
)

// ServerOnlySettingsFields returns a stable list of server-only bootstrap fields
// that are strictly protected from mutation via Cockpit.
func ServerOnlySettingsFields() []string {
	out := append([]string(nil), serverOnlyTopLevelFields...)
	for parent, children := range serverOnlyNestedFields {
		for _, child := range children {
			out = append(out, parent+"."+child)
		}
	}
	sort.Strings(out)
	return out
}

// RuntimeGitHubWebhookOverride holds Cockpit-editable GitHub webhook event/release-DAG rules.
type RuntimeGitHubWebhookOverride struct {
	AllowedEvents         *[]string                         `json:"allowed_events,omitempty"`
	ReleaseDAGs           map[string]GitHubReleaseDAGConfig `json:"release_dags,omitempty"`
	HoldAllNonOwnerIssues *bool                             `json:"hold_all_non_owner_issues,omitempty"`
}

// RuntimeVisionOverride holds Cockpit-editable inbound vision recognition settings.
type RuntimeVisionOverride struct {
	Enabled        *bool     `json:"enabled,omitempty"`
	Models         *[]string `json:"models,omitempty"`
	TimeoutSeconds *int      `json:"timeout_seconds,omitempty"`
	MaxImageBytes  *int      `json:"max_image_bytes,omitempty"`
	MaxOutputBytes *int      `json:"max_output_bytes,omitempty"`
}

// RuntimeImageGenOverride holds Cockpit-editable image generation settings (excluding binary/workflow paths).
type RuntimeImageGenOverride struct {
	Enabled             *bool   `json:"enabled,omitempty"`
	ComfyUIGatewayURL   *string `json:"comfyui_gateway_url,omitempty"`
	ComfyUIURL          *string `json:"comfyui_url,omitempty"`
	ComfyUIGuardURL     *string `json:"comfyui_guard_url,omitempty"`
	MagpieFallback      *bool   `json:"magpie_fallback,omitempty"`
	MagpieModel         *string `json:"magpie_model,omitempty"`
	MagpieFallbackModel *string `json:"magpie_fallback_model,omitempty"`
	TimeoutSeconds      *int    `json:"timeout_seconds,omitempty"`
}

// RuntimeWebSearchOverride holds Cockpit-editable read-only web search parameters (excluding binary paths).
type RuntimeWebSearchOverride struct {
	Enabled        *bool `json:"enabled,omitempty"`
	DefaultCount   *int  `json:"default_count,omitempty"`
	TimeoutSeconds *int  `json:"timeout_seconds,omitempty"`
	MaxResultBytes *int  `json:"max_result_bytes,omitempty"`
}

// RuntimeTelegramPollerOverride holds Cockpit-editable Telegram polling settings (token is write-only secret).
type RuntimeTelegramPollerOverride struct {
	Enabled            *bool    `json:"enabled,omitempty"`
	AccountID          *string  `json:"account_id,omitempty"`
	AllowedUserIDs     *[]int64 `json:"allowed_user_ids,omitempty"`
	PollTimeoutSeconds *int     `json:"poll_timeout_seconds,omitempty"`
}

// RuntimeNotificationsOverride holds Cockpit-editable lifecycle notification settings.
type RuntimeNotificationsOverride struct {
	Enabled *bool                 `json:"enabled,omitempty"`
	Targets *[]NotificationTarget `json:"targets,omitempty"`
	Events  *[]string             `json:"events,omitempty"`
}

// RuntimeConsumersOverride holds Cockpit-editable quiet hours.
// Capability-bearing reply webhook URLs and tokens are managed via write-only RuntimeSecretStore.
type RuntimeConsumersOverride struct {
	QuietHoursStart    *string `json:"quiet_hours_start,omitempty"`
	QuietHoursEnd      *string `json:"quiet_hours_end,omitempty"`
	QuietHoursTimezone *string `json:"quiet_hours_timezone,omitempty"`
}

// RuntimeProactiveApprovalsOverride holds Cockpit-editable proactive approval outreach settings.
type RuntimeProactiveApprovalsOverride struct {
	GitHubEnabled        *bool   `json:"github_enabled,omitempty"`
	SelfEvolveEnabled    *bool   `json:"self_evolve_enabled,omitempty"`
	SelfEvolveDigestTime *string `json:"self_evolve_digest_time,omitempty"`
	ApprovalTTLHours     *int    `json:"approval_ttl_hours,omitempty"`
	ReminderHours        *int    `json:"reminder_hours,omitempty"`
	UrgentBypassQuiet    *bool   `json:"urgent_bypass_quiet,omitempty"`
}

// RuntimeProactiveChatOverride holds Cockpit-editable proactive companion chat guardrails.
type RuntimeProactiveChatOverride struct {
	Enabled                 *bool   `json:"enabled,omitempty"`
	Model                   *string `json:"model,omitempty"`
	DailyCap                *int    `json:"daily_cap,omitempty"`
	MinIdleMinutes          *int    `json:"min_idle_minutes,omitempty"`
	MinGapHours             *int    `json:"min_gap_hours,omitempty"`
	MaxJitterMins           *int    `json:"max_jitter_mins,omitempty"`
	MaxUnanswered           *int    `json:"max_unanswered,omitempty"`
	UnansweredCooldownHours *int    `json:"unanswered_cooldown_hours,omitempty"`
	EvalBackoffMinutes      *int    `json:"eval_backoff_minutes,omitempty"`
	TriggerOpenThread       *bool   `json:"trigger_open_thread,omitempty"`
	TriggerInfoSources      *bool   `json:"trigger_info_sources,omitempty"`
	TriggerDiaryFollowup    *bool   `json:"trigger_diary_followup,omitempty"`
	TriggerAmbient          *bool   `json:"trigger_ambient,omitempty"`
	AllowStickers           *bool   `json:"allow_stickers,omitempty"`
}

// RuntimeTelegramReactionsOverride holds Cockpit-editable Telegram reaction toggles.
type RuntimeTelegramReactionsOverride struct {
	InboundEnabled  *bool `json:"inbound_enabled,omitempty"`
	OutboundEnabled *bool `json:"outbound_enabled,omitempty"`
}

// RuntimeProactiveOverride holds Cockpit-editable proactive outreach and Telegram reaction settings.
type RuntimeProactiveOverride struct {
	ControlTowerDigestTime *string `json:"control_tower_digest_time,omitempty"`
	ChannelOrder      *[]string                         `json:"channel_order,omitempty"`
	Timezone          *string                           `json:"timezone,omitempty"`
	TelegramChatID    *string                           `json:"telegram_chat_id,omitempty"`
	Approvals         *RuntimeProactiveApprovalsOverride `json:"approvals,omitempty"`
	Chat              *RuntimeProactiveChatOverride      `json:"chat,omitempty"`
	TelegramReactions *RuntimeTelegramReactionsOverride  `json:"telegram_reactions,omitempty"`
}

// RuntimePersonaDigestOverride holds Cockpit-editable nightly persona digest delivery settings.
type RuntimePersonaDigestOverride struct {
	Enabled        *bool   `json:"enabled,omitempty"`
	OwnerID        *string `json:"owner_id,omitempty"`
	TelegramChatID *string `json:"telegram_chat_id,omitempty"`
}

// RuntimeInfoSourcesOverride holds Cockpit-editable info crawl settings (excluding local file paths).
type RuntimeInfoSourcesOverride struct {
	Enabled           *bool     `json:"enabled,omitempty"`
	XFeedBaseURL      *string   `json:"x_feed_base_url,omitempty"`
	XFeedFallbackURLs *[]string `json:"x_feed_fallback_urls,omitempty"`
	DefaultScope      *string   `json:"default_scope,omitempty"`
	MaxItemsPerSource *int      `json:"max_items_per_source,omitempty"`
}

// RuntimeHousekeepOverride holds Cockpit-editable DB retention and vacuum maintenance settings.
type RuntimeHousekeepOverride struct {
	Enabled               *bool `json:"enabled,omitempty"`
	IntervalHours         *int  `json:"interval_hours,omitempty"`
	ProcessedSignalsDays  *int  `json:"processed_signals_days,omitempty"`
	DeadLetterSignalsDays *int  `json:"dead_letter_signals_days,omitempty"`
	TerminalOutboxDays    *int  `json:"terminal_outbox_days,omitempty"`
	TerminalTasksDays     *int  `json:"terminal_tasks_days,omitempty"`
	RetrievalAuditDays    *int  `json:"retrieval_audit_days,omitempty"`
	DeviceOutboxDays      *int  `json:"device_outbox_days,omitempty"`
	ComponentLogsDays     *int  `json:"component_logs_days,omitempty"`
	RunVacuum             *bool `json:"run_vacuum,omitempty"`
}

// RuntimeLogIngestOverride holds Cockpit-editable opt-in central log ingestion & retention settings.
type RuntimeLogIngestOverride struct {
	Enabled              *bool   `json:"enabled,omitempty"`
	MinLevel             *string `json:"min_level,omitempty"`
	RetentionDays        *int    `json:"retention_days,omitempty"`
	MaxEntriesPerSource  *int    `json:"max_entries_per_source,omitempty"`
	MaxBatchEntries      *int    `json:"max_batch_entries,omitempty"`
	MaxRequestsPerMinute *int    `json:"max_requests_per_minute,omitempty"`
}

// RuntimeCockpitOverride holds Cockpit-editable probe, monitor, log filename allowlist, log ingest, and Dagu DAG allowlist settings.
// Server log_dir is strictly excluded.
type RuntimeCockpitOverride struct {
	AllowedDaguDAGs *[]string                 `json:"allowed_dagu_dags,omitempty"`
	ServiceProbes   map[string]string         `json:"service_probes,omitempty"`
	MonitorLabel    *string                   `json:"monitor_label,omitempty"`
	MonitorURL      *string                   `json:"monitor_url,omitempty"`
	LogFiles        map[string]string         `json:"log_files,omitempty"`
	LogIngest       *RuntimeLogIngestOverride `json:"log_ingest,omitempty"`
}

// RuntimeMemoryRetrievalOverride holds Cockpit-editable decay weighting parameters.
type RuntimeMemoryRetrievalOverride struct {
	DecayHalfLifeDays *float64 `json:"decay_half_life_days,omitempty"`
	DecayFloor        *float64 `json:"decay_floor,omitempty"`
}

// RuntimeMemoryTagsOverride holds Cockpit-editable assistant auto-tagging and cap settings.
type RuntimeMemoryTagsOverride struct {
	AssistantAutoTag *bool `json:"assistant_auto_tag,omitempty"`
	MaxActiveTags    *int  `json:"max_active_tags,omitempty"`
}

// RuntimeSettingsOverride captures all safely user-tunable runtime configuration overrides
// across the 5 Cockpit Settings categories, layered over static config.json defaults.
type RuntimeSettingsOverride struct {
	// Category 1: GitHub Integration & Repo Monitoring (PAT & repo picker via /v1/cockpit/github/*)
	GitHubWebhook *RuntimeGitHubWebhookOverride `json:"github_webhook,omitempty"`

	// Category 2: Model Routing & Capabilities
	DefaultModel     *string                   `json:"default_model,omitempty"`
	TriageModel      *string                   `json:"triage_model,omitempty"`
	FallbackModel    *string                   `json:"fallback_model,omitempty"`
	DeepModel        *string                   `json:"deep_model,omitempty"`
	DreamModel       *string                   `json:"dream_model,omitempty"`
	IssueGuardModels *[]string                 `json:"issue_guard_models,omitempty"`
	Vision           *RuntimeVisionOverride    `json:"vision,omitempty"`
	ImageGen         *RuntimeImageGenOverride  `json:"image_gen,omitempty"`
	WebSearch        *RuntimeWebSearchOverride `json:"web_search,omitempty"`

	// Category 3: Channels, Notifications & Quiet Hours
	TelegramPoller *RuntimeTelegramPollerOverride `json:"telegram_poller,omitempty"`
	Notifications  *RuntimeNotificationsOverride  `json:"notifications,omitempty"`
	Consumers      *RuntimeConsumersOverride      `json:"consumers,omitempty"`
	Proactive      *RuntimeProactiveOverride      `json:"proactive,omitempty"`
	PersonaDigest  *RuntimePersonaDigestOverride  `json:"persona_digest,omitempty"`

	// Category 4: Schedules, Dreaming, Info Sources & Housekeeping
	CronJobs                *[]CronJobConfig            `json:"cron_jobs,omitempty"`
	DreamMinIntervalSeconds *int                        `json:"dream_min_interval_seconds,omitempty"`
	DreamMinSignals         *int                        `json:"dream_min_signals,omitempty"`
	InfoSources             *RuntimeInfoSourcesOverride `json:"info_sources,omitempty"`
	Housekeep               *RuntimeHousekeepOverride   `json:"housekeep,omitempty"`

	// Category 5: Cockpit, Workflows & Runtime Tuning
	Cockpit               *RuntimeCockpitOverride         `json:"cockpit,omitempty"`
	MemoryRetrieval       *RuntimeMemoryRetrievalOverride `json:"memory_retrieval,omitempty"`
	MemoryTags            *RuntimeMemoryTagsOverride      `json:"memory_tags,omitempty"`
	HandoffRoutes         *[]RoutePolicy          `json:"handoff_routes,omitempty"`
	RouteProbeURLs        map[string]string       `json:"route_probe_urls,omitempty"`
	MemoryDisabled        *bool                   `json:"memory_disabled,omitempty"`
	PersonaDisabled       *bool                   `json:"persona_disabled,omitempty"`
	DiaryDisabled         *bool                   `json:"diary_disabled,omitempty"`
	DiaryLocalOnly        *bool                   `json:"diary_local_only,omitempty"`
	OpsLogsEnabled        *bool                   `json:"ops_logs_enabled,omitempty"`
	OpsLogsLocalOnly      *bool                   `json:"ops_logs_local_only,omitempty"`
	LogLevel              *string                 `json:"log_level,omitempty"`
	PollIntervalMS        *int                    `json:"poll_interval_ms,omitempty"`
	DispatchIntervalMS    *int                    `json:"dispatch_interval_ms,omitempty"`
	MaxOutboxAttempts     *int                    `json:"max_outbox_attempts,omitempty"`
	RoutineTickIntervalMs *int                    `json:"routine_tick_interval_ms,omitempty"`
}

// RuntimeSettingsEffective is the sanitized read-only view of effective merged settings
// returned by GET /v1/settings (zero secrets, zero server-only filesystem/bootstrap fields).
type RuntimeSettingsEffective struct {
	GitHubWebhook struct {
		Enabled               bool                              `json:"enabled"`
		AllowedEvents         []string                          `json:"allowed_events"`
		ReleaseDAGs           map[string]GitHubReleaseDAGConfig `json:"release_dags"`
		HoldAllNonOwnerIssues bool                              `json:"hold_all_non_owner_issues"`
	} `json:"github_webhook"`
	DefaultModel     string   `json:"default_model"`
	TriageModel      string   `json:"triage_model"`
	FallbackModel    string   `json:"fallback_model"`
	DeepModel        string   `json:"deep_model"`
	DreamModel       string   `json:"dream_model"`
	IssueGuardModels []string `json:"issue_guard_models"`
	Vision           struct {
		Enabled        bool     `json:"enabled"`
		Models         []string `json:"models"`
		TimeoutSeconds int      `json:"timeout_seconds"`
		MaxImageBytes  int      `json:"max_image_bytes"`
		MaxOutputBytes int      `json:"max_output_bytes"`
	} `json:"vision"`
	ImageGen struct {
		Enabled             bool   `json:"enabled"`
		ComfyUIGatewayURL   string `json:"comfyui_gateway_url"`
		ComfyUIURL          string `json:"comfyui_url"`
		ComfyUIGuardURL     string `json:"comfyui_guard_url"`
		MagpieFallback      bool   `json:"magpie_fallback"`
		MagpieModel         string `json:"magpie_model"`
		MagpieFallbackModel string `json:"magpie_fallback_model"`
		TimeoutSeconds      int    `json:"timeout_seconds"`
	} `json:"image_gen"`
	WebSearch struct {
		Enabled        bool `json:"enabled"`
		DefaultCount   int  `json:"default_count"`
		TimeoutSeconds int  `json:"timeout_seconds"`
		MaxResultBytes int  `json:"max_result_bytes"`
	} `json:"web_search"`
	TelegramPoller struct {
		Enabled            bool    `json:"enabled"`
		AccountID          string  `json:"account_id"`
		AllowedUserIDs     []int64 `json:"allowed_user_ids"`
		PollTimeoutSeconds int     `json:"poll_timeout_seconds"`
	} `json:"telegram_poller"`
	Notifications NotificationsConfig `json:"notifications"`
	Consumers     struct {
		QuietHoursStart             string `json:"quiet_hours_start"`
		QuietHoursEnd               string `json:"quiet_hours_end"`
		QuietHoursTimezone          string `json:"quiet_hours_timezone"`
		ReplyWebhookConfigured      bool   `json:"reply_webhook_configured"`
		ReplyEmailWebhookConfigured bool   `json:"reply_email_webhook_configured"`
	} `json:"consumers"`
	Proactive struct {
		ControlTowerDigestTime string `json:"control_tower_digest_time"`
		ChannelOrder   []string `json:"channel_order"`
		Timezone       string   `json:"timezone"`
		TelegramChatID string   `json:"telegram_chat_id"`
		Approvals      struct {
			GitHubEnabled        bool   `json:"github_enabled"`
			SelfEvolveEnabled    bool   `json:"self_evolve_enabled"`
			SelfEvolveDigestTime string `json:"self_evolve_digest_time"`
			ApprovalTTLHours     int    `json:"approval_ttl_hours"`
			ReminderHours        int    `json:"reminder_hours"`
			UrgentBypassQuiet    bool   `json:"urgent_bypass_quiet"`
		} `json:"approvals"`
		Chat struct {
			Enabled                 bool   `json:"enabled"`
			Model                   string `json:"model"`
			DailyCap                int    `json:"daily_cap"`
			MinIdleMinutes          int    `json:"min_idle_minutes"`
			MinGapHours             int    `json:"min_gap_hours"`
			MaxJitterMins           int    `json:"max_jitter_mins"`
			MaxUnanswered           int    `json:"max_unanswered"`
			UnansweredCooldownHours int    `json:"unanswered_cooldown_hours"`
			EvalBackoffMinutes      int    `json:"eval_backoff_minutes"`
			TriggerOpenThread       bool   `json:"trigger_open_thread"`
			TriggerInfoSources      bool   `json:"trigger_info_sources"`
			TriggerDiaryFollowup    bool   `json:"trigger_diary_followup"`
			TriggerAmbient          bool   `json:"trigger_ambient"`
			AllowStickers           bool   `json:"allow_stickers"`
		} `json:"chat"`
		TelegramReactions struct {
			InboundEnabled  bool `json:"inbound_enabled"`
			OutboundEnabled bool `json:"outbound_enabled"`
		} `json:"telegram_reactions"`
	} `json:"proactive"`
	PersonaDigest struct {
		Enabled        bool   `json:"enabled"`
		OwnerID        string `json:"owner_id"`
		TelegramChatID string `json:"telegram_chat_id"`
	} `json:"persona_digest"`
	CronJobs                []CronJobConfig `json:"cron_jobs"`
	DreamMinIntervalSeconds int             `json:"dream_min_interval_seconds"`
	DreamMinSignals         int             `json:"dream_min_signals"`
	InfoSources             struct {
		Enabled           bool     `json:"enabled"`
		XFeedBaseURL      string   `json:"x_feed_base_url"`
		XFeedFallbackURLs []string `json:"x_feed_fallback_urls"`
		DefaultScope      string   `json:"default_scope"`
		MaxItemsPerSource int      `json:"max_items_per_source"`
	} `json:"info_sources"`
	Housekeep struct {
		Enabled               bool `json:"enabled"`
		IntervalHours         int  `json:"interval_hours"`
		ProcessedSignalsDays  int  `json:"processed_signals_days"`
		DeadLetterSignalsDays int  `json:"dead_letter_signals_days"`
		TerminalOutboxDays    int  `json:"terminal_outbox_days"`
		TerminalTasksDays     int  `json:"terminal_tasks_days"`
		RetrievalAuditDays    int  `json:"retrieval_audit_days"`
		DeviceOutboxDays      int  `json:"device_outbox_days"`
		ComponentLogsDays     int  `json:"component_logs_days"`
		RunVacuum             bool `json:"run_vacuum"`
	} `json:"housekeep"`
	Cockpit struct {
		Enabled         bool              `json:"enabled"`
		AllowedDaguDAGs []string          `json:"allowed_dagu_dags"`
		ServiceProbes   map[string]string `json:"service_probes"`
		MonitorLabel    string            `json:"monitor_label"`
		MonitorURL      string            `json:"monitor_url"`
		LogFiles        map[string]string `json:"log_files"`
		LogIngest       LogIngestConfig   `json:"log_ingest"`
	} `json:"cockpit"`
	MemoryRetrieval struct {
		DecayHalfLifeDays float64 `json:"decay_half_life_days"`
		DecayFloor        float64 `json:"decay_floor"`
	} `json:"memory_retrieval"`
	MemoryTags struct {
		AssistantAutoTag bool `json:"assistant_auto_tag"`
		MaxActiveTags    int  `json:"max_active_tags"`
	} `json:"memory_tags"`
	HandoffRoutes         []RoutePolicy     `json:"handoff_routes"`
	RouteProbeURLs        map[string]string `json:"route_probe_urls"`
	MemoryDisabled        bool              `json:"memory_disabled"`
	PersonaDisabled       bool              `json:"persona_disabled"`
	DiaryDisabled         bool              `json:"diary_disabled"`
	DiaryLocalOnly        bool              `json:"diary_local_only"`
	OpsLogsEnabled        bool              `json:"ops_logs_enabled"`
	OpsLogsLocalOnly      bool              `json:"ops_logs_local_only"`
	LogLevel              string            `json:"log_level"`
	PollIntervalMS        int               `json:"poll_interval_ms"`
	DispatchIntervalMS    int               `json:"dispatch_interval_ms"`
	MaxOutboxAttempts     int               `json:"max_outbox_attempts"`
	RoutineTickIntervalMs int               `json:"routine_tick_interval_ms"`
}

// RuntimeSettingsRecord is the persisted versioned override document.
type RuntimeSettingsRecord struct {
	Scope     string                  `json:"scope"`
	Version   int                     `json:"version"`
	Overrides RuntimeSettingsOverride `json:"overrides"`
	UpdatedAt time.Time               `json:"updated_at"`
	UpdatedBy string                  `json:"updated_by"`
}

// RuntimeSettingsAuditEntry records one non-secret configuration change event.
type RuntimeSettingsAuditEntry struct {
	ID          string    `json:"id"`
	Scope       string    `json:"scope"`
	Version     int       `json:"version"`
	Actor       string    `json:"actor"`
	Action      string    `json:"action"`
	ChangedKeys []string  `json:"changed_keys"`
	Summary     string    `json:"summary"`
	CreatedAt   time.Time `json:"created_at"`
}

// RuntimeSettingsDiscovery holds live-discovered models and Dagu DAGs for Cockpit pickers.
type RuntimeSettingsDiscovery struct {
	Models   []string `json:"models"`
	DaguDAGs []string `json:"dagu_dags"`
	Warnings []string `json:"warnings,omitempty"`
}

// ParseRuntimeSettingsOverride strictly validates raw JSON against the server-only security
// boundary, disallows unknown fields, and returns the decoded override + top-level changed keys.
func ParseRuntimeSettingsOverride(raw []byte) (RuntimeSettingsOverride, []string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: empty payload", ErrRuntimeSettingsInvalid)
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: invalid JSON object: %v", ErrRuntimeSettingsInvalid, err)
	}
	if rawMap == nil {
		return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: payload must be a JSON object", ErrRuntimeSettingsInvalid)
	}

	// Enforce server-only bootstrap boundary before typed decoding so error messages are explicit.
	for key, val := range rawMap {
		lk := strings.ToLower(strings.TrimSpace(key))
		if slices.Contains(serverOnlyTopLevelFields, lk) || strings.HasSuffix(lk, "_token_env") || strings.HasSuffix(lk, "_secret_env") {
			return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: field %q is server-only and cannot be mutated from Cockpit", ErrRuntimeSettingsForbidden, key)
		}
		if blockedChildren, ok := serverOnlyNestedFields[lk]; ok {
			var childMap map[string]json.RawMessage
			if err := json.Unmarshal(val, &childMap); err == nil && childMap != nil {
				for ck := range childMap {
					lck := strings.ToLower(strings.TrimSpace(ck))
					if slices.Contains(blockedChildren, lck) || strings.HasSuffix(lck, "_token_env") || strings.HasSuffix(lck, "_secret_env") {
						return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: field %q.%q is server-only and cannot be mutated from Cockpit", ErrRuntimeSettingsForbidden, key, ck)
					}
				}
			}
		}
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var ov RuntimeSettingsOverride
	if err := dec.Decode(&ov); err != nil {
		return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: %v", ErrRuntimeSettingsInvalid, err)
	}
	if err := dec.Decode(&struct{}{}); err == nil {
		return RuntimeSettingsOverride{}, nil, fmt.Errorf("%w: trailing JSON data", ErrRuntimeSettingsInvalid)
	}

	keys := make([]string, 0, len(rawMap))
	for k := range rawMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return ov, keys, nil
}

// MergeRuntimeSettingsOverride layers patch over existing saved overrides.
func MergeRuntimeSettingsOverride(dst, patch RuntimeSettingsOverride) RuntimeSettingsOverride {
	out := dst
	if patch.GitHubWebhook != nil {
		if out.GitHubWebhook == nil {
			out.GitHubWebhook = &RuntimeGitHubWebhookOverride{}
		} else {
			cp := *out.GitHubWebhook
			out.GitHubWebhook = &cp
		}
		if patch.GitHubWebhook.AllowedEvents != nil {
			ev := append([]string(nil), (*patch.GitHubWebhook.AllowedEvents)...)
			out.GitHubWebhook.AllowedEvents = &ev
		}
		if patch.GitHubWebhook.ReleaseDAGs != nil {
			out.GitHubWebhook.ReleaseDAGs = cloneReleaseDAGs(patch.GitHubWebhook.ReleaseDAGs)
		}
		if patch.GitHubWebhook.HoldAllNonOwnerIssues != nil {
			v := *patch.GitHubWebhook.HoldAllNonOwnerIssues
			out.GitHubWebhook.HoldAllNonOwnerIssues = &v
		}
	}
	if patch.DefaultModel != nil {
		v := *patch.DefaultModel
		out.DefaultModel = &v
	}
	if patch.TriageModel != nil {
		v := *patch.TriageModel
		out.TriageModel = &v
	}
	if patch.FallbackModel != nil {
		v := *patch.FallbackModel
		out.FallbackModel = &v
	}
	if patch.DeepModel != nil {
		v := *patch.DeepModel
		out.DeepModel = &v
	}
	if patch.DreamModel != nil {
		v := *patch.DreamModel
		out.DreamModel = &v
	}
	if patch.IssueGuardModels != nil {
		cp := append([]string(nil), (*patch.IssueGuardModels)...)
		out.IssueGuardModels = &cp
	}
	if patch.Vision != nil {
		if out.Vision == nil {
			out.Vision = &RuntimeVisionOverride{}
		} else {
			cp := *out.Vision
			out.Vision = &cp
		}
		if patch.Vision.Enabled != nil {
			v := *patch.Vision.Enabled
			out.Vision.Enabled = &v
		}
		if patch.Vision.Models != nil {
			cp := append([]string(nil), (*patch.Vision.Models)...)
			out.Vision.Models = &cp
		}
		if patch.Vision.TimeoutSeconds != nil {
			v := *patch.Vision.TimeoutSeconds
			out.Vision.TimeoutSeconds = &v
		}
		if patch.Vision.MaxImageBytes != nil {
			v := *patch.Vision.MaxImageBytes
			out.Vision.MaxImageBytes = &v
		}
		if patch.Vision.MaxOutputBytes != nil {
			v := *patch.Vision.MaxOutputBytes
			out.Vision.MaxOutputBytes = &v
		}
	}
	if patch.ImageGen != nil {
		if out.ImageGen == nil {
			out.ImageGen = &RuntimeImageGenOverride{}
		} else {
			cp := *out.ImageGen
			out.ImageGen = &cp
		}
		if patch.ImageGen.Enabled != nil {
			v := *patch.ImageGen.Enabled
			out.ImageGen.Enabled = &v
		}
		if patch.ImageGen.ComfyUIGatewayURL != nil {
			v := *patch.ImageGen.ComfyUIGatewayURL
			out.ImageGen.ComfyUIGatewayURL = &v
		}
		if patch.ImageGen.ComfyUIURL != nil {
			v := *patch.ImageGen.ComfyUIURL
			out.ImageGen.ComfyUIURL = &v
		}
		if patch.ImageGen.ComfyUIGuardURL != nil {
			v := *patch.ImageGen.ComfyUIGuardURL
			out.ImageGen.ComfyUIGuardURL = &v
		}
		if patch.ImageGen.MagpieFallback != nil {
			v := *patch.ImageGen.MagpieFallback
			out.ImageGen.MagpieFallback = &v
		}
		if patch.ImageGen.MagpieModel != nil {
			v := *patch.ImageGen.MagpieModel
			out.ImageGen.MagpieModel = &v
		}
		if patch.ImageGen.MagpieFallbackModel != nil {
			v := *patch.ImageGen.MagpieFallbackModel
			out.ImageGen.MagpieFallbackModel = &v
		}
		if patch.ImageGen.TimeoutSeconds != nil {
			v := *patch.ImageGen.TimeoutSeconds
			out.ImageGen.TimeoutSeconds = &v
		}
	}
	if patch.WebSearch != nil {
		if out.WebSearch == nil {
			out.WebSearch = &RuntimeWebSearchOverride{}
		} else {
			cp := *out.WebSearch
			out.WebSearch = &cp
		}
		if patch.WebSearch.Enabled != nil {
			v := *patch.WebSearch.Enabled
			out.WebSearch.Enabled = &v
		}
		if patch.WebSearch.DefaultCount != nil {
			v := *patch.WebSearch.DefaultCount
			out.WebSearch.DefaultCount = &v
		}
		if patch.WebSearch.TimeoutSeconds != nil {
			v := *patch.WebSearch.TimeoutSeconds
			out.WebSearch.TimeoutSeconds = &v
		}
		if patch.WebSearch.MaxResultBytes != nil {
			v := *patch.WebSearch.MaxResultBytes
			out.WebSearch.MaxResultBytes = &v
		}
	}
	if patch.TelegramPoller != nil {
		if out.TelegramPoller == nil {
			out.TelegramPoller = &RuntimeTelegramPollerOverride{}
		} else {
			cp := *out.TelegramPoller
			out.TelegramPoller = &cp
		}
		if patch.TelegramPoller.Enabled != nil {
			v := *patch.TelegramPoller.Enabled
			out.TelegramPoller.Enabled = &v
		}
		if patch.TelegramPoller.AccountID != nil {
			v := *patch.TelegramPoller.AccountID
			out.TelegramPoller.AccountID = &v
		}
		if patch.TelegramPoller.AllowedUserIDs != nil {
			cp := append([]int64(nil), (*patch.TelegramPoller.AllowedUserIDs)...)
			out.TelegramPoller.AllowedUserIDs = &cp
		}
		if patch.TelegramPoller.PollTimeoutSeconds != nil {
			v := *patch.TelegramPoller.PollTimeoutSeconds
			out.TelegramPoller.PollTimeoutSeconds = &v
		}
	}
	if patch.Notifications != nil {
		if out.Notifications == nil {
			out.Notifications = &RuntimeNotificationsOverride{}
		} else {
			cp := *out.Notifications
			out.Notifications = &cp
		}
		if patch.Notifications.Enabled != nil {
			v := *patch.Notifications.Enabled
			out.Notifications.Enabled = &v
		}
		if patch.Notifications.Targets != nil {
			cp := append([]NotificationTarget(nil), (*patch.Notifications.Targets)...)
			out.Notifications.Targets = &cp
		}
		if patch.Notifications.Events != nil {
			cp := append([]string(nil), (*patch.Notifications.Events)...)
			out.Notifications.Events = &cp
		}
	}
	if patch.Consumers != nil {
		if out.Consumers == nil {
			out.Consumers = &RuntimeConsumersOverride{}
		} else {
			cp := *out.Consumers
			out.Consumers = &cp
		}
		if patch.Consumers.QuietHoursStart != nil {
			v := *patch.Consumers.QuietHoursStart
			out.Consumers.QuietHoursStart = &v
		}
		if patch.Consumers.QuietHoursEnd != nil {
			v := *patch.Consumers.QuietHoursEnd
			out.Consumers.QuietHoursEnd = &v
		}
		if patch.Consumers.QuietHoursTimezone != nil {
			v := *patch.Consumers.QuietHoursTimezone
			out.Consumers.QuietHoursTimezone = &v
		}
	}
	if patch.Proactive != nil {
		if out.Proactive == nil {
			out.Proactive = &RuntimeProactiveOverride{}
		} else {
			cp := *out.Proactive
			out.Proactive = &cp
		}
		if patch.Proactive.ChannelOrder != nil {
			cp := append([]string(nil), (*patch.Proactive.ChannelOrder)...)
			out.Proactive.ChannelOrder = &cp
		}
		if patch.Proactive.Timezone != nil {
			v := *patch.Proactive.Timezone
			out.Proactive.Timezone = &v
		}
		if patch.Proactive.ControlTowerDigestTime != nil {
			v := *patch.Proactive.ControlTowerDigestTime
			out.Proactive.ControlTowerDigestTime = &v
		}
		if patch.Proactive.TelegramChatID != nil {
			v := *patch.Proactive.TelegramChatID
			out.Proactive.TelegramChatID = &v
		}
		if patch.Proactive.Approvals != nil {
			if out.Proactive.Approvals == nil {
				out.Proactive.Approvals = &RuntimeProactiveApprovalsOverride{}
			} else {
				cp := *out.Proactive.Approvals
				out.Proactive.Approvals = &cp
			}
			if patch.Proactive.Approvals.GitHubEnabled != nil {
				v := *patch.Proactive.Approvals.GitHubEnabled
				out.Proactive.Approvals.GitHubEnabled = &v
			}
			if patch.Proactive.Approvals.SelfEvolveEnabled != nil {
				v := *patch.Proactive.Approvals.SelfEvolveEnabled
				out.Proactive.Approvals.SelfEvolveEnabled = &v
			}
			if patch.Proactive.Approvals.SelfEvolveDigestTime != nil {
				v := *patch.Proactive.Approvals.SelfEvolveDigestTime
				out.Proactive.Approvals.SelfEvolveDigestTime = &v
			}
			if patch.Proactive.Approvals.ApprovalTTLHours != nil {
				v := *patch.Proactive.Approvals.ApprovalTTLHours
				out.Proactive.Approvals.ApprovalTTLHours = &v
			}
			if patch.Proactive.Approvals.ReminderHours != nil {
				v := *patch.Proactive.Approvals.ReminderHours
				out.Proactive.Approvals.ReminderHours = &v
			}
			if patch.Proactive.Approvals.UrgentBypassQuiet != nil {
				v := *patch.Proactive.Approvals.UrgentBypassQuiet
				out.Proactive.Approvals.UrgentBypassQuiet = &v
			}
		}
		if patch.Proactive.Chat != nil {
			if out.Proactive.Chat == nil {
				out.Proactive.Chat = &RuntimeProactiveChatOverride{}
			} else {
				cp := *out.Proactive.Chat
				out.Proactive.Chat = &cp
			}
			if patch.Proactive.Chat.Enabled != nil {
				v := *patch.Proactive.Chat.Enabled
				out.Proactive.Chat.Enabled = &v
			}
			if patch.Proactive.Chat.DailyCap != nil {
				v := *patch.Proactive.Chat.DailyCap
				out.Proactive.Chat.DailyCap = &v
			}
			if patch.Proactive.Chat.MinIdleMinutes != nil {
				v := *patch.Proactive.Chat.MinIdleMinutes
				out.Proactive.Chat.MinIdleMinutes = &v
			}
			if patch.Proactive.Chat.MinGapHours != nil {
				v := *patch.Proactive.Chat.MinGapHours
				out.Proactive.Chat.MinGapHours = &v
			}
			if patch.Proactive.Chat.MaxJitterMins != nil {
				v := *patch.Proactive.Chat.MaxJitterMins
				out.Proactive.Chat.MaxJitterMins = &v
			}
			if patch.Proactive.Chat.MaxUnanswered != nil {
				v := *patch.Proactive.Chat.MaxUnanswered
				out.Proactive.Chat.MaxUnanswered = &v
			}
			if patch.Proactive.Chat.Model != nil {
				v := *patch.Proactive.Chat.Model
				out.Proactive.Chat.Model = &v
			}
			if patch.Proactive.Chat.UnansweredCooldownHours != nil {
				v := *patch.Proactive.Chat.UnansweredCooldownHours
				out.Proactive.Chat.UnansweredCooldownHours = &v
			}
			if patch.Proactive.Chat.EvalBackoffMinutes != nil {
				v := *patch.Proactive.Chat.EvalBackoffMinutes
				out.Proactive.Chat.EvalBackoffMinutes = &v
			}
			if patch.Proactive.Chat.TriggerOpenThread != nil {
				v := *patch.Proactive.Chat.TriggerOpenThread
				out.Proactive.Chat.TriggerOpenThread = &v
			}
			if patch.Proactive.Chat.TriggerInfoSources != nil {
				v := *patch.Proactive.Chat.TriggerInfoSources
				out.Proactive.Chat.TriggerInfoSources = &v
			}
			if patch.Proactive.Chat.TriggerDiaryFollowup != nil {
				v := *patch.Proactive.Chat.TriggerDiaryFollowup
				out.Proactive.Chat.TriggerDiaryFollowup = &v
			}
			if patch.Proactive.Chat.TriggerAmbient != nil {
				v := *patch.Proactive.Chat.TriggerAmbient
				out.Proactive.Chat.TriggerAmbient = &v
			}
			if patch.Proactive.Chat.AllowStickers != nil {
				v := *patch.Proactive.Chat.AllowStickers
				out.Proactive.Chat.AllowStickers = &v
			}
		}
		if patch.Proactive.TelegramReactions != nil {
			if out.Proactive.TelegramReactions == nil {
				out.Proactive.TelegramReactions = &RuntimeTelegramReactionsOverride{}
			} else {
				cp := *out.Proactive.TelegramReactions
				out.Proactive.TelegramReactions = &cp
			}
			if patch.Proactive.TelegramReactions.InboundEnabled != nil {
				v := *patch.Proactive.TelegramReactions.InboundEnabled
				out.Proactive.TelegramReactions.InboundEnabled = &v
			}
			if patch.Proactive.TelegramReactions.OutboundEnabled != nil {
				v := *patch.Proactive.TelegramReactions.OutboundEnabled
				out.Proactive.TelegramReactions.OutboundEnabled = &v
			}
		}
	}
	if patch.PersonaDigest != nil {
		if out.PersonaDigest == nil {
			out.PersonaDigest = &RuntimePersonaDigestOverride{}
		} else {
			cp := *out.PersonaDigest
			out.PersonaDigest = &cp
		}
		if patch.PersonaDigest.Enabled != nil {
			v := *patch.PersonaDigest.Enabled
			out.PersonaDigest.Enabled = &v
		}
		if patch.PersonaDigest.OwnerID != nil {
			v := *patch.PersonaDigest.OwnerID
			out.PersonaDigest.OwnerID = &v
		}
		if patch.PersonaDigest.TelegramChatID != nil {
			v := *patch.PersonaDigest.TelegramChatID
			out.PersonaDigest.TelegramChatID = &v
		}
	}
	if patch.CronJobs != nil {
		cp := append([]CronJobConfig(nil), (*patch.CronJobs)...)
		out.CronJobs = &cp
	}
	if patch.DreamMinIntervalSeconds != nil {
		v := *patch.DreamMinIntervalSeconds
		out.DreamMinIntervalSeconds = &v
	}
	if patch.DreamMinSignals != nil {
		v := *patch.DreamMinSignals
		out.DreamMinSignals = &v
	}
	if patch.InfoSources != nil {
		if out.InfoSources == nil {
			out.InfoSources = &RuntimeInfoSourcesOverride{}
		} else {
			cp := *out.InfoSources
			out.InfoSources = &cp
		}
		if patch.InfoSources.Enabled != nil {
			v := *patch.InfoSources.Enabled
			out.InfoSources.Enabled = &v
		}
		if patch.InfoSources.XFeedBaseURL != nil {
			v := *patch.InfoSources.XFeedBaseURL
			out.InfoSources.XFeedBaseURL = &v
		}
		if patch.InfoSources.XFeedFallbackURLs != nil {
			cp := append([]string(nil), (*patch.InfoSources.XFeedFallbackURLs)...)
			out.InfoSources.XFeedFallbackURLs = &cp
		}
		if patch.InfoSources.DefaultScope != nil {
			v := *patch.InfoSources.DefaultScope
			out.InfoSources.DefaultScope = &v
		}
		if patch.InfoSources.MaxItemsPerSource != nil {
			v := *patch.InfoSources.MaxItemsPerSource
			out.InfoSources.MaxItemsPerSource = &v
		}
	}
	if patch.Housekeep != nil {
		if out.Housekeep == nil {
			out.Housekeep = &RuntimeHousekeepOverride{}
		} else {
			cp := *out.Housekeep
			out.Housekeep = &cp
		}
		if patch.Housekeep.Enabled != nil {
			v := *patch.Housekeep.Enabled
			out.Housekeep.Enabled = &v
		}
		if patch.Housekeep.IntervalHours != nil {
			v := *patch.Housekeep.IntervalHours
			out.Housekeep.IntervalHours = &v
		}
		if patch.Housekeep.ProcessedSignalsDays != nil {
			v := *patch.Housekeep.ProcessedSignalsDays
			out.Housekeep.ProcessedSignalsDays = &v
		}
		if patch.Housekeep.DeadLetterSignalsDays != nil {
			v := *patch.Housekeep.DeadLetterSignalsDays
			out.Housekeep.DeadLetterSignalsDays = &v
		}
		if patch.Housekeep.TerminalOutboxDays != nil {
			v := *patch.Housekeep.TerminalOutboxDays
			out.Housekeep.TerminalOutboxDays = &v
		}
		if patch.Housekeep.TerminalTasksDays != nil {
			v := *patch.Housekeep.TerminalTasksDays
			out.Housekeep.TerminalTasksDays = &v
		}
		if patch.Housekeep.RetrievalAuditDays != nil {
			v := *patch.Housekeep.RetrievalAuditDays
			out.Housekeep.RetrievalAuditDays = &v
		}
		if patch.Housekeep.DeviceOutboxDays != nil {
			v := *patch.Housekeep.DeviceOutboxDays
			out.Housekeep.DeviceOutboxDays = &v
		}
		if patch.Housekeep.ComponentLogsDays != nil {
			v := *patch.Housekeep.ComponentLogsDays
			out.Housekeep.ComponentLogsDays = &v
		}
		if patch.Housekeep.RunVacuum != nil {
			v := *patch.Housekeep.RunVacuum
			out.Housekeep.RunVacuum = &v
		}
	}
	if patch.Cockpit != nil {
		if out.Cockpit == nil {
			out.Cockpit = &RuntimeCockpitOverride{}
		} else {
			cp := *out.Cockpit
			out.Cockpit = &cp
		}
		if patch.Cockpit.AllowedDaguDAGs != nil {
			cp := append([]string(nil), (*patch.Cockpit.AllowedDaguDAGs)...)
			out.Cockpit.AllowedDaguDAGs = &cp
		}
		if patch.Cockpit.ServiceProbes != nil {
			out.Cockpit.ServiceProbes = cloneStringMap(patch.Cockpit.ServiceProbes)
		}
		if patch.Cockpit.MonitorLabel != nil {
			v := *patch.Cockpit.MonitorLabel
			out.Cockpit.MonitorLabel = &v
		}
		if patch.Cockpit.MonitorURL != nil {
			v := *patch.Cockpit.MonitorURL
			out.Cockpit.MonitorURL = &v
		}
		if patch.Cockpit.LogFiles != nil {
			out.Cockpit.LogFiles = cloneStringMap(patch.Cockpit.LogFiles)
		}
		if patch.Cockpit.LogIngest != nil {
			if out.Cockpit.LogIngest == nil {
				out.Cockpit.LogIngest = &RuntimeLogIngestOverride{}
			} else {
				cp := *out.Cockpit.LogIngest
				out.Cockpit.LogIngest = &cp
			}
			if patch.Cockpit.LogIngest.Enabled != nil {
				v := *patch.Cockpit.LogIngest.Enabled
				out.Cockpit.LogIngest.Enabled = &v
			}
			if patch.Cockpit.LogIngest.MinLevel != nil {
				v := *patch.Cockpit.LogIngest.MinLevel
				out.Cockpit.LogIngest.MinLevel = &v
			}
			if patch.Cockpit.LogIngest.RetentionDays != nil {
				v := *patch.Cockpit.LogIngest.RetentionDays
				out.Cockpit.LogIngest.RetentionDays = &v
			}
			if patch.Cockpit.LogIngest.MaxEntriesPerSource != nil {
				v := *patch.Cockpit.LogIngest.MaxEntriesPerSource
				out.Cockpit.LogIngest.MaxEntriesPerSource = &v
			}
			if patch.Cockpit.LogIngest.MaxBatchEntries != nil {
				v := *patch.Cockpit.LogIngest.MaxBatchEntries
				out.Cockpit.LogIngest.MaxBatchEntries = &v
			}
			if patch.Cockpit.LogIngest.MaxRequestsPerMinute != nil {
				v := *patch.Cockpit.LogIngest.MaxRequestsPerMinute
				out.Cockpit.LogIngest.MaxRequestsPerMinute = &v
			}
		}
	}
	if patch.MemoryRetrieval != nil {
		if out.MemoryRetrieval == nil {
			out.MemoryRetrieval = &RuntimeMemoryRetrievalOverride{}
		} else {
			cp := *out.MemoryRetrieval
			out.MemoryRetrieval = &cp
		}
		if patch.MemoryRetrieval.DecayHalfLifeDays != nil {
			v := *patch.MemoryRetrieval.DecayHalfLifeDays
			out.MemoryRetrieval.DecayHalfLifeDays = &v
		}
		if patch.MemoryRetrieval.DecayFloor != nil {
			v := *patch.MemoryRetrieval.DecayFloor
			out.MemoryRetrieval.DecayFloor = &v
		}
	}
	if patch.MemoryTags != nil {
		if out.MemoryTags == nil {
			out.MemoryTags = &RuntimeMemoryTagsOverride{}
		} else {
			cp := *out.MemoryTags
			out.MemoryTags = &cp
		}
		if patch.MemoryTags.AssistantAutoTag != nil {
			v := *patch.MemoryTags.AssistantAutoTag
			out.MemoryTags.AssistantAutoTag = &v
		}
		if patch.MemoryTags.MaxActiveTags != nil {
			v := *patch.MemoryTags.MaxActiveTags
			out.MemoryTags.MaxActiveTags = &v
		}
	}
	if patch.HandoffRoutes != nil {
		cp := append([]RoutePolicy(nil), (*patch.HandoffRoutes)...)
		out.HandoffRoutes = &cp
	}
	if patch.RouteProbeURLs != nil {
		out.RouteProbeURLs = cloneStringMap(patch.RouteProbeURLs)
	}
	if patch.MemoryDisabled != nil {
		v := *patch.MemoryDisabled
		out.MemoryDisabled = &v
	}
	if patch.PersonaDisabled != nil {
		v := *patch.PersonaDisabled
		out.PersonaDisabled = &v
	}
	if patch.DiaryDisabled != nil {
		v := *patch.DiaryDisabled
		out.DiaryDisabled = &v
	}
	if patch.DiaryLocalOnly != nil {
		v := *patch.DiaryLocalOnly
		out.DiaryLocalOnly = &v
	}
	if patch.OpsLogsEnabled != nil {
		v := *patch.OpsLogsEnabled
		out.OpsLogsEnabled = &v
	}
	if patch.OpsLogsLocalOnly != nil {
		v := *patch.OpsLogsLocalOnly
		out.OpsLogsLocalOnly = &v
	}
	if patch.LogLevel != nil {
		v := *patch.LogLevel
		out.LogLevel = &v
	}
	if patch.PollIntervalMS != nil {
		v := *patch.PollIntervalMS
		out.PollIntervalMS = &v
	}
	if patch.DispatchIntervalMS != nil {
		v := *patch.DispatchIntervalMS
		out.DispatchIntervalMS = &v
	}
	if patch.MaxOutboxAttempts != nil {
		v := *patch.MaxOutboxAttempts
		out.MaxOutboxAttempts = &v
	}
	if patch.RoutineTickIntervalMs != nil {
		v := *patch.RoutineTickIntervalMs
		out.RoutineTickIntervalMs = &v
	}
	return out
}

// ApplyRuntimeOverrides layers validated Cockpit overrides over static Config defaults.
// Server-only bootstrap fields are strictly preserved from base.
func ApplyRuntimeOverrides(base Config, ov RuntimeSettingsOverride) Config {
	cfg := base
	cfg.ApplyDefaults()

	if ov.GitHubWebhook != nil {
		if ov.GitHubWebhook.AllowedEvents != nil {
			cfg.GitHubWebhook.AllowedEvents = append([]string(nil), (*ov.GitHubWebhook.AllowedEvents)...)
		}
		if ov.GitHubWebhook.ReleaseDAGs != nil {
			cfg.GitHubWebhook.ReleaseDAGs = cloneReleaseDAGs(ov.GitHubWebhook.ReleaseDAGs)
		}
		if ov.GitHubWebhook.HoldAllNonOwnerIssues != nil {
			cfg.GitHubWebhook.HoldAllNonOwnerIssues = *ov.GitHubWebhook.HoldAllNonOwnerIssues
		}
	}
	if ov.DefaultModel != nil && strings.TrimSpace(*ov.DefaultModel) != "" {
		cfg.DefaultModel = strings.TrimSpace(*ov.DefaultModel)
	}
	if ov.TriageModel != nil && strings.TrimSpace(*ov.TriageModel) != "" {
		cfg.TriageModel = strings.TrimSpace(*ov.TriageModel)
	}
	if ov.FallbackModel != nil {
		cfg.FallbackModel = strings.TrimSpace(*ov.FallbackModel)
	}
	if ov.DeepModel != nil && strings.TrimSpace(*ov.DeepModel) != "" {
		cfg.DeepModel = strings.TrimSpace(*ov.DeepModel)
	}
	if ov.DreamModel != nil && strings.TrimSpace(*ov.DreamModel) != "" {
		cfg.DreamModel = strings.TrimSpace(*ov.DreamModel)
	}
	if ov.IssueGuardModels != nil {
		cfg.IssueGuardModels = trimNonEmptyStrings(*ov.IssueGuardModels)
	}
	if ov.Vision != nil {
		if ov.Vision.Enabled != nil {
			cfg.Vision.Enabled = *ov.Vision.Enabled
		}
		if ov.Vision.Models != nil {
			cfg.Vision.Models = trimNonEmptyStrings(*ov.Vision.Models)
		}
		if ov.Vision.TimeoutSeconds != nil {
			cfg.Vision.TimeoutSeconds = *ov.Vision.TimeoutSeconds
		}
		if ov.Vision.MaxImageBytes != nil {
			cfg.Vision.MaxImageBytes = *ov.Vision.MaxImageBytes
		}
		if ov.Vision.MaxOutputBytes != nil {
			cfg.Vision.MaxOutputBytes = *ov.Vision.MaxOutputBytes
		}
	}
	if ov.ImageGen != nil {
		if ov.ImageGen.Enabled != nil {
			cfg.ImageGen.Enabled = *ov.ImageGen.Enabled
		}
		if ov.ImageGen.ComfyUIGatewayURL != nil {
			cfg.ImageGen.ComfyUIGatewayURL = strings.TrimSpace(*ov.ImageGen.ComfyUIGatewayURL)
		}
		if ov.ImageGen.ComfyUIURL != nil {
			cfg.ImageGen.ComfyUIURL = strings.TrimSpace(*ov.ImageGen.ComfyUIURL)
		}
		if ov.ImageGen.ComfyUIGuardURL != nil {
			cfg.ImageGen.ComfyUIGuardURL = strings.TrimSpace(*ov.ImageGen.ComfyUIGuardURL)
		}
		if ov.ImageGen.MagpieFallback != nil {
			cfg.ImageGen.MagpieFallback = *ov.ImageGen.MagpieFallback
		}
		if ov.ImageGen.MagpieModel != nil {
			cfg.ImageGen.MagpieModel = strings.TrimSpace(*ov.ImageGen.MagpieModel)
		}
		if ov.ImageGen.MagpieFallbackModel != nil {
			cfg.ImageGen.MagpieFallbackModel = strings.TrimSpace(*ov.ImageGen.MagpieFallbackModel)
		}
		if ov.ImageGen.TimeoutSeconds != nil {
			cfg.ImageGen.TimeoutSeconds = *ov.ImageGen.TimeoutSeconds
		}
	}
	if ov.WebSearch != nil {
		if ov.WebSearch.Enabled != nil {
			cfg.WebSearch.Enabled = *ov.WebSearch.Enabled
		}
		if ov.WebSearch.DefaultCount != nil {
			cfg.WebSearch.DefaultCount = *ov.WebSearch.DefaultCount
		}
		if ov.WebSearch.TimeoutSeconds != nil {
			cfg.WebSearch.TimeoutSeconds = *ov.WebSearch.TimeoutSeconds
		}
		if ov.WebSearch.MaxResultBytes != nil {
			cfg.WebSearch.MaxResultBytes = *ov.WebSearch.MaxResultBytes
		}
	}
	if ov.TelegramPoller != nil {
		if ov.TelegramPoller.Enabled != nil {
			cfg.TelegramPoller.Enabled = *ov.TelegramPoller.Enabled
		}
		if ov.TelegramPoller.AccountID != nil {
			cfg.TelegramPoller.AccountID = strings.TrimSpace(*ov.TelegramPoller.AccountID)
		}
		if ov.TelegramPoller.AllowedUserIDs != nil {
			cfg.TelegramPoller.AllowedUserIDs = append([]int64(nil), (*ov.TelegramPoller.AllowedUserIDs)...)
		}
		if ov.TelegramPoller.PollTimeoutSeconds != nil {
			cfg.TelegramPoller.PollTimeoutSeconds = *ov.TelegramPoller.PollTimeoutSeconds
		}
	}
	if ov.Notifications != nil {
		if ov.Notifications.Enabled != nil {
			cfg.Notifications.Enabled = *ov.Notifications.Enabled
		}
		if ov.Notifications.Targets != nil {
			cfg.Notifications.Targets = append([]NotificationTarget(nil), (*ov.Notifications.Targets)...)
		}
		if ov.Notifications.Events != nil {
			cfg.Notifications.Events = trimNonEmptyStrings(*ov.Notifications.Events)
		}
	}
	if ov.Consumers != nil {
		if ov.Consumers.QuietHoursStart != nil {
			cfg.Consumers.QuietHoursStart = strings.TrimSpace(*ov.Consumers.QuietHoursStart)
		}
		if ov.Consumers.QuietHoursEnd != nil {
			cfg.Consumers.QuietHoursEnd = strings.TrimSpace(*ov.Consumers.QuietHoursEnd)
		}
		if ov.Consumers.QuietHoursTimezone != nil {
			cfg.Consumers.QuietHoursTimezone = strings.TrimSpace(*ov.Consumers.QuietHoursTimezone)
		}
	}
	if ov.Proactive != nil {
		if ov.Proactive.ChannelOrder != nil {
			cfg.Proactive.ChannelOrder = trimNonEmptyStrings(*ov.Proactive.ChannelOrder)
		}
		if ov.Proactive.Timezone != nil {
			cfg.Proactive.Timezone = strings.TrimSpace(*ov.Proactive.Timezone)
		}
		if ov.Proactive.ControlTowerDigestTime != nil {
			cfg.Proactive.ControlTowerDigestTime = strings.TrimSpace(*ov.Proactive.ControlTowerDigestTime)
		}
		if ov.Proactive.TelegramChatID != nil {
			cfg.Proactive.TelegramChatID = strings.TrimSpace(*ov.Proactive.TelegramChatID)
		}
		if ov.Proactive.Approvals != nil {
			if ov.Proactive.Approvals.GitHubEnabled != nil {
				v := *ov.Proactive.Approvals.GitHubEnabled
				cfg.Proactive.Approvals.GitHubEnabled = &v
			}
			if ov.Proactive.Approvals.SelfEvolveEnabled != nil {
				v := *ov.Proactive.Approvals.SelfEvolveEnabled
				cfg.Proactive.Approvals.SelfEvolveEnabled = &v
			}
			if ov.Proactive.Approvals.SelfEvolveDigestTime != nil {
				cfg.Proactive.Approvals.SelfEvolveDigestTime = strings.TrimSpace(*ov.Proactive.Approvals.SelfEvolveDigestTime)
			}
			if ov.Proactive.Approvals.ApprovalTTLHours != nil {
				cfg.Proactive.Approvals.ApprovalTTLHours = *ov.Proactive.Approvals.ApprovalTTLHours
			}
			if ov.Proactive.Approvals.ReminderHours != nil {
				v := *ov.Proactive.Approvals.ReminderHours
				cfg.Proactive.Approvals.ReminderHours = &v
			}
			if ov.Proactive.Approvals.UrgentBypassQuiet != nil {
				v := *ov.Proactive.Approvals.UrgentBypassQuiet
				cfg.Proactive.Approvals.UrgentBypassQuiet = &v
			}
		}
		if ov.Proactive.Chat != nil {
			if ov.Proactive.Chat.Enabled != nil {
				cfg.Proactive.Chat.Enabled = *ov.Proactive.Chat.Enabled
			}
			if ov.Proactive.Chat.DailyCap != nil {
				cfg.Proactive.Chat.DailyCap = *ov.Proactive.Chat.DailyCap
			}
			if ov.Proactive.Chat.MinIdleMinutes != nil {
				cfg.Proactive.Chat.MinIdleMinutes = *ov.Proactive.Chat.MinIdleMinutes
			}
			if ov.Proactive.Chat.MinGapHours != nil {
				cfg.Proactive.Chat.MinGapHours = *ov.Proactive.Chat.MinGapHours
			}
			if ov.Proactive.Chat.MaxJitterMins != nil {
				v := *ov.Proactive.Chat.MaxJitterMins
				cfg.Proactive.Chat.MaxJitterMins = &v
			}
			if ov.Proactive.Chat.MaxUnanswered != nil {
				cfg.Proactive.Chat.MaxUnanswered = *ov.Proactive.Chat.MaxUnanswered
			}
			if ov.Proactive.Chat.Model != nil {
				cfg.Proactive.Chat.Model = strings.TrimSpace(*ov.Proactive.Chat.Model)
			}
			if ov.Proactive.Chat.UnansweredCooldownHours != nil {
				v := *ov.Proactive.Chat.UnansweredCooldownHours
				cfg.Proactive.Chat.UnansweredCooldownHours = &v
			}
			if ov.Proactive.Chat.EvalBackoffMinutes != nil {
				v := *ov.Proactive.Chat.EvalBackoffMinutes
				cfg.Proactive.Chat.EvalBackoffMinutes = &v
			}
			if ov.Proactive.Chat.TriggerOpenThread != nil {
				v := *ov.Proactive.Chat.TriggerOpenThread
				cfg.Proactive.Chat.TriggerOpenThread = &v
			}
			if ov.Proactive.Chat.TriggerInfoSources != nil {
				v := *ov.Proactive.Chat.TriggerInfoSources
				cfg.Proactive.Chat.TriggerInfoSources = &v
			}
			if ov.Proactive.Chat.TriggerDiaryFollowup != nil {
				v := *ov.Proactive.Chat.TriggerDiaryFollowup
				cfg.Proactive.Chat.TriggerDiaryFollowup = &v
			}
			if ov.Proactive.Chat.TriggerAmbient != nil {
				v := *ov.Proactive.Chat.TriggerAmbient
				cfg.Proactive.Chat.TriggerAmbient = &v
			}
			if ov.Proactive.Chat.AllowStickers != nil {
				v := *ov.Proactive.Chat.AllowStickers
				cfg.Proactive.Chat.AllowStickers = &v
			}
		}
		if ov.Proactive.TelegramReactions != nil {
			if ov.Proactive.TelegramReactions.InboundEnabled != nil {
				v := *ov.Proactive.TelegramReactions.InboundEnabled
				cfg.Proactive.TelegramReactions.InboundEnabled = &v
			}
			if ov.Proactive.TelegramReactions.OutboundEnabled != nil {
				v := *ov.Proactive.TelegramReactions.OutboundEnabled
				cfg.Proactive.TelegramReactions.OutboundEnabled = &v
			}
		}
	}
	if ov.PersonaDigest != nil {
		if ov.PersonaDigest.Enabled != nil {
			cfg.PersonaDigest.Enabled = *ov.PersonaDigest.Enabled
		}
		if ov.PersonaDigest.OwnerID != nil {
			cfg.PersonaDigest.OwnerID = strings.TrimSpace(*ov.PersonaDigest.OwnerID)
		}
		if ov.PersonaDigest.TelegramChatID != nil {
			cfg.PersonaDigest.TelegramChatID = strings.TrimSpace(*ov.PersonaDigest.TelegramChatID)
		}
	}
	if ov.CronJobs != nil {
		cfg.CronJobs = append([]CronJobConfig(nil), (*ov.CronJobs)...)
	}
	if ov.DreamMinIntervalSeconds != nil {
		cfg.DreamMinIntervalSeconds = *ov.DreamMinIntervalSeconds
	}
	if ov.DreamMinSignals != nil {
		cfg.DreamMinSignals = *ov.DreamMinSignals
	}
	if ov.InfoSources != nil {
		if ov.InfoSources.Enabled != nil {
			cfg.InfoSources.Enabled = *ov.InfoSources.Enabled
		}
		if ov.InfoSources.XFeedBaseURL != nil {
			cfg.InfoSources.XFeedBaseURL = strings.TrimSpace(*ov.InfoSources.XFeedBaseURL)
		}
		if ov.InfoSources.XFeedFallbackURLs != nil {
			var cleaned []string
			for _, u := range *ov.InfoSources.XFeedFallbackURLs {
				if s := strings.TrimSpace(u); s != "" {
					cleaned = append(cleaned, s)
				}
			}
			cfg.InfoSources.XFeedFallbackURLs = cleaned
		}
		if ov.InfoSources.DefaultScope != nil {
			cfg.InfoSources.DefaultScope = strings.TrimSpace(*ov.InfoSources.DefaultScope)
		}
		if ov.InfoSources.MaxItemsPerSource != nil {
			cfg.InfoSources.MaxItemsPerSource = *ov.InfoSources.MaxItemsPerSource
		}
	}
	if ov.Housekeep != nil {
		if ov.Housekeep.Enabled != nil {
			v := *ov.Housekeep.Enabled
			cfg.Housekeep.Enabled = &v
		}
		if ov.Housekeep.IntervalHours != nil {
			cfg.Housekeep.IntervalHours = *ov.Housekeep.IntervalHours
		}
		if ov.Housekeep.ProcessedSignalsDays != nil {
			cfg.Housekeep.ProcessedSignalsDays = *ov.Housekeep.ProcessedSignalsDays
		}
		if ov.Housekeep.DeadLetterSignalsDays != nil {
			cfg.Housekeep.DeadLetterSignalsDays = *ov.Housekeep.DeadLetterSignalsDays
		}
		if ov.Housekeep.TerminalOutboxDays != nil {
			cfg.Housekeep.TerminalOutboxDays = *ov.Housekeep.TerminalOutboxDays
		}
		if ov.Housekeep.TerminalTasksDays != nil {
			cfg.Housekeep.TerminalTasksDays = *ov.Housekeep.TerminalTasksDays
		}
		if ov.Housekeep.RetrievalAuditDays != nil {
			cfg.Housekeep.RetrievalAuditDays = *ov.Housekeep.RetrievalAuditDays
		}
		if ov.Housekeep.DeviceOutboxDays != nil {
			cfg.Housekeep.DeviceOutboxDays = *ov.Housekeep.DeviceOutboxDays
		}
		if ov.Housekeep.ComponentLogsDays != nil {
			cfg.Housekeep.ComponentLogsDays = *ov.Housekeep.ComponentLogsDays
		}
		if ov.Housekeep.RunVacuum != nil {
			v := *ov.Housekeep.RunVacuum
			cfg.Housekeep.RunVacuum = &v
		}
	}
	if ov.Cockpit != nil {
		if ov.Cockpit.AllowedDaguDAGs != nil {
			cfg.Cockpit.AllowedDaguDAGs = trimNonEmptyStrings(*ov.Cockpit.AllowedDaguDAGs)
		}
		if ov.Cockpit.ServiceProbes != nil {
			cfg.Cockpit.ServiceProbes = cloneStringMap(ov.Cockpit.ServiceProbes)
		}
		if ov.Cockpit.MonitorLabel != nil {
			cfg.Cockpit.MonitorLabel = strings.TrimSpace(*ov.Cockpit.MonitorLabel)
		}
		if ov.Cockpit.MonitorURL != nil {
			cfg.Cockpit.MonitorURL = strings.TrimSpace(*ov.Cockpit.MonitorURL)
		}
		if ov.Cockpit.LogFiles != nil {
			cfg.Cockpit.LogFiles = cloneStringMap(ov.Cockpit.LogFiles)
		}
		if ov.Cockpit.LogIngest != nil {
			if ov.Cockpit.LogIngest.Enabled != nil {
				cfg.Cockpit.LogIngest.Enabled = *ov.Cockpit.LogIngest.Enabled
			}
			if ov.Cockpit.LogIngest.MinLevel != nil {
				cfg.Cockpit.LogIngest.MinLevel = strings.TrimSpace(*ov.Cockpit.LogIngest.MinLevel)
			}
			if ov.Cockpit.LogIngest.RetentionDays != nil {
				cfg.Cockpit.LogIngest.RetentionDays = *ov.Cockpit.LogIngest.RetentionDays
			}
			if ov.Cockpit.LogIngest.MaxEntriesPerSource != nil {
				cfg.Cockpit.LogIngest.MaxEntriesPerSource = *ov.Cockpit.LogIngest.MaxEntriesPerSource
			}
			if ov.Cockpit.LogIngest.MaxBatchEntries != nil {
				cfg.Cockpit.LogIngest.MaxBatchEntries = *ov.Cockpit.LogIngest.MaxBatchEntries
			}
			if ov.Cockpit.LogIngest.MaxRequestsPerMinute != nil {
				cfg.Cockpit.LogIngest.MaxRequestsPerMinute = *ov.Cockpit.LogIngest.MaxRequestsPerMinute
			}
		}
	}
	if ov.MemoryRetrieval != nil {
		if ov.MemoryRetrieval.DecayHalfLifeDays != nil {
			cfg.MemoryRetrieval.DecayHalfLifeDays = *ov.MemoryRetrieval.DecayHalfLifeDays
		}
		if ov.MemoryRetrieval.DecayFloor != nil {
			cfg.MemoryRetrieval.DecayFloor = *ov.MemoryRetrieval.DecayFloor
		}
	}
	if ov.MemoryTags != nil {
		if ov.MemoryTags.AssistantAutoTag != nil {
			v := *ov.MemoryTags.AssistantAutoTag
			cfg.MemoryTags.AssistantAutoTag = &v
		}
		if ov.MemoryTags.MaxActiveTags != nil {
			cfg.MemoryTags.MaxActiveTags = *ov.MemoryTags.MaxActiveTags
		}
	}
	if ov.HandoffRoutes != nil {
		cfg.HandoffRoutes = append([]RoutePolicy(nil), (*ov.HandoffRoutes)...)
	}
	if ov.RouteProbeURLs != nil {
		mergedProbes := cloneStringMap(ov.RouteProbeURLs)
		// Never allow runtime overrides to redirect a credentialed probe to a different origin.
		for route, tokenEnv := range base.RouteProbeTokenEnvs {
			if strings.TrimSpace(tokenEnv) == "" {
				continue
			}
			baseOrigin := normalizedURLOrigin(base.RouteProbeURLs[route])
			if cand, exists := mergedProbes[route]; exists {
				if baseOrigin == "" || normalizedURLOrigin(cand) != baseOrigin {
					if base.RouteProbeURLs[route] != "" {
						mergedProbes[route] = base.RouteProbeURLs[route]
					} else {
						delete(mergedProbes, route)
					}
				}
			}
		}
		cfg.RouteProbeURLs = mergedProbes
	}
	if ov.LogLevel != nil && strings.TrimSpace(*ov.LogLevel) != "" {
		cfg.LogLevel = strings.ToLower(strings.TrimSpace(*ov.LogLevel))
	}
	if ov.PollIntervalMS != nil {
		cfg.PollIntervalMS = *ov.PollIntervalMS
	}
	if ov.DispatchIntervalMS != nil {
		cfg.DispatchIntervalMS = *ov.DispatchIntervalMS
	}
	if ov.MaxOutboxAttempts != nil {
		cfg.MaxOutboxAttempts = *ov.MaxOutboxAttempts
	}
	if ov.RoutineTickIntervalMs != nil {
		cfg.RoutineTickIntervalMs = *ov.RoutineTickIntervalMs
	}
	if ov.MemoryDisabled != nil {
		cfg.MemoryDisabled = *ov.MemoryDisabled
	}
	if ov.PersonaDisabled != nil {
		cfg.PersonaDisabled = *ov.PersonaDisabled
	}
	if ov.DiaryDisabled != nil {
		cfg.DiaryDisabled = *ov.DiaryDisabled
	}

	// Re-assert immutable server-only bootstrap fields from base.
	cfg.ListenAddr = base.ListenAddr
	cfg.AllowNonLoopback = base.AllowNonLoopback
	cfg.DatabaseURLEnv = base.DatabaseURLEnv
	cfg.AuthTokenEnv = base.AuthTokenEnv
	cfg.StateDir = base.StateDir
	cfg.PersonaFile = base.PersonaFile
	cfg.DeviceTokens = base.DeviceTokens
	cfg.ModelHubURL = base.ModelHubURL
	cfg.ModelHubTokenEnv = base.ModelHubTokenEnv
	cfg.DaguBaseURL = base.DaguBaseURL
	cfg.DaguTokenEnv = base.DaguTokenEnv
	cfg.RouteProbeTokenEnvs = base.RouteProbeTokenEnvs
	cfg.Cockpit.LogDir = base.Cockpit.LogDir
	cfg.WebSearch.MagpieBin = base.WebSearch.MagpieBin
	cfg.ImageGen.MagpieBin = base.ImageGen.MagpieBin
	cfg.ImageGen.ComfyUIWorkflow = base.ImageGen.ComfyUIWorkflow
	cfg.InfoSources.SourcesFile = base.InfoSources.SourcesFile
	cfg.ApplyDefaults()
	return cfg
}

// ValidateRuntimeSettingsOverride validates the merged effective configuration plus strict
// Cockpit-specific SSRF/safety bounds (e.g., quiet hours format, cloud metadata blocking, event allowlist).
func ValidateRuntimeSettingsOverride(base Config, ov RuntimeSettingsOverride, hasSecret func(string) bool) (Config, error) {
	eff := ApplyRuntimeOverrides(base, ov)

	// Validate model names (no control chars/whitespace).
	for label, val := range map[string]string{
		"default_model": eff.DefaultModel,
		"triage_model":  eff.TriageModel,
		"deep_model":    eff.DeepModel,
		"dream_model":   eff.DreamModel,
	} {
		if err := validateSafeModelName(label, val); err != nil {
			return Config{}, err
		}
	}
	if strings.TrimSpace(eff.FallbackModel) != "" {
		if err := validateSafeModelName("fallback_model", eff.FallbackModel); err != nil {
			return Config{}, err
		}
	}
	for i, m := range eff.IssueGuardModels {
		if err := validateSafeModelName(fmt.Sprintf("issue_guard_models[%d]", i), m); err != nil {
			return Config{}, err
		}
	}

	// Category 1: GitHub webhook allowed events & release DAGs.
	for _, ev := range eff.GitHubWebhook.AllowedEvents {
		lev := strings.ToLower(strings.TrimSpace(ev))
		if !slices.Contains(allowedGitHubWebhookEvents, lev) {
			return Config{}, fmt.Errorf("%w: unsupported github_webhook.allowed_events entry %q", ErrRuntimeSettingsInvalid, ev)
		}
	}

	// Category 2: ImageGen & WebSearch URLs.
	for label, rawURL := range map[string]string{
		"image_gen.comfyui_gateway_url": eff.ImageGen.ComfyUIGatewayURL,
		"image_gen.comfyui_url":         eff.ImageGen.ComfyUIURL,
		"image_gen.comfyui_guard_url":   eff.ImageGen.ComfyUIGuardURL,
	} {
		if err := validateCockpitURL(label, rawURL, false); err != nil {
			return Config{}, err
		}
	}
	if eff.ImageGen.MagpieModel != "" {
		if err := validateSafeModelName("image_gen.magpie_model", eff.ImageGen.MagpieModel); err != nil {
			return Config{}, err
		}
	}
	if eff.ImageGen.MagpieFallbackModel != "" {
		if err := validateSafeModelName("image_gen.magpie_fallback_model", eff.ImageGen.MagpieFallbackModel); err != nil {
			return Config{}, err
		}
	}

	// Category 3: Quiet hours, Proactive Outreach & Telegram.
	if err := validateQuietHours(eff.Consumers.QuietHoursStart, eff.Consumers.QuietHoursEnd); err != nil {
		return Config{}, err
	}
	if tz := strings.TrimSpace(eff.Consumers.QuietHoursTimezone); tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return Config{}, fmt.Errorf("%w: consumers.quiet_hours_timezone %q is invalid: %v", ErrRuntimeSettingsInvalid, tz, err)
		}
	}
	if ov.Proactive != nil {
		if dt := eff.Proactive.ControlTowerDigestTime; dt != "" && !hhmmRe.MatchString(dt) {
			return Config{}, fmt.Errorf("%w: proactive.control_tower_digest_time must be HH:MM (24-hour)", ErrRuntimeSettingsInvalid)
		}
		if ov.Proactive.ChannelOrder != nil {
			normalizedOrder, err := ValidateProactiveChannelOrder(*ov.Proactive.ChannelOrder)
			if err != nil {
				return Config{}, fmt.Errorf("%w: proactive.channel_order: %v", ErrRuntimeSettingsInvalid, err)
			}
			eff.Proactive.ChannelOrder = normalizedOrder
		}
		if ov.Proactive.Approvals != nil {
			if ov.Proactive.Approvals.ApprovalTTLHours != nil && (*ov.Proactive.Approvals.ApprovalTTLHours < 1 || *ov.Proactive.Approvals.ApprovalTTLHours > 168) {
				return Config{}, fmt.Errorf("%w: proactive.approvals.approval_ttl_hours must be between 1 and 168", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Approvals.ReminderHours != nil && (*ov.Proactive.Approvals.ReminderHours < 0 || *ov.Proactive.Approvals.ReminderHours > 72) {
				return Config{}, fmt.Errorf("%w: proactive.approvals.reminder_hours must be between 0 and 72", ErrRuntimeSettingsInvalid)
			}
		}
		if ov.Proactive.Chat != nil {
			if ov.Proactive.Chat.DailyCap != nil && (*ov.Proactive.Chat.DailyCap < 1 || *ov.Proactive.Chat.DailyCap > 10) {
				return Config{}, fmt.Errorf("%w: proactive.chat.daily_cap must be between 1 and 10", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.MinIdleMinutes != nil && (*ov.Proactive.Chat.MinIdleMinutes < 15 || *ov.Proactive.Chat.MinIdleMinutes > 1440) {
				return Config{}, fmt.Errorf("%w: proactive.chat.min_idle_minutes must be between 15 and 1440", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.MinGapHours != nil && (*ov.Proactive.Chat.MinGapHours < 1 || *ov.Proactive.Chat.MinGapHours > 48) {
				return Config{}, fmt.Errorf("%w: proactive.chat.min_gap_hours must be between 1 and 48", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.MaxJitterMins != nil && (*ov.Proactive.Chat.MaxJitterMins < 0 || *ov.Proactive.Chat.MaxJitterMins > 120) {
				return Config{}, fmt.Errorf("%w: proactive.chat.max_jitter_mins must be between 0 and 120", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.MaxUnanswered != nil && (*ov.Proactive.Chat.MaxUnanswered < 1 || *ov.Proactive.Chat.MaxUnanswered > 5) {
				return Config{}, fmt.Errorf("%w: proactive.chat.max_unanswered must be between 1 and 5", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.UnansweredCooldownHours != nil && (*ov.Proactive.Chat.UnansweredCooldownHours < 0 || *ov.Proactive.Chat.UnansweredCooldownHours > 168) {
				return Config{}, fmt.Errorf("%w: proactive.chat.unanswered_cooldown_hours must be between 0 and 168", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.EvalBackoffMinutes != nil && (*ov.Proactive.Chat.EvalBackoffMinutes < 10 || *ov.Proactive.Chat.EvalBackoffMinutes > 360) {
				return Config{}, fmt.Errorf("%w: proactive.chat.eval_backoff_minutes must be between 10 and 360", ErrRuntimeSettingsInvalid)
			}
			if ov.Proactive.Chat.Model != nil && strings.TrimSpace(*ov.Proactive.Chat.Model) != "" {
				if err := validateSafeModelName("proactive.chat.model", *ov.Proactive.Chat.Model); err != nil {
					return Config{}, err
				}
			}
		}
	}
	if tz := strings.TrimSpace(eff.Proactive.Timezone); tz != "" {
		if _, err := time.LoadLocation(tz); err != nil {
			return Config{}, fmt.Errorf("%w: proactive.timezone %q is invalid: %v", ErrRuntimeSettingsInvalid, tz, err)
		}
	}
	if normalizedOrder, err := ValidateProactiveChannelOrder(eff.Proactive.ChannelOrder); err != nil {
		return Config{}, fmt.Errorf("%w: proactive.channel_order: %v", ErrRuntimeSettingsInvalid, err)
	} else {
		eff.Proactive.ChannelOrder = normalizedOrder
	}
	if eff.TelegramPoller.PollTimeoutSeconds < 0 || eff.TelegramPoller.PollTimeoutSeconds > 120 {
		return Config{}, fmt.Errorf("%w: telegram_poller.poll_timeout_seconds must be between 0 and 120", ErrRuntimeSettingsInvalid)
	}

	// Category 4: Dreaming, InfoSources, Housekeep, Cron.
	if eff.DreamMinIntervalSeconds < 0 || eff.DreamMinIntervalSeconds > 7*86400 {
		return Config{}, fmt.Errorf("%w: dream_min_interval_seconds must be between 0 and 604800", ErrRuntimeSettingsInvalid)
	}
	if eff.DreamMinSignals < 0 || eff.DreamMinSignals > 10000 {
		return Config{}, fmt.Errorf("%w: dream_min_signals must be between 0 and 10000", ErrRuntimeSettingsInvalid)
	}
	if err := validateCockpitURL("info_sources.x_feed_base_url", eff.InfoSources.XFeedBaseURL, true); err != nil {
		return Config{}, err
	}
	if len(eff.InfoSources.XFeedFallbackURLs) > 10 {
		return Config{}, fmt.Errorf("%w: info_sources.x_feed_fallback_urls supports at most 10 entries", ErrRuntimeSettingsInvalid)
	}
	for i, fbURL := range eff.InfoSources.XFeedFallbackURLs {
		if err := validateCockpitURL(fmt.Sprintf("info_sources.x_feed_fallback_urls[%d]", i), fbURL, true); err != nil {
			return Config{}, err
		}
	}
	if eff.InfoSources.MaxItemsPerSource < 0 || eff.InfoSources.MaxItemsPerSource > 200 {
		return Config{}, fmt.Errorf("%w: info_sources.max_items_per_source must be between 0 and 200", ErrRuntimeSettingsInvalid)
	}
	if eff.Housekeep.IntervalHours < 0 || eff.Housekeep.IntervalHours > 720 {
		return Config{}, fmt.Errorf("%w: housekeep.interval_hours must be between 0 and 720", ErrRuntimeSettingsInvalid)
	}
	for label, days := range map[string]int{
		"housekeep.processed_signals_days":   eff.Housekeep.ProcessedSignalsDays,
		"housekeep.dead_letter_signals_days": eff.Housekeep.DeadLetterSignalsDays,
		"housekeep.terminal_outbox_days":     eff.Housekeep.TerminalOutboxDays,
		"housekeep.terminal_tasks_days":      eff.Housekeep.TerminalTasksDays,
		"housekeep.retrieval_audit_days":     eff.Housekeep.RetrievalAuditDays,
		"housekeep.device_outbox_days":       eff.Housekeep.DeviceOutboxDays,
		"housekeep.component_logs_days":      eff.Housekeep.ComponentLogsDays,
	} {
		if days < 0 || days > 3650 {
			return Config{}, fmt.Errorf("%w: %s must be between 0 and 3650", ErrRuntimeSettingsInvalid, label)
		}
	}
	seenCron := map[string]bool{}
	for i, job := range eff.CronJobs {
		name := strings.TrimSpace(job.Name)
		if name == "" || strings.ContainsAny(name, " \t\r\n/\\;\"'`$") {
			return Config{}, fmt.Errorf("%w: cron_jobs[%d].name is invalid", ErrRuntimeSettingsInvalid, i)
		}
		if seenCron[strings.ToLower(name)] {
			return Config{}, fmt.Errorf("%w: duplicate cron job %q", ErrRuntimeSettingsInvalid, name)
		}
		seenCron[strings.ToLower(name)] = true
		if job.IntervalSeconds < 10 || job.IntervalSeconds > 30*86400 {
			return Config{}, fmt.Errorf("%w: cron_jobs[%d].interval_seconds must be between 10 and 2592000", ErrRuntimeSettingsInvalid, i)
		}
	}

	// Category 5: Cockpit, HandoffRoutes, RouteProbeURLs, Memory Retrieval/Tags, tuning bounds.
	if ov.MemoryRetrieval != nil {
		if ov.MemoryRetrieval.DecayHalfLifeDays != nil && (*ov.MemoryRetrieval.DecayHalfLifeDays < MinMemoryDecayHalfLifeDays || *ov.MemoryRetrieval.DecayHalfLifeDays > MaxMemoryDecayHalfLifeDays) {
			return Config{}, fmt.Errorf("%w: memory_retrieval.decay_half_life_days must be between 7 and 365", ErrRuntimeSettingsInvalid)
		}
		if ov.MemoryRetrieval.DecayFloor != nil && (*ov.MemoryRetrieval.DecayFloor < MinMemoryDecayFloor || *ov.MemoryRetrieval.DecayFloor > MaxMemoryDecayFloor) {
			return Config{}, fmt.Errorf("%w: memory_retrieval.decay_floor must be between 0.1 and 1.0", ErrRuntimeSettingsInvalid)
		}
	}
	if ov.MemoryTags != nil {
		if ov.MemoryTags.MaxActiveTags != nil && (*ov.MemoryTags.MaxActiveTags < 20 || *ov.MemoryTags.MaxActiveTags > 1000) {
			return Config{}, fmt.Errorf("%w: memory_tags.max_active_tags must be between 20 and 1000", ErrRuntimeSettingsInvalid)
		}
	}
	if err := validateCockpitURL("cockpit.monitor_url", eff.Cockpit.MonitorURL, false); err != nil {
		return Config{}, err
	}
	for _, dagName := range eff.Cockpit.AllowedDaguDAGs {
		if strings.ContainsAny(dagName, " \t\r\n/\\;\"'`$") || strings.Contains(dagName, "..") {
			return Config{}, fmt.Errorf("%w: cockpit.allowed_dagu_dags entry %q is invalid", ErrRuntimeSettingsInvalid, dagName)
		}
	}
	for route, probeURL := range ov.RouteProbeURLs {
		if err := validateCockpitURL("route_probe_urls["+route+"]", probeURL, false); err != nil {
			return Config{}, err
		}
		if strings.TrimSpace(base.RouteProbeTokenEnvs[route]) != "" {
			baseOrigin := normalizedURLOrigin(base.RouteProbeURLs[route])
			if baseOrigin == "" || normalizedURLOrigin(probeURL) != baseOrigin {
				return Config{}, fmt.Errorf("%w: route_probe_urls[%q] has a server-managed credential and its origin cannot be changed from Cockpit", ErrRuntimeSettingsForbidden, route)
			}
		}
	}
	for route, probeURL := range eff.RouteProbeURLs {
		if err := validateCockpitURL("route_probe_urls["+route+"]", probeURL, false); err != nil {
			return Config{}, err
		}
	}
	if eff.PollIntervalMS < 50 || eff.PollIntervalMS > 60000 {
		return Config{}, fmt.Errorf("%w: poll_interval_ms must be between 50 and 60000", ErrRuntimeSettingsInvalid)
	}
	if eff.DispatchIntervalMS < 50 || eff.DispatchIntervalMS > 60000 {
		return Config{}, fmt.Errorf("%w: dispatch_interval_ms must be between 50 and 60000", ErrRuntimeSettingsInvalid)
	}
	if eff.MaxOutboxAttempts < 1 || eff.MaxOutboxAttempts > 50 {
		return Config{}, fmt.Errorf("%w: max_outbox_attempts must be between 1 and 50", ErrRuntimeSettingsInvalid)
	}
	if eff.RoutineTickIntervalMs < 0 || eff.RoutineTickIntervalMs > 300000 {
		return Config{}, fmt.Errorf("%w: routine_tick_interval_ms must be between 0 and 300000", ErrRuntimeSettingsInvalid)
	}

	// Run core Config.Validate(), allowing Cockpit-stored telegram_bot_token to satisfy telegram_poller.
	validateCfg := eff
	if validateCfg.TelegramPoller.Enabled && strings.TrimSpace(validateCfg.TelegramPoller.TokenEnv) == "" && strings.TrimSpace(validateCfg.Consumers.TelegramTokenEnv) == "" {
		if hasSecret != nil && hasSecret(SecretTelegramBotToken) {
			validateCfg.TelegramPoller.TokenEnv = "COCKPIT_SECRET_CONFIGURED"
		}
	}
	if err := validateCfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("%w: %v", ErrRuntimeSettingsInvalid, err)
	}
	return eff, nil
}

func validateSafeModelName(label, val string) error {
	val = strings.TrimSpace(val)
	if val == "" || len(val) > 128 || strings.ContainsAny(val, " \t\r\n\x00;\"'`$") {
		return fmt.Errorf("%w: %s is invalid", ErrRuntimeSettingsInvalid, label)
	}
	return nil
}

func validateQuietHours(start, end string) error {
	s, e := strings.TrimSpace(start), strings.TrimSpace(end)
	if s == "" && e == "" {
		return nil
	}
	if !hhmmRe.MatchString(s) || !hhmmRe.MatchString(e) {
		return fmt.Errorf("%w: quiet hours start and end must both be HH:MM (24-hour) or both empty", ErrRuntimeSettingsInvalid)
	}
	return nil
}

// validateCockpitURL enforces strict http(s) scheme, no embedded credentials, and SSRF protection
// against cloud metadata endpoints (plus link-local restriction for external webhook URLs).
func validateCockpitURL(label, raw string, blockLinkLocal bool) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if len(trimmed) > 2048 || strings.ContainsAny(trimmed, " \t\r\n\x00") {
		return fmt.Errorf("%w: %s contains unsafe characters", ErrRuntimeSettingsInvalid, label)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%w: %s must be a valid http:// or https:// URL", ErrRuntimeSettingsInvalid, label)
	}
	if parsed.User != nil {
		return fmt.Errorf("%w: %s must not embed credentials in URL", ErrRuntimeSettingsInvalid, label)
	}
	host := strings.ToLower(strings.TrimSpace(parsed.Hostname()))
	if host == "" {
		return fmt.Errorf("%w: %s host is required", ErrRuntimeSettingsInvalid, label)
	}
	if host == "metadata" || strings.HasPrefix(host, "metadata.") || strings.HasSuffix(host, ".internal") || strings.HasPrefix(host, "fd00:ec2:") {
		return fmt.Errorf("%w: %s targets a blocked metadata host", ErrRuntimeSettingsInvalid, label)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
			return fmt.Errorf("%w: %s targets a blocked IP range", ErrRuntimeSettingsInvalid, label)
		}
	}
	_ = blockLinkLocal
	return nil
}

// normalizedURLOrigin returns lowercase "scheme://host[:port]" with default ports normalized.
func normalizedURLOrigin(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		return scheme + "://" + net.JoinHostPort(host, port)
	}
	return scheme + "://" + host
}

// SafeDialContext wraps net.Dialer to enforce dial-time IP destination policy (blocking
// unspecified, multicast, and link-local/metadata addresses after DNS resolution).
func SafeDialContext(loopbackOnly bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		for _, ipAddr := range ips {
			ip := ipAddr.IP
			if loopbackOnly {
				if !ip.IsLoopback() {
					return nil, fmt.Errorf("blocked non-loopback dial address %s", ip.String())
				}
			} else if ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
				return nil, fmt.Errorf("blocked dial address %s", ip.String())
			}
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("no IP addresses resolved for %q", host)
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
	}
}
func SanitizeEffectiveConfig(cfg Config) RuntimeSettingsEffective {
	cfg.ApplyDefaults()
	var out RuntimeSettingsEffective
	out.GitHubWebhook.Enabled = cfg.GitHubWebhook.Enabled
	out.GitHubWebhook.AllowedEvents = nonNilStrings(cfg.GitHubWebhook.AllowedEvents)
	out.GitHubWebhook.ReleaseDAGs = cloneReleaseDAGs(cfg.GitHubWebhook.ReleaseDAGs)
	out.GitHubWebhook.HoldAllNonOwnerIssues = cfg.GitHubWebhook.HoldAllNonOwnerIssues
	if out.GitHubWebhook.ReleaseDAGs == nil {
		out.GitHubWebhook.ReleaseDAGs = map[string]GitHubReleaseDAGConfig{}
	}

	out.DefaultModel = cfg.DefaultModel
	out.TriageModel = cfg.TriageModel
	out.FallbackModel = cfg.FallbackModel
	out.DeepModel = cfg.DeepModel
	out.DreamModel = cfg.DreamModel
	out.IssueGuardModels = nonNilStrings(cfg.IssueGuardModels)

	out.Vision.Enabled = cfg.Vision.Enabled
	out.Vision.Models = nonNilStrings(cfg.Vision.Models)
	out.Vision.TimeoutSeconds = cfg.Vision.TimeoutSeconds
	out.Vision.MaxImageBytes = cfg.Vision.MaxImageBytes
	out.Vision.MaxOutputBytes = cfg.Vision.MaxOutputBytes

	out.ImageGen.Enabled = cfg.ImageGen.Enabled
	out.ImageGen.ComfyUIGatewayURL = cfg.ImageGen.ComfyUIGatewayURL
	out.ImageGen.ComfyUIURL = cfg.ImageGen.ComfyUIURL
	out.ImageGen.ComfyUIGuardURL = cfg.ImageGen.ComfyUIGuardURL
	out.ImageGen.MagpieFallback = cfg.ImageGen.MagpieFallback
	out.ImageGen.MagpieModel = cfg.ImageGen.MagpieModel
	out.ImageGen.MagpieFallbackModel = cfg.ImageGen.MagpieFallbackModel
	out.ImageGen.TimeoutSeconds = cfg.ImageGen.TimeoutSeconds

	out.WebSearch.Enabled = cfg.WebSearch.Enabled
	out.WebSearch.DefaultCount = cfg.WebSearch.DefaultCount
	out.WebSearch.TimeoutSeconds = cfg.WebSearch.TimeoutSeconds
	out.WebSearch.MaxResultBytes = cfg.WebSearch.MaxResultBytes

	out.TelegramPoller.Enabled = cfg.TelegramPoller.Enabled
	out.TelegramPoller.AccountID = cfg.TelegramPoller.AccountID
	if cfg.TelegramPoller.AllowedUserIDs != nil {
		out.TelegramPoller.AllowedUserIDs = append([]int64(nil), cfg.TelegramPoller.AllowedUserIDs...)
	} else {
		out.TelegramPoller.AllowedUserIDs = []int64{}
	}
	out.TelegramPoller.PollTimeoutSeconds = cfg.TelegramPoller.PollTimeoutSeconds

	out.Notifications = NotificationsConfig{
		Enabled: cfg.Notifications.Enabled,
		Targets: append([]NotificationTarget(nil), cfg.Notifications.Targets...),
		Events:  nonNilStrings(cfg.Notifications.Events),
	}
	if out.Notifications.Targets == nil {
		out.Notifications.Targets = []NotificationTarget{}
	}

	out.Consumers.QuietHoursStart = cfg.Consumers.QuietHoursStart
	out.Consumers.QuietHoursEnd = cfg.Consumers.QuietHoursEnd
	out.Consumers.QuietHoursTimezone = cfg.Consumers.QuietHoursTimezone
	out.Consumers.ReplyWebhookConfigured = strings.TrimSpace(cfg.Consumers.ReplyWebhookURL) != ""
	out.Consumers.ReplyEmailWebhookConfigured = strings.TrimSpace(cfg.Consumers.ReplyEmailWebhookURL) != ""

	out.Proactive.ChannelOrder = nonNilStrings(cfg.Proactive.ChannelOrder)
	out.Proactive.Timezone = cfg.Proactive.EffectiveTimezone(cfg.Consumers)
	out.Proactive.ControlTowerDigestTime = cfg.Proactive.ControlTowerDigestTime
	out.Proactive.TelegramChatID = cfg.Proactive.TelegramChatID
	out.Proactive.Approvals.GitHubEnabled = cfg.Proactive.Approvals.IsGitHubEnabled()
	out.Proactive.Approvals.SelfEvolveEnabled = cfg.Proactive.Approvals.IsSelfEvolveEnabled()
	out.Proactive.Approvals.SelfEvolveDigestTime = cfg.Proactive.Approvals.SelfEvolveDigestTime
	out.Proactive.Approvals.ApprovalTTLHours = cfg.Proactive.Approvals.ApprovalTTLHours
	out.Proactive.Approvals.ReminderHours = cfg.Proactive.Approvals.EffectiveReminderHours()
	out.Proactive.Approvals.UrgentBypassQuiet = cfg.Proactive.Approvals.IsUrgentBypassQuiet()
	out.Proactive.Chat.Enabled = cfg.Proactive.Chat.Enabled
	out.Proactive.Chat.Model = cfg.Proactive.Chat.Model
	out.Proactive.Chat.DailyCap = cfg.Proactive.Chat.DailyCap
	out.Proactive.Chat.MinIdleMinutes = cfg.Proactive.Chat.MinIdleMinutes
	out.Proactive.Chat.MinGapHours = cfg.Proactive.Chat.MinGapHours
	out.Proactive.Chat.MaxJitterMins = cfg.Proactive.Chat.EffectiveMaxJitterMins()
	out.Proactive.Chat.MaxUnanswered = cfg.Proactive.Chat.MaxUnanswered
	out.Proactive.Chat.UnansweredCooldownHours = cfg.Proactive.Chat.EffectiveUnansweredCooldownHours()
	out.Proactive.Chat.EvalBackoffMinutes = cfg.Proactive.Chat.EffectiveEvalBackoffMinutes()
	out.Proactive.Chat.TriggerOpenThread = cfg.Proactive.Chat.IsTriggerOpenThread()
	out.Proactive.Chat.TriggerInfoSources = cfg.Proactive.Chat.IsTriggerInfoSources()
	out.Proactive.Chat.TriggerDiaryFollowup = cfg.Proactive.Chat.IsTriggerDiaryFollowup()
	out.Proactive.Chat.TriggerAmbient = cfg.Proactive.Chat.IsTriggerAmbient()
	out.Proactive.Chat.AllowStickers = cfg.Proactive.Chat.IsAllowStickers()
	out.Proactive.TelegramReactions.InboundEnabled = cfg.Proactive.TelegramReactions.IsInboundEnabled()
	out.Proactive.TelegramReactions.OutboundEnabled = cfg.Proactive.TelegramReactions.IsOutboundEnabled()

	out.PersonaDigest.Enabled = cfg.PersonaDigest.Enabled
	out.PersonaDigest.OwnerID = cfg.PersonaDigest.OwnerID
	out.PersonaDigest.TelegramChatID = cfg.PersonaDigest.TelegramChatID

	if cfg.CronJobs != nil {
		out.CronJobs = append([]CronJobConfig(nil), cfg.CronJobs...)
	} else {
		out.CronJobs = []CronJobConfig{}
	}
	out.DreamMinIntervalSeconds = cfg.DreamMinIntervalSeconds
	out.DreamMinSignals = cfg.DreamMinSignals

	out.InfoSources.Enabled = cfg.InfoSources.Enabled
	out.InfoSources.XFeedBaseURL = cfg.InfoSources.XFeedBaseURL
	out.InfoSources.XFeedFallbackURLs = nonNilStrings(cfg.InfoSources.XFeedFallbackURLs)
	out.InfoSources.DefaultScope = cfg.InfoSources.DefaultScope
	out.InfoSources.MaxItemsPerSource = cfg.InfoSources.MaxItemsPerSource

	hk := cfg.Housekeep.normalized()
	out.Housekeep.Enabled = hk.isEnabled()
	out.Housekeep.IntervalHours = hk.IntervalHours
	out.Housekeep.ProcessedSignalsDays = hk.ProcessedSignalsDays
	out.Housekeep.DeadLetterSignalsDays = hk.DeadLetterSignalsDays
	out.Housekeep.TerminalOutboxDays = hk.TerminalOutboxDays
	out.Housekeep.TerminalTasksDays = hk.TerminalTasksDays
	out.Housekeep.RetrievalAuditDays = hk.RetrievalAuditDays
	out.Housekeep.DeviceOutboxDays = hk.DeviceOutboxDays
	out.Housekeep.ComponentLogsDays = hk.ComponentLogsDays
	out.Housekeep.RunVacuum = hk.shouldVacuum()

	out.Cockpit.Enabled = cfg.Cockpit.Enabled
	out.Cockpit.AllowedDaguDAGs = nonNilStrings(cfg.Cockpit.AllowedDaguDAGs)
	out.Cockpit.ServiceProbes = cloneStringMap(cfg.Cockpit.ServiceProbes)
	if out.Cockpit.ServiceProbes == nil {
		out.Cockpit.ServiceProbes = map[string]string{}
	}
	out.Cockpit.MonitorLabel = cfg.Cockpit.MonitorLabel
	out.Cockpit.MonitorURL = cfg.Cockpit.MonitorURL
	out.Cockpit.LogFiles = cloneStringMap(cfg.Cockpit.LogFiles)
	if out.Cockpit.LogFiles == nil {
		out.Cockpit.LogFiles = map[string]string{}
	}
	out.Cockpit.LogIngest = cfg.Cockpit.LogIngest.Normalized()
	out.MemoryRetrieval.DecayHalfLifeDays = cfg.MemoryRetrieval.DecayHalfLifeDays
	out.MemoryRetrieval.DecayFloor = cfg.MemoryRetrieval.DecayFloor
	out.MemoryTags.AssistantAutoTag = cfg.MemoryTags.IsAssistantAutoTag()
	out.MemoryTags.MaxActiveTags = cfg.MemoryTags.MaxActiveTags

	if cfg.HandoffRoutes != nil {
		out.HandoffRoutes = append([]RoutePolicy(nil), cfg.HandoffRoutes...)
	} else {
		out.HandoffRoutes = []RoutePolicy{}
	}
	out.RouteProbeURLs = cloneStringMap(cfg.RouteProbeURLs)
	if out.RouteProbeURLs == nil {
		out.RouteProbeURLs = map[string]string{}
	}
	out.OpsLogsEnabled = true
	out.MemoryDisabled = cfg.MemoryDisabled
	out.PersonaDisabled = cfg.PersonaDisabled
	out.DiaryDisabled = cfg.DiaryDisabled

	out.LogLevel = cfg.LogLevel
	out.PollIntervalMS = cfg.PollIntervalMS
	out.DispatchIntervalMS = cfg.DispatchIntervalMS
	out.MaxOutboxAttempts = cfg.MaxOutboxAttempts
	out.RoutineTickIntervalMs = cfg.RoutineTickIntervalMs
	return out
}

// RuntimeSettingsStore persists versioned runtime overrides and audit rows in PostgreSQL or SQLite
// (with an in-memory fallback when db is nil).
type RuntimeSettingsStore struct {
	db    *sql.DB
	mu    sync.RWMutex
	mem   RuntimeSettingsRecord
	audit []RuntimeSettingsAuditEntry
	clock func() time.Time
}

// NewRuntimeSettingsStore constructs a RuntimeSettingsStore backed by db (or memory when db == nil).
func NewRuntimeSettingsStore(db *sql.DB) *RuntimeSettingsStore {
	return &RuntimeSettingsStore{
		db: db,
		mem: RuntimeSettingsRecord{
			Scope: runtimeSettingsGlobalScope,
		},
		clock: func() time.Time { return time.Now().UTC() },
	}
}

// Load reads the current versioned runtime settings overrides.
func (s *RuntimeSettingsStore) Load(ctx context.Context) (RuntimeSettingsRecord, error) {
	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.mem, nil
	}
	var rec RuntimeSettingsRecord
	var rawOverrides string
	err := s.db.QueryRowContext(ctx,
		`SELECT scope, version, overrides_json, updated_at, updated_by FROM runtime_settings WHERE scope = $1`,
		runtimeSettingsGlobalScope,
	).Scan(&rec.Scope, &rec.Version, &rawOverrides, &rec.UpdatedAt, &rec.UpdatedBy)
	if errors.Is(err, sql.ErrNoRows) {
		return RuntimeSettingsRecord{Scope: runtimeSettingsGlobalScope}, nil
	}
	if err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("load runtime settings: %w", err)
	}
	if strings.TrimSpace(rawOverrides) != "" {
		if uerr := json.Unmarshal([]byte(rawOverrides), &rec.Overrides); uerr != nil {
			return RuntimeSettingsRecord{}, fmt.Errorf("decode runtime settings overrides: %w", uerr)
		}
	}
	return rec, nil
}

// Save atomically persists merged runtime overrides, increments version, and appends an audit entry.
func (s *RuntimeSettingsStore) Save(ctx context.Context, actor string, overrides RuntimeSettingsOverride, changedKeys []string, summary string) (RuntimeSettingsRecord, error) {
	now := s.clock().UTC()
	keysJSON, err := json.Marshal(nonNilStrings(changedKeys))
	if err != nil {
		return RuntimeSettingsRecord{}, err
	}
	ovJSON, err := json.Marshal(overrides)
	if err != nil {
		return RuntimeSettingsRecord{}, err
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.mem.Version++
		s.mem.Overrides = overrides
		s.mem.UpdatedAt = now
		s.mem.UpdatedBy = actor
		s.audit = append([]RuntimeSettingsAuditEntry{{
			ID:          newSettingsAuditID(now),
			Scope:       runtimeSettingsGlobalScope,
			Version:     s.mem.Version,
			Actor:       actor,
			Action:      "update",
			ChangedKeys: nonNilStrings(changedKeys),
			Summary:     summary,
			CreatedAt:   now,
		}}, s.audit...)
		if len(s.audit) > 100 {
			s.audit = s.audit[:100]
		}
		return s.mem, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("begin runtime settings tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var curVersion int
	err = tx.QueryRowContext(ctx, `SELECT version FROM runtime_settings WHERE scope = $1`, runtimeSettingsGlobalScope).Scan(&curVersion)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return RuntimeSettingsRecord{}, fmt.Errorf("query runtime settings version: %w", err)
	}
	nextVersion := curVersion + 1
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_settings (scope, version, overrides_json, updated_at, updated_by)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (scope) DO UPDATE SET
			version = excluded.version,
			overrides_json = excluded.overrides_json,
			updated_at = excluded.updated_at,
			updated_by = excluded.updated_by`,
		runtimeSettingsGlobalScope, nextVersion, string(ovJSON), now, actor,
	); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("upsert runtime settings: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_settings_audit (id, scope, version, actor, action, changed_keys_json, summary, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		newSettingsAuditID(now), runtimeSettingsGlobalScope, nextVersion, actor, "update", string(keysJSON), summary, now,
	); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("insert runtime settings audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("commit runtime settings: %w", err)
	}
	return RuntimeSettingsRecord{
		Scope:     runtimeSettingsGlobalScope,
		Version:   nextVersion,
		Overrides: overrides,
		UpdatedAt: now,
		UpdatedBy: actor,
	}, nil
}

// Reset atomically clears all dynamic runtime overrides back to static config.json defaults.
func (s *RuntimeSettingsStore) Reset(ctx context.Context, actor string) (RuntimeSettingsRecord, error) {
	now := s.clock().UTC()
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.mem.Version++
		s.mem.Overrides = RuntimeSettingsOverride{}
		s.mem.UpdatedAt = now
		s.mem.UpdatedBy = actor
		s.audit = append([]RuntimeSettingsAuditEntry{{
			ID:          newSettingsAuditID(now),
			Scope:       runtimeSettingsGlobalScope,
			Version:     s.mem.Version,
			Actor:       actor,
			Action:      "reset",
			ChangedKeys: []string{"*"},
			Summary:     "Reset all Cockpit runtime overrides to static config.json defaults",
			CreatedAt:   now,
		}}, s.audit...)
		return s.mem, nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("begin runtime settings reset tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var curVersion int
	err = tx.QueryRowContext(ctx, `SELECT version FROM runtime_settings WHERE scope = $1`, runtimeSettingsGlobalScope).Scan(&curVersion)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return RuntimeSettingsRecord{}, fmt.Errorf("query runtime settings version: %w", err)
	}
	nextVersion := curVersion + 1
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_settings (scope, version, overrides_json, updated_at, updated_by)
		VALUES ($1, $2, '{}', $3, $4)
		ON CONFLICT (scope) DO UPDATE SET
			version = excluded.version,
			overrides_json = '{}',
			updated_at = excluded.updated_at,
			updated_by = excluded.updated_by`,
		runtimeSettingsGlobalScope, nextVersion, now, actor,
	); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("reset runtime settings: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_settings_audit (id, scope, version, actor, action, changed_keys_json, summary, created_at)
		VALUES ($1, $2, $3, $4, 'reset', '["*"]', $5, $6)`,
		newSettingsAuditID(now), runtimeSettingsGlobalScope, nextVersion, actor, "Reset all Cockpit runtime overrides to static config.json defaults", now,
	); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("insert runtime settings reset audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return RuntimeSettingsRecord{}, fmt.Errorf("commit runtime settings reset: %w", err)
	}
	return RuntimeSettingsRecord{
		Scope:     runtimeSettingsGlobalScope,
		Version:   nextVersion,
		Overrides: RuntimeSettingsOverride{},
		UpdatedAt: now,
		UpdatedBy: actor,
	}, nil
}

// RecordAudit appends an audit event for non-override operations (secret_set, secret_delete, cron_run).
// Callers must never pass plaintext secret values into changedKeys or summary.
func (s *RuntimeSettingsStore) RecordAudit(ctx context.Context, actor, action string, changedKeys []string, summary string) error {
	now := s.clock().UTC()
	keysJSON, err := json.Marshal(nonNilStrings(changedKeys))
	if err != nil {
		return err
	}
	if s.db == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.audit = append([]RuntimeSettingsAuditEntry{{
			ID:          newSettingsAuditID(now),
			Scope:       runtimeSettingsGlobalScope,
			Version:     s.mem.Version,
			Actor:       actor,
			Action:      action,
			ChangedKeys: nonNilStrings(changedKeys),
			Summary:     summary,
			CreatedAt:   now,
		}}, s.audit...)
		if len(s.audit) > 100 {
			s.audit = s.audit[:100]
		}
		return nil
	}
	var curVersion int
	_ = s.db.QueryRowContext(ctx, `SELECT version FROM runtime_settings WHERE scope = $1`, runtimeSettingsGlobalScope).Scan(&curVersion)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO runtime_settings_audit (id, scope, version, actor, action, changed_keys_json, summary, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		newSettingsAuditID(now), runtimeSettingsGlobalScope, curVersion, actor, action, string(keysJSON), summary, now,
	)
	if err != nil {
		return fmt.Errorf("insert runtime settings audit: %w", err)
	}
	return nil
}

// ListAudit returns the most recent settings audit entries (newest first).
func (s *RuntimeSettingsStore) ListAudit(ctx context.Context, limit int) ([]RuntimeSettingsAuditEntry, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	if s.db == nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		n := len(s.audit)
		if n > limit {
			n = limit
		}
		out := make([]RuntimeSettingsAuditEntry, n)
		copy(out, s.audit[:n])
		return out, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, scope, version, actor, action, changed_keys_json, summary, created_at
		FROM runtime_settings_audit
		WHERE scope = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2`,
		runtimeSettingsGlobalScope, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list runtime settings audit: %w", err)
	}
	defer rows.Close()
	out := []RuntimeSettingsAuditEntry{}
	for rows.Next() {
		var e RuntimeSettingsAuditEntry
		var keysRaw string
		if err := rows.Scan(&e.ID, &e.Scope, &e.Version, &e.Actor, &e.Action, &keysRaw, &e.Summary, &e.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(keysRaw), &e.ChangedKeys)
		if e.ChangedKeys == nil {
			e.ChangedKeys = []string{}
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func newSettingsAuditID(now time.Time) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("rs-%020d-%s", now.UTC().UnixNano(), hex.EncodeToString(b[:]))
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return out
}

func cloneReleaseDAGs(in map[string]GitHubReleaseDAGConfig) map[string]GitHubReleaseDAGConfig {
	if in == nil {
		return nil
	}
	out := make(map[string]GitHubReleaseDAGConfig, len(in))
	for k, v := range in {
		cp := GitHubReleaseDAGConfig{DAG: strings.TrimSpace(v.DAG)}
		if len(v.ExtraParams) > 0 {
			cp.ExtraParams = make(map[string]string, len(v.ExtraParams))
			for pk, pv := range v.ExtraParams {
				cp.ExtraParams[strings.TrimSpace(pk)] = strings.TrimSpace(pv)
			}
		}
		if len(v.TrustedActors) > 0 {
			seenActors := make(map[string]struct{}, len(v.TrustedActors))
			for _, a := range v.TrustedActors {
				trimmed := strings.TrimSpace(a)
				if trimmed != "" {
					key := strings.ToLower(trimmed)
					if _, dup := seenActors[key]; dup {
						continue
					}
					seenActors[key] = struct{}{}
				}
				cp.TrustedActors = append(cp.TrustedActors, trimmed)
			}
		}
		out[strings.ToLower(strings.TrimSpace(k))] = cp
	}
	return out
}

func trimNonEmptyStrings(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
