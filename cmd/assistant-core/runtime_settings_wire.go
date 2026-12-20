package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/adapters/emitters/cron"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func buildCronJobsFromConfig(jobs []assistant.CronJobConfig) []cron.Job {
	out := make([]cron.Job, 0, len(jobs))
	for _, j := range jobs {
		if !j.IsEnabled() {
			continue
		}
		if strings.TrimSpace(j.Name) == "" || j.IntervalSeconds <= 0 {
			continue
		}
		out = append(out, cron.Job{
			Name:     strings.TrimSpace(j.Name),
			Interval: time.Duration(j.IntervalSeconds) * time.Second,
			Payload:  j.Payload,
		})
	}
	return out
}

func discoverRuntimeSettings(ctx context.Context, modelHubURL, hubToken, daguURL, daguTok string) assistant.RuntimeSettingsDiscovery {
	out := assistant.RuntimeSettingsDiscovery{
		Models:   []string{},
		DaguDAGs: []string{},
	}
	client := &http.Client{Timeout: 4 * time.Second}

	if base := strings.TrimRight(strings.TrimSpace(modelHubURL), "/"); base != "" {
		modelsURL := base + "/v1/models"
		if strings.HasSuffix(base, "/v1") {
			modelsURL = base + "/models"
		}
		reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, modelsURL, nil)
		if err == nil {
			if tok := strings.TrimSpace(hubToken); tok != "" {
				req.Header.Set("Authorization", "Bearer "+tok)
			}
			resp, rerr := client.Do(req)
			if rerr != nil {
				out.Warnings = append(out.Warnings, fmt.Sprintf("model hub discovery failed: %v", rerr))
			} else {
				body, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
				_ = resp.Body.Close()
				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					var parsed struct {
						Data []struct {
							ID string `json:"id"`
						} `json:"data"`
					}
					if jerr := json.Unmarshal(body, &parsed); jerr == nil {
						seen := map[string]bool{}
						for _, item := range parsed.Data {
							id := strings.TrimSpace(item.ID)
							if id != "" && !seen[id] {
								seen[id] = true
								out.Models = append(out.Models, id)
							}
						}
					} else {
						out.Warnings = append(out.Warnings, "model hub returned unreadable /v1/models payload")
					}
				} else {
					out.Warnings = append(out.Warnings, fmt.Sprintf("model hub /v1/models returned HTTP %d", resp.StatusCode))
				}
			}
		}
		cancel()
	}

	if discoverer := assistant.DaguWorkflowDiscoverer(daguURL, daguTok, client); discoverer != nil {
		tools, derr := discoverer(ctx)
		if derr != nil {
			out.Warnings = append(out.Warnings, fmt.Sprintf("dagu DAG discovery failed: %v", derr))
		} else {
			seen := map[string]bool{}
			for _, t := range tools {
				name := strings.TrimSpace(t.Name)
				if name != "" && !seen[name] {
					seen[name] = true
					out.DaguDAGs = append(out.DaguDAGs, name)
				}
			}
		}
	}

	sort.Strings(out.Models)
	sort.Strings(out.DaguDAGs)
	return out
}

type runtimeHotReloadRefs struct {
	imageGen           *assistant.ChainedImageGenerator
	startupImageGen    assistant.ImageGenConfig
	logger             *slog.Logger
	modelClient        *assistant.OpenAIModelClient
	triageClient       *assistant.OpenAIModelClient
	deepClient         *assistant.OpenAIModelClient
	mechClient         *assistant.OpenAIModelClient
	apiServer          *assistant.Server
	cronEmitter        *cron.Emitter
	ledger             interface{ SetRouteResolver(assistant.RouteEnvelopeResolver) }
	daguCreds          daguCredentials
	skillRegistry      *assistant.SkillRegistry
	hasGitHubPublisher bool
	fleetOwner         string
	hkMu                  *sync.RWMutex
	hkCfg                 *assistant.HousekeepConfig
	diaryLocalOnlyMu      *sync.RWMutex
	diaryLocalOnly        *bool
	opsLogsMu             *sync.RWMutex
	opsLogsEnabled        *bool
	opsLogsLocalOnly      *bool
	notificationsMu       *sync.RWMutex
	notificationsCfg      *assistant.NotificationsConfig
	proactiveMu           *sync.RWMutex
	proactiveCfg          *assistant.ProactiveConfig
	memoryRetrievalMu     *sync.RWMutex
	memoryRetrievalCfg    *assistant.MemoryRetrievalConfig
	memoryTagsMu          *sync.RWMutex
	memoryTagsCfg         *assistant.MemoryTagsConfig
	quietHoursMu          *sync.RWMutex
	quietHoursCfg         *reply.QuietHours
	replyConsumers        []*reply.Consumer
	holdAllNonOwnerMu     *sync.RWMutex
	holdAllNonOwnerIssues *bool
	issueGuardMu          *sync.RWMutex
	issueGuardModels      *[]string
	contextFreezeMu           *sync.RWMutex
	memoryDisabled            *bool
	personaDisabled           *bool
	diaryDisabled             *bool
	settingsStore             *assistant.RuntimeSettingsStore
	infoSourcesRunner         interface{ UpdateCrawlOptions(string, []string, string, int) }
	startupInfoSourcesEnabled bool
}

func cloneNotificationsConfig(cfg assistant.NotificationsConfig) assistant.NotificationsConfig {
	out := cfg
	if cfg.Targets != nil {
		out.Targets = append([]assistant.NotificationTarget(nil), cfg.Targets...)
	}
	if cfg.Events != nil {
		out.Events = append([]string(nil), cfg.Events...)
	}
	return out
}

func cloneProactiveConfig(cfg assistant.ProactiveConfig) assistant.ProactiveConfig {
	out := cfg
	if cfg.ChannelOrder != nil {
		out.ChannelOrder = append([]string(nil), cfg.ChannelOrder...)
	}
	if cfg.Approvals.GitHubEnabled != nil {
		v := *cfg.Approvals.GitHubEnabled
		out.Approvals.GitHubEnabled = &v
	}
	if cfg.Approvals.SelfEvolveEnabled != nil {
		v := *cfg.Approvals.SelfEvolveEnabled
		out.Approvals.SelfEvolveEnabled = &v
	}
	if cfg.Approvals.ReminderHours != nil {
		v := *cfg.Approvals.ReminderHours
		out.Approvals.ReminderHours = &v
	}
	if cfg.Approvals.UrgentBypassQuiet != nil {
		v := *cfg.Approvals.UrgentBypassQuiet
		out.Approvals.UrgentBypassQuiet = &v
	}
	if cfg.Chat.MaxJitterMins != nil {
		v := *cfg.Chat.MaxJitterMins
		out.Chat.MaxJitterMins = &v
	}
	if cfg.Chat.UnansweredCooldownHours != nil {
		v := *cfg.Chat.UnansweredCooldownHours
		out.Chat.UnansweredCooldownHours = &v
	}
	if cfg.Chat.EvalBackoffMinutes != nil {
		v := *cfg.Chat.EvalBackoffMinutes
		out.Chat.EvalBackoffMinutes = &v
	}
	if cfg.Chat.TriggerOpenThread != nil {
		v := *cfg.Chat.TriggerOpenThread
		out.Chat.TriggerOpenThread = &v
	}
	if cfg.Chat.TriggerInfoSources != nil {
		v := *cfg.Chat.TriggerInfoSources
		out.Chat.TriggerInfoSources = &v
	}
	if cfg.Chat.TriggerDiaryFollowup != nil {
		v := *cfg.Chat.TriggerDiaryFollowup
		out.Chat.TriggerDiaryFollowup = &v
	}
	if cfg.Chat.TriggerAmbient != nil {
		v := *cfg.Chat.TriggerAmbient
		out.Chat.TriggerAmbient = &v
	}
	if cfg.Chat.AllowStickers != nil {
		v := *cfg.Chat.AllowStickers
		out.Chat.AllowStickers = &v
	}
	if cfg.TelegramReactions.InboundEnabled != nil {
		v := *cfg.TelegramReactions.InboundEnabled
		out.TelegramReactions.InboundEnabled = &v
	}
	if cfg.TelegramReactions.OutboundEnabled != nil {
		v := *cfg.TelegramReactions.OutboundEnabled
		out.TelegramReactions.OutboundEnabled = &v
	}
	return out
}

func cloneMemoryTagsConfig(cfg assistant.MemoryTagsConfig) assistant.MemoryTagsConfig {
	out := cfg
	if cfg.AssistantAutoTag != nil {
		v := *cfg.AssistantAutoTag
		out.AssistantAutoTag = &v
	}
	return out
}

func (r *runtimeHotReloadRefs) apply(ctx context.Context, eff assistant.Config, changedKeys []string) (hotReloaded []string, restartRequired []string) {
	hasKey := func(k string) bool {
		for _, ck := range changedKeys {
			if ck == "*" || ck == k {
				return true
			}
		}
		return false
	}

	if hasKey("log_level") {
		if lvl, err := assistant.ParseLogLevel(eff.LogLevel); err == nil && logging.SetLevel(r.logger, lvl) {
			hotReloaded = append(hotReloaded, "log_level")
		} else {
			restartRequired = append(restartRequired, "log_level")
		}
	}
	if hasKey("default_model") {
		if r.modelClient != nil {
			r.modelClient.SetModel(eff.DefaultModel)
		}
		hotReloaded = append(hotReloaded, "default_model")
	}
	if hasKey("triage_model") {
		if r.triageClient != nil {
			r.triageClient.SetModel(eff.TriageModel)
		}
		if r.mechClient != nil {
			r.mechClient.SetModel(eff.TriageModel)
		}
		hotReloaded = append(hotReloaded, "triage_model")
	}
	if hasKey("fallback_model") {
		for _, client := range []*assistant.OpenAIModelClient{r.modelClient, r.triageClient, r.mechClient, r.deepClient} {
			if client != nil {
				client.SetFallbackModel(eff.FallbackModel)
			}
		}
		hotReloaded = append(hotReloaded, "fallback_model")
	}
	if hasKey("deep_model") {
		if r.deepClient != nil {
			r.deepClient.SetModel(eff.DeepModel)
		}
		hotReloaded = append(hotReloaded, "deep_model")
	}
	if hasKey("cockpit") {
		if r.apiServer != nil {
			r.apiServer.UpdateCockpitRuntime(eff.Cockpit)
			reg := buildRuntimeCapabilityRegistryWithOptions(eff, r.daguCreds, r.skillRegistry, r.hasGitHubPublisher)
			r.apiServer.SetCapabilityRegistry(reg, r.fleetOwner)
		}
		hotReloaded = append(hotReloaded, "cockpit")
	}
	if hasKey("cron_jobs") {
		if r.cronEmitter != nil {
			r.cronEmitter.SetJobs(buildCronJobsFromConfig(eff.CronJobs))
		}
		hotReloaded = append(hotReloaded, "cron_jobs")
	}
	if hasKey("handoff_routes") {
		if r.ledger != nil {
			routes := make(map[string]assistant.RoutePolicy, len(eff.HandoffRoutes))
			for _, route := range eff.HandoffRoutes {
				routes[route.DAG] = route
			}
			r.ledger.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: routes})
		}
		hotReloaded = append(hotReloaded, "handoff_routes")
	}
	if hasKey("housekeep") {
		if r.hkMu != nil && r.hkCfg != nil {
			r.hkMu.Lock()
			*r.hkCfg = eff.Housekeep
			r.hkMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "housekeep")
	}
	if hasKey("diary_local_only") {
		if r.diaryLocalOnlyMu != nil && r.diaryLocalOnly != nil && r.settingsStore != nil {
			localOnly := false
			if rec, err := r.settingsStore.Load(ctx); err == nil && rec.Overrides.DiaryLocalOnly != nil {
				localOnly = *rec.Overrides.DiaryLocalOnly
			}
			r.diaryLocalOnlyMu.Lock()
			*r.diaryLocalOnly = localOnly
			r.diaryLocalOnlyMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "diary_local_only")
	}
	if hasKey("memory_disabled") {
		if r.contextFreezeMu != nil && r.memoryDisabled != nil {
			r.contextFreezeMu.Lock()
			*r.memoryDisabled = eff.MemoryDisabled
			r.contextFreezeMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "memory_disabled")
	}
	if hasKey("persona_disabled") {
		if r.contextFreezeMu != nil && r.personaDisabled != nil {
			r.contextFreezeMu.Lock()
			*r.personaDisabled = eff.PersonaDisabled
			r.contextFreezeMu.Unlock()
		}
		if r.triageClient != nil {
			r.triageClient.SetPersonaDisabled(eff.PersonaDisabled)
		}
		if r.modelClient != nil {
			r.modelClient.SetPersonaDisabled(eff.PersonaDisabled)
		}
		hotReloaded = append(hotReloaded, "persona_disabled")
	}
	if hasKey("diary_disabled") {
		if r.contextFreezeMu != nil && r.diaryDisabled != nil {
			r.contextFreezeMu.Lock()
			*r.diaryDisabled = eff.DiaryDisabled
			r.contextFreezeMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "diary_disabled")
	}
	if hasKey("ops_logs_enabled") {
		if r.opsLogsMu != nil && r.opsLogsEnabled != nil && r.settingsStore != nil {
			enabled := true
			if rec, err := r.settingsStore.Load(ctx); err == nil && rec.Overrides.OpsLogsEnabled != nil {
				enabled = *rec.Overrides.OpsLogsEnabled
			}
			r.opsLogsMu.Lock()
			*r.opsLogsEnabled = enabled
			r.opsLogsMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "ops_logs_enabled")
	}
	if hasKey("ops_logs_local_only") {
		if r.opsLogsMu != nil && r.opsLogsLocalOnly != nil && r.settingsStore != nil {
			localOnly := false
			if rec, err := r.settingsStore.Load(ctx); err == nil && rec.Overrides.OpsLogsLocalOnly != nil {
				localOnly = *rec.Overrides.OpsLogsLocalOnly
			}
			r.opsLogsMu.Lock()
			*r.opsLogsLocalOnly = localOnly
			r.opsLogsMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "ops_logs_local_only")
	}
	if hasKey("notifications") {
		if r.notificationsMu != nil && r.notificationsCfg != nil {
			r.notificationsMu.Lock()
			*r.notificationsCfg = cloneNotificationsConfig(eff.Notifications)
			r.notificationsMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "notifications")
	}
	if hasKey("consumers") || hasKey("proactive") {
		qh := reply.QuietHours{
			Start:    eff.Consumers.QuietHoursStart,
			End:      eff.Consumers.QuietHoursEnd,
			Timezone: eff.Proactive.EffectiveTimezone(eff.Consumers),
		}
		if r.quietHoursMu != nil && r.quietHoursCfg != nil {
			r.quietHoursMu.Lock()
			*r.quietHoursCfg = qh
			r.quietHoursMu.Unlock()
		}
		for _, rc := range r.replyConsumers {
			if rc != nil {
				rc.UpdateQuietHours(qh)
			}
		}
		if hasKey("consumers") {
			hotReloaded = append(hotReloaded, "consumers")
		}
		if hasKey("proactive") {
			if r.proactiveMu != nil && r.proactiveCfg != nil {
				r.proactiveMu.Lock()
				*r.proactiveCfg = cloneProactiveConfig(eff.Proactive)
				r.proactiveMu.Unlock()
			}
			hotReloaded = append(hotReloaded, "proactive")
		}
	}
	if hasKey("memory_retrieval") {
		if r.memoryRetrievalMu != nil && r.memoryRetrievalCfg != nil {
			r.memoryRetrievalMu.Lock()
			*r.memoryRetrievalCfg = eff.MemoryRetrieval
			r.memoryRetrievalMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "memory_retrieval")
	}
	if hasKey("memory_tags") {
		if r.memoryTagsMu != nil && r.memoryTagsCfg != nil {
			r.memoryTagsMu.Lock()
			*r.memoryTagsCfg = cloneMemoryTagsConfig(eff.MemoryTags)
			r.memoryTagsMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "memory_tags")
	}
	if hasKey("github_webhook") {
		if r.holdAllNonOwnerMu != nil && r.holdAllNonOwnerIssues != nil {
			r.holdAllNonOwnerMu.Lock()
			*r.holdAllNonOwnerIssues = eff.GitHubWebhook.HoldAllNonOwnerIssues
			r.holdAllNonOwnerMu.Unlock()
		}
	}
	if hasKey("issue_guard_models") {
		if r.issueGuardMu != nil && r.issueGuardModels != nil {
			r.issueGuardMu.Lock()
			*r.issueGuardModels = append([]string(nil), eff.IssueGuardModels...)
			r.issueGuardMu.Unlock()
		}
		hotReloaded = append(hotReloaded, "issue_guard_models")
	}

	if hasKey("image_gen") {
		img := eff.ImageGen
		if r.imageGen != nil {
			r.imageGen.SetModels(img.MagpieModel, img.MagpieFallbackModel)
			hotReloaded = append(hotReloaded, "image_gen.magpie_model", "image_gen.magpie_fallback_model")
		}
		img.MagpieModel, img.MagpieFallbackModel = r.startupImageGen.MagpieModel, r.startupImageGen.MagpieFallbackModel
		if img != r.startupImageGen {
			restartRequired = append(restartRequired, "image_gen")
		}
	}

	if hasKey("info_sources") {
		if r.infoSourcesRunner != nil {
			r.infoSourcesRunner.UpdateCrawlOptions(
				eff.InfoSources.XFeedBaseURL,
				eff.InfoSources.XFeedFallbackURLs,
				eff.InfoSources.DefaultScope,
				eff.InfoSources.MaxItemsPerSource,
			)
			hotReloaded = append(hotReloaded, "info_sources")
		}
		if eff.InfoSources.Enabled != r.startupInfoSourcesEnabled {
			restartRequired = append(restartRequired, "info_sources")
		}
	}

	restartKeys := []string{
		"github_webhook",
		"dream_model",
		"dream_min_interval_seconds",
		"dream_min_signals",
		"vision",
		"web_search",
		"telegram_poller",
		"persona_digest",
		"route_probe_urls",
		"poll_interval_ms",
		"dispatch_interval_ms",
		"max_outbox_attempts",
		"routine_tick_interval_ms",
	}
	for _, rk := range restartKeys {
		if hasKey(rk) {
			restartRequired = append(restartRequired, rk)
		}
	}
	return hotReloaded, restartRequired
}
