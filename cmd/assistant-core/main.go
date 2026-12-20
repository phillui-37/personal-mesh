package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/comfyui"
	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/adapters/emitters/cron"
	ghwebhook "github.com/phillui-37/personal-mesh/adapters/emitters/github"
	"github.com/phillui-37/personal-mesh/adapters/emitters/telegram"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/internal/sources"
	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "assistant-core error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runContext(ctx, args)
}
func runContext(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("assistant-core", flag.ContinueOnError)
	configPath := fs.String("config", strings.TrimSpace(os.Getenv("ASSISTANT_CONFIG")), "path to strict JSON config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*configPath) == "" {
		return errors.New("-config (or ASSISTANT_CONFIG) is required")
	}

	cfg, err := assistant.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	baseCfg := cfg

	runtimeSecrets, err := assistant.NewRuntimeSecretStore(cfg.StateDir, nil)
	if err != nil {
		return fmt.Errorf("load runtime secret store: %w", err)
	}

	authToken := ""
	if strings.TrimSpace(cfg.AuthTokenEnv) != "" {
		authToken, err = config.ResolveSecret(cfg.AuthTokenEnv, true)
		if err != nil {
			return err
		}
	}
	hubToken, err := config.ResolveSecret(cfg.ModelHubTokenEnv, false)
	if err != nil {
		return err
	}

	secrets := []string{authToken, hubToken}
	deviceTokens := make(map[string]assistant.DeviceIdentity, len(cfg.DeviceTokens))
	for _, deviceToken := range cfg.DeviceTokens {
		token, err := config.ResolveSecret(deviceToken.TokenEnv, true)
		if err != nil {
			return err
		}
		if _, exists := deviceTokens[token]; exists {
			return fmt.Errorf("device_tokens contain duplicate resolved token values")
		}
		deviceTokens[token] = assistant.DeviceIdentity{
			OwnerID:    strings.TrimSpace(deviceToken.OwnerID),
			DeviceID:   strings.TrimSpace(deviceToken.DeviceID),
			Role:       strings.TrimSpace(deviceToken.Role),
			CodeWorker: deviceToken.CodeWorker,
		}
		secrets = append(secrets, token)
	}

	var emailToken, comfyToken, tgToken, replyWebhookToken string
	probeTokens := make(map[string]string, len(cfg.RouteProbeTokenEnvs))
	for route, env := range cfg.RouteProbeTokenEnvs {
		token, resolveErr := config.ResolveSecret(env, false)
		if resolveErr != nil {
			return resolveErr
		}
		if token != "" {
			probeTokens[route] = token
			secrets = append(secrets, token)
		}
	}
	daguCreds, secrets, err := resolveDaguCredentials(cfg, secrets)
	if err != nil {
		return err
	}
	if cfg.Consumers.ComfyUITokenEnv != "" {
		comfyToken, err = config.ResolveSecret(cfg.Consumers.ComfyUITokenEnv, false)
		if err != nil {
			return err
		}
		secrets = append(secrets, comfyToken)
	}
	var imgGenComfyToken string
	if cfg.ImageGen.Enabled && strings.TrimSpace(cfg.ImageGen.ComfyUITokenEnv) != "" {
		imgGenComfyToken, err = config.ResolveSecret(cfg.ImageGen.ComfyUITokenEnv, false)
		if err != nil {
			return err
		}
		secrets = append(secrets, imgGenComfyToken)
	}
	if cfg.Consumers.TelegramTokenEnv != "" {
		tgToken, err = config.ResolveSecret(cfg.Consumers.TelegramTokenEnv, false)
		if err != nil {
			return err
		}
		secrets = append(secrets, tgToken)
	}
	pollerToken := tgToken
	if cfg.TelegramPoller.Enabled && cfg.TelegramPoller.TokenEnv != "" && cfg.TelegramPoller.TokenEnv != cfg.Consumers.TelegramTokenEnv {
		pollerTok, perr := config.ResolveSecret(cfg.TelegramPoller.TokenEnv, runtimeSecrets.Get(assistant.SecretTelegramBotToken) == "")
		if perr != nil {
			return perr
		}
		pollerToken = pollerTok
		if tgToken == "" {
			tgToken = pollerTok
		}
		secrets = append(secrets, pollerTok)
	}
	if cfg.Consumers.ReplyWebhookEnv != "" {
		replyWebhookToken, err = config.ResolveSecret(cfg.Consumers.ReplyWebhookEnv, false)
		if err != nil {
			return err
		}
		secrets = append(secrets, replyWebhookToken)
	}

	if cfg.Consumers.ReplyEmailWebhookEnv != "" {
		emailToken, err = config.ResolveSecret(cfg.Consumers.ReplyEmailWebhookEnv, false)
		if err != nil {
			return err
		}
		secrets = append(secrets, emailToken)
	}
	var ghWebhookSecret, ghPublisherToken string
	if cfg.GitHubWebhook.Enabled {
		ghWebhookSecret, err = config.ResolveSecret(cfg.GitHubWebhook.SecretEnv, runtimeSecrets.Get(assistant.SecretGitHubWebhookSecret) == "")
		if err != nil {
			return err
		}
		secrets = append(secrets, ghWebhookSecret)
	}
	if cfg.GitHubPublisher.Enabled && cfg.GitHubPublisher.TokenEnv != "" {
		ghPublisherToken, err = config.ResolveSecret(cfg.GitHubPublisher.TokenEnv, !cfg.Cockpit.Enabled || cfg.StateDir == "")
		if err != nil {
			return err
		}
		secrets = append(secrets, ghPublisherToken)
	}
	var xBearerToken string
	if cfg.InfoSources.Enabled && strings.TrimSpace(cfg.InfoSources.XBearerTokenEnv) != "" {
		xBearerToken, err = config.ResolveSecret(cfg.InfoSources.XBearerTokenEnv, false)
		if err != nil {
			return err
		}
		if xBearerToken != "" {
			secrets = append(secrets, xBearerToken)
		}
	}
	envSecrets := map[string]string{
		assistant.SecretTelegramBotToken:       pollerToken,
		assistant.SecretReplyWebhookToken:      replyWebhookToken,
		assistant.SecretReplyEmailWebhookToken: emailToken,
		assistant.SecretReplyWebhookURL:        cfg.Consumers.ReplyWebhookURL,
		assistant.SecretReplyEmailWebhookURL:   cfg.Consumers.ReplyEmailWebhookURL,
		assistant.SecretXBearerToken:           xBearerToken,
		assistant.SecretGitHubWebhookSecret:    ghWebhookSecret,
		assistant.SecretComfyUIToken:           comfyToken,
	}
	if envSecrets[assistant.SecretComfyUIToken] == "" {
		envSecrets[assistant.SecretComfyUIToken] = imgGenComfyToken
	}
	if v := runtimeSecrets.Get(assistant.SecretTelegramBotToken); v != "" {
		tgToken = v
		pollerToken = v
	}
	if v := runtimeSecrets.Get(assistant.SecretReplyWebhookToken); v != "" {
		replyWebhookToken = v
	}
	if v := runtimeSecrets.Get(assistant.SecretReplyEmailWebhookToken); v != "" {
		emailToken = v
	}
	if v := runtimeSecrets.Get(assistant.SecretReplyWebhookURL); v != "" {
		cfg.Consumers.ReplyWebhookURL = v
	}
	if v := runtimeSecrets.Get(assistant.SecretReplyEmailWebhookURL); v != "" {
		cfg.Consumers.ReplyEmailWebhookURL = v
	}
	if v := runtimeSecrets.Get(assistant.SecretXBearerToken); v != "" {
		xBearerToken = v
	}
	if v := runtimeSecrets.Get(assistant.SecretGitHubWebhookSecret); v != "" {
		ghWebhookSecret = v
	}
	if v := runtimeSecrets.Get(assistant.SecretComfyUIToken); v != "" {
		comfyToken = v
		imgGenComfyToken = v
	}
	if cfg.TelegramPoller.Enabled && pollerToken == "" {
		return errors.New("telegram_poller enabled but telegram token resolved empty")
	}
	secrets = append(secrets, runtimeSecrets.RedactionSecrets()...)

	var dsn string
	if cfg.DatabaseURLEnv != "" {
		dsn, err = config.ResolveSecret(cfg.DatabaseURLEnv, false)
		if err != nil {
			return err
		}
		if dsn != "" {
			secrets = append(secrets, dsn)
			if parsed, perr := url.Parse(dsn); perr == nil && parsed.User != nil {
				if pw, ok := parsed.User.Password(); ok && pw != "" {
					secrets = append(secrets, pw)
				}
			}
		}
	}
	level, err := assistant.ParseLogLevel(cfg.LogLevel)
	if err != nil {
		return err
	}
	logger := logging.NewJSONLogger(os.Stdout, level, secrets...)
	// Keep newly saved Cockpit secrets scrubbed in structured logs for the process lifetime.
	runtimeSecrets, err = assistant.NewRuntimeSecretStore(cfg.StateDir, func(sec string) {
		logging.AddSecrets(logger, sec)
	})
	if err != nil {
		return fmt.Errorf("init runtime secret store: %w", err)
	}

	var store interface {
		assistant.PriorityQueueStore
		assistant.SignalHistoryStore
	}
	var ledger interface {
		assistant.SharedMemoryStore
		assistant.HandoffRoutineStore
		SetRouteResolver(assistant.RouteEnvelopeResolver)
	}
	var sqlDB *sql.DB
	var dbDialect assistant.DBDialect
	var componentLogStore *assistant.ComponentLogStore
	var separateLogDB bool
	if dsn == "" && cfg.StateDir != "" {
		dsn = filepath.Join(cfg.StateDir, "assistant.db")
	}
	if dsn != "" {
		db, dialect, err := assistant.OpenDatabase(ctx, dsn)
		if err != nil {
			return fmt.Errorf("open assistant database: %s", strings.ReplaceAll(err.Error(), dsn, "[redacted]"))
		}
		defer db.Close()
		sqlDB = db
		dbDialect = dialect
		if dialect == assistant.DialectSQLite && strings.TrimSpace(cfg.StateDir) != "" {
			logDB, lerr := assistant.OpenSQLiteComponentLogDB(ctx, filepath.Join(cfg.StateDir, "logs.db"))
			if lerr != nil {
				return fmt.Errorf("open component logs database: %w", lerr)
			}
			defer logDB.Close()
			componentLogStore = assistant.NewComponentLogStore(logDB, assistant.DialectSQLite)
			separateLogDB = true
		} else {
			componentLogStore = assistant.NewComponentLogStore(db, dialect)
		}
		store, err = assistant.NewSQLStore(db)
		if err != nil {
			return err
		}
		ledger, err = assistant.NewSQLLedger(db)
		if err != nil {
			return err
		}
		if bf, ok := ledger.(interface{ BackfillMemoryTags(context.Context) error }); ok {
			if berr := bf.BackfillMemoryTags(ctx); berr != nil {
				return fmt.Errorf("backfill memory tags: %w", berr)
			}
		}
		if cs, ok := ledger.(interface {
			MemoryCandidateStore() *assistant.MemoryCandidateStore
		}); ok && cs.MemoryCandidateStore() != nil {
			if recN, rerr := cs.MemoryCandidateStore().RecoverInterruptedCandidates(ctx); rerr != nil {
				logger.Warn("memory candidate interrupted recovery failed", "error", rerr.Error())
			} else if recN > 0 {
				logger.Info("recovered interrupted memory candidates on startup", "count", recN)
			}
		}
	} else {
		store = assistant.NewMemoryStore()
		ledger = assistant.NewMemoryLedger()
	}
	var diaryLocalOnlyMu sync.RWMutex
	diaryLocalOnly := false
	var opsLogsMu sync.RWMutex
	opsLogsEnabled := true
	opsLogsLocalOnly := false
	var contextFreezeMu sync.RWMutex
	memoryDisabled := cfg.MemoryDisabled
	personaDisabled := cfg.PersonaDisabled
	diaryDisabled := cfg.DiaryDisabled
	runtimeSettingsStore := assistant.NewRuntimeSettingsStore(sqlDB)
	if savedRec, serr := runtimeSettingsStore.Load(ctx); serr != nil {
		logger.Warn("runtime settings store unavailable; running with static config.json defaults", "error", serr.Error())
	} else if savedRec.Version > 0 {
		cfg = assistant.ApplyRuntimeOverrides(baseCfg, savedRec.Overrides)
		memoryDisabled = cfg.MemoryDisabled
		personaDisabled = cfg.PersonaDisabled
		diaryDisabled = cfg.DiaryDisabled
		if savedRec.Overrides.DiaryLocalOnly != nil {
			diaryLocalOnly = *savedRec.Overrides.DiaryLocalOnly
		}
		if savedRec.Overrides.OpsLogsEnabled != nil {
			opsLogsEnabled = *savedRec.Overrides.OpsLogsEnabled
		}
		if savedRec.Overrides.OpsLogsLocalOnly != nil {
			opsLogsLocalOnly = *savedRec.Overrides.OpsLogsLocalOnly
		}
		if v := runtimeSecrets.Get(assistant.SecretReplyWebhookURL); v != "" {
			cfg.Consumers.ReplyWebhookURL = v
		}
		if v := runtimeSecrets.Get(assistant.SecretReplyEmailWebhookURL); v != "" {
			cfg.Consumers.ReplyEmailWebhookURL = v
		}
		if ovLevel, lerr := assistant.ParseLogLevel(cfg.LogLevel); lerr == nil {
			logging.SetLevel(logger, ovLevel)
		}
		if cfg.TelegramPoller.Enabled && pollerToken == "" {
			pollerToken = tgToken
		}
	}

	if len(cfg.HandoffRoutes) > 0 {
		routes := make(map[string]assistant.RoutePolicy, len(cfg.HandoffRoutes))
		for _, route := range cfg.HandoffRoutes {
			routes[route.DAG] = route
		}
		ledger.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: routes})
	}
	isMemoryDisabled := func() bool {
		contextFreezeMu.RLock()
		v := memoryDisabled
		contextFreezeMu.RUnlock()
		return v
	}
	isPersonaDisabled := func() bool {
		contextFreezeMu.RLock()
		v := personaDisabled
		contextFreezeMu.RUnlock()
		return v
	}
	isDiaryDisabled := func() bool {
		contextFreezeMu.RLock()
		v := diaryDisabled
		contextFreezeMu.RUnlock()
		return v
	}

	var contextNotesFn assistant.ContextNotesProvider
	var dreamHandler assistant.DreamHandler
	modelClient := assistant.NewOpenAIModelClient(cfg.ModelHubURL, hubToken, cfg.DefaultModel)
	modelClient.SetFallbackModel(cfg.FallbackModel)
	modelClient.SetPersonaDisabled(isPersonaDisabled())
	engine := assistant.NewEngine(store, modelClient, logger)
	engine.SetMemoryDisabledFn(isMemoryDisabled)
	draftRedactor := logging.NewRedactor(secrets...)
	working, workingErr := assistant.NewWorkingMemory(cfg.StateDir, logging.NewRedactor(secrets...))
	if workingErr != nil {
		logger.Warn("working memory snapshot could not be loaded")
	}
	engine.SetWorkingMemory(working)
	if cfg.StateDir != "" {
		curated, err := memory.NewHybridStore(filepath.Join(cfg.StateDir, "memory"))
		if err != nil {
			return err
		}
		if sqlDB == nil {
			contextNotesFn = func(ctx context.Context, sig contracts.Signal) ([]string, error) {
				allowedActors := make([]string, 0, len(cfg.TelegramPoller.AllowedUserIDs))
				for _, actor := range cfg.TelegramPoller.AllowedUserIDs {
					allowedActors = append(allowedActors, strconv.FormatInt(actor, 10))
				}
				if assistant.DomainFromContext(ctx) == contracts.DomainOps ||
					!assistant.CanReadOwnerMemory(sig, assistant.ReceptionistOptions{AuthorizedOwnerID: singleOwnerID(deviceTokens), AllowedTelegramActors: allowedActors}) {
					return nil, nil
				}
				if _, err := curated.SyncFromMarkdown(ctx); err != nil {
					return nil, err
				}
				entries, err := curated.ListActive(ctx, time.Now())
				if err != nil {
					return nil, err
				}
				var notes []string
				scope := assistant.WorkingMemoryScope(sig)
				for _, e := range entries {
					if dreaming.IsWorkingMemoryScope(e.Scope) && e.Scope != scope {
						continue
					}
					notes = append(notes, fmt.Sprintf("[%s/%s] %s (id=%s source=%s rev=%d)", e.Scope, e.Kind, e.Statement, e.ID, e.Source, e.Revision))
					if len(notes) >= 50 {
						break
					}
				}
				return notes, nil
			}
			engine.SetContextNotesProvider(contextNotesFn)
		} else if sqlDB != nil && singleOwnerID(deviceTokens) != "" {
			if err := importHybridMemory(ctx, curated, ledger, singleOwnerID(deviceTokens)); err != nil {
				return fmt.Errorf("import hybrid memory: %w", err)
			}
		}
		groundTruth := assistant.NewStoreGroundTruthSource(store)
		var consolidator dreaming.Consolidator = dreaming.NewRuleConsolidator()
		if cfg.DreamModel != "rules" {
			consolidator, err = dreaming.NewHTTPConsolidator(dreaming.HTTPConsolidatorConfig{
				BaseURL:     cfg.ModelHubURL,
				Model:       cfg.DreamModel,
				APIKey:      hubToken,
				GroundTruth: groundTruth,
			})
			if err != nil {
				return err
			}
		}
		if sqlDB == nil {
			dream, err := dreaming.NewEngine(curated, assistant.NewStoreEpisodicSource(store, working), consolidator, dreaming.EngineConfig{MinInterval: time.Duration(cfg.DreamMinIntervalSeconds) * time.Second, MinSignals: cfg.DreamMinSignals, Logger: logger})
			if err != nil {
				return err
			}
			dreamHandler = makeDreamHandler(dream)
			engine.SetDreamHandler(dreamHandler)
		}
	}
	dispatcher := assistant.NewDispatcher(store, cfg.MaxOutboxAttempts, logger)

	cronJobs := buildCronJobsFromConfig(cfg.CronJobs)
	cronEmitter := cron.NewEmitter(emitters.FuncSink(store.IngestSignal), cronJobs, logger)

	apiServer := assistant.NewServerWithOptions(store, ledger, authToken, deviceTokens, logger)
	embeddingStore := assistant.NewMemoryEmbeddingStore(sqlDB)
	embeddingClient := assistant.NewHubEmbeddingClient(cfg.ModelHubURL, hubToken)
	memoryOwner := singleOwnerID(deviceTokens)
	if memoryOwner == "" && len(deviceTokens) == 0 {
		memoryOwner = strings.TrimSpace(cfg.PersonaDigest.OwnerID)
		if memoryOwner == "" {
			memoryOwner = strings.TrimSpace(cfg.InfoSources.OwnerID)
		}
	}
	apiServer.SetMemoryEmbeddings(embeddingStore, embeddingClient, memoryOwner)
	ownerProfileStore := assistant.NewOwnerProfileStore(sqlDB)
	issueTemplateStore := assistant.NewIssueTemplateStore(sqlDB)
	a2aRoomStore := assistant.NewA2ARoomStore(sqlDB)
	if memoryOwner != "" {
		apiServer.SetOwnerProfileStore(ownerProfileStore, memoryOwner)
		apiServer.SetIssueTemplateStore(issueTemplateStore, memoryOwner)
		apiServer.SetA2ARoomStore(a2aRoomStore, memoryOwner)
	}
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				res, serr := a2aRoomStore.SweepStaleAsks(ctx, memoryOwner, "")
				if serr != nil {
					logger.Warn("a2a room watchdog sweep failed", "error", serr.Error())
					continue
				}
				if res.TimedOutCount > 0 {
					logger.Info("a2a room watchdog timed out stale asks", "timed_out_count", res.TimedOutCount)
				}
			}
		}
	}()
	var hkMu sync.RWMutex
	hkCfg := cfg.Housekeep
	var notificationsMu sync.RWMutex
	notificationsCfg := cloneNotificationsConfig(cfg.Notifications)
	var proactiveMu sync.RWMutex
	proactiveCfg := cloneProactiveConfig(cfg.Proactive)
	var memoryRetrievalMu sync.RWMutex
	memoryRetrievalCfg := cfg.MemoryRetrieval
	var memoryTagsMu sync.RWMutex
	memoryTagsCfg := cloneMemoryTagsConfig(cfg.MemoryTags)
	maxActiveTagsFn := func() int {
		memoryTagsMu.RLock()
		defer memoryTagsMu.RUnlock()
		return memoryTagsCfg.EffectiveMaxActiveTags()
	}
	apiServer.SetMemoryTagSettings(maxActiveTagsFn)
	if capSetter, ok := ledger.(interface{ SetMaxActiveTagsFn(func() int) }); ok {
		capSetter.SetMaxActiveTagsFn(maxActiveTagsFn)
	}
	decayParamsFn := func() (float64, float64) {
		memoryRetrievalMu.RLock()
		defer memoryRetrievalMu.RUnlock()
		return memoryRetrievalCfg.EffectiveDecayHalfLifeDays(), memoryRetrievalCfg.EffectiveDecayFloor()
	}
	var quietHoursMu sync.RWMutex
	quietHoursCfg := reply.QuietHours{
		Start:    cfg.Consumers.QuietHoursStart,
		End:      cfg.Consumers.QuietHoursEnd,
		Timezone: cfg.Proactive.EffectiveTimezone(cfg.Consumers),
	}
	var holdAllNonOwnerMu sync.RWMutex
	holdAllNonOwnerIssues := cfg.GitHubWebhook.HoldAllNonOwnerIssues
	var issueGuardMu sync.RWMutex
	issueGuardModels := append([]string(nil), cfg.IssueGuardModels...)
	telegramRefs := assistant.NewTelegramMessageRefStore(sqlDB)
	proactiveStore := assistant.NewProactiveStore(sqlDB)
	if rerr := proactiveStore.ReconcilePendingTurns(ctx); rerr != nil {
		logger.Warn("proactive turns startup reconcile failed", "error", rerr.Error())
	}
	wireDispatcherReplyTracking(dispatcher, telegramRefs, proactiveStore, logger)
	if sqlDB != nil {
		runHousekeepAll := func(hctx context.Context, dryRun bool, now time.Time) (assistant.HousekeepReport, error) {
			hkMu.RLock()
			curHK := hkCfg
			hkMu.RUnlock()
			cockpitLive, _ := apiServer.CurrentCockpitConfigAndSecrets()
			normIngest := cockpitLive.LogIngest.Normalized()
			if curHK.ComponentLogsDays <= 0 {
				curHK.ComponentLogsDays = normIngest.RetentionDays
			}
			rep, err := assistant.RunDBHousekeep(hctx, sqlDB, dbDialect, curHK, dryRun, now)
			if err != nil {
				return rep, err
			}
			if componentLogStore != nil && (separateLogDB || !dryRun) {
				runVac := separateLogDB && (curHK.RunVacuum == nil || *curHK.RunVacuum)
				pruneDays := curHK.ComponentLogsDays
				if normIngest.RetentionDays > 0 && (pruneDays <= 0 || normIngest.RetentionDays < pruneDays) {
					pruneDays = normIngest.RetentionDays
				}
				lrep, lerr := componentLogStore.Prune(hctx, pruneDays, normIngest.MaxEntriesPerSource, dryRun, runVac, now)
				if lerr != nil {
					return rep, lerr
				}
				rep.ComponentLogsPruned += lrep.ExpiredPruned + lrep.CappedPruned
			}
			return rep, nil
		}
		apiServer.SetHousekeepRunner(func(hctx context.Context, dryRun bool) (assistant.HousekeepReport, error) {
			return runHousekeepAll(hctx, dryRun, time.Now().UTC())
		})
		if hkCfg.Enabled == nil || *hkCfg.Enabled {
			intervalHours := hkCfg.IntervalHours
			if intervalHours <= 0 {
				intervalHours = 24
			}
			go func() {
				ticker := time.NewTicker(time.Duration(intervalHours) * time.Hour)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case nowTick := <-ticker.C:
						rep, herr := runHousekeepAll(ctx, false, nowTick.UTC())
						if herr != nil {
							logger.Warn("scheduled db housekeeping failed", "dialect", dbDialect, "error", herr.Error())
							continue
						}
						logger.Info("scheduled db housekeeping complete",
							"dialect", rep.Dialect,
							"signals_pruned", rep.ProcessedSignalsPruned,
							"dlq_pruned", rep.DeadLetterSignalsPruned,
							"outbox_pruned", rep.TerminalOutboxPruned,
							"tasks_pruned", rep.TerminalTasksPruned,
							"component_logs_pruned", rep.ComponentLogsPruned,
							"vacuum_ran", rep.VacuumRan,
							"duration_ms", rep.DurationMS)
					}
				}
			}()
		}
	}
	if componentLogStore != nil {
		apiServer.SetComponentLogStore(componentLogStore)
	}
	webReplyFeed := assistant.NewWebReplyFeed(cfg.StateDir)
	if err := apiServer.ConfigureDeviceProfiles(cfg.StateDir, singleOwnerID(deviceTokens), cfg.DeviceTokens, cfg.RouteProbeURLs); err != nil {
		return err
	}
	apiServer.SetWebReplyFeed(webReplyFeed)
	apiServer.SetTaskAckStore(assistant.NewTaskAckStore(cfg.StateDir))
	if cfg.Cockpit.Enabled {
		apiServer.SetCockpit(cfg.Cockpit, singleOwnerID(deviceTokens), secrets)
	}
	scheduler, _, replyConsumers := wireDaguWithReplyConsumers(dispatcher, apiServer, ledger, cfg, probeTokens, comfyToken, tgToken, replyWebhookToken, daguCreds, emailToken)
	dispatcher.Register(webReplyConsumer{feed: webReplyFeed})
	proactiveDeps := &proactiveRuntimeDeps{
		ownerID:        memoryOwner,
		sqlDB:          sqlDB,
		store:          store,
		proactiveStore: proactiveStore,
		telegramRefs:   telegramRefs,
		webReplyFeed:   webReplyFeed,
		tgConsumer:     replyConsumers.telegram,
		tgPollerCfg:    cfg.TelegramPoller,
		personaDigest:  cfg.PersonaDigest,
		getProactive: func() assistant.ProactiveConfig {
			proactiveMu.RLock()
			defer proactiveMu.RUnlock()
			return cloneProactiveConfig(proactiveCfg)
		},
		getQuietHours: func() reply.QuietHours {
			quietHoursMu.RLock()
			defer quietHoursMu.RUnlock()
			return quietHoursCfg
		},
		logger: logger,
	}
	if memoryOwner != "" {
		apiServer.SetProactiveController(proactiveDeps.buildController())
	}
	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           apiServer,
		ReadHeaderTimeout: 10 * time.Second,
	}

	allowedRepos := append(append([]string(nil), cfg.GitHubWebhook.AllowedRepos...), cfg.GitHubPublisher.AllowedRepos...)
	var integration *githubIntegration
	var repoOverride func(string) (bool, bool)
	var hookOverride func(string, string) (bool, bool)
	var dispatchAllowed func(string) bool
	var tokenProvider, monitoringNote, defaultRepo func() string
	settings := &githubIntegration{
		token:          ghPublisherToken,
		baseline:       allowedRepos,
		pollingEnabled: cfg.TwoLaneEnabled,
	}
	if cfg.GitHubWebhook.Enabled {
		settings.staticHooks = cfg.GitHubWebhook.AllowedRepos
	}
	if cfg.GitHubPublisher.Enabled {
		settings.staticPublisher = cfg.GitHubPublisher.AllowedRepos
	}
	monitoringNote = settings.monitoringNote
	if cfg.Cockpit.Enabled && sqlDB != nil && cfg.StateDir != "" {
		integration = settings
		integration.db = sqlDB
		integration.path = filepath.Join(cfg.StateDir, "github-credential")
		integration.base = cfg.GitHubPublisher.APIBase
		integration.hook = cfg.GitHubWebhook.PublicURL
		integration.secret = ghWebhookSecret
		if err := integration.load(ctx); err != nil {
			return fmt.Errorf("load GitHub integration: %w", err)
		}
		apiServer.SetGitHubIntegration(integration, singleOwnerID(deviceTokens), integration.redactionSecrets)
		hookOverride = integration.override
		repoOverride = func(repo string) (bool, bool) { return integration.override(repo, "") }
		tokenProvider = integration.currentToken
		defaultRepo = integration.defaultRepo
		dispatchAllowed = integration.dispatchAllowed
	}
	currentGitHubAccount := func() string {
		tok := ghPublisherToken
		if tokenProvider != nil {
			tok = tokenProvider()
		}
		return githubCredentialIdentity(tok)
	}
	dispatcher.SetConsumerPolicy(dagu.ConsumerName, daguIssueDispatchConsumerPolicy(currentGitHubAccount))
	apiServer.SetControlTowerCapabilities(configuredGitHubCapabilities(
		currentGitHubAccount,
		cfg.GitHubPublisher.Enabled || integration != nil,
		strings.TrimSpace(cfg.Consumers.DaguBaseURL) != "" || strings.TrimSpace(cfg.DaguBaseURL) != "",
	))
	repoAllowedFn := func(repo string) bool {
		if repoOverride != nil {
			if handled, allow := repoOverride(repo); handled {
				return allow
			}
		}
		return matchRepoAllowlist(repo, allowedRepos)
	}
	dispatchAllowedFn := func(repo string) bool {
		if dispatchAllowed != nil {
			return dispatchAllowed(repo)
		}
		return repoAllowedFn(repo)
	}
	bindingRevalidator := buildProactiveBindingRevalidator(store, bindingRevalidatorPolicy{
		dispatchAllowed: dispatchAllowedFn,
		repoAllowed:     repoAllowedFn,
		currentAccount:  currentGitHubAccount,
	})
	dispatcher.BindingRevalidator = bindingRevalidator
	var extraLoops []func(context.Context)
	var fileInfoRunner *fileInfoSourcesRunner
	var ghPublisher *ghpub.Publisher
	if cfg.GitHubPublisher.Enabled || integration != nil {
		pubRepos := cfg.GitHubPublisher.AllowedRepos
		if !cfg.GitHubPublisher.Enabled {
			pubRepos = nil
		}
		ghPublisher, err = ghpub.NewPublisher(ghpub.PublisherConfig{
			APIBase:        cfg.GitHubPublisher.APIBase,
			Token:          ghPublisherToken,
			AllowedRepos:   pubRepos,
			CurrentToken:   tokenProvider,
			CurrentAccount: currentGitHubAccount,
			RepoOverride:   repoOverride,
		})
		if err != nil {
			return fmt.Errorf("init github publisher: %w", err)
		}
		dispatcher.RegisterWithPolicy(ghPublisher, assistant.ConsumerPolicy{NonIdempotent: true, RequireApproval: true})
	}
	if cfg.GitHubWebhook.Enabled {
		agg, aerr := assistant.NewMessageAggregator(store)
		if aerr != nil {
			return fmt.Errorf("init github webhook aggregator: %w", aerr)
		}
		wh, werr := ghwebhook.NewWebhookHandler(ghwebhook.WebhookConfig{
			Secret:        ghWebhookSecret,
			Override:      hookOverride,
			AllowedRepos:  cfg.GitHubWebhook.AllowedRepos,
			AllowedEvents: cfg.GitHubWebhook.AllowedEvents,
		}, func(ictx context.Context, msg contracts.ChannelMessage) error {
			_, ierr := agg.Ingest(ictx, msg)
			return ierr
		})
		if werr != nil {
			return fmt.Errorf("init github webhook handler: %w", werr)
		}
		apiServer.SetGitHubWebhook(wh)
	}

	var snapshotStore assistant.SnapshotStore
	if ss, ok := ledger.(assistant.SnapshotStore); ok {
		snapshotStore = ss
	}

	var twoLane *assistant.TwoLaneOrchestrator
	var triageClient, deepClient, mechClient *assistant.OpenAIModelClient
	var chainedImageGen *assistant.ChainedImageGenerator
	var skillRegistry *assistant.SkillRegistry
	if cfg.TwoLaneEnabled {
		var personaDoc assistant.PersonaDocument
		if strings.TrimSpace(cfg.PersonaFile) != "" {
			var perr error
			personaDoc, perr = assistant.ReadPrivatePersonaDoc(cfg.PersonaFile)
			if perr != nil {
				return fmt.Errorf("load persona_file: %w", perr)
			}
		}
		triageClient = assistant.NewOpenAIModelClient(cfg.ModelHubURL, hubToken, cfg.TriageModel)
		triageClient.SetFallbackModel(cfg.FallbackModel)
		triageClient.SetPersonaDisabled(isPersonaDisabled())
		triageClient.HTTPClient = &http.Client{Timeout: 15 * time.Second}
		// Persona applies ONLY to Lane 1 interactive user replies; never to Lane 2 workers or Git/code.
		if strings.TrimSpace(personaDoc.Content) != "" {
			triageClient.SetPersonaPromptWithUpdatedAt(personaDoc.Content, personaDoc.UpdatedAt)
		}
		if cfg.PersonaFile != "" {
			apiServer.SetPersonaStore(cfg.PersonaFile, singleOwnerID(deviceTokens), nil)
			apiServer.SetPersonaDocUpdateHook(func(doc assistant.PersonaDocument) {
				triageClient.SetPersonaPromptWithUpdatedAt(doc.Content, doc.UpdatedAt)
			})
		}
		deepClient = assistant.NewOpenAIModelClient(cfg.ModelHubURL, hubToken, cfg.DeepModel)
		deepClient.SetFallbackModel(cfg.FallbackModel)
		deepClient.HTTPClient = &http.Client{Timeout: 2 * time.Minute}
		mechClient = assistant.NewOpenAIModelClient(cfg.ModelHubURL, hubToken, cfg.TriageModel)
		mechClient.SetFallbackModel(cfg.FallbackModel)
		mechClient.HTTPClient = &http.Client{Timeout: 45 * time.Second}

		workerBreaker := assistant.NewWorkerCircuitBreaker(assistant.CircuitBreakerConfig{})
		affinityStore := assistant.NewWorkerAffinityStore(cfg.StateDir)
		defaultGHRepo := ""
		for _, r := range allowedRepos {
			cand := strings.TrimSpace(r)
			if isSafeGitHubRepo(cand) {
				defaultGHRepo = cand
				break
			}
		}
		var guardReviewer assistant.IssueGuardReviewer
		if strings.TrimSpace(cfg.ModelHubURL) != "" {
			guardReviewer = assistant.NewOpenAIIssueGuardReviewer(cfg.ModelHubURL, hubToken)
		}
		fleetOwner := singleOwnerID(deviceTokens)
		memoryOwner := fleetOwner
		if memoryOwner == "" {
			memoryOwner = strings.TrimSpace(cfg.PersonaDigest.OwnerID)
			if memoryOwner == "" {
				memoryOwner = strings.TrimSpace(cfg.InfoSources.OwnerID)
			}
		}
		var memorySkill *assistant.MemoryQuerySkill
		if ledger != nil && memoryOwner != "" {
			memorySkill = assistant.NewMemoryQuerySkill(assistant.SharedMemoryContextConfig{
				Ledger:          ledger,
				Snapshots:       snapshotStore,
				OwnerID:         memoryOwner,
				ModelRoute:      cfg.TriageModel,
				ModelRouteFn:    triageClient.CurrentModel,
				Embeddings:      embeddingStore,
				EmbeddingClient: embeddingClient,
				GroundTruth:     assistant.NewStoreGroundTruthSource(store),
				DecayParamsFn:   decayParamsFn,
			})
		}
		var selfEvolveEngine *assistant.SelfEvolveEngine
		var diarySkill *assistant.DiaryQuerySkill
		if sqlDB != nil && memoryOwner != "" {
			if seStore, serr := assistant.NewSelfEvolveStore(sqlDB, ledger); serr == nil {
				proactiveDeps.seStore = seStore
				if recN, rerr := seStore.RecoverInterruptedProposals(ctx); rerr != nil {
					logger.Warn("self-evolve interrupted proposal recovery failed", "error", rerr.Error())
				} else if recN > 0 {
					logger.Info("recovered interrupted self-evolve proposals on startup", "count", recN)
				}
				var sleepConsolidator assistant.SleepConsolidator
				if cfg.ModelHubURL != "" {
					sleepModel := strings.TrimSpace(cfg.DreamModel)
					if sleepModel == "" || sleepModel == "rules" {
						sleepModel = triageClient.CurrentModel()
					}
					llmSleep := assistant.NewLLMSleepConsolidator(cfg.ModelHubURL, hubToken, func() string { return sleepModel }, func() bool {
						diaryLocalOnlyMu.RLock()
						defer diaryLocalOnlyMu.RUnlock()
						return diaryLocalOnly
					}, nil)
					if reg, ok := ledger.(assistant.MemoryTagRegistry); ok {
						llmSleep.TagVocabFn = func(tctx context.Context, ownerID, route string) string {
							tags, err := reg.ListTags(tctx, ownerID, false, route)
							if err != nil {
								return ""
							}
							return assistant.FormatTagVocabularyPrompt(tags, 40)
						}
					}
					sleepConsolidator = llmSleep
				}
				selfEvolveEngine = assistant.NewSelfEvolveEngine(seStore, sleepConsolidator, func(ictx context.Context, cooldown time.Duration) (bool, error) {
					activeTasks, lerr := store.ListTasks(ictx, assistant.TaskFilter{ExcludeTerminal: true, Limit: 25})
					if lerr != nil {
						return false, lerr
					}
					for _, t := range activeTasks {
						if t.Status == contracts.TaskNew || t.Status == contracts.TaskActive {
							return false, nil
						}
					}
					if cooldown > 0 {
						lastAt, aerr := store.LastInteractiveActivity(ictx)
						if aerr != nil {
							return false, aerr
						}
						if !lastAt.IsZero() && time.Since(lastAt) < cooldown {
							return false, nil
						}
					}
					return true, nil
				})
				selfEvolveEngine.SetFreezeChecks(isDiaryDisabled, isPersonaDisabled)
				apiServer.SetSelfEvolveEngine(selfEvolveEngine, memoryOwner)
				diarySkill = assistant.NewDiaryQuerySkill(selfEvolveEngine, memoryOwner, "")
			}
		}
		var affectStore *assistant.AffectStore
		if memoryOwner != "" {
			affectStore = assistant.NewAffectStore(sqlDB)
			apiServer.SetAffectStore(affectStore, memoryOwner)
		}
		var stickerStore *assistant.StickerStore
		var tgMediaFetcher assistant.MediaFetcher
		if pollerToken != "" || strings.TrimSpace(cfg.TelegramPoller.APIBase) != "" || strings.TrimSpace(cfg.Consumers.TelegramAPIBase) != "" {
			tgAPIBase := strings.TrimSpace(cfg.TelegramPoller.APIBase)
			if tgAPIBase == "" {
				tgAPIBase = strings.TrimSpace(cfg.Consumers.TelegramAPIBase)
			}
			tgMediaFetcher = assistant.NewTelegramMediaFetcher(tgAPIBase, pollerToken, nil)
		}
		daguOpsURL, daguOpsTok := selectDaguStatusEndpoint(cfg, daguCreds)
		opsLogsSkill := assistant.NewOpsLogsSkill(assistant.OpsLogsConfig{
			Store:       store,
			DaguBaseURL: daguOpsURL,
			DaguToken:   daguOpsTok,
			CockpitConfig: func() assistant.CockpitConfig {
				cCfg, _ := apiServer.CurrentCockpitConfigAndSecrets()
				return cCfg
			},
			RedactionSecrets: func() []string {
				_, liveSecrets := apiServer.CurrentCockpitConfigAndSecrets()
				merged := append([]string(nil), secrets...)
				merged = append(merged, liveSecrets...)
				return merged
			},
			Enabled: func() bool {
				opsLogsMu.RLock()
				on := opsLogsEnabled
				opsLogsMu.RUnlock()
				return on
			},
		})
		var lane1Skills []assistant.ReadOnlySkill
		if cfg.WebSearch.Enabled {
			lane1Skills = append(lane1Skills, assistant.NewMagpieWebSearchSkill(cfg.WebSearch, cfg.ModelHubURL))
		}
		if memorySkill != nil {
			lane1Skills = append(lane1Skills, memorySkill)
		}
		if diarySkill != nil {
			lane1Skills = append(lane1Skills, diarySkill)
		}
		lane1Skills = append(lane1Skills, opsLogsSkill)
		if len(lane1Skills) > 0 {
			skillRegistry = assistant.NewSkillRegistry(lane1Skills...)
		}
		var visionAnalyzer assistant.VisionAnalyzer
		var openAIVision *assistant.OpenAIVisionAnalyzer
		if cfg.Vision.Enabled {
			openAIVision = assistant.NewOpenAIVisionAnalyzer(cfg.ModelHubURL, hubToken, cfg.Vision, tgMediaFetcher)
			visionAnalyzer = openAIVision
		}
		var imageGen assistant.ImageGenerator
		if cfg.ImageGen.Enabled {
			mediaDir := filepath.Join(cfg.StateDir, "media")
			if strings.TrimSpace(cfg.StateDir) == "" {
				mediaDir = filepath.Join(os.TempDir(), "assistant-media")
			}
			chainedImageGen = assistant.NewChainedImageGenerator(cfg.ImageGen, imgGenComfyToken, mediaDir, cfg.ModelHubURL)
			imageGen = chainedImageGen
		}
		if memoryOwner != "" {
			stickersDir := filepath.Join(cfg.StateDir, "stickers")
			if strings.TrimSpace(cfg.StateDir) == "" {
				stickersDir = filepath.Join(os.TempDir(), "assistant-stickers")
			}
			stickerStore = assistant.NewStickerStore(sqlDB, stickersDir)
			if openAIVision != nil {
				stickerStore.SetAutoTagger(openAIVision)
			}
			var stickerGenEnq assistant.StickerGenEnqueuer
			if imageGen != nil {
				stickerGenEnq = func(gctx context.Context, req assistant.StickerGenRequest) (string, error) {
					now := time.Now().UTC()
					evID := assistant.DeterministicEventID("cockpit-sgen", req.OwnerID, req.Prompt, fmt.Sprintf("%d", now.UnixNano()))
					taskID := assistant.DeterministicEventID("task-sgen", "cockpit", evID)
					payload, _ := json.Marshal(map[string]any{
						"task_id":    taskID,
						"action":     "generate_sticker",
						"pool_hint":  contracts.PoolDeterministic,
						"owner_id":   req.OwnerID,
						"prompt":     req.Prompt,
						"tags":       req.Tags,
						"short_desc": req.ShortDesc,
						"pack":       req.Pack,
						"autonomous": false,
					})
					p2 := contracts.PriorityEvent
					if _, ierr := store.IngestSignal(gctx, contracts.Signal{
						SchemaVersion: "1",
						Source:        "assistant:offload",
						EventID:       evID,
						EmittedAt:     now,
						Actor:         req.OwnerID,
						Kind:          "backend.job",
						Payload:       payload,
						Priority:      &p2,
						Lane:          contracts.LaneBackend,
						Provider:      "assistant",
						AccountID:     "cockpit",
						EventKind:     contracts.EventAgentResult,
					}); ierr != nil {
						return "", ierr
					}
					return taskID, nil
				}
			}
			apiServer.SetStickerStore(stickerStore, memoryOwner, stickerGenEnq)
		}
		capabilityRegistry := buildRuntimeCapabilityRegistryWithOptions(cfg, daguCreds, skillRegistry, ghPublisher != nil)
		apiServer.SetCapabilityRegistry(capabilityRegistry, fleetOwner)
		var infoSourcesRunner assistant.InfoSourcesRunner
		var infoSourcesOwner string
		if cfg.InfoSources.Enabled {
			infoOwner := strings.TrimSpace(cfg.InfoSources.OwnerID)
			if infoOwner == "" {
				infoOwner = fleetOwner
			}
			srcFile := strings.TrimSpace(cfg.InfoSources.SourcesFile)
			if srcFile == "" && strings.TrimSpace(cfg.StateDir) != "" {
				srcFile = filepath.Join(cfg.StateDir, "info-sources.json")
			}
			if srcFile != "" && infoOwner != "" {
				infoSourcesOwner = infoOwner
				fileInfoRunner = &fileInfoSourcesRunner{
					path:      srcFile,
					statePath: sources.StateFilePathForSources(srcFile),
					ledger:    ledger,
					ownerID:   infoOwner,
					opts: sources.CrawlOptions{
						XBearerToken:      xBearerToken,
						XFeedBaseURL:      strings.TrimSpace(cfg.InfoSources.XFeedBaseURL),
						XFeedFallbackURLs: append([]string(nil), cfg.InfoSources.XFeedFallbackURLs...),
						XAPIBaseURL:       strings.TrimSpace(cfg.InfoSources.XAPIBaseURL),
						DefaultScope:      strings.TrimSpace(cfg.InfoSources.DefaultScope),
						MaxItemsPerSource: cfg.InfoSources.MaxItemsPerSource,
					},
				}
				infoSourcesRunner = fileInfoRunner
				apiServer.SetInfoSourcesRunner(infoSourcesRunner, infoOwner)
				dueRunner := fileInfoRunner
				extraLoops = append(extraLoops, func(lctx context.Context) {
					runInfoSourcesDueScheduler(lctx, dueRunner, store.IngestSignal, time.Minute, logger)
				})
			}
		}
		var draftModel assistant.IssueDraftModel
		if deepClient != nil {
			draftModel = deepClient
		} else if mechClient != nil {
			draftModel = mechClient
		}
		var redactorSecretsFn func() []string
		if integration != nil {
			redactorSecretsFn = integration.redactionSecrets
		}
		allowedDraftReposFn := func() []string {
			if integration != nil {
				return integration.allowedReposForDrafting()
			}
			var out []string
			for _, r := range cfg.GitHubPublisher.AllowedRepos {
				r = strings.TrimSpace(r)
				if isSafeGitHubRepo(r) {
					out = append(out, r)
				}
			}
			return out
		}
		poolOpts := backendPoolOptions{
			Dream:                dreamHandler,
			Breaker:              workerBreaker,
			Affinity:             affinityStore,
			IssueGuardModels:     cfg.IssueGuardModels,
			IssueGuardModelsFn: func() []string {
				issueGuardMu.RLock()
				defer issueGuardMu.RUnlock()
				return append([]string(nil), issueGuardModels...)
			},
			GuardReviewer:        guardReviewer,
			AllowedRepos:         allowedRepos,
			DispatchAllowed:      dispatchAllowed,
			ReleaseDAGs:          cfg.GitHubWebhook.ReleaseDAGs,
			Capabilities:         capabilityRegistry,
			Notifications:        cfg.Notifications,
			NotificationsFn: func() assistant.NotificationsConfig {
				notificationsMu.RLock()
				defer notificationsMu.RUnlock()
				return cloneNotificationsConfig(notificationsCfg)
			},
			HoldAllNonOwnerIssuesFn: func() bool {
				holdAllNonOwnerMu.RLock()
				defer holdAllNonOwnerMu.RUnlock()
				return holdAllNonOwnerIssues
			},
			InfoSources:          infoSourcesRunner,
			ImageGen:             imageGen,
			StickerStore:         stickerStore,
			StickerOwnerID:       memoryOwner,
			SelfEvolve:           selfEvolveEngine,
			SelfEvolveOwnerID:    memoryOwner,
			MemoryDisabledFn:     isMemoryDisabled,
			IssueDraftModel:      draftModel,
			IssueTemplates:       issueTemplateStore,
			IssueTemplateOwnerID: memoryOwner,
			AllowedDraftReposFn:  allowedDraftReposFn,
			Redactor:             draftRedactor,
			RedactorSecretsFn:    redactorSecretsFn,
			ProactiveDeps:        proactiveDeps,
			BindingRevalidator:   bindingRevalidator,
			CurrentGitHubAccount: currentGitHubAccount,
		}
		pools := map[string]assistant.PoolHandler{
			contracts.PoolDeterministic:  buildBackendPoolHandlerWithOptions(store, nil, ghPublisher, snapshotStore, logger, poolOpts),
			contracts.PoolMechanical:     buildBackendPoolHandlerWithOptions(store, mechClient, ghPublisher, snapshotStore, logger, poolOpts),
			contracts.PoolCodingStandard: buildBackendPoolHandlerWithOptions(store, deepClient, ghPublisher, snapshotStore, logger, poolOpts),
			contracts.PoolDeepPlanner:    buildBackendPoolHandlerWithOptions(store, deepClient, ghPublisher, snapshotStore, logger, poolOpts),
		}
		daguURL, daguTok := selectDaguStatusEndpoint(cfg, daguCreds)
		deviceProvider := func(dctx context.Context) (assistant.DeviceFleetSnapshot, error) {
			return assistant.BuildDeviceFleetSnapshot(dctx, store, assistant.DeviceFleetConfig{
				Tracker:        apiServer.DeviceTracker(),
				OwnerID:        fleetOwner,
				RouteProbeURLs: cfg.RouteProbeURLs,
				ProbeTokens:    probeTokens,
				DaguBaseURL:    daguURL,
				DaguToken:      daguTok,
				CircuitBreaker: workerBreaker,
			}, time.Now().UTC())
		}
		apiServer.SetDeviceStatusProvider(deviceProvider, fleetOwner)
		if daguURL != "" {
			daguWorkerReconciler := dagu.NewHandoffReconciler(dagu.HandoffReconcilerConfig{
				BaseURL: daguURL,
				Token:   daguTok,
			})
			go func() {
				initTimer := time.NewTimer(5 * time.Second)
				ticker := time.NewTicker(20 * time.Second)
				defer initTimer.Stop()
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case nowTick := <-initTimer.C:
						reconcileWaitingWorkerDaguTasks(ctx, store, daguWorkerReconciler, nowTick.UTC(), logger)
					case nowTick := <-ticker.C:
						reconcileWaitingWorkerDaguTasks(ctx, store, daguWorkerReconciler, nowTick.UTC(), logger)
					}
				}
			}()
		}
		stallWatchdog := &assistant.StallWatchdog{Breaker: workerBreaker}
		go func() {
			ticker := time.NewTicker(2 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case nowTick := <-ticker.C:
					reports, serr := stallWatchdog.CheckStalledTasks(ctx, store, 30*time.Minute, nowTick.UTC())
					if serr != nil {
						logger.Warn("stall watchdog check failed", "error", serr.Error())
						continue
					}
					for _, r := range reports {
						logger.Warn("detected stalled task", "task_id", r.TaskID, "status", r.Status, "worker_id", r.WorkerID, "stalled_for", r.Stalled.String())
					}
				}
			}
		}()
		dlqReviewer := assistant.NewPersistentDLQReviewer(cfg.StateDir, 1)
		go func() {
			ticker := time.NewTicker(1 * time.Hour)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case nowTick := <-ticker.C:
					rep, derr := dlqReviewer.Sweep(ctx, store, nowTick.UTC())
					if derr != nil {
						logger.Warn("dlq review sweep failed", "error", derr.Error())
						continue
					}
					if rep.TotalInspected > 0 {
						logger.Info("dlq review sweep complete",
							"inspected", rep.TotalInspected,
							"auto_replayed", len(rep.AutoReplayed),
							"unresolved", len(rep.Unresolved),
							"digest", assistant.FormatDLQDigest(rep))
					}
				}
			}
		}()
		if ghPublisher != nil && (len(allowedRepos) > 0 || integration != nil) {
			go func() {
				ticker := time.NewTicker(15 * time.Minute)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case nowTick := <-ticker.C:
						activeTasks, lerr := store.ListTasks(ctx, assistant.TaskFilter{ExcludeTerminal: true, Limit: 200})
						if lerr != nil {
							continue
						}
						seenRepo := make(map[string]bool)
						repos := allowedRepos
						if integration != nil {
							repos = integration.pollTargets()
						}
						for _, r := range repos {
							rNorm := strings.ToLower(strings.TrimSpace(r))
							if rNorm == "" || strings.HasSuffix(rNorm, "/*") || seenRepo[rNorm] {
								continue
							}
							seenRepo[rNorm] = true
							openIssues, oerr := ghPublisher.ListOpenIssues(ctx, strings.TrimSpace(r), 30)
							if oerr != nil {
								logger.Warn("dangling issue reconciler list failed", "repo", r, "error", oerr.Error())
								continue
							}
							snaps := make([]assistant.GitHubIssueSnapshot, 0, len(openIssues))
							for _, oi := range openIssues {
								snaps = append(snaps, assistant.GitHubIssueSnapshot{
									Repo:      oi.Repo,
									Number:    oi.Number,
									Title:     oi.Title,
									Body:      oi.Body,
									HTMLURL:   oi.HTMLURL,
									Author:    oi.Author,
									Status:    oi.Status,
									UpdatedAt: oi.UpdatedAt,
								})
							}
							plan := assistant.ReconcileGitHubIssues(snaps, activeTasks, assistant.IssueReconcileConfig{MaxDispatchPerSweep: 2}, nowTick.UTC())
							for _, resetIss := range plan.ToResetTodo {
								syncGitHubIssueStatusBestEffort(ctx, ghPublisher, resetIss.Repo, resetIss.Number, "Todo", logger)
								logger.Warn("reset dangling in-progress github issue to Todo", "repo", resetIss.Repo, "issue", resetIss.Number)
							}
							for _, dispIss := range plan.ToDispatch {
								p0 := contracts.PriorityEvent
								payload, _ := json.Marshal(map[string]any{
									"action":       "manual_dispatch_issue",
									"pool_hint":    contracts.PoolDeterministic,
									"repo":         dispIss.Repo,
									"issue_number": dispIss.Number,
								})
								_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
									SchemaVersion:  "1",
									Source:         "assistant:dispatch",
									EventID:        fmt.Sprintf("reconcile-%s-%d-%s", strings.ToLower(dispIss.Repo), dispIss.Number, nowTick.UTC().Format("2006010215")),
									EmittedAt:      nowTick.UTC(),
									Actor:          "reconciler",
									Kind:           "backend.job",
									Payload:        payload,
									Priority:       &p0,
									Lane:           contracts.LaneBackend,
									Provider:       "assistant",
									AccountID:      "dispatch",
									ConversationID: fmt.Sprintf("github:%s#%d", strings.ToLower(dispIss.Repo), dispIss.Number),
									EventKind:      contracts.EventMessage,
								})
							}
							for _, holdIss := range plan.ToHoldApproval {
								holdSig, herr := buildReconcilerHoldSignal(holdIss, nowTick.UTC())
								if herr != nil {
									logger.Warn("build reconciler hold signal failed", "repo", holdIss.Repo, "issue", holdIss.Number, "error", herr.Error())
									continue
								}
								_, _, _ = store.IngestPrioritySignal(ctx, holdSig)
							}
							if len(plan.BacklogDigest) > 0 {
								logger.Info("stale backlog issues awaiting owner promotion", "repo", r, "count", len(plan.BacklogDigest))
							}
						}
					}
				}
			}()
		}
		var tgAllowedActors []string
		for _, uid := range cfg.TelegramPoller.AllowedUserIDs {
			if uid > 0 {
				tgAllowedActors = append(tgAllowedActors, strconv.FormatInt(uid, 10))
			}
		}
		if selfEvolveEngine != nil && memoryOwner != "" && cfg.ModelHubURL != "" {
			diaryModel := strings.TrimSpace(cfg.DreamModel)
			diaryReviewer := assistant.NewLLMDiaryReviewer(
				cfg.ModelHubURL,
				hubToken,
				func() string {
					if diaryModel != "" && diaryModel != "rules" {
						return diaryModel
					}
					if m := strings.TrimSpace(triageClient.CurrentModel()); m != "" {
						return m
					}
					return strings.TrimSpace(cfg.DefaultModel)
				},
				func() bool {
					diaryLocalOnlyMu.RLock()
					defer diaryLocalOnlyMu.RUnlock()
					return diaryLocalOnly
				},
				nil,
			)
			selfEvolveEngine.SetDiaryReviewer(diaryReviewer, func(fctx context.Context, since, until time.Time, maxTurns int) ([]assistant.DiaryConversationTurn, error) {
				return assistant.FetchDailyOwnerConversations(fctx, sqlDB, memoryOwner, tgAllowedActors, since, until, maxTurns)
			})
			seEng := selfEvolveEngine
			seOwner := memoryOwner
			extraLoops = append(extraLoops, func(lctx context.Context) {
				seEng.RunDiaryReviewScheduler(lctx, seOwner, time.Minute, logger)
			})
		}
		if memoryOwner != "" {
			pDeps := proactiveDeps
			if cfg.ModelHubURL != "" {
				chatEngine := assistant.NewProactiveChatEngine(assistant.ProactiveChatEngineConfig{
					OwnerID:           memoryOwner,
					DB:                sqlDB,
					ProactiveStore:    proactiveStore,
					Store:             store,
					Ledger:            ledger,
					AffectStore:       affectStore,
					SelfEvolve:        selfEvolveEngine,
					OwnerProfileStore: ownerProfileStore,
					StickerStore:      stickerStore,
					Evaluator: &assistant.OpenAIProactiveChatEvaluator{
						BaseURL: cfg.ModelHubURL,
						Token:   hubToken,
					},
					GetConfig: pDeps.getProactive,
					IsQuietHours: func(t time.Time) bool {
						return quietHoursActive(pDeps.getQuietHours(), t)
					},
					GetTimezone: func() string {
						return pDeps.getQuietHours().Timezone
					},
					ResolveTarget: pDeps.resolveTarget,
					GetPersonaPrompt: func() string {
						if triageClient != nil {
							return triageClient.CurrentPersonaPrompt()
						}
						return ""
					},
					GetDefaultModel: func() string {
						if triageClient != nil {
							return triageClient.CurrentModel()
						}
						return cfg.TriageModel
					},
					IsPersonaDisabled: isPersonaDisabled,
					IsDiaryDisabled:   isDiaryDisabled,
					IsMemoryDisabled:  isMemoryDisabled,
					IsDiaryLocalOnly: func() bool {
						diaryLocalOnlyMu.RLock()
						defer diaryLocalOnlyMu.RUnlock()
						return diaryLocalOnly
					},
					DecayParamsFn: decayParamsFn,
					Logger:        logger,
				})
				pDeps.chatEngine = chatEngine
				extraLoops = append(extraLoops, func(lctx context.Context) {
					chatEngine.RunSchedulerLoop(lctx, 10*time.Minute)
				})
			}
			extraLoops = append(extraLoops, func(lctx context.Context) {
				pDeps.runApprovalSchedulerLoop(lctx)
			})
		}
		interactiveTimeout := 20 * time.Second
		if (skillRegistry != nil && skillRegistry.Len() > 0) || visionAnalyzer != nil {
			interactiveTimeout = 45 * time.Second
		}
		backendTimeout := 3 * time.Minute
		if cfg.ImageGen.Enabled {
			if need := time.Duration(cfg.ImageGen.TimeoutSeconds)*time.Second + 30*time.Second; need > backendTimeout {
				backendTimeout = need
			}
		}
		twoLane, err = assistant.NewTwoLaneOrchestrator(
			store,
			assistant.TwoLaneConfig{
				InteractiveWorkers: 2,
				BackendWorkers:     2,
				InteractiveTimeout: interactiveTimeout,
				BackendTimeout:     backendTimeout,
				PollInterval:       cfg.PollInterval(),
				PoolLimits: map[string]int{
					contracts.PoolDeepPlanner:    1,
					contracts.PoolCodingStandard: 2,
				},
			},
			assistant.DefaultReceptionistWithOptions(store, triageClient, contextNotesFn, nil, assistant.ReceptionistOptions{
				WorkingMemory:         working,
				DeviceStatus:          deviceProvider,
				AuthorizedOwnerID:     fleetOwner,
				RequireSingleOwner:    len(deviceTokens) > 0,
				DefaultGitHubRepo:     defaultGHRepo,
				CurrentGitHubRepo:     defaultRepo,
				GitHubDispatchAllowed: dispatchAllowed,
				GitHubMonitoring:      monitoringNote,
				Capabilities:          capabilityRegistry,
				Skills:                skillRegistry,
				Vision:                visionAnalyzer,
				InfoSources:           infoSourcesRunner,
				InfoSourcesOwnerID:    infoSourcesOwner,
				MemoryQuery:           memorySkill,
				OpsLogs: opsLogsSkill,
				OpsLogsRouteAllowed: func(route string) bool {
					opsLogsMu.RLock()
					localOnly := opsLogsLocalOnly
					opsLogsMu.RUnlock()
					return !localOnly || assistant.IsLocalModelRoute(route)
				},
				SelfEvolve:          selfEvolveEngine,
				SelfEvolveOwnerID:   memoryOwner,
				AffectStore:         affectStore,
				AffectOwnerID:       memoryOwner,
				StickerStore:        stickerStore,
				StickerOwnerID:      memoryOwner,
				StickerMediaFetcher: tgMediaFetcher,
				MemoryLedger:        ledger,
				MemoryOwnerID:       memoryOwner,
				OwnerProfileStore:          ownerProfileStore,
				OwnerProfileOwnerID:        memoryOwner,
				IssueTemplates:             issueTemplateStore,
				IssueTemplateOwnerID:       memoryOwner,
				GitHubIssueCreationEnabled: ghPublisher != nil,
				DiaryRouteAllowed: func(route string) bool {
					diaryLocalOnlyMu.RLock()
					localOnly := diaryLocalOnly
					diaryLocalOnlyMu.RUnlock()
					return !localOnly || assistant.IsLocalModelRoute(route)
				},
				AllowedTelegramActors: tgAllowedActors,
				MemoryDisabled:        isMemoryDisabled,
				PersonaDisabled:       isPersonaDisabled,
				DiaryDisabled:         isDiaryDisabled,
				TelegramRefs:          telegramRefs,
				TelegramReactionsInboundEnabled: func() bool {
					proactiveMu.RLock()
					defer proactiveMu.RUnlock()
					return proactiveCfg.TelegramReactions.IsInboundEnabled()
				},
				TelegramReactionsOutboundEnabled: func() bool {
					proactiveMu.RLock()
					defer proactiveMu.RUnlock()
					return proactiveCfg.TelegramReactions.IsOutboundEnabled()
				},
				ApprovalMarkupCleaner: proactiveDeps.cleanApprovalMarkup,
				ProactiveStore:        proactiveStore,
				MemoryAutoTagEnabled: func() bool {
					memoryTagsMu.RLock()
					defer memoryTagsMu.RUnlock()
					return memoryTagsCfg.IsAssistantAutoTag()
				},
				MemoryMaxActiveTags: func() int {
					memoryTagsMu.RLock()
					defer memoryTagsMu.RUnlock()
					return memoryTagsCfg.EffectiveMaxActiveTags()
				},
			}),
			assistant.RuleFirstClassifier{},
			pools,
			logger,
		)
		if err != nil {
			return fmt.Errorf("init two-lane orchestrator: %w", err)
		}
	}

	daguDiscoverURL, daguDiscoverTok := selectDaguStatusEndpoint(cfg, daguCreds)
	hotReloadRefs := &runtimeHotReloadRefs{
		imageGen:         chainedImageGen,
		startupImageGen:  cfg.ImageGen,
		logger:           logger,
		modelClient:      modelClient,
		triageClient:     triageClient,
		deepClient:       deepClient,
		mechClient:       mechClient,
		apiServer:        apiServer,
		cronEmitter:      cronEmitter,
		ledger:           ledger,
		daguCreds:          daguCreds,
		skillRegistry:      skillRegistry,
		hasGitHubPublisher: ghPublisher != nil,
		fleetOwner:         singleOwnerID(deviceTokens),
		hkMu:                  &hkMu,
		hkCfg:                 &hkCfg,
		diaryLocalOnlyMu:      &diaryLocalOnlyMu,
		diaryLocalOnly:        &diaryLocalOnly,
		opsLogsMu:             &opsLogsMu,
		opsLogsEnabled:        &opsLogsEnabled,
		opsLogsLocalOnly:      &opsLogsLocalOnly,
		notificationsMu:       &notificationsMu,
		notificationsCfg:      &notificationsCfg,
		proactiveMu:           &proactiveMu,
		proactiveCfg:          &proactiveCfg,
		memoryRetrievalMu:     &memoryRetrievalMu,
		memoryRetrievalCfg:    &memoryRetrievalCfg,
		memoryTagsMu:          &memoryTagsMu,
		memoryTagsCfg:         &memoryTagsCfg,
		quietHoursMu:          &quietHoursMu,
		quietHoursCfg:         &quietHoursCfg,
		replyConsumers:        replyConsumers.all,
		holdAllNonOwnerMu:     &holdAllNonOwnerMu,
		holdAllNonOwnerIssues: &holdAllNonOwnerIssues,
		issueGuardMu:          &issueGuardMu,
		issueGuardModels:      &issueGuardModels,
		contextFreezeMu:           &contextFreezeMu,
		memoryDisabled:            &memoryDisabled,
		personaDisabled:           &personaDisabled,
		diaryDisabled:             &diaryDisabled,
		settingsStore:             runtimeSettingsStore,
		infoSourcesRunner:         fileInfoRunner,
		startupInfoSourcesEnabled: cfg.InfoSources.Enabled,
	}
	apiServer.SetRuntimeSettings(assistant.RuntimeSettingsOptions{
		DigestSchedule: func() (string, reply.QuietHours) {
			return proactiveDeps.getProactive().ControlTowerDigestTime, proactiveDeps.getQuietHours()
		},
		BaseConfig: baseCfg,
		Store:      runtimeSettingsStore,
		Secrets:    runtimeSecrets,
		EnvSecrets: envSecrets,
		OwnerID:    singleOwnerID(deviceTokens),
		OnApply:    hotReloadRefs.apply,
		Discover: func(dctx context.Context) assistant.RuntimeSettingsDiscovery {
			return discoverRuntimeSettings(dctx, cfg.ModelHubURL, hubToken, daguDiscoverURL, daguDiscoverTok)
		},
		CronTrigger: cronEmitter.TriggerNow,
	})
	extraLoops = append(extraLoops, apiServer.RunDailyDigest)

	var tgPoller *telegram.Poller
	if cfg.TelegramPoller.Enabled {
		if dsn == "" {
			return errors.New("telegram_poller requires durable storage (database_url_env or state_dir)")
		}
		agg, aerr := assistant.NewMessageAggregator(store)
		if aerr != nil {
			return fmt.Errorf("init message aggregator: %w", aerr)
		}
		offsetFile := telegram.OffsetFilePath(cfg.StateDir, cfg.TelegramPoller.AccountID, pollerToken)
		tgCommands := make([]telegram.BotCommand, 0, len(assistant.OwnerCommandCatalog()))
		for _, spec := range assistant.OwnerCommandCatalog() {
			tgCommands = append(tgCommands, telegram.BotCommand{
				Command:     spec.Command,
				Description: spec.Description,
			})
		}
		tgPoller, err = telegram.NewPoller(telegram.PollerConfig{
			APIBase:        cfg.TelegramPoller.APIBase,
			Token:          pollerToken,
			AccountID:      cfg.TelegramPoller.AccountID,
			AllowedUserIDs: cfg.TelegramPoller.AllowedUserIDs,
			PollTimeout:    time.Duration(cfg.TelegramPoller.PollTimeoutSeconds) * time.Second,
			OffsetFile:     offsetFile,
			Commands:       tgCommands,
			Logger:         logger,
		}, func(ictx context.Context, msg contracts.ChannelMessage) error {
			_, ierr := agg.Ingest(ictx, msg)
			return ierr
		})
		if err != nil {
			return fmt.Errorf("init telegram poller: %w", err)
		}
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.ListenAddr, err)
	}

	return serveDaemonFull(ctx, httpSrv, ln, engine, twoLane, tgPoller, dispatcher, cronEmitter, cfg, logger, scheduler, routineOwners(deviceTokens), extraLoops...)
}

func importHybridMemory(ctx context.Context, source *memory.HybridStore, ledger assistant.SharedMemoryStore, ownerID string) error {
	if _, err := source.SyncFromMarkdown(ctx); err != nil {
		return err
	}
	entries, err := source.ListActive(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if dreaming.IsWorkingMemoryScope(entry.Scope) {
			continue
		}
		revision := entry.Revision
		if revision < 1 {
			revision = 1
		}
		mutationID := fmt.Sprintf("hybrid-import-%s-r%d", entry.ID, revision)
		_, err := ledger.ApplyMutation(ctx, contracts.MemoryMutationRequest{
			OwnerID: ownerID, DeviceID: "assistant-core", ClientMutationID: mutationID,
			Actor: "assistant:hybrid-import", Operation: contracts.MutationCreate,
			MemoryID:   assistant.DeterministicEventID("hybrid-memory", entry.ID, fmt.Sprint(revision)),
			RecordType: contracts.ClaimRecordType(entry.Kind), ClaimStatus: contracts.ClaimSupported,
			VerificationState: contracts.VerifyUserVerified, DataClass: contracts.DataClassPersonal,
			Scope: entry.Scope, Subject: entry.ID, ContentBody: entry.Statement,
			SourceType: "hybrid_store_import", SourceID: entry.ID, ValidTo: entry.ValidUntil,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type daguCredentials struct {
	consumerToken   string
	reconcilerToken string
	routineToken    string
}

func selectDaguStatusEndpoint(cfg assistant.Config, creds daguCredentials) (string, string) {
	if u := strings.TrimSpace(cfg.DaguBaseURL); u != "" {
		return u, strings.TrimSpace(creds.reconcilerToken)
	}
	if u := strings.TrimSpace(cfg.Consumers.DaguBaseURL); u != "" {
		return u, strings.TrimSpace(creds.consumerToken)
	}
	return "", ""
}

func resolveDaguCredentials(cfg assistant.Config, secrets []string) (creds daguCredentials, redactionSecrets []string, err error) {
	redactionSecrets = secrets
	if cfg.Consumers.DaguTokenEnv != "" {
		creds.consumerToken, err = config.ResolveSecret(cfg.Consumers.DaguTokenEnv, false)
		if err != nil {
			return daguCredentials{}, nil, err
		}
		if creds.consumerToken != "" {
			redactionSecrets = append(redactionSecrets, creds.consumerToken)
		}
	}
	if cfg.DaguTokenEnv != "" {
		creds.reconcilerToken, err = config.ResolveSecret(cfg.DaguTokenEnv, false)
		if err != nil {
			return daguCredentials{}, nil, err
		}
		if creds.reconcilerToken != "" {
			redactionSecrets = append(redactionSecrets, creds.reconcilerToken)
		}
	}
	if env := cfg.Consumers.RoutineDaguTokenEnv; env != "" {
		creds.routineToken, err = config.ResolveSecret(env, true)
		if err != nil {
			return daguCredentials{}, nil, err
		}
		if strings.TrimSpace(creds.routineToken) == "" {
			return daguCredentials{}, nil, errors.New("configured routine Dagu token is blank")
		}
		redactionSecrets = append(redactionSecrets, creds.routineToken)
	}
	return creds, redactionSecrets, nil
}

func wireDagu(
	dispatcher *assistant.Dispatcher,
	apiServer *assistant.Server,
	ledger assistant.HandoffRoutineStore,
	cfg assistant.Config,
	probeTokens map[string]string,
	comfyToken, tgToken, replyWebhookToken string,
	creds daguCredentials, emailToken string,
) (*assistant.RoutineScheduler, assistant.DaguReconciler) {
	sched, rec, _ := wireDaguWithReplyConsumers(dispatcher, apiServer, ledger, cfg, probeTokens, comfyToken, tgToken, replyWebhookToken, creds, emailToken)
	return sched, rec
}

func wireDaguWithReplyConsumers(
	dispatcher *assistant.Dispatcher,
	apiServer *assistant.Server,
	ledger assistant.HandoffRoutineStore,
	cfg assistant.Config,
	probeTokens map[string]string,
	comfyToken, tgToken, replyWebhookToken string,
	creds daguCredentials, emailToken string,
) (*assistant.RoutineScheduler, assistant.DaguReconciler, registeredReplyConsumers) {
	mediaDir := ""
	stickersDir := ""
	if strings.TrimSpace(cfg.StateDir) != "" {
		mediaDir = filepath.Join(cfg.StateDir, "media")
		stickersDir = filepath.Join(cfg.StateDir, "stickers")
	}
	replyConsumers := registerConfiguredConsumers(dispatcher, apiServer.SelectAttachedWorker, cfg.Consumers, cfg.Proactive.EffectiveTimezone(cfg.Consumers), creds.consumerToken, comfyToken, tgToken, replyWebhookToken, emailToken, mediaDir, stickersDir)
	baseURL, viewer := selectDaguStatusEndpoint(cfg, creds)
	if baseURL == "" || (cfg.DaguBaseURL == "" && cfg.Consumers.RoutineDaguTokenEnv == "" && cfg.Consumers.RoutineAllowedDAGs == nil) {
		return nil, nil, replyConsumers
	}
	handoffConfig := dagu.HandoffReconcilerConfig{
		BaseURL: baseURL, Token: viewer,
		RouteDetached: apiServer.RouteDetached,
		ProbeURLs:     cfg.RouteProbeURLs, ProbeTokens: probeTokens,
	}
	adapter := assistant.NewDaguReconcilerAdapter(dagu.NewHandoffReconciler(handoffConfig))
	apiServer.SetHandoffReconciler(adapter)
	routine := adapter
	if cfg.Consumers.RoutineDaguTokenEnv != "" {
		handoffConfig.Token = creds.routineToken
		routine = assistant.NewDaguReconcilerAdapter(dagu.NewHandoffReconciler(handoffConfig))
	}
	return apiServer.SetRoutineScheduler(ledger, routine, cfg.Consumers), adapter, replyConsumers
}

func routineOwners(deviceTokens map[string]assistant.DeviceIdentity) func() []assistant.DeviceIdentity {
	return func() []assistant.DeviceIdentity {
		owners := make(map[string]struct{}, len(deviceTokens))
		for _, identity := range deviceTokens {
			if ownerID := strings.TrimSpace(identity.OwnerID); ownerID != "" {
				owners[ownerID] = struct{}{}
			}
		}
		ownerIDs := make([]string, 0, len(owners))
		for ownerID := range owners {
			ownerIDs = append(ownerIDs, ownerID)
		}
		sort.Strings(ownerIDs)
		result := make([]assistant.DeviceIdentity, 0, len(ownerIDs))
		for _, ownerID := range ownerIDs {
			result = append(result, assistant.DeviceIdentity{OwnerID: ownerID, DeviceID: "@scheduler", Role: "scheduler"})
		}
		return result
	}
}

func registerConfiguredConsumers(
	dispatcher *assistant.Dispatcher,
	selectWorker func(context.Context, map[string]string) (map[string]string, error),
	ep assistant.ConsumerEndpoints,
	quietHoursTimezone string,
	daguToken, comfyToken, tgToken, replyWebhookToken, emailToken, mediaDir, stickersDir string,
) registeredReplyConsumers {
	var out registeredReplyConsumers
	if strings.TrimSpace(ep.DaguBaseURL) != "" {
		dispatcher.Register(dagu.NewConsumer(dagu.Config{
			SelectWorker: selectWorker,
			BaseURL:      ep.DaguBaseURL,
			BearerToken:  daguToken,
			PollStatus:   ep.DaguPollSeconds > 0,
			PollTimeout:  time.Duration(ep.DaguPollSeconds) * time.Second,
		}))
	}
	if strings.TrimSpace(ep.ComfyUIBaseURL) != "" {
		dispatcher.Register(comfyui.NewConsumer(comfyui.Config{
			ComfyBaseURL: ep.ComfyUIBaseURL,
			GuardBaseURL: ep.ComfyUIGuardURL,
			BearerToken:  comfyToken,
			WorkerID:     ep.ComfyUIWorkerID,
		}))
	}
	quiet := reply.QuietHours{
		Start:    ep.QuietHoursStart,
		End:      ep.QuietHoursEnd,
		Timezone: quietHoursTimezone,
	}
	if tgToken != "" || strings.TrimSpace(ep.TelegramAPIBase) != "" {
		tgConsumer := reply.NewConsumer(reply.Config{
			ConsumerName:      reply.TelegramConsumerName,
			TelegramAPIBase:   ep.TelegramAPIBase,
			TelegramToken:     tgToken,
			AllowedMediaDir:   mediaDir,
			AllowedStickerDir: stickersDir,
			QuietHours:        quiet,
		})
		dispatcher.Register(tgConsumer)
		out.telegram = tgConsumer
		out.all = append(out.all, tgConsumer)
	}
	if ep.ReplyEmailWebhookURL != "" {
		emailConsumer := reply.NewConsumer(reply.Config{ConsumerName: reply.EmailConsumerName, WebhookURL: ep.ReplyEmailWebhookURL, WebhookToken: emailToken, QuietHours: quiet})
		dispatcher.Register(emailConsumer)
		out.all = append(out.all, emailConsumer)
	}
	if strings.TrimSpace(ep.ReplyWebhookURL) != "" {
		whConsumer := reply.NewConsumer(reply.Config{
			ConsumerName: reply.WebhookConsumerName,
			WebhookURL:   ep.ReplyWebhookURL,
			WebhookToken: replyWebhookToken,
			QuietHours:   quiet,
		})
		dispatcher.Register(whConsumer)
		out.all = append(out.all, whConsumer)
	}
	return out
}

func singleOwnerID(deviceTokens map[string]assistant.DeviceIdentity) string {
	owner := ""
	for _, id := range deviceTokens {
		if id.Role != "" && id.Role != "user" {
			continue
		}
		cand := strings.TrimSpace(id.OwnerID)
		if cand == "" {
			continue
		}
		if owner == "" {
			owner = cand
		} else if owner != cand {
			// Fail closed if multiple distinct user owners share one persona file.
			return ""
		}
	}
	return owner
}

// webReplyConsumer durably appends reply.web messages to WebReplyFeed before acknowledging
// outbox delivery so the Companion Web Portal renders the actual ReplyText.
type webReplyConsumer struct {
	feed *assistant.WebReplyFeed
}

func (webReplyConsumer) Name() string { return "reply.web" }

func (w webReplyConsumer) Dispatch(_ context.Context, action contracts.OutboxAction) (*contracts.ConsumerResult, error) {
	var intent contracts.WorkIntent
	if err := json.Unmarshal(action.Payload, &intent); err != nil {
		return nil, fmt.Errorf("decode web reply work intent: %w", err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		return nil, fmt.Errorf("decode web reply payload: %w", err)
	}
	if strings.TrimSpace(rp.Text) == "" && strings.TrimSpace(rp.StickerID) == "" {
		return nil, errors.New("web reply text or sticker_id is required")
	}
	if w.feed != nil {
		if err := w.feed.Append(assistant.WebReply{
			ActionID:    action.ActionID,
			TaskID:      action.TaskID,
			OwnerID:     strings.TrimSpace(rp.OwnerID),
			DeviceID:    strings.TrimSpace(rp.Address),
			Kind:        strings.TrimSpace(rp.Kind),
			Text:        rp.Text,
			StickerID:   strings.TrimSpace(rp.StickerID),
			Buttons:     rp.Buttons,
			Urgency:     rp.Urgency,
			DeliveredAt: time.Now().UTC(),
		}); err != nil {
			return nil, fmt.Errorf("persist web reply: %w", err)
		}
	}
	return &contracts.ConsumerResult{
		ActionID: action.ActionID,
		TaskID:   action.TaskID,
		Status:   "succeeded",
		Summary:  "persisted to companion web reply feed",
	}, nil
}

func serveDaemon(
	ctx context.Context,
	httpSrv *http.Server,
	ln net.Listener,
	engine *assistant.Engine,
	dispatcher *assistant.Dispatcher,
	cronEmitter *cron.Emitter,
	cfg assistant.Config,
	logger interface {
		Info(msg string, args ...any)
		Error(msg string, args ...any)
	},
) error {
	return serveDaemonWithScheduler(ctx, httpSrv, ln, engine, dispatcher, cronEmitter, cfg, logger, nil, nil)
}

func serveDaemonWithScheduler(
	ctx context.Context,
	httpSrv *http.Server,
	ln net.Listener,
	engine *assistant.Engine,
	dispatcher *assistant.Dispatcher,
	cronEmitter *cron.Emitter,
	cfg assistant.Config,
	logger interface {
		Info(msg string, args ...any)
		Error(msg string, args ...any)
	},
	scheduler *assistant.RoutineScheduler,
	owners func() []assistant.DeviceIdentity,
	extraLoops ...func(context.Context),
) error {
	return serveDaemonFull(ctx, httpSrv, ln, engine, nil, nil, dispatcher, cronEmitter, cfg, logger, scheduler, owners, extraLoops...)
}

func serveDaemonFull(
	ctx context.Context,
	httpSrv *http.Server,
	ln net.Listener,
	engine *assistant.Engine,
	twoLane *assistant.TwoLaneOrchestrator,
	tgPoller *telegram.Poller,
	dispatcher *assistant.Dispatcher,
	cronEmitter *cron.Emitter,
	cfg assistant.Config,
	logger interface {
		Info(msg string, args ...any)
		Error(msg string, args ...any)
	},
	scheduler *assistant.RoutineScheduler,
	owners func() []assistant.DeviceIdentity,
	extraLoops ...func(context.Context),
) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	if twoLane != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = twoLane.Run(ctx)
		}()
	} else {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = engine.Run(ctx, cfg.PollInterval())
		}()
	}

	if tgPoller != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = tgPoller.Run(ctx)
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = dispatcher.Run(ctx, cfg.DispatchInterval())
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = cronEmitter.Run(ctx, 0)
	}()
	if scheduler != nil {
		interval := time.Duration(cfg.RoutineTickIntervalMs) * time.Millisecond
		if interval <= 0 {
			interval = 30 * time.Second
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			scheduler.Run(ctx, interval, owners)
		}()
	}
	for _, loopFn := range extraLoops {
		if loopFn == nil {
			continue
		}
		fn := loopFn
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(ctx)
		}()
	}

	go func() {
		logger.Info("assistant-core listening", "addr", ln.Addr().String(), "model", cfg.DefaultModel, "two_lane", twoLane != nil, "telegram_poller", tgPoller != nil)
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		logger.Info("assistant-core shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			logger.Error("http shutdown error", "error", err.Error())
		}
		wg.Wait()
		return nil
	}
}

type backendPoolOptions struct {
	Dream             assistant.DreamHandler
	Breaker           *assistant.WorkerCircuitBreaker
	Affinity          *assistant.WorkerAffinityStore
	IssueGuardModels   []string
	IssueGuardModelsFn func() []string
	GuardReviewer      assistant.IssueGuardReviewer
	AllowedRepos      []string
	DispatchAllowed   func(string) bool
	ReleaseDAGs       map[string]assistant.GitHubReleaseDAGConfig
	Capabilities            *assistant.CapabilityRegistry
	Notifications           assistant.NotificationsConfig
	NotificationsFn         func() assistant.NotificationsConfig
	HoldAllNonOwnerIssuesFn func() bool
	InfoSources             assistant.InfoSourcesRunner
	ImageGen          assistant.ImageGenerator
	StickerStore         *assistant.StickerStore
	StickerOwnerID       string
	SelfEvolve           *assistant.SelfEvolveEngine
	SelfEvolveOwnerID    string
	MemoryDisabledFn     func() bool
	IssueDraftModel      assistant.IssueDraftModel
	IssueTemplates       *assistant.IssueTemplateStore
	IssueTemplateOwnerID string
	AllowedDraftReposFn  func() []string
	Redactor             *logging.Redactor
	RedactorSecretsFn    func() []string
	ProactiveDeps        *proactiveRuntimeDeps
	BindingRevalidator   func(ctx context.Context, action contracts.OutboxAction, intent contracts.WorkIntent, now time.Time) error
	CurrentGitHubAccount func() string
}

func effectiveApprovalTTLHours(opts backendPoolOptions) int {
	if opts.ProactiveDeps != nil && opts.ProactiveDeps.getProactive != nil {
		if h := opts.ProactiveDeps.getProactive().Approvals.ApprovalTTLHours; h > 0 {
			return h
		}
	}
	return 24
}

func effectiveGitHubAccount(opts backendPoolOptions) string {
	if opts.CurrentGitHubAccount != nil {
		return strings.TrimSpace(opts.CurrentGitHubAccount())
	}
	return ""
}

func effectiveNotifications(opts backendPoolOptions) assistant.NotificationsConfig {
	if opts.NotificationsFn != nil {
		return opts.NotificationsFn()
	}
	return opts.Notifications
}

func effectiveHoldAllNonOwner(opts backendPoolOptions) bool {
	return opts.HoldAllNonOwnerIssuesFn != nil && opts.HoldAllNonOwnerIssuesFn()
}

func effectiveIssueGuardModels(opts backendPoolOptions) []string {
	if opts.IssueGuardModelsFn != nil {
		return opts.IssueGuardModelsFn()
	}
	return opts.IssueGuardModels
}

func buildReconcilerHoldSignal(iss assistant.GitHubIssueSnapshot, now time.Time) (contracts.Signal, error) {
	repo := strings.TrimSpace(iss.Repo)
	repoLower := strings.ToLower(repo)
	if !isSafeGitHubRepo(repo) || iss.Number <= 0 {
		return contracts.Signal{}, fmt.Errorf("invalid reconciler issue snapshot: repo=%q number=%d", iss.Repo, iss.Number)
	}
	title := strings.TrimSpace(iss.Title)
	body := strings.TrimSpace(iss.Body)
	author := strings.TrimSpace(iss.Author)
	htmlURL := strings.TrimSpace(iss.HTMLURL)
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	ch := sha256.New()
	ch.Write([]byte(title))
	ch.Write([]byte{0})
	ch.Write([]byte(body))
	contentDigest := hex.EncodeToString(ch.Sum(nil))

	meta := map[string]any{
		"github_event":         "issues",
		"action":               "opened",
		"repo":                 repo,
		"number":               iss.Number,
		"author":               author,
		"sender":               author,
		"title":                title,
		"body":                 body,
		"html_url":             htmlURL,
		"issue_content_sha256": contentDigest,
	}
	text := fmt.Sprintf("[github issues/opened] %s#%d: %s", repo, iss.Number, title)
	payload, err := json.Marshal(map[string]any{
		"text":     text,
		"metadata": meta,
	})
	if err != nil {
		return contracts.Signal{}, fmt.Errorf("marshal reconciler hold payload: %w", err)
	}
	p2 := contracts.PriorityEvent
	return contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:reconciler",
		EventID:        fmt.Sprintf("reconcile-hold-%s-%d-%s", repoLower, iss.Number, contentDigest[:12]),
		EmittedAt:      now,
		Actor:          author,
		Kind:           "github.webhook",
		Payload:        payload,
		Priority:       &p2,
		Lane:           contracts.LaneBackend,
		Provider:       "github",
		AccountID:      repoLower,
		ConversationID: fmt.Sprintf("github:%s#%d", repoLower, iss.Number),
		EventKind:      contracts.EventWebhook,
	}, nil
}

type fileInfoSourcesRunner struct {
	mu        sync.Mutex
	crawlMu   sync.Mutex
	path      string
	statePath string
	ledger    sources.MemoryApplier
	ownerID   string
	opts      sources.CrawlOptions
}

func (r *fileInfoSourcesRunner) effectiveStatePath() string {
	if strings.TrimSpace(r.statePath) != "" {
		return r.statePath
	}
	return sources.StateFilePathForSources(r.path)
}

func (r *fileInfoSourcesRunner) ListSources() ([]sources.Source, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return sources.LoadSourcesFile(r.path)
}

func (r *fileInfoSourcesRunner) SaveSources(list []sources.Source) ([]sources.Source, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return sources.SaveSourcesFile(r.path, list)
}

func (r *fileInfoSourcesRunner) MutateSources(fn func(current []sources.Source) ([]sources.Source, error)) ([]sources.Source, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, err := sources.LoadSourcesFile(r.path)
	if err != nil {
		return nil, err
	}
	next, err := fn(cur)
	if err != nil {
		return nil, err
	}
	return sources.SaveSourcesFile(r.path, next)
}

func (r *fileInfoSourcesRunner) UpdateCrawlOptions(xFeedBaseURL string, xFeedFallbackURLs []string, defaultScope string, maxItemsPerSource int) {
	r.mu.Lock()
	r.opts.XFeedBaseURL = strings.TrimSpace(xFeedBaseURL)
	r.opts.XFeedFallbackURLs = append([]string(nil), xFeedFallbackURLs...)
	r.opts.DefaultScope = strings.TrimSpace(defaultScope)
	r.opts.MaxItemsPerSource = maxItemsPerSource
	r.mu.Unlock()
}

func (r *fileInfoSourcesRunner) HasDueSources(now time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	list, err := sources.LoadSourcesFile(r.path)
	if err != nil {
		return false, err
	}
	state, err := sources.LoadCrawlStateFile(r.effectiveStatePath())
	if err != nil {
		return false, err
	}
	return sources.AnySourceDue(list, state, now), nil
}

func (r *fileInfoSourcesRunner) SourceStatuses(now time.Time) (map[string]sources.SourceStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	list, err := sources.LoadSourcesFile(r.path)
	if err != nil {
		return nil, err
	}
	state, err := sources.LoadCrawlStateFile(r.effectiveStatePath())
	if err != nil {
		return nil, err
	}
	return sources.BuildSourceStatuses(list, state, now), nil
}

func (r *fileInfoSourcesRunner) crawl(ctx context.Context, onlyDue bool) (sources.CrawlReport, error) {
	r.crawlMu.Lock()
	defer r.crawlMu.Unlock()

	r.mu.Lock()
	list, err := sources.LoadSourcesFile(r.path)
	if err != nil {
		r.mu.Unlock()
		return sources.CrawlReport{}, err
	}
	statePath := r.effectiveStatePath()
	state, err := sources.LoadCrawlStateFile(statePath)
	if err != nil {
		r.mu.Unlock()
		return sources.CrawlReport{}, err
	}
	opts := r.opts
	opts.XFeedFallbackURLs = append([]string(nil), r.opts.XFeedFallbackURLs...)
	opts.OnlyDue = onlyDue
	opts.State = state
	r.mu.Unlock()

	rep, err := sources.CrawlToMemory(ctx, r.ledger, r.ownerID, list, opts)
	if err != nil {
		return rep, err
	}
	if len(rep.SourceOutcomes) > 0 && strings.TrimSpace(statePath) != "" {
		r.mu.Lock()
		curList, lerr := sources.LoadSourcesFile(r.path)
		if lerr != nil {
			curList = list
		}
		curState, serr := sources.LoadCrawlStateFile(statePath)
		if serr != nil {
			curState = state
		}
		nextState := sources.MergeCrawlOutcomes(curList, curState, rep.SourceOutcomes)
		_ = sources.SaveCrawlStateFile(statePath, nextState)
		r.mu.Unlock()
	}
	return rep, nil
}

func (r *fileInfoSourcesRunner) CrawlNow(ctx context.Context) (sources.CrawlReport, error) {
	return r.crawl(ctx, false)
}

func (r *fileInfoSourcesRunner) CrawlDue(ctx context.Context) (sources.CrawlReport, error) {
	return r.crawl(ctx, true)
}

func emitDueInfoCrawlTick(
	ctx context.Context,
	runner assistant.InfoSourcesDueRunner,
	sink func(context.Context, contracts.Signal) (bool, error),
	now time.Time,
	logger *slog.Logger,
) (bool, error) {
	if runner == nil || sink == nil {
		return false, nil
	}
	due, err := runner.HasDueSources(now.UTC())
	if err != nil {
		if logger != nil {
			logger.Warn("info sources due check failed", "error", err.Error())
		}
		return false, err
	}
	if !due {
		return false, nil
	}
	bucket := now.UTC().Truncate(time.Minute)
	payload, _ := json.Marshal(map[string]any{
		"job":       "info_crawl",
		"mode":      "due",
		"bucket_at": bucket.Format(time.RFC3339),
	})
	sig := contracts.Signal{
		SchemaVersion: "1",
		Source:        "cron",
		EventID:       fmt.Sprintf("info_crawl:due:%d", bucket.Unix()),
		EventKind:     contracts.EventCron,
		EmittedAt:     now.UTC(),
		Actor:         "system:info-sources-scheduler",
		Kind:          "cron.info_crawl",
		Payload:       payload,
	}
	return sink(ctx, sig)
}

func runInfoSourcesDueScheduler(
	ctx context.Context,
	runner assistant.InfoSourcesDueRunner,
	sink func(context.Context, contracts.Signal) (bool, error),
	interval time.Duration,
	logger *slog.Logger,
) {
	if runner == nil || sink == nil {
		return
	}
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := emitDueInfoCrawlTick(ctx, runner, sink, time.Now().UTC(), logger); err != nil && ctx.Err() == nil && logger != nil {
			logger.Warn("info sources due scheduler tick failed", "error", err.Error())
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func buildRuntimeCapabilityRegistry(cfg assistant.Config, daguCreds daguCredentials, skills *assistant.SkillRegistry) *assistant.CapabilityRegistry {
	return buildRuntimeCapabilityRegistryWithOptions(cfg, daguCreds, skills, cfg.GitHubPublisher.Enabled)
}

func buildRuntimeCapabilityRegistryWithOptions(cfg assistant.Config, daguCreds daguCredentials, skills *assistant.SkillRegistry, hasGitHubPublisher bool) *assistant.CapabilityRegistry {
	var specs []assistant.CapabilitySpec
	if skills != nil {
		specs = append(specs, skills.AllSpecs()...)
	}
	if cfg.Vision.Enabled {
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "image_vision",
			Kind:        "skill",
			Description: "Automatically analyze inbound user photos, stickers, and animation thumbnails via configured vision models with fallback",
		})
	}
	if cfg.ImageGen.Enabled {
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "image-generation",
			Kind:        "consumer",
			Consumer:    assistant.ImageGenConsumerName,
			Operations:  []string{"generate_image"},
			Description: `Generate images asynchronously (Windows ComfyUI primary with gaming guard, automatic Magpie fallback) and send photo back to chat. Input JSON: {"prompt":"detailed image description","size":"1024x1024"}`,
		})
	}
	// Match dispatcher registration strictly: only advertise consumer.dagu when
	// cfg.Consumers.DaguBaseURL is configured (not reconciler-only cfg.DaguBaseURL).
	if strings.TrimSpace(cfg.Consumers.DaguBaseURL) != "" {
		workflows := []string{"github-issue-fix", "github-pr-review"}
		seenWF := map[string]bool{"github-issue-fix": true, "github-pr-review": true}
		for _, rcfg := range cfg.GitHubWebhook.ReleaseDAGs {
			dagName := strings.TrimSpace(rcfg.DAG)
			if dagName != "" && !seenWF[strings.ToLower(dagName)] {
				seenWF[strings.ToLower(dagName)] = true
				workflows = append(workflows, dagName)
			}
		}
		sort.Strings(workflows)
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "dagu-workflows",
			Kind:        "consumer",
			Consumer:    dagu.ConsumerName,
			Operations:  []string{"enqueue_dag"},
			Workflows:   workflows,
			Description: "Run registered Dagu workflows on mesh workers (live-discovered via Dagu API)",
		})
	}
	if strings.TrimSpace(cfg.Consumers.ComfyUIBaseURL) != "" {
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "comfyui-image",
			Kind:        "consumer",
			Consumer:    "consumer.comfyui",
			Operations:  []string{"generate_image"},
			Description: "Generate images via the local ComfyUI GPU worker",
		})
	}
	if hasGitHubPublisher || cfg.GitHubPublisher.Enabled {
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "github-actions",
			Kind:        "consumer",
			Consumer:    "consumer.github",
			Operations:  []string{"create_issue", "post_comment", "apply_label", "close_issue", "merge_pr", "update_issue_status"},
			Description: "Execute approved GitHub repository actions on allowed repos (including creating issues from Cockpit templates)",
		})
	}
	if cfg.InfoSources.Enabled {
		specs = append(specs, assistant.CapabilitySpec{
			Name:        "info-sources-crawl",
			Kind:        "builtin",
			Description: "Crawl configured daily personal information sources (blog, RSS/Atom, X) into shared memory",
		})
	}
	reg := assistant.NewCapabilityRegistry(specs)
	if skills != nil {
		reg.SetSkillFilter(skills.IsEnabled)
	}
	if strings.TrimSpace(cfg.Consumers.DaguBaseURL) != "" {
		reg.SetWorkflowDiscoverer(assistant.DaguWorkflowDiscoverer(cfg.Consumers.DaguBaseURL, daguCreds.consumerToken, nil), 60*time.Second)
	}
	return reg
}

func makeDreamHandler(dream *dreaming.Engine) assistant.DreamHandler {
	return func(ctx context.Context, sig contracts.Signal) (*assistant.DreamOutcome, error) {
		signalID := assistant.DeterministicEventID("dream-signal", sig.Source, sig.EventID)
		result, err := dream.Run(ctx, dreaming.RunOptions{SourceSignalID: signalID})
		if err != nil {
			return nil, err
		}
		out := &assistant.DreamOutcome{RunID: result.Run.ID, Status: result.Run.Status}
		for _, p := range result.Proposals {
			if p.Tier == contracts.TierHumanApproval && !p.Applied && !slices.ContainsFunc(p.Evidence, dreaming.IsWorkingMemoryEvidence) {
				out.TierCProposals = append(out.TierCProposals, p)
			}
		}
		return out, nil
	}
}

func buildBackendPoolHandler(
	store assistant.PriorityQueueStore,
	model assistant.ModelClient,
	publisher *ghpub.Publisher,
	snapshotStore assistant.SnapshotStore,
	logger *slog.Logger,
) assistant.PoolHandler {
	return buildBackendPoolHandlerWithOptions(store, model, publisher, snapshotStore, logger, backendPoolOptions{})
}

func handleLane2ImageGen(
	ctx context.Context,
	sig contracts.Signal,
	parent *contracts.Task,
	prompt, size string,
	gen assistant.ImageGenerator,
	now time.Time,
) (assistant.BackendOutcome, error) {
	taskID := assistant.DeterministicEventID("task-img", sig.Source, sig.EventID)
	isNew := true
	var task contracts.Task
	var replyTarget *contracts.ReplyTarget
	if parent != nil {
		isNew = false
		task = *parent
		taskID = parent.ID
		replyTarget = parent.OriginChannel
	} else {
		task = contracts.Task{
			ID:             taskID,
			Title:          "Generate image",
			Status:         contracts.TaskNew,
			OriginChannel:  sig.ReplyTarget,
			ConversationID: sig.ConversationID,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
	}
	if replyTarget == nil {
		replyTarget = sig.ReplyTarget
	}

	var replyPayload assistant.ReplyPayload
	targetStatus := contracts.TaskCompleted
	var summary string
	if gen == nil {
		targetStatus = contracts.TaskFailed
		summary = "image generator is not configured"
		replyPayload = assistant.ReplyPayload{
			Text:    "生圖功能未啟用（未設定 ComfyUI 或 Magpie fallback）。",
			Urgency: "normal",
		}
	} else {
		res, err := gen.Generate(ctx, assistant.ImageGenRequest{
			TaskID: taskID,
			Prompt: prompt,
			Size:   size,
		})
		if err != nil {
			targetStatus = contracts.TaskFailed
			summary = "image generation failed: " + err.Error()
			replyPayload = assistant.ReplyPayload{
				Text:    fmt.Sprintf("生圖失敗（%s）。", err.Error()),
				Urgency: "normal",
			}
		} else {
			summary = fmt.Sprintf("Generated image via %s", res.Backend)
			caption := fmt.Sprintf("畫好啦！（backend: %s）", res.Backend)
			if res.FallbackReason != "" {
				summary += " (fallback: " + res.FallbackReason + ")"
				caption = fmt.Sprintf("畫好啦！（%s，已自動 fallback 去 %s）", res.FallbackReason, res.Backend)
			}
			replyPayload = assistant.ReplyPayload{
				Text:          caption,
				Urgency:       "normal",
				PhotoPath:     res.PhotoPath,
				PhotoFilename: res.PhotoFilename,
			}
		}
	}

	var events []contracts.TaskEvent
	cur := task.Status
	if cur != contracts.TaskActive && (targetStatus == contracts.TaskCompleted || cur == contracts.TaskNew) {
		if contracts.ValidTaskTransition(cur, contracts.TaskActive) {
			events = append(events, contracts.TaskEvent{
				ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, "active"),
				TaskID:        taskID,
				SignalSource:  sig.Source,
				SignalEventID: sig.EventID,
				FromStatus:    cur,
				ToStatus:      contracts.TaskActive,
				Rationale:     "lane2 image generation started",
				CreatedAt:     now,
			})
			cur = contracts.TaskActive
		}
	}
	if cur != targetStatus && contracts.ValidTaskTransition(cur, targetStatus) {
		events = append(events, contracts.TaskEvent{
			ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, string(targetStatus)),
			TaskID:        taskID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    cur,
			ToStatus:      targetStatus,
			Rationale:     summary,
			CreatedAt:     now,
		})
		cur = targetStatus
	}
	task.Status = cur
	task.Summary = summary
	task.Revision++
	task.UpdatedAt = now

	var outbox []contracts.OutboxAction
	if replyTarget != nil && strings.TrimSpace(replyTarget.Channel) != "" && strings.TrimSpace(replyTarget.Address) != "" {
		replyPayload.Channel = strings.TrimSpace(replyTarget.Channel)
		replyPayload.Address = strings.TrimSpace(replyTarget.Address)
		inputBytes, err := json.Marshal(replyPayload)
		if err != nil {
			return assistant.BackendOutcome{}, fmt.Errorf("marshal image reply payload: %w", err)
		}
		actionID := assistant.DeterministicEventID("act-img-reply", taskID, sig.Source, sig.EventID)
		consumer := "reply." + replyPayload.Channel
		intentBytes, err := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      actionID,
			TaskID:        taskID,
			Consumer:      consumer,
			Operation:     "send",
			Input:         inputBytes,
		})
		if err != nil {
			return assistant.BackendOutcome{}, fmt.Errorf("marshal image reply work intent: %w", err)
		}
		outbox = append(outbox, contracts.OutboxAction{
			ActionID:  actionID,
			TaskID:    taskID,
			Consumer:  consumer,
			Operation: "send",
			Payload:   intentBytes,
			Status:    contracts.OutboxPending,
			CreatedAt: now,
		})
	}

	return assistant.BackendOutcome{
		Task:      &task,
		IsNewTask: isNew,
		Events:    events,
		Outbox:    outbox,
	}, nil
}

func handleLane2StickerGen(
	ctx context.Context,
	sig contracts.Signal,
	parent *contracts.Task,
	ownerID, prompt, pack, shortDesc string,
	tags []string,
	autonomous bool,
	gen assistant.ImageGenerator,
	stickerStore *assistant.StickerStore,
	now time.Time,
) (assistant.BackendOutcome, error) {
	taskID := assistant.DeterministicEventID("task-sgen", sig.Source, sig.EventID)
	isNew := true
	var task contracts.Task
	var replyTarget *contracts.ReplyTarget
	if parent != nil {
		isNew = false
		task = *parent
		taskID = parent.ID
		replyTarget = parent.OriginChannel
	} else {
		task = contracts.Task{
			ID:             taskID,
			Title:          "Generate sticker",
			Status:         contracts.TaskNew,
			OriginChannel:  sig.ReplyTarget,
			ConversationID: sig.ConversationID,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
	}
	if replyTarget == nil {
		replyTarget = sig.ReplyTarget
	}

	var replyPayload *assistant.ReplyPayload
	targetStatus := contracts.TaskCompleted
	var summary string
	if stickerStore == nil || strings.TrimSpace(ownerID) == "" || gen == nil {
		targetStatus = contracts.TaskFailed
		summary = "sticker generator is not configured"
		if !autonomous {
			replyPayload = &assistant.ReplyPayload{
				Text:    "表情包生成未啟用（未設定生圖引擎或表情包庫）。",
				Urgency: "normal",
			}
		}
	} else if okQuota, reason, qerr := stickerStore.CheckGenQuota(ctx, ownerID, autonomous); qerr != nil || !okQuota {
		targetStatus = contracts.TaskFailed
		if qerr != nil {
			summary = "sticker quota check failed: " + qerr.Error()
		} else {
			summary = "sticker generation blocked: " + reason
		}
		if !autonomous {
			replyPayload = &assistant.ReplyPayload{
				Text:    "未能生成表情包（" + summary + "）。",
				Urgency: "normal",
			}
		}
	} else {
		stickerPrompt := strings.TrimSpace(prompt) + ", cute expressive chat sticker style, centered subject, clean edges, simple plain background"
		res, gerr := gen.Generate(ctx, assistant.ImageGenRequest{
			TaskID: taskID,
			Prompt: stickerPrompt,
			Size:   "512x512",
		})
		if gerr != nil {
			_ = stickerStore.RecordGenEvent(ctx, assistant.StickerGenEvent{
				OwnerID: ownerID,
				TaskID:  taskID,
				Prompt:  prompt,
				Status:  "failed",
			})
			targetStatus = contracts.TaskFailed
			summary = "sticker image generation failed: " + gerr.Error()
			if !autonomous {
				replyPayload = &assistant.ReplyPayload{
					Text:    fmt.Sprintf("生成表情包失敗（%s）。", gerr.Error()),
					Urgency: "normal",
				}
			}
		} else {
			rawBytes, rerr := os.ReadFile(res.PhotoPath)
			_ = os.Remove(res.PhotoPath)
			if rerr != nil {
				_ = stickerStore.RecordGenEvent(ctx, assistant.StickerGenEvent{
					OwnerID: ownerID,
					TaskID:  taskID,
					Prompt:  prompt,
					Status:  "failed",
				})
				targetStatus = contracts.TaskFailed
				summary = "read generated sticker image failed: " + rerr.Error()
			} else {
				impRes, ierr := stickerStore.ImportImage(ctx, ownerID, assistant.StickerImportRequest{
					RawBytes:  rawBytes,
					Filename:  "generated_sticker.png",
					Pack:      pack,
					Source:    assistant.StickerSourceGenerated,
					Tags:      tags,
					ShortDesc: shortDesc,
				})
				if ierr != nil {
					_ = stickerStore.RecordGenEvent(ctx, assistant.StickerGenEvent{
						OwnerID: ownerID,
						TaskID:  taskID,
						Prompt:  prompt,
						Status:  "failed",
					})
					targetStatus = contracts.TaskFailed
					summary = "save generated sticker failed: " + ierr.Error()
					if !autonomous {
						replyPayload = &assistant.ReplyPayload{
							Text:    fmt.Sprintf("儲存生成嘅表情包失敗（%s）。", ierr.Error()),
							Urgency: "normal",
						}
					}
				} else {
					_ = stickerStore.RecordGenEvent(ctx, assistant.StickerGenEvent{
						OwnerID:   ownerID,
						TaskID:    taskID,
						StickerID: impRes.Sticker.ID,
						Prompt:    prompt,
						Status:    "succeeded",
					})
					summary = fmt.Sprintf("Generated sticker %s via %s", impRes.Sticker.ID, res.Backend)
					if sp, perr := stickerStore.StickerFilePath(impRes.Sticker); perr == nil {
						replyPayload = &assistant.ReplyPayload{
							Urgency:     "normal",
							StickerID:   impRes.Sticker.ID,
							StickerPath: sp,
						}
						_ = stickerStore.RecordUsage(ctx, ownerID, impRes.Sticker.ID)
					}
				}
			}
		}
	}

	var events []contracts.TaskEvent
	cur := task.Status
	if cur != contracts.TaskActive && (targetStatus == contracts.TaskCompleted || cur == contracts.TaskNew) {
		if contracts.ValidTaskTransition(cur, contracts.TaskActive) {
			events = append(events, contracts.TaskEvent{
				ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, "active"),
				TaskID:        taskID,
				SignalSource:  sig.Source,
				SignalEventID: sig.EventID,
				FromStatus:    cur,
				ToStatus:      contracts.TaskActive,
				Rationale:     "lane2 sticker generation started",
				CreatedAt:     now,
			})
			cur = contracts.TaskActive
		}
	}
	if cur != targetStatus && contracts.ValidTaskTransition(cur, targetStatus) {
		events = append(events, contracts.TaskEvent{
			ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, string(targetStatus)),
			TaskID:        taskID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    cur,
			ToStatus:      targetStatus,
			Rationale:     summary,
			CreatedAt:     now,
		})
		cur = targetStatus
	}
	task.Status = cur
	task.Summary = summary
	task.Revision++
	task.UpdatedAt = now

	var outbox []contracts.OutboxAction
	if replyPayload != nil && replyTarget != nil && strings.TrimSpace(replyTarget.Channel) != "" && strings.TrimSpace(replyTarget.Address) != "" {
		replyPayload.Channel = strings.TrimSpace(replyTarget.Channel)
		replyPayload.Address = strings.TrimSpace(replyTarget.Address)
		inputBytes, err := json.Marshal(replyPayload)
		if err != nil {
			return assistant.BackendOutcome{}, fmt.Errorf("marshal sticker reply payload: %w", err)
		}
		actionID := assistant.DeterministicEventID("act-sgen-reply", taskID, sig.Source, sig.EventID)
		consumer := "reply." + replyPayload.Channel
		intentBytes, err := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      actionID,
			TaskID:        taskID,
			Consumer:      consumer,
			Operation:     "send",
			Input:         inputBytes,
		})
		if err != nil {
			return assistant.BackendOutcome{}, fmt.Errorf("marshal sticker reply work intent: %w", err)
		}
		outbox = append(outbox, contracts.OutboxAction{
			ActionID:  actionID,
			TaskID:    taskID,
			Consumer:  consumer,
			Operation: "send",
			Payload:   intentBytes,
			Status:    contracts.OutboxPending,
			CreatedAt: now,
		})
	}

	return assistant.BackendOutcome{
		Task:      &task,
		IsNewTask: isNew,
		Events:    events,
		Outbox:    outbox,
	}, nil
}

func handleLane2DraftGitHubIssue(
	ctx context.Context,
	store assistant.Store,
	sig contracts.Signal,
	parent *contracts.Task,
	ownerID, rawText, repoHint, templateHint string,
	publisher *ghpub.Publisher,
	draftModel assistant.IssueDraftModel,
	opts backendPoolOptions,
	now time.Time,
) (assistant.BackendOutcome, error) {
	taskID := assistant.DeterministicEventID("task-issue", sig.Source, sig.EventID)
	isNew := true
	var task contracts.Task
	var replyTarget *contracts.ReplyTarget
	if parent != nil {
		isNew = false
		task = *parent
		taskID = parent.ID
		replyTarget = parent.OriginChannel
	} else {
		task = contracts.Task{
			ID:             taskID,
			Title:          "Draft GitHub issue",
			Status:         contracts.TaskNew,
			OriginChannel:  sig.ReplyTarget,
			ConversationID: sig.ConversationID,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
	}
	if replyTarget == nil {
		replyTarget = sig.ReplyTarget
	}

	var allowedRepos []string
	if opts.AllowedDraftReposFn != nil {
		allowedRepos = opts.AllowedDraftReposFn()
	} else {
		for _, r := range opts.AllowedRepos {
			r = strings.TrimSpace(r)
			if isSafeGitHubRepo(r) {
				allowedRepos = append(allowedRepos, r)
			}
		}
	}
	var isRepoAllowed func(string) bool
	if publisher != nil {
		isRepoAllowed = publisher.IsRepoAllowed
	}

	redactor := opts.Redactor
	if opts.RedactorSecretsFn != nil {
		if extra := opts.RedactorSecretsFn(); len(extra) > 0 {
			clone := logging.NewRedactor(extra...)
			if redactor != nil {
				redactor.AddSecrets(extra...)
			} else {
				redactor = clone
			}
		}
	}

	var targetStatus contracts.TaskStatus
	var replyText, summary, draftTemplateSlug string
	var binding *contracts.ApprovalBinding
	var extraDrafts []assistant.IssueDraftOutcome
	nextRevision := task.Revision + 1

	itemTaskMeta := func(index int) (string, int) {
		if index == 0 {
			return taskID, nextRevision
		}
		return assistant.DeterministicEventID("task", sig.Source, sig.EventID, fmt.Sprintf("issue-%d", index+1)), 1
	}

	draftContext := contracts.IssueDraftContext{Text: rawText, Repo: repoHint, Template: templateHint}
	if task.IssueDraft != nil {
		draftContext.PreviousDraft = task.IssueDraft.PreviousDraft
	}
	if publisher == nil {
		targetStatus = contracts.TaskCompleted
		summary = "GitHub publisher is not configured"
		replyText = "GitHub issue creation is not enabled; configure a GitHub PAT and allowlisted repo in Cockpit first."
	} else {
		draftOuts, err := assistant.DraftGitHubIssues(ctx, assistant.IssueDraftRequest{
			TaskRevision:  nextRevision,
			PreviousDraft: draftContext.PreviousDraft,
			OwnerID:       ownerID,
			UserText:      rawText,
			RepoHint:      repoHint,
			TemplateHint:  templateHint,
			TaskID:        taskID,
			ItemTaskMeta:  itemTaskMeta,
			Model:         draftModel,
			Templates:     opts.IssueTemplates,
			AllowedRepos:  allowedRepos,
			IsRepoAllowed: isRepoAllowed,
			Redactor:      redactor,
		})
		if err != nil {
			targetStatus = contracts.TaskFailed
			summary = "GitHub issue drafting failed: " + err.Error()
			replyText = "草擬 GitHub issue 失敗：" + err.Error()
		} else if len(draftOuts) == 0 {
			targetStatus = contracts.TaskFailed
			summary = "GitHub issue drafting returned no drafts"
			replyText = "草擬 GitHub issue 失敗：未產生草稿。"
		} else {
			draftOut := draftOuts[0]
			if draftOut.NeedsUserInput {
				targetStatus = contracts.TaskWaitingUser
				summary = draftOut.Summary
				replyText = draftOut.ReplyText
			} else if draftOut.Blocked {
				targetStatus = contracts.TaskCompleted
				summary = draftOut.Summary
				replyText = draftOut.ReplyText
			} else {
				targetStatus = contracts.TaskWaitingApproval
				summary = draftOut.Summary
				replyText = draftOut.ReplyText
				draftTemplateSlug = draftOut.TemplateSlug
				draftExpiresAt := now.Add(time.Duration(effectiveApprovalTTLHours(opts)) * time.Hour).UTC()
				account := effectiveGitHubAccount(opts)
				revision, err := githubApprovalRevision(ctx, store, account, "create_issue")
				if err != nil {
					return assistant.BackendOutcome{}, err
				}
				binding = &contracts.ApprovalBinding{
					Account:        account,
					Repo:           draftOut.Repo,
					Target:         draftOut.Repo,
					Action:         "create_issue",
					PayloadBase64:  draftOut.PayloadBase64,
					PayloadSHA256:  draftOut.PayloadSHA256,
					TaskRevision:   nextRevision,
					ExpiresAt:      &draftExpiresAt,
					PolicyRevision: revision,
				}
				if len(draftOuts) > 1 {
					extraDrafts = draftOuts[1:]
				}
			}
		}
	}

	var events []contracts.TaskEvent
	cur := task.Status
	if cur != targetStatus {
		if cur == contracts.TaskNew || cur == contracts.TaskWaitingWorker || cur == contracts.TaskWaitingUser {
			if contracts.ValidTaskTransition(cur, contracts.TaskActive) {
				events = append(events, contracts.TaskEvent{
					ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, "active"),
					TaskID:        taskID,
					SignalSource:  sig.Source,
					SignalEventID: sig.EventID,
					FromStatus:    cur,
					ToStatus:      contracts.TaskActive,
					Rationale:     "lane2 issue drafter started",
					CreatedAt:     now,
				})
				cur = contracts.TaskActive
			}
		}
		if cur != targetStatus && contracts.ValidTaskTransition(cur, targetStatus) {
			events = append(events, contracts.TaskEvent{
				ID:            assistant.DeterministicEventID("ev", taskID, sig.Source, sig.EventID, string(targetStatus)),
				TaskID:        taskID,
				SignalSource:  sig.Source,
				SignalEventID: sig.EventID,
				FromStatus:    cur,
				ToStatus:      targetStatus,
				Rationale:     summary,
				CreatedAt:     now,
			})
			cur = targetStatus
		}
	}

	task.IssueDraft = nil
	if cur == contracts.TaskWaitingUser {
		draftContext.Question = replyText
		task.IssueDraft = &draftContext
		replyText = assistant.IssueClarificationPrompt(taskID, nextRevision, replyText)
	} else if cur == contracts.TaskWaitingApproval && binding != nil {
		task.IssueDraft = &contracts.IssueDraftContext{
			Repo:     binding.Repo,
			Template: draftTemplateSlug,
		}
	}
	task.Status = cur
	task.Summary = summary
	task.Revision = nextRevision
	task.UpdatedAt = now
	if binding != nil && cur == contracts.TaskWaitingApproval {
		task.ApprovalBinding = binding
	} else if binding != nil && cur != contracts.TaskWaitingApproval {
		replyText = fmt.Sprintf("Task %s could not transition to waiting_approval from %s.", taskID, cur)
	}

	buildReplyAction := func(targetTaskID, text string, buttons [][]assistant.ReplyButton) (contracts.OutboxAction, bool, error) {
		if text == "" || replyTarget == nil || strings.TrimSpace(replyTarget.Channel) == "" || strings.TrimSpace(replyTarget.Address) == "" {
			return contracts.OutboxAction{}, false, nil
		}
		rp := assistant.ReplyPayload{
			Channel: strings.TrimSpace(replyTarget.Channel),
			Address: strings.TrimSpace(replyTarget.Address),
			Text:    text,
			Urgency: "normal",
			Buttons: buttons,
		}
		inputBytes, err := json.Marshal(rp)
		if err != nil {
			return contracts.OutboxAction{}, false, fmt.Errorf("marshal issue draft reply payload: %w", err)
		}
		actionID := assistant.DeterministicEventID("act-issue-draft-reply", targetTaskID, sig.Source, sig.EventID)
		consumer := "reply." + rp.Channel
		intentBytes, err := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      actionID,
			TaskID:        targetTaskID,
			Consumer:      consumer,
			Operation:     "send",
			Input:         inputBytes,
		})
		if err != nil {
			return contracts.OutboxAction{}, false, fmt.Errorf("marshal issue draft reply work intent: %w", err)
		}
		return contracts.OutboxAction{
			ActionID:  actionID,
			TaskID:    targetTaskID,
			Consumer:  consumer,
			Operation: "send",
			Payload:   intentBytes,
			Status:    contracts.OutboxPending,
			CreatedAt: now,
		}, true, nil
	}

	var outbox []contracts.OutboxAction
	var primaryButtons [][]assistant.ReplyButton
	if cur == contracts.TaskWaitingApproval && binding != nil {
		primaryButtons = assistant.ApprovalButtonsForTask(taskID, nextRevision)
	}
	if act, ok, err := buildReplyAction(taskID, replyText, primaryButtons); err != nil {
		return assistant.BackendOutcome{}, err
	} else if ok {
		outbox = append(outbox, act)
	}

	var additionalTasks []assistant.TaskCommitUpdate
	if cur == contracts.TaskWaitingApproval && binding != nil && len(extraDrafts) > 0 {
		for idx, extra := range extraDrafts {
			childID, childRev := itemTaskMeta(idx + 1)
			childExpiresAt := now.Add(time.Duration(effectiveApprovalTTLHours(opts)) * time.Hour).UTC()
			childBinding := &contracts.ApprovalBinding{
				Account:        binding.Account,
				Repo:           extra.Repo,
				Target:         extra.Repo,
				Action:         "create_issue",
				PayloadBase64:  extra.PayloadBase64,
				PayloadSHA256:  extra.PayloadSHA256,
				TaskRevision:   childRev,
				ExpiresAt:      &childExpiresAt,
				PolicyRevision: binding.PolicyRevision,
			}
			childTask := contracts.Task{
				ID:              childID,
				Title:           "Draft GitHub issue",
				Status:          contracts.TaskWaitingApproval,
				OriginChannel:   replyTarget,
				Summary:         extra.Summary,
				ConversationID:  sig.ConversationID,
				Revision:        childRev,
				ApprovalBinding: childBinding,
				IssueDraft: &contracts.IssueDraftContext{
					Repo:     extra.Repo,
					Template: extra.TemplateSlug,
				},
				CreatedAt: now,
				UpdatedAt: now,
			}
			additionalTasks = append(additionalTasks, assistant.TaskCommitUpdate{
				Task:      &childTask,
				IsNewTask: true,
			})
			events = append(events,
				contracts.TaskEvent{
					ID:            assistant.DeterministicEventID("ev", childID, sig.Source, sig.EventID, "active"),
					TaskID:        childID,
					SignalSource:  sig.Source,
					SignalEventID: sig.EventID,
					FromStatus:    contracts.TaskNew,
					ToStatus:      contracts.TaskActive,
					Rationale:     "lane2 batch issue drafter started",
					CreatedAt:     now,
				},
				contracts.TaskEvent{
					ID:            assistant.DeterministicEventID("ev", childID, sig.Source, sig.EventID, string(contracts.TaskWaitingApproval)),
					TaskID:        childID,
					SignalSource:  sig.Source,
					SignalEventID: sig.EventID,
					FromStatus:    contracts.TaskActive,
					ToStatus:      contracts.TaskWaitingApproval,
					Rationale:     extra.Summary,
					CreatedAt:     now,
				},
			)
			if act, ok, err := buildReplyAction(childID, extra.ReplyText, assistant.ApprovalButtonsForTask(childID, childRev)); err != nil {
				return assistant.BackendOutcome{}, err
			} else if ok {
				outbox = append(outbox, act)
			}
		}
	}

	return assistant.BackendOutcome{
		Task:            &task,
		IsNewTask:       isNew,
		AdditionalTasks: additionalTasks,
		Events:          events,
		Outbox:          outbox,
	}, nil
}

func buildBackendPoolHandlerWithOptions(
	store assistant.PriorityQueueStore,
	model assistant.ModelClient,
	publisher *ghpub.Publisher,
	snapshotStore assistant.SnapshotStore,
	logger *slog.Logger,
	opts backendPoolOptions,
) assistant.PoolHandler {
	return func(ctx context.Context, stored assistant.StoredSignal, cls assistant.ClassificationResult) (assistant.BackendOutcome, error) {
		sig := stored.Signal
		if sig.EventKind == contracts.EventWebhook || cls.Pool == contracts.PoolCodingStandard || cls.Pool == contracts.PoolDeepPlanner {
			ctx = assistant.WithDomain(ctx, contracts.DomainOps)
		}
		now := time.Now().UTC()

		// Nightly consolidation and persona evolution use the same scheduled signal.
		if assistant.MatchCronJobKind(sig, "dream_cycle") {
			var outcome assistant.BackendOutcome
			if opts.Dream != nil && assistant.IsTrustedCronSignal(sig) {
				if opts.MemoryDisabledFn != nil && opts.MemoryDisabledFn() {
					logger.Info("dream_cycle memory consolidation skipped while memory is frozen")
				} else {
					var err error
					outcome, err = opts.Dream.BackendOutcome(ctx, sig, now)
					if err != nil {
						return assistant.BackendOutcome{}, err
					}
				}
			}
			if opts.SelfEvolve != nil && opts.SelfEvolveOwnerID != "" && assistant.IsTrustedCronSignal(sig) {
				if seRes, seErr := opts.SelfEvolve.RunSleep(ctx, assistant.RunSleepOptions{OwnerID: opts.SelfEvolveOwnerID}); seErr != nil {
					logger.Warn("self-evolve sleep consolidation failed", "error", seErr.Error())
				} else {
					logger.Info("self-evolve sleep consolidation tick", "status", seRes.Status, "processed", seRes.ProcessedEntries, "proposals", len(seRes.Proposals))
				}
			}
			return outcome, nil
		}

		// Scheduled cron.info_crawl -> crawl personal blog/RSS/X sources into Shared Memory Ledger.
		// Strictly require trusted cron scheduler ingress so arbitrary POST /v1/signals callers cannot trigger it.
		if assistant.MatchCronJobKind(sig, "info_crawl") {
			isTrustedCron := assistant.IsTrustedCronSignal(sig)
			if !isTrustedCron || opts.InfoSources == nil {
				if !isTrustedCron {
					logger.Warn("rejected untrusted cron.info_crawl signal", "source", sig.Source, "event_kind", sig.EventKind)
				}
				return assistant.BackendOutcome{}, nil
			}
			var crawlPayload struct {
				Mode      string `json:"mode"`
				ManualRun bool   `json:"manual_run"`
				Force     bool   `json:"force"`
			}
			if len(sig.Payload) > 0 {
				_ = json.Unmarshal(sig.Payload, &crawlPayload)
			}
			var (
				rep sources.CrawlReport
				err error
			)
			usedDue := false
			if !crawlPayload.ManualRun && !crawlPayload.Force {
				if dr, ok := opts.InfoSources.(assistant.InfoSourcesDueRunner); ok {
					usedDue = true
					rep, err = dr.CrawlDue(ctx)
				}
			}
			if !usedDue {
				rep, err = opts.InfoSources.CrawlNow(ctx)
			}
			if err != nil {
				return assistant.BackendOutcome{}, err
			}
			if usedDue && rep.SourcesChecked == 0 && len(rep.Errors) == 0 {
				return assistant.BackendOutcome{}, nil
			}
			logger.Info("info sources crawl completed",
				"due_only", usedDue,
				"sources_checked", rep.SourcesChecked,
				"sources_skipped", rep.SourcesSkipped,
				"items_fetched", rep.ItemsFetched,
				"added", rep.Added,
				"deduplicated", rep.Deduplicated,
				"errors", len(rep.Errors),
			)
			summary := fmt.Sprintf("Crawled %d info source(s): %d new memory claim(s) stored, %d deduplicated, %d error(s).",
				rep.SourcesChecked, rep.Added, rep.Deduplicated, len(rep.Errors))
			if rep.SourcesSkipped > 0 {
				summary = fmt.Sprintf("Crawled %d due info source(s) (%d skipped): %d new memory claim(s) stored, %d deduplicated, %d error(s).",
					rep.SourcesChecked, rep.SourcesSkipped, rep.Added, rep.Deduplicated, len(rep.Errors))
			}
			task := &contracts.Task{
				ID:        fmt.Sprintf("task-info-crawl-%d", stored.Seq),
				Title:     "Personal info sources crawl",
				Status:    contracts.TaskCompleted,
				Pool:      cls.Pool,
				Domain:    contracts.DomainPersonal,
				Summary:   summary,
				Revision:  1,
				CreatedAt: now,
				UpdatedAt: now,
			}
			return assistant.BackendOutcome{
				Task:      task,
				IsNewTask: true,
			}, nil
		}

		var trustedPayload struct {
			TaskID           string                     `json:"task_id"`
			Action           string                     `json:"action"`
			OwnerID          string                     `json:"owner_id"`
			Text             string                     `json:"text"`
			Repo             string                     `json:"repo"`
			Template         string                     `json:"template"`
			Prompt           string                     `json:"prompt"`
			Size             string                     `json:"size"`
			Pack             string                     `json:"pack"`
			ShortDesc        string                     `json:"short_desc"`
			Tags             []string                   `json:"tags"`
			Autonomous       bool                       `json:"autonomous"`
			Approved         bool                       `json:"approved"`
			ExpectedRevision int                        `json:"expected_revision"`
			ApprovalBinding  *contracts.ApprovalBinding `json:"approval_binding"`
		}
		isTrustedInternal := sig.Source == "assistant:offload" || sig.Source == "assistant:approval"
		if isTrustedInternal {
			_ = json.Unmarshal(sig.Payload, &trustedPayload)
		}

		var parent *contracts.Task
		if isTrustedInternal && strings.TrimSpace(trustedPayload.TaskID) != "" {
			loaded, err := store.GetTask(ctx, strings.TrimSpace(trustedPayload.TaskID))
			if err != nil {
				return assistant.BackendOutcome{}, fmt.Errorf("load parent task %s: %w", trustedPayload.TaskID, err)
			}
			if loaded.Status == contracts.TaskCancelled || loaded.CancelRequestedAt != nil {
				logger.Info("skipping cancelled parent task in lane2", "task_id", loaded.ID, "source", sig.Source)
				return assistant.BackendOutcome{}, nil
			}
			if trustedPayload.ExpectedRevision > 0 && loaded.Revision != trustedPayload.ExpectedRevision {
				return assistant.BackendOutcome{}, fmt.Errorf("parent task %s revision mismatch: got %d want %d", loaded.ID, loaded.Revision, trustedPayload.ExpectedRevision)
			}
			parent = loaded
		}

		if sig.Source == "assistant:offload" && strings.EqualFold(strings.TrimSpace(trustedPayload.Action), "draft_github_issue") {
			owner := strings.TrimSpace(trustedPayload.OwnerID)
			if owner == "" {
				owner = strings.TrimSpace(opts.IssueTemplateOwnerID)
			}
			draftModel := opts.IssueDraftModel
			if draftModel == nil {
				if dm, ok := model.(assistant.IssueDraftModel); ok {
					draftModel = dm
				}
			}
			return handleLane2DraftGitHubIssue(ctx, store, sig, parent, owner, trustedPayload.Text, trustedPayload.Repo, trustedPayload.Template, publisher, draftModel, opts, now)
		}

		if model == nil {
			// Deterministic async image generation (Windows ComfyUI primary -> Magpie fallback).
			if sig.Source == "assistant:offload" && strings.EqualFold(strings.TrimSpace(trustedPayload.Action), "generate_image") {
				return handleLane2ImageGen(ctx, sig, parent, trustedPayload.Prompt, trustedPayload.Size, opts.ImageGen, now)
			}
			// Deterministic async sticker generation -> normalize to fixed 512x512 PNG -> store -> deliver.
			if sig.Source == "assistant:offload" && strings.EqualFold(strings.TrimSpace(trustedPayload.Action), "generate_sticker") {
				owner := strings.TrimSpace(trustedPayload.OwnerID)
				if owner == "" {
					owner = strings.TrimSpace(opts.StickerOwnerID)
				}
				return handleLane2StickerGen(ctx, sig, parent, owner, trustedPayload.Prompt, trustedPayload.Pack, trustedPayload.ShortDesc, trustedPayload.Tags, trustedPayload.Autonomous, opts.ImageGen, opts.StickerStore, now)
			}
			// Fail closed for approved privileged actions: revalidate cryptographic binding and
			// execute via the allowlisted GitHub REST publisher.
			if sig.Source == "assistant:approval" || sig.EventKind == contracts.EventApproval || trustedPayload.Approved {
				if parent == nil {
					return assistant.BackendOutcome{}, errors.New("approved action missing parent task")
				}
				if parent.Status != contracts.TaskActive {
					return assistant.BackendOutcome{}, fmt.Errorf("approved task %s is %s, expected active", parent.ID, parent.Status)
				}
				if err := assistant.VerifyApprovalBindingMatchAt(parent.ApprovalBinding, trustedPayload.ApprovalBinding, parent.Revision, now); err != nil {
					return assistant.BackendOutcome{}, fmt.Errorf("verify approval binding for task %s: %w", parent.ID, err)
				}
				binding := *parent.ApprovalBinding
				if strings.EqualFold(strings.TrimSpace(binding.Action), "dispatch_github_issue") {
					decodedInput, err := base64.StdEncoding.DecodeString(strings.TrimSpace(binding.PayloadBase64))
					if err != nil || len(bytes.TrimSpace(decodedInput)) == 0 {
						return assistant.BackendOutcome{}, fmt.Errorf("decode approved github issue payload for task %s", parent.ID)
					}
					sum := sha256.Sum256(decodedInput)
					actualHex := hex.EncodeToString(sum[:])
					expectedHex := strings.ToLower(strings.TrimSpace(binding.PayloadSHA256))
					if len(actualHex) != len(expectedHex) || subtle.ConstantTimeCompare([]byte(actualHex), []byte(expectedHex)) != 1 {
						return assistant.BackendOutcome{}, fmt.Errorf("approved github issue payload digest mismatch for task %s", parent.ID)
					}
					actionID := fmt.Sprintf("act-dagu-%s-r%d", parent.ID, parent.Revision)
					var deadlineAt *time.Time
					if binding.ExpiresAt != nil && !binding.ExpiresAt.IsZero() {
						exp := binding.ExpiresAt.UTC()
						deadlineAt = &exp
					}
					workIntent := contracts.WorkIntent{
						SchemaVersion:   "1",
						ActionID:        actionID,
						TaskID:          parent.ID,
						Consumer:        dagu.ConsumerName,
						Operation:       "enqueue_dag",
						Input:           decodedInput,
						ApprovalBinding: &binding,
						Constraints:     contracts.ConsumerConstraints{DeadlineAt: deadlineAt},
					}
					rawIntent, err := json.Marshal(workIntent)
					if err != nil {
						return assistant.BackendOutcome{}, fmt.Errorf("marshal approved dagu work intent: %w", err)
					}
					if opts.BindingRevalidator != nil {
						if rerr := opts.BindingRevalidator(ctx, contracts.OutboxAction{ActionID: actionID, TaskID: parent.ID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Payload: rawIntent}, workIntent, now); rerr != nil {
							return assistant.BackendOutcome{}, fmt.Errorf("revalidate approved dagu binding for task %s: %w", parent.ID, rerr)
						}
					}
					if publisher != nil {
						if repo, num, ok := parseGitHubConversationRef(parent.ConversationID); ok {
							syncGitHubIssueStatusBestEffort(ctx, publisher, repo, num, "In progress", logger)
						}
					}
					cp := *parent
					cp.Status = contracts.TaskWaitingConsumer
					cp.Summary = fmt.Sprintf("Owner approved screened issue dispatch on %s", binding.Repo)
					cp.Revision = parent.Revision + 1
					cp.UpdatedAt = now
					return assistant.BackendOutcome{
						Task:      &cp,
						IsNewTask: false,
						Events: []contracts.TaskEvent{{
							ID:            fmt.Sprintf("ev-dagu-%s-r%d-queued", cp.ID, cp.Revision),
							TaskID:        cp.ID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    parent.Status,
							ToStatus:      contracts.TaskWaitingConsumer,
							Rationale:     cp.Summary,
							CreatedAt:     now,
						}},
						Outbox: []contracts.OutboxAction{{
							ActionID:  actionID,
							TaskID:    cp.ID,
							Consumer:  dagu.ConsumerName,
							Operation: "enqueue_dag",
							Payload:   rawIntent,
							Status:    contracts.OutboxPending,
							CreatedAt: now,
						}},
					}, nil
				}
				if publisher == nil {
					return assistant.BackendOutcome{}, fmt.Errorf("no deterministic publisher configured for approved action %q (task %s)", trustedPayload.Action, parent.ID)
				}
				// Atomically consume the approved task revision (active -> waiting_consumer) and
				// enqueue a single deterministic consumer.github OutboxAction inside CompleteLeasedSignal.
				// Dispatcher executes the GitHub REST call only after the revision is durably consumed,
				// preventing duplicate publishes if this worker crashes mid-flight.
				inputBytes, err := json.Marshal(binding)
				if err != nil {
					return assistant.BackendOutcome{}, fmt.Errorf("marshal approved binding: %w", err)
				}
				var deadlineAt *time.Time
				if binding.ExpiresAt != nil && !binding.ExpiresAt.IsZero() {
					exp := binding.ExpiresAt.UTC()
					deadlineAt = &exp
				}
				actionID := fmt.Sprintf("act-gh-%s-r%d", parent.ID, parent.Revision)
				rawIntent, err := json.Marshal(contracts.WorkIntent{
					SchemaVersion:   "1",
					ActionID:        actionID,
					TaskID:          parent.ID,
					Consumer:        ghpub.ConsumerName,
					Operation:       binding.Action,
					Input:           inputBytes,
					ApprovalBinding: &binding,
					Constraints:     contracts.ConsumerConstraints{DeadlineAt: deadlineAt},
				})
				if err != nil {
					return assistant.BackendOutcome{}, fmt.Errorf("marshal github work intent: %w", err)
				}
				cp := *parent
				cp.Status = contracts.TaskWaitingConsumer
				cp.Summary = fmt.Sprintf("Queued approved %s on %s", binding.Action, binding.Repo)
				cp.Revision = parent.Revision + 1
				cp.UpdatedAt = now
				events := []contracts.TaskEvent{{
					ID:            fmt.Sprintf("ev-pub-%s-r%d-queued", cp.ID, cp.Revision),
					TaskID:        cp.ID,
					SignalSource:  sig.Source,
					SignalEventID: sig.EventID,
					FromStatus:    parent.Status,
					ToStatus:      contracts.TaskWaitingConsumer,
					Rationale:     cp.Summary,
					CreatedAt:     now,
				}}
				outbox := []contracts.OutboxAction{{
					ActionID:  actionID,
					TaskID:    cp.ID,
					Consumer:  ghpub.ConsumerName,
					Operation: binding.Action,
					Payload:   rawIntent,
					Status:    contracts.OutboxPending,
					CreatedAt: now,
				}}
				return assistant.BackendOutcome{
					Task:      &cp,
					IsNewTask: false,
					Events:    events,
					Outbox:    outbox,
				}, nil
			}
			if sig.Source == "assistant:dispatch" {
				var disp struct {
					Repo        string `json:"repo"`
					IssueNumber int    `json:"issue_number"`
				}
				if err := json.Unmarshal(sig.Payload, &disp); err != nil || !isSafeGitHubRepo(strings.TrimSpace(disp.Repo)) || disp.IssueNumber <= 0 {
					return assistant.BackendOutcome{}, errors.New("invalid manual issue dispatch payload")
				}
				repo := strings.TrimSpace(disp.Repo)
				allowed := len(opts.AllowedRepos) > 0 && repoMatchesAllowlist(opts.AllowedRepos, repo)
				if opts.DispatchAllowed != nil {
					allowed = opts.DispatchAllowed(repo)
				}
				if !allowed {
					return assistant.BackendOutcome{}, fmt.Errorf("repository %q is not allowlisted for manual dispatch", repo)
				}
				account := effectiveGitHubAccount(opts)
				isReconciler := strings.EqualFold(strings.TrimSpace(sig.Actor), "reconciler")
				level, revision, explicitPolicy, perr := githubIssueDispatchPolicy(ctx, store, account)
				if perr != nil {
					return assistant.BackendOutcome{}, perr
				}
				if explicitPolicy {
					if isReconciler && level != contracts.PrivilegeL3 {
						return assistant.BackendOutcome{}, fmt.Errorf("current policy (%s) does not permit autonomous reconciler issue dispatch", level)
					}
					if !isReconciler && level != contracts.PrivilegeL2 && level != contracts.PrivilegeL3 {
						return assistant.BackendOutcome{}, fmt.Errorf("current policy (%s) does not permit manual /dispatch", level)
					}
				}
				daguInput, _ := json.Marshal(map[string]any{
					"dag":    "github-issue-fix",
					"params": fmt.Sprintf("REPO=%s ISSUE_NUMBER=%d", repo, disp.IssueNumber),
				})
				taskID := fmt.Sprintf("task-bg-%d", stored.Seq)
				actionID := fmt.Sprintf("act-bg-%d-delegate", stored.Seq)
				var manualBinding *contracts.ApprovalBinding
				var deadlineAt *time.Time
				if !isReconciler && account != "" {
					sum := sha256.Sum256(daguInput)
					exp := now.Add(time.Duration(effectiveApprovalTTLHours(opts)) * time.Hour).UTC()
					deadlineAt = &exp
					manualBinding = &contracts.ApprovalBinding{
						Account:        account,
						Repo:           repo,
						Target:         fmt.Sprintf("%s#%d", repo, disp.IssueNumber),
						Action:         "dispatch_github_issue",
						PayloadBase64:  base64.StdEncoding.EncodeToString(daguInput),
						PayloadSHA256:  hex.EncodeToString(sum[:]),
						TaskRevision:   1,
						ExpiresAt:      &exp,
						PolicyRevision: revision,
					}
				}
				rawIntent, _ := json.Marshal(contracts.WorkIntent{
					SchemaVersion:   "1",
					ActionID:        actionID,
					TaskID:          taskID,
					Consumer:        dagu.ConsumerName,
					Operation:       "enqueue_dag",
					ApprovalBinding: manualBinding,
					Constraints:     contracts.ConsumerConstraints{DeadlineAt: deadlineAt},
					Input:           daguInput,
				})
				if publisher != nil {
					syncGitHubIssueStatusBestEffort(ctx, publisher, repo, disp.IssueNumber, "In progress", logger)
				}
				shortRepo := repo
				if idx := strings.LastIndex(repo, "/"); idx >= 0 && idx+1 < len(repo) {
					shortRepo = repo[idx+1:]
				}
				task := &contracts.Task{
					ID:              taskID,
					Title:           fmt.Sprintf("Implement %s issue #%d", shortRepo, disp.IssueNumber),
					Status:          contracts.TaskWaitingConsumer,
					OriginChannel:   sig.ReplyTarget,
					Summary:         fmt.Sprintf("Owner manually dispatched %s#%d via /dispatch", repo, disp.IssueNumber),
					ConversationID:  fmt.Sprintf("github:%s#%d", strings.ToLower(repo), disp.IssueNumber),
					Pool:            contracts.PoolDeterministic,
					Domain:          contracts.DomainOps,
					Revision:        1,
					ApprovalBinding: manualBinding,
					CreatedAt:       now,
					UpdatedAt:       now,
				}
				return assistant.BackendOutcome{
					Task:      task,
					IsNewTask: true,
					Events: []contracts.TaskEvent{
						{
							ID:            fmt.Sprintf("ev-dispatch-%d-active", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskNew,
							ToStatus:      contracts.TaskActive,
							Rationale:     "accepted owner /dispatch request",
							CreatedAt:     now,
						},
						{
							ID:            fmt.Sprintf("ev-dispatch-%d", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskActive,
							ToStatus:      contracts.TaskWaitingConsumer,
							Rationale:     task.Summary,
							CreatedAt:     now,
						},
					},
					Outbox: []contracts.OutboxAction{{
						ActionID:  actionID,
						TaskID:    taskID,
						Consumer:  dagu.ConsumerName,
						Operation: "enqueue_dag",
						Payload:   rawIntent,
						Status:    contracts.OutboxPending,
						CreatedAt: now,
					}},
				}, nil
			}
			if strings.EqualFold(strings.TrimSpace(sig.Kind), "consumer_result") {
				return handleDeterministicConsumerResult(ctx, store, sig, stored.Seq, now, logger, publisher, opts)
			}
			// Deterministic zero-cost PR merged lifecycle notification (+ trusted linked-issue reply & close).
			if ghMeta, ok := parseGitHubSignalMeta(sig); ok && ghMeta.Event == "pull_request" && ghMeta.Action == "closed" && ghMeta.Merged && ghMeta.Number > 0 {
				merger := ghMeta.MergedBy
				if merger == "" {
					merger = ghMeta.Sender
				}
				actor := merger
				if actor == "" {
					actor = ghMeta.Author
				}
				// Security: require BOTH PR author and merger to be trusted repo actors before
				// commenting on and closing linked issues derived from PR title/body.
				var closedIssues []string
				if publisher != nil && len(ghMeta.LinkedIssues) > 0 &&
					assistant.IsTrustedGitHubActor(ghMeta.Author, ghMeta.Repo, nil) &&
					assistant.IsTrustedGitHubActor(merger, ghMeta.Repo, nil) {
					for i, linkedNum := range ghMeta.LinkedIssues {
						if i >= 3 {
							break
						}
						rctx, cancel := context.WithTimeout(ctx, 8*time.Second)
						rerr := publisher.ResolveIssueFromMergedPR(rctx, ghMeta.Repo, linkedNum, ghMeta.Number, ghMeta.HTMLURL)
						cancel()
						if rerr != nil {
							logger.Warn("resolve linked issue on pr merge failed", "repo", ghMeta.Repo, "pr", ghMeta.Number, "issue", linkedNum, "error", rerr.Error())
							continue
						}
						closedIssues = append(closedIssues, fmt.Sprintf("#%d", linkedNum))
					}
				}
				taskID := fmt.Sprintf("task-pr-merged-%d", stored.Seq)
				safeTitle := assistant.SanitizeNotificationLine(ghMeta.Title, 120)
				msg := fmt.Sprintf("[PR Merged] %s#%d — %s", ghMeta.Repo, ghMeta.Number, safeTitle)
				if actor != "" {
					msg += fmt.Sprintf(" (merged by @%s)", assistant.SanitizeNotificationLine(actor, 40))
				}
				if len(closedIssues) > 0 {
					msg += "\nClosed issues: " + strings.Join(closedIssues, ", ")
				}
				if strings.HasPrefix(ghMeta.HTMLURL, "https://github.com/") {
					msg += "\n" + assistant.SanitizeNotificationLine(ghMeta.HTMLURL, 200)
				}
				notifyOutbox := assistant.BuildNotificationOutboxActions(effectiveNotifications(opts), assistant.NotifyEventPRMerged, stored.Seq, taskID, msg, "normal", nil, now)
				task := &contracts.Task{
					ID:             taskID,
					Title:          fmt.Sprintf("PR merged %s#%d", ghMeta.Repo, ghMeta.Number),
					Status:         contracts.TaskCompleted,
					Summary:        msg,
					ConversationID: sig.ConversationID,
					Pool:           contracts.PoolDeterministic,
					Revision:       1,
					CreatedAt:      now,
					UpdatedAt:      now,
				}
				return assistant.BackendOutcome{
					Task:      task,
					IsNewTask: true,
					Events: []contracts.TaskEvent{
						{
							ID:            fmt.Sprintf("ev-pr-merged-%d-active", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskNew,
							ToStatus:      contracts.TaskActive,
							Rationale:     "accepted pr merged webhook",
							CreatedAt:     now,
						},
						{
							ID:            fmt.Sprintf("ev-pr-merged-%d", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskActive,
							ToStatus:      contracts.TaskCompleted,
							Rationale:     "pr merged lifecycle notification",
							CreatedAt:     now,
						},
					},
					Outbox: notifyOutbox,
				}, nil
			}
			// GitHub Release published -> deterministically enqueue configured self-hosted release DAG (e.g. Android signing on XPS).
			if ghMeta, ok := parseGitHubSignalMeta(sig); ok && ghMeta.Event == "release" && ghMeta.Action == "published" {
				if ghMeta.Draft || !isSafeGitHubTag(ghMeta.TagName) {
					logger.Warn("ignored github release webhook with draft or unsafe tag", "repo", ghMeta.Repo, "tag", ghMeta.TagName, "draft", ghMeta.Draft)
					return assistant.BackendOutcome{}, nil
				}
				relCfg, matched := lookupReleaseDAG(opts.ReleaseDAGs, ghMeta.Repo)
				if !matched || strings.TrimSpace(relCfg.DAG) == "" {
					logger.Info("no release_dags mapping for published github release", "repo", ghMeta.Repo, "tag", ghMeta.TagName)
					return assistant.BackendOutcome{}, nil
				}
				actor := ghMeta.Sender
				if actor == "" {
					actor = ghMeta.Author
				}
				trusted := assistant.IsTrustedGitHubActor(actor, ghMeta.Repo, nil) ||
					(len(relCfg.TrustedActors) > 0 && assistant.IsTrustedGitHubActor(actor, ghMeta.Repo, relCfg.TrustedActors))
				if !trusted {
					logger.Warn("rejected untrusted github release actor", "repo", ghMeta.Repo, "tag", ghMeta.TagName, "actor", actor)
					return assistant.BackendOutcome{}, nil
				}
				params := buildGitHubReleaseDAGParams(ghMeta.TagName, relCfg.ExtraParams)
				daguInput, _ := json.Marshal(map[string]any{
					"dag":    strings.TrimSpace(relCfg.DAG),
					"params": params,
				})
				taskID := fmt.Sprintf("task-release-%d", stored.Seq)
				actionID := fmt.Sprintf("act-release-%d-dagu", stored.Seq)
				rawIntent, _ := json.Marshal(contracts.WorkIntent{
					SchemaVersion: "1",
					ActionID:      actionID,
					TaskID:        taskID,
					Consumer:      dagu.ConsumerName,
					Operation:     "enqueue_dag",
					Input:         daguInput,
				})
				summary := fmt.Sprintf("Dispatched release DAG %s for %s %s", strings.TrimSpace(relCfg.DAG), ghMeta.Repo, ghMeta.TagName)
				task := &contracts.Task{
					ID:             taskID,
					Title:          fmt.Sprintf("Release %s %s", ghMeta.Repo, ghMeta.TagName),
					Status:         contracts.TaskWaitingWorker,
					Summary:        summary,
					ConversationID: sig.ConversationID,
					Pool:           contracts.PoolDeterministic,
					Revision:       1,
					CreatedAt:      now,
					UpdatedAt:      now,
				}
				return assistant.BackendOutcome{
					Task:      task,
					IsNewTask: true,
					Events: []contracts.TaskEvent{
						{
							ID:            fmt.Sprintf("ev-release-%d-active", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskNew,
							ToStatus:      contracts.TaskActive,
							Rationale:     "accepted published github release webhook",
							CreatedAt:     now,
						},
						{
							ID:            fmt.Sprintf("ev-release-%d-worker", stored.Seq),
							TaskID:        taskID,
							SignalSource:  sig.Source,
							SignalEventID: sig.EventID,
							FromStatus:    contracts.TaskActive,
							ToStatus:      contracts.TaskWaitingWorker,
							Rationale:     summary,
							CreatedAt:     now,
						},
					},
					Outbox: []contracts.OutboxAction{
						{
							ActionID:  actionID,
							TaskID:    taskID,
							Consumer:  dagu.ConsumerName,
							Operation: "enqueue_dag",
							Payload:   rawIntent,
							Status:    contracts.OutboxPending,
							CreatedAt: now,
						},
					},
				}, nil
			}
			// Routine operational status events (node.ready, dagu.health): zero-cost noop.
			logger.Info("deterministic backend signal handled", "source", sig.Source, "event_id", sig.EventID, "reason", cls.Reason)
			return assistant.BackendOutcome{}, nil
		}

		active, err := store.ListTasks(ctx, assistant.TaskFilter{ExcludeTerminal: true, Limit: 25})
		if err != nil {
			return assistant.BackendOutcome{}, err
		}
		active = assistant.FilterTasksForDomain(ctx, store, active)
		if parent == nil && strings.TrimSpace(sig.ConversationID) != "" {
			for i := range active {
				if active[i].ConversationID == sig.ConversationID {
					cp := active[i]
					parent = &cp
					break
				}
			}
		}
		if parent != nil && parent.Status == contracts.TaskWaitingApproval {
			logger.Info("holding task already waiting for owner approval", "task_id", parent.ID, "source", sig.Source)
			return assistant.BackendOutcome{}, nil
		}
		if strings.EqualFold(strings.TrimSpace(sig.Provider), "github") {
			if ghMeta, ok := parseGitHubSignalMeta(sig); ok && ghMeta.Event == "issues" && ghMeta.Number > 0 &&
				(ghMeta.Title != "" || ghMeta.Body != "" || ghMeta.Author != "" || ghMeta.Sender != "") {
				existingTitles := make([]string, 0, len(active))
				for _, t := range active {
					if parent != nil && t.ID == parent.ID {
						continue
					}
					if strings.TrimSpace(t.Title) != "" {
						existingTitles = append(existingTitles, t.Title)
					}
				}
				screen := assistant.RunMultiModelIssueGuard(ctx, assistant.IssueScreeningInput{
					Repo:            ghMeta.Repo,
					Number:          ghMeta.Number,
					Author:          ghMeta.Author,
					Sender:          ghMeta.Sender,
					Title:           ghMeta.Title,
					Body:            ghMeta.Body,
					ExistingTitles:  existingTitles,
					HoldAllNonOwner: effectiveHoldAllNonOwner(opts),
				}, effectiveIssueGuardModels(opts), opts.GuardReviewer, nil)
				if screen.Decision == assistant.ScreenAllow {
					level, _, explicitPolicy, perr := githubIssueDispatchPolicy(ctx, store, effectiveGitHubAccount(opts))
					if perr != nil {
						logger.Warn("blocking github issue workflow due to privilege check failure", "repo", ghMeta.Repo, "issue", ghMeta.Number, "error", perr.Error())
						return assistant.BackendOutcome{}, nil
					}
					if explicitPolicy {
						switch level {
						case contracts.PrivilegeL0, contracts.PrivilegeL1:
							logger.Info("blocking github issue workflow under explicit privilege policy", "repo", ghMeta.Repo, "issue", ghMeta.Number, "level", level)
							return assistant.BackendOutcome{}, nil
						case contracts.PrivilegeL2:
							screen.Decision = assistant.ScreenReview
							screen.Category = "policy_l2"
							screen.Reason = "explicit L2 policy requires owner approval before dispatching GitHub issue workflows"
						}
					}
				}
				switch screen.Decision {
				case assistant.ScreenReject:
					logger.Info("rejected github issue during screening",
						"repo", ghMeta.Repo, "issue", ghMeta.Number, "category", screen.Category, "reason", screen.Reason)
					return assistant.BackendOutcome{}, nil
				case assistant.ScreenReview:
					daguInput, ok := resolveDaguDelegateInput(sig, nil)
					if !ok {
						return assistant.BackendOutcome{}, nil
					}
					account := effectiveGitHubAccount(opts)
					revision, err := githubApprovalRevision(ctx, store, account, "dispatch_github_issue")
					if err != nil {
						return assistant.BackendOutcome{}, err
					}
					// Bind the exact screened issue title+body snapshot into the approval payload digest.
					contentDigest := ghMeta.ContentSHA256
					if contentDigest == "" {
						ch := sha256.New()
						ch.Write([]byte(ghMeta.Title))
						ch.Write([]byte{0})
						ch.Write([]byte(ghMeta.Body))
						contentDigest = hex.EncodeToString(ch.Sum(nil))
					}
					daguInput = appendDaguParam(daguInput, "ISSUE_CONTENT_SHA256", contentDigest)
					sum := sha256.Sum256(daguInput)
					taskID := fmt.Sprintf("task-bg-%d", stored.Seq)
					title := githubWebhookTaskTitle(sig)
					summary := fmt.Sprintf("Screened GitHub issue (%s): %s. Use /approve %s or /reject %s.", screen.Category, screen.Reason, taskID, taskID)
					actor := ghMeta.Author
					if actor == "" {
						actor = ghMeta.Sender
					}
					safeTitle := assistant.SanitizeNotificationLine(ghMeta.Title, 120)
					safeCategory := assistant.SanitizeNotificationLine(screen.Category, 40)
					safeReason := assistant.SanitizeNotificationLine(screen.Reason, 160)
					notifyText := fmt.Sprintf("[Approval Requested] %s#%d — %s", ghMeta.Repo, ghMeta.Number, safeTitle)
					if actor != "" {
						notifyText += fmt.Sprintf("\nAuthor: @%s", assistant.SanitizeNotificationLine(actor, 40))
					}
					notifyText += fmt.Sprintf("\nReason (%s): %s", safeCategory, safeReason)
					if strings.HasPrefix(ghMeta.HTMLURL, "https://") {
						notifyText += "\n" + assistant.SanitizeNotificationLine(ghMeta.HTMLURL, 200)
					}
					notifyText += fmt.Sprintf("\nTask: %s — Use /approve %s or /reject %s", taskID, taskID, taskID)
					buttons := assistant.ApprovalButtonsForTask(taskID, 0)
					ttlHours := effectiveApprovalTTLHours(opts)
					var notifyOutbox []contracts.OutboxAction
					var afterCommit func()
					if opts.ProactiveDeps != nil {
						if strings.TrimSpace(opts.ProactiveDeps.ownerID) == "" {
							// Fail closed: never revert to legacy notification fan-out (which can target groups)
							// when proactive routing is wired without a verified single owner_id.
							if logger != nil {
								logger.Warn("suppressing proactive github approval alert: no verified owner_id configured", "task_id", taskID, "repo", ghMeta.Repo)
							}
						} else {
							pCfg := opts.ProactiveDeps.getProactive()
							if pCfg.Approvals.IsGitHubEnabled() {
								if target, terr := opts.ProactiveDeps.resolveTarget(ctx); terr == nil {
									quietPolicy := "defer"
									if pCfg.Approvals.IsUrgentBypassQuiet() {
										quietPolicy = "bypass"
									}
									actionID := fmt.Sprintf("act-proactive-gh-%d", stored.Seq)
									consumer := "reply." + target.Channel
									rpBytes, _ := json.Marshal(assistant.ReplyPayload{
										Address:     target.Address,
										OwnerID:     target.OwnerID,
										Kind:        assistant.ProactiveKindApprovalAlert,
										Text:        notifyText,
										Urgency:     "urgent",
										QuietPolicy: quietPolicy,
										Buttons:     buttons,
									})
									wiBytes, _ := json.Marshal(contracts.WorkIntent{
										SchemaVersion: "1",
										ActionID:      actionID,
										TaskID:        taskID,
										Consumer:      consumer,
										Operation:     "send_reply",
										Input:         rpBytes,
									})
									notifyOutbox = append(notifyOutbox, contracts.OutboxAction{
										ActionID:  actionID,
										TaskID:    taskID,
										Consumer:  consumer,
										Operation: "send_reply",
										Payload:   wiBytes,
										Status:    contracts.OutboxPending,
										CreatedAt: now,
									})
									if target.Channel != "web" && opts.ProactiveDeps.webReplyFeed != nil {
										mirror := assistant.WebReply{
											ActionID:    actionID + "-webmirror",
											TaskID:      taskID,
											OwnerID:     target.OwnerID,
											Kind:        assistant.ProactiveKindApprovalAlert,
											Text:        notifyText,
											Buttons:     buttons,
											Urgency:     "urgent",
											DeliveredAt: now.UTC(),
										}
										feed := opts.ProactiveDeps.webReplyFeed
										afterCommit = func() {
											_ = feed.Append(mirror)
										}
									}
								}
							}
						}
					} else {
						notifyOutbox = assistant.BuildNotificationOutboxActionsWithButtons(
							effectiveNotifications(opts),
							assistant.NotifyEventApprovalRequested,
							stored.Seq,
							taskID,
							notifyText,
							"urgent",
							sig.ReplyTarget,
							buttons,
							now,
						)
					}
					expiresAt := now.Add(time.Duration(ttlHours) * time.Hour).UTC()
					task := &contracts.Task{
						ID:             taskID,
						Title:          title,
						Status:         contracts.TaskWaitingApproval,
						OriginChannel:  sig.ReplyTarget,
						Summary:        summary,
						ConversationID: sig.ConversationID,
						Pool:           cls.Pool,
						Domain:         contracts.DomainOps,
						Revision:       1,
						ApprovalBinding: &contracts.ApprovalBinding{
							Account:        account,
							Repo:           ghMeta.Repo,
							Target:         fmt.Sprintf("%s#%d", ghMeta.Repo, ghMeta.Number),
							HeadSHA:        contentDigest,
							Action:         "dispatch_github_issue",
							PayloadBase64:  base64.StdEncoding.EncodeToString(daguInput),
							PayloadSHA256:  hex.EncodeToString(sum[:]),
							TaskRevision:   1,
							ExpiresAt:      &expiresAt,
							PolicyRevision: revision,
						},
						CreatedAt: now,
						UpdatedAt: now,
					}
					return assistant.BackendOutcome{
						Task:        task,
						IsNewTask:   true,
						Outbox:      notifyOutbox,
						AfterCommit: afterCommit,
						Events: []contracts.TaskEvent{
							{
								ID:            fmt.Sprintf("ev-screen-%d-active", stored.Seq),
								TaskID:        taskID,
								SignalSource:  sig.Source,
								SignalEventID: sig.EventID,
								FromStatus:    contracts.TaskNew,
								ToStatus:      contracts.TaskActive,
								Rationale:     "accepted github issue for screening",
								CreatedAt:     now,
							},
							{
								ID:            fmt.Sprintf("ev-screen-%d-review", stored.Seq),
								TaskID:        taskID,
								SignalSource:  sig.Source,
								SignalEventID: sig.EventID,
								FromStatus:    contracts.TaskActive,
								ToStatus:      contracts.TaskWaitingApproval,
								Rationale:     summary,
								CreatedAt:     now,
							},
						},
					}, nil
				}
			}
		}

		var backendNotes []string
		if opts.Capabilities != nil {
			if manifest := opts.Capabilities.FormatForPromptContext(ctx); manifest != "" {
				backendNotes = append(backendNotes, manifest)
			}
		}
		decision, err := model.Triage(ctx, assistant.TriageRequest{Signal: sig, ActiveTasks: active, ContextNotes: backendNotes})
		if err != nil {
			return assistant.BackendOutcome{}, err
		}
		// Re-read loosely matched parent after the model call so concurrent consumer/reconciler
		// transitions (waiting_consumer -> waiting_worker -> completed) cannot be clobbered or
		// trigger invalid state transition errors against an already-terminal task.
		if parent != nil && !isTrustedInternal {
			if fresh, gerr := store.GetTask(ctx, parent.ID); gerr == nil && fresh != nil {
				if isTerminalTaskStatus(fresh.Status) {
					parent = nil
				} else {
					parent = fresh
				}
			}
		}
		if parent == nil && strings.EqualFold(strings.TrimSpace(sig.Provider), "github") &&
			(decision.Decision == assistant.DecisionIgnore || decision.Delegate == nil || strings.TrimSpace(decision.Delegate.Consumer) == "") {
			if resolved, ok := resolveDaguDelegateInput(sig, nil); ok {
				decision.Decision = assistant.DecisionDelegate
				decision.Delegate = &assistant.DelegateSpec{
					Consumer:  dagu.ConsumerName,
					Operation: "enqueue_dag",
					Input:     resolved,
				}
				if strings.TrimSpace(decision.TaskTitle) == "" {
					decision.TaskTitle = githubWebhookTaskTitle(sig)
				}
				if strings.TrimSpace(decision.TaskSummary) == "" {
					decision.TaskSummary = "Delegated actionable GitHub webhook to Dagu"
				}
			}
		}
		if decision.Decision == assistant.DecisionIgnore && parent == nil {
			return assistant.BackendOutcome{}, nil
		}

		var outbox []contracts.OutboxAction
		var taskID string
		isNew := false
		if parent != nil {
			taskID = parent.ID
		} else {
			taskID = strings.TrimSpace(decision.TaskID)
			if taskID == "" {
				isNew = true
				taskID = fmt.Sprintf("task-bg-%d", stored.Seq)
			} else if loaded, gerr := store.GetTask(ctx, taskID); gerr == nil {
				parent = loaded
			} else {
				isNew = true
			}
		}

		if sig.ReplyTarget != nil && strings.TrimSpace(decision.ReplyText) != "" {
			urgency := strings.TrimSpace(decision.Urgency)
			if urgency == "" {
				urgency = "normal"
			}
			inputBytes, _ := json.Marshal(assistant.ReplyPayload{
				Channel: sig.ReplyTarget.Channel,
				Address: sig.ReplyTarget.Address,
				Text:    decision.ReplyText,
				Urgency: urgency,
			})
			replyActionID := fmt.Sprintf("act-bg-%d-reply", stored.Seq)
			replyConsumer := "reply." + sig.ReplyTarget.Channel
			rawIntent, _ := json.Marshal(contracts.WorkIntent{
				SchemaVersion: "1",
				ActionID:      replyActionID,
				TaskID:        taskID,
				Consumer:      replyConsumer,
				Operation:     "send",
				Input:         inputBytes,
			})
			outbox = append(outbox, contracts.OutboxAction{
				ActionID:  replyActionID,
				TaskID:    taskID,
				Consumer:  replyConsumer,
				Operation: "send",
				Payload:   rawIntent,
				Status:    contracts.OutboxPending,
				CreatedAt: now,
			})
		}
		delegated := false
		var extraEvents []contracts.TaskEvent
		if decision.Delegate != nil && decision.Delegate.Consumer != "" {
			normalized := *decision.Delegate
			normalized.Consumer = assistant.NormalizeConsumer(normalized.Consumer)
			decision.Delegate = &normalized
			delegateInput := decision.Delegate.Input
			canDelegate := true
			if decision.Delegate.Consumer == dagu.ConsumerName {
				resolved, ok := resolveDaguDelegateInput(sig, delegateInput)
				if !ok {
					logger.Warn("skipping consumer.dagu delegation without valid dag name",
						"source", sig.Source, "event_id", sig.EventID, "task_id", taskID)
					canDelegate = false
				} else {
					delegateInput = resolved
				}
			}
			// Enforce runtime capability manifest in Lane 2 as well so unregistered
			// consumers/operations/workflows can never be enqueued by Lane 2.
			if canDelegate && opts.Capabilities != nil {
				checkSpec := &assistant.DelegateSpec{
					Consumer:  decision.Delegate.Consumer,
					Operation: decision.Delegate.Operation,
					Input:     delegateInput,
				}
				if ok, reason := opts.Capabilities.ValidateDelegateContext(ctx, checkSpec); !ok {
					logger.Warn("skipping unregistered capability delegation in lane2",
						"source", sig.Source, "event_id", sig.EventID, "task_id", taskID, "reason", reason)
					canDelegate = false
				}
			}
			// Avoid re-enqueueing duplicate Dagu runs or bypassing an existing approval hold.
			if canDelegate && parent != nil && (parent.Status == contracts.TaskWaitingConsumer || parent.Status == contracts.TaskWaitingApproval || (!isTrustedInternal && parent.Status == contracts.TaskWaitingWorker)) {
				canDelegate = false
			}
			// Enforce registered dispatch_github_issue policy on any unbound github-issue-fix delegation.
			if canDelegate && decision.Delegate.Consumer == dagu.ConsumerName && extractDaguDAGName(delegateInput) == "github-issue-fix" {
				level, _, explicitPolicy, perr := githubIssueDispatchPolicy(ctx, store, effectiveGitHubAccount(opts))
				if perr != nil || (explicitPolicy && level != contracts.PrivilegeL3) {
					logger.Info("skipping unbound github-issue-fix delegation under privilege policy",
						"source", sig.Source, "event_id", sig.EventID, "task_id", taskID, "level", level)
					canDelegate = false
				}
			}
			if canDelegate {
				constraints := decision.Delegate.Constraints
				if decision.Delegate.Consumer == dagu.ConsumerName && strings.EqualFold(strings.TrimSpace(sig.Provider), "github") {
					// Never let untrusted LLM output override a trusted GitHub DAG's worker_selector.
					// Keep PR reviews and PR rework unpinned so any idle healthy coding worker can pick them up.
					constraints.WorkerSelector = nil
					if opts.Breaker != nil {
						if openWorkers := opts.Breaker.OpenWorkers(now); len(openWorkers) > 0 {
							delegateInput = appendDaguParam(delegateInput, "EXCLUDE_WORKERS", strings.Join(openWorkers, ","))
						}
					}
					if ghMeta, ok := parseGitHubSignalMeta(sig); ok {
						// Best-effort GitHub native Issue Status sync (restricted to trusted PR authors and bounded to 3 issues).
						if publisher != nil {
							switch ghMeta.Event {
							case "issues":
								if ghMeta.Number > 0 {
									syncGitHubIssueStatusBestEffort(ctx, publisher, ghMeta.Repo, ghMeta.Number, "In progress", logger)
								}
							case "pull_request":
								actor := ghMeta.Author
								if actor == "" {
									actor = ghMeta.Sender
								}
								if assistant.IsTrustedGitHubActor(actor, ghMeta.Repo, nil) {
									for i, linkedNum := range ghMeta.LinkedIssues {
										if i >= 3 {
											break
										}
										syncGitHubIssueStatusBestEffort(ctx, publisher, ghMeta.Repo, linkedNum, "In review", logger)
									}
								}
							}
						}
					}
				}
				rawIntent, _ := json.Marshal(contracts.WorkIntent{
					SchemaVersion: "1",
					ActionID:      fmt.Sprintf("act-bg-%d-delegate", stored.Seq),
					TaskID:        taskID,
					Consumer:      decision.Delegate.Consumer,
					Operation:     decision.Delegate.Operation,
					Constraints:   constraints,
					Input:         delegateInput,
				})
				outbox = append(outbox, contracts.OutboxAction{
					ActionID:  fmt.Sprintf("act-bg-%d-delegate", stored.Seq),
					TaskID:    taskID,
					Consumer:  decision.Delegate.Consumer,
					Operation: decision.Delegate.Operation,
					Payload:   rawIntent,
					Status:    contracts.OutboxPending,
					CreatedAt: now,
				})
				delegated = true
			}
		}

		targetStatus := contracts.TaskCompleted
		if delegated || (parent != nil && parent.Status == contracts.TaskWaitingConsumer) {
			targetStatus = contracts.TaskWaitingConsumer
		} else if parent != nil && parent.Status == contracts.TaskWaitingWorker && !isTrustedInternal {
			// Never prematurely complete a task actively waiting on a Dagu worker run
			// when an unrelated follow-up signal arrives on the same conversation.
			targetStatus = contracts.TaskWaitingWorker
		} else if parent != nil && parent.Status == contracts.TaskWaitingApproval {
			// Never auto-complete a task held for explicit owner approval.
			targetStatus = contracts.TaskWaitingApproval
		}

		if parent != nil {
			if !isTrustedInternal && !delegated && len(outbox) == 0 &&
				(parent.Status == contracts.TaskWaitingConsumer || parent.Status == contracts.TaskWaitingWorker || parent.Status == contracts.TaskWaitingApproval) {
				return assistant.BackendOutcome{}, nil
			}
			cp := *parent
			cp.UpdatedAt = now
			cp.Revision = parent.Revision + 1
			if cp.Pool == "" {
				cp.Pool = cls.Pool
			}
			if strings.TrimSpace(decision.TaskSummary) != "" {
				cp.Summary = strings.TrimSpace(decision.TaskSummary)
			} else if strings.TrimSpace(decision.ReplyText) != "" {
				cp.Summary = strings.TrimSpace(decision.ReplyText)
			}
			var events []contracts.TaskEvent
			if cp.Status != targetStatus && cp.Status != contracts.TaskWaitingApproval {
				if targetStatus == contracts.TaskCompleted && cp.Status == contracts.TaskWaitingWorker {
					events = append(events, contracts.TaskEvent{
						ID:            fmt.Sprintf("ev-bg-%d-active", stored.Seq),
						TaskID:        cp.ID,
						SignalSource:  sig.Source,
						SignalEventID: sig.EventID,
						FromStatus:    cp.Status,
						ToStatus:      contracts.TaskActive,
						Rationale:     "lane2 specialist pool resumed task",
						CreatedAt:     now,
					})
					cp.Status = contracts.TaskActive
				}
				if contracts.ValidTaskTransition(cp.Status, targetStatus) {
					events = append(events, contracts.TaskEvent{
						ID:            fmt.Sprintf("ev-bg-%d-%s", stored.Seq, targetStatus),
						TaskID:        cp.ID,
						SignalSource:  sig.Source,
						SignalEventID: sig.EventID,
						FromStatus:    cp.Status,
						ToStatus:      targetStatus,
						Rationale:     "lane2 specialist pool completed",
						CreatedAt:     now,
					})
					cp.Status = targetStatus
				}
			}
			events = append(events, extraEvents...)
			return assistant.BackendOutcome{
				Task:      &cp,
				IsNewTask: false,
				Events:    events,
				Outbox:    outbox,
			}, nil
		}

		if !isNew {
			return assistant.BackendOutcome{Outbox: outbox}, nil
		}
		task := &contracts.Task{
			ID:             taskID,
			Title:          strings.TrimSpace(decision.TaskTitle),
			Status:         targetStatus,
			OriginChannel:  sig.ReplyTarget,
			Summary:        strings.TrimSpace(decision.TaskSummary),
			ConversationID: sig.ConversationID,
			Pool:           cls.Pool,
			Revision:       1,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		if task.Title == "" {
			task.Title = "Backend job (" + cls.Pool + ")"
		}
		return assistant.BackendOutcome{
			Task:      task,
			IsNewTask: true,
			Events:    extraEvents,
			Outbox:    outbox,
		}, nil
	}
}

func resolveDaguDelegateInput(sig contracts.Signal, rawInput json.RawMessage) (json.RawMessage, bool) {
	if len(bytes.TrimSpace(rawInput)) > 0 {
		var existing struct {
			DAG string `json:"dag"`
		}
		if err := json.Unmarshal(rawInput, &existing); err == nil && strings.TrimSpace(existing.DAG) != "" {
			return rawInput, true
		}
	}
	if !strings.EqualFold(strings.TrimSpace(sig.Provider), "github") {
		return nil, false
	}
	var payload struct {
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal(sig.Payload, &payload); err != nil || len(payload.Metadata) == 0 {
		return nil, false
	}
	ghEvent, _ := payload.Metadata["github_event"].(string)
	repo, _ := payload.Metadata["repo"].(string)
	repo = strings.TrimSpace(repo)
	if !isSafeGitHubRepo(repo) {
		return nil, false
	}
	num := 0
	switch v := payload.Metadata["number"].(type) {
	case float64:
		num = int(v)
	case int:
		num = v
	}
	if num <= 0 {
		return nil, false
	}
	switch strings.ToLower(strings.TrimSpace(ghEvent)) {
	case "pull_request":
		if strings.EqualFold(strings.TrimSpace(fmt.Sprint(payload.Metadata["action"])), "closed") {
			return nil, false
		}
		baseSHA, _ := payload.Metadata["base_sha"].(string)
		headSHA, _ := payload.Metadata["head_sha"].(string)
		if !isHex40(baseSHA) || !isHex40(headSHA) {
			return nil, false
		}
		out, err := json.Marshal(map[string]any{
			"dag":    "github-pr-review",
			"params": fmt.Sprintf("REPO=%s PR_NUMBER=%d BASE_SHA=%s HEAD_SHA=%s", repo, num, strings.TrimSpace(baseSHA), strings.TrimSpace(headSHA)),
		})
		return out, err == nil
	case "pull_request_review":
		reviewState, _ := payload.Metadata["review_state"].(string)
		if !strings.EqualFold(strings.TrimSpace(reviewState), "changes_requested") {
			return nil, false
		}
		headSHA, _ := payload.Metadata["head_sha"].(string)
		if !isHex40(headSHA) {
			return nil, false
		}
		out, err := json.Marshal(map[string]any{
			"dag":    "github-issue-fix",
			"params": fmt.Sprintf("REPO=%s PR_NUMBER=%d HEAD_SHA=%s REWORK=true", repo, num, strings.TrimSpace(headSHA)),
		})
		return out, err == nil
	case "issues":
		out, err := json.Marshal(map[string]any{
			"dag":    "github-issue-fix",
			"params": fmt.Sprintf("REPO=%s ISSUE_NUMBER=%d", repo, num),
		})
		return out, err == nil
	default:
		return nil, false
	}
}

func isSafeGitHubRepo(repo string) bool {
	parts := strings.Split(repo, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || strings.Contains(repo, "..") {
		return false
	}
	for _, r := range repo {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' || r == '/') {
			return false
		}
	}
	return true
}

func isSafeGitHubTag(tag string) bool {
	tag = strings.TrimSpace(tag)
	if tag == "" || len(tag) > 128 || strings.Contains(tag, "..") || strings.HasPrefix(tag, "-") {
		return false
	}
	for _, r := range tag {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func lookupReleaseDAG(m map[string]assistant.GitHubReleaseDAGConfig, repo string) (assistant.GitHubReleaseDAGConfig, bool) {
	if len(m) == 0 {
		return assistant.GitHubReleaseDAGConfig{}, false
	}
	want := strings.ToLower(strings.TrimSpace(repo))
	for k, v := range m {
		if strings.ToLower(strings.TrimSpace(k)) == want {
			return v, true
		}
	}
	return assistant.GitHubReleaseDAGConfig{}, false
}

func buildGitHubReleaseDAGParams(tag string, extra map[string]string) string {
	parts := []string{
		"GIT_REF=" + tag,
		"PUBLISH_GITHUB=1",
		"RELEASE_TAG=" + tag,
	}
	if len(extra) > 0 {
		keys := make([]string, 0, len(extra))
		for k := range extra {
			kk := strings.TrimSpace(k)
			if kk == "" || kk == "GIT_REF" || kk == "PUBLISH_GITHUB" || kk == "RELEASE_TAG" {
				continue
			}
			keys = append(keys, kk)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v := strings.TrimSpace(extra[k])
			if v == "" || strings.ContainsAny(v, " \t\r\n;\"'`$") {
				continue
			}
			parts = append(parts, k+"="+v)
		}
	}
	return strings.Join(parts, " ")
}

func repoMatchesAllowlist(allowlist []string, repo string) bool {
	repo = strings.TrimSpace(repo)
	if !isSafeGitHubRepo(repo) {
		return false
	}
	owner, _, _ := strings.Cut(strings.ToLower(repo), "/")
	for _, raw := range allowlist {
		pat := strings.ToLower(strings.TrimSpace(raw))
		if pat == "" {
			continue
		}
		if pat == strings.ToLower(repo) {
			return true
		}
		if strings.HasSuffix(pat, "/*") {
			patOwner := strings.TrimSuffix(pat, "/*")
			if patOwner != "" && !strings.Contains(patOwner, "*") && !strings.Contains(patOwner, "/") && patOwner == owner {
				return true
			}
		}
	}
	return false
}

func isHex40(s string) bool {
	trimmed := strings.TrimSpace(s)
	if len(trimmed) != 40 {
		return false
	}
	for _, r := range trimmed {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

func githubWebhookTaskTitle(sig contracts.Signal) string {
	var payload struct {
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal(sig.Payload, &payload); err == nil && len(payload.Metadata) > 0 {
		ghEvent, _ := payload.Metadata["github_event"].(string)
		repo, _ := payload.Metadata["repo"].(string)
		title, _ := payload.Metadata["title"].(string)
		num := 0
		switch v := payload.Metadata["number"].(type) {
		case float64:
			num = int(v)
		case int:
			num = v
		}
		shortRepo := repo
		if idx := strings.LastIndex(repo, "/"); idx >= 0 && idx+1 < len(repo) {
			shortRepo = repo[idx+1:]
		}
		switch strings.ToLower(strings.TrimSpace(ghEvent)) {
		case "issues":
			if num > 0 && shortRepo != "" {
				return fmt.Sprintf("Implement %s issue #%d", shortRepo, num)
			}
		case "pull_request":
			if num > 0 && shortRepo != "" {
				return fmt.Sprintf("Review %s PR #%d", shortRepo, num)
			}
		case "pull_request_review":
			if num > 0 && shortRepo != "" {
				return fmt.Sprintf("Rework %s PR #%d", shortRepo, num)
			}
		}
		if strings.TrimSpace(title) != "" {
			return strings.TrimSpace(title)
		}
	}
	return "Handle GitHub webhook"
}

func isTerminalTaskStatus(st contracts.TaskStatus) bool {
	return st == contracts.TaskCompleted || st == contracts.TaskFailed || st == contracts.TaskCancelled
}

func sameOutboxWork(a, b contracts.OutboxAction) bool {
	if a.Consumer != b.Consumer || a.Operation != b.Operation {
		return false
	}
	var ia, ib contracts.WorkIntent
	if err := json.Unmarshal(a.Payload, &ia); err == nil && json.Unmarshal(b.Payload, &ib) == nil &&
		(len(bytes.TrimSpace(ia.Input)) > 0 || len(bytes.TrimSpace(ib.Input)) > 0) {
		return bytes.Equal(bytes.TrimSpace(ia.Input), bytes.TrimSpace(ib.Input))
	}
	return len(bytes.TrimSpace(a.Payload)) > 0 && bytes.Equal(bytes.TrimSpace(a.Payload), bytes.TrimSpace(b.Payload))
}

func joinTaskWork(
	ctx context.Context,
	store assistant.PriorityQueueStore,
	taskID string,
	currentActionID string,
	updatedChild *contracts.Task,
) (waiting bool, failed bool, childCount int, err error) {
	children, err := store.ListTasks(ctx, assistant.TaskFilter{ParentTaskID: taskID})
	if err != nil {
		return false, false, 0, err
	}
	childCount = len(children)
	for _, ch := range children {
		if updatedChild != nil && ch.ID == updatedChild.ID {
			ch = *updatedChild
		}
		if !isTerminalTaskStatus(ch.Status) {
			waiting = true
		}
		if ch.Status == contracts.TaskFailed || ch.Status == contracts.TaskCancelled {
			failed = true
		}
	}
	actions, err := store.ListOutboxByTask(ctx, taskID)
	if err != nil {
		return false, false, childCount, err
	}
	events, err := store.ListTaskEvents(ctx, taskID)
	if err != nil {
		return false, false, childCount, err
	}
	byID := make(map[string]contracts.TaskEvent, len(events))
	for _, ev := range events {
		byID[ev.ID] = ev
	}
	for i, a := range actions {
		if a.ActionID == currentActionID || strings.HasPrefix(strings.ToLower(strings.TrimSpace(a.Consumer)), "reply.") {
			continue
		}
		if ev, ok := byID["ev-cr-res-"+a.ActionID]; ok {
			if strings.HasPrefix(ev.Rationale, "consumer failed:") || strings.HasPrefix(ev.Rationale, "consumer cancelled:") {
				failed = true
			}
			continue
		}
		// Upgrade compatibility: look up completion events keyed by the legacy single-lane Engine.
		if ev, ok := byID[assistant.DeterministicEventID("result", a.ActionID)]; ok {
			if strings.HasPrefix(ev.Rationale, "consumer failed:") || strings.HasPrefix(ev.Rationale, "consumer cancelled:") {
				failed = true
			}
			continue
		}
		_, isDeferred := byID["ev-cr-def-"+a.ActionID]
		if !isDeferred {
			_, isDeferred = byID[assistant.DeterministicEventID("deferred", a.ActionID)]
		}
		if isDeferred {
			// A deferred action stays waiting unless superseded by a newer replacement action for the same work.
			superseded := false
			for j, other := range actions {
				if j == i || strings.HasPrefix(strings.ToLower(strings.TrimSpace(other.Consumer)), "reply.") {
					continue
				}
				if other.CreatedAt.After(a.CreatedAt) && sameOutboxWork(a, other) {
					superseded = true
					break
				}
			}
			if !superseded {
				waiting = true
			}
			continue
		}
		if a.Status == contracts.OutboxFailed {
			failed = true
			continue
		}
		if a.Status == contracts.OutboxPending || a.Status == contracts.OutboxUncertain || a.Status == contracts.OutboxDelivered {
			waiting = true
		}
	}
	return waiting, failed, childCount, nil
}

func buildChannelSafeReplyAction(seq int64, task *contracts.Task, safeSummary string, now time.Time) (contracts.OutboxAction, bool) {
	if task == nil || task.OriginChannel == nil {
		return contracts.OutboxAction{}, false
	}
	ch := strings.TrimSpace(task.OriginChannel.Channel)
	if ch == "" {
		return contracts.OutboxAction{}, false
	}
	replyText := fmt.Sprintf("Task %s (%s) %s: %s", task.ID, task.Title, task.Status, safeSummary)
	inputBytes, err := json.Marshal(assistant.ReplyPayload{
		Channel: ch,
		Address: strings.TrimSpace(task.OriginChannel.Address),
		Text:    replyText,
		Urgency: "normal",
	})
	if err != nil {
		return contracts.OutboxAction{}, false
	}
	replyActionID := fmt.Sprintf("act-cr-%d-%s-reply", seq, task.ID)
	rawIntent, err := json.Marshal(contracts.WorkIntent{
		SchemaVersion: "1",
		ActionID:      replyActionID,
		TaskID:        task.ID,
		Consumer:      "reply." + ch,
		Operation:     "send",
		Input:         inputBytes,
	})
	if err != nil {
		return contracts.OutboxAction{}, false
	}
	return contracts.OutboxAction{
		ActionID:  replyActionID,
		TaskID:    task.ID,
		Consumer:  "reply." + ch,
		Operation: "send",
		Payload:   rawIntent,
		Status:    contracts.OutboxPending,
		CreatedAt: now,
	}, true
}

func handleDeterministicConsumerResult(
	ctx context.Context,
	store assistant.PriorityQueueStore,
	sig contracts.Signal,
	seq int64,
	now time.Time,
	logger *slog.Logger,
	publisher *ghpub.Publisher,
	opts backendPoolOptions,
) (assistant.BackendOutcome, error) {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(sig.Source)), "reply.") {
		return assistant.BackendOutcome{}, nil
	}
	var res contracts.ConsumerResult
	if err := json.Unmarshal(sig.Payload, &res); err != nil {
		logger.Warn("ignoring malformed consumer_result payload", "source", sig.Source, "event_id", sig.EventID, "error", err.Error())
		return assistant.BackendOutcome{}, nil
	}
	taskID := strings.TrimSpace(res.TaskID)
	actionID := strings.TrimSpace(res.ActionID)
	if taskID == "" || actionID == "" {
		return assistant.BackendOutcome{}, nil
	}
	task, err := store.GetTask(ctx, taskID)
	if errors.Is(err, assistant.ErrNotFound) {
		return assistant.BackendOutcome{}, nil
	}
	if err != nil {
		return assistant.BackendOutcome{}, fmt.Errorf("load task %s for consumer_result: %w", taskID, err)
	}
	if isTerminalTaskStatus(task.Status) {
		return assistant.BackendOutcome{}, nil
	}

	// Never let a reply-delivery callback complete or fail delegated work.
	taskActions, err := store.ListOutboxByTask(ctx, taskID)
	if err != nil {
		return assistant.BackendOutcome{}, fmt.Errorf("list outbox for task %s: %w", taskID, err)
	}
	for _, a := range taskActions {
		if a.ActionID == actionID && strings.HasPrefix(strings.ToLower(strings.TrimSpace(a.Consumer)), "reply.") {
			return assistant.BackendOutcome{}, nil
		}
	}

	status := strings.ToLower(strings.TrimSpace(res.Status))
	if status == "deferred" && task.Status == contracts.TaskWaitingWorker {
		return assistant.BackendOutcome{}, nil
	}

	var target contracts.TaskStatus
	switch status {
	case "succeeded":
		target = contracts.TaskCompleted
	case "failed":
		target = contracts.TaskFailed
	case "cancelled":
		target = contracts.TaskCancelled
	case "deferred":
		target = contracts.TaskWaitingWorker
	default:
		logger.Warn("ignoring unsupported consumer_result status", "task_id", taskID, "status", res.Status)
		return assistant.BackendOutcome{}, nil
	}

	// Keep user-facing summary strictly structured and channel-safe (never forward raw res.Error or free-form res.Summary to chat).
	safeParts := []string{fmt.Sprintf("consumer=%s status=%s", sig.Source, status)}
	if w := strings.TrimSpace(res.WorkerID); w != "" {
		safeParts = append(safeParts, "worker="+w)
	}
	if status == "failed" {
		if step := sanitizeSafeStepName(res.FailedStep); step != "" {
			safeParts = append(safeParts, "step="+step)
		}
	}
	if r := strings.TrimSpace(res.ExternalRunID); r != "" {
		safeParts = append(safeParts, "run="+r)
	}
	safeReport := strings.Join(safeParts, " | ")

	history, err := store.ListTaskEvents(ctx, task.ID)
	if err != nil {
		return assistant.BackendOutcome{}, fmt.Errorf("list task events for %s: %w", task.ID, err)
	}
	recordEventID := "ev-cr-res-" + actionID
	deferredEventID := "ev-cr-def-" + actionID
	if status == "deferred" {
		recordEventID = deferredEventID
	}
	hasDeferredEvent := false
	for _, ev := range history {
		if ev.ID == recordEventID {
			return assistant.BackendOutcome{}, nil
		}
		if ev.ID == deferredEventID {
			hasDeferredEvent = true
		}
	}

	cp := *task
	cur := cp.Status
	var events []contracts.TaskEvent
	addStep := func(to contracts.TaskStatus, rationale string) bool {
		if !contracts.ValidTaskTransition(cur, to) {
			return false
		}
		events = append(events, contracts.TaskEvent{
			ID:            fmt.Sprintf("ev-cr-%d-%d-%s", seq, len(events), to),
			TaskID:        cp.ID,
			SignalSource:  sig.Source,
			SignalEventID: sig.EventID,
			FromStatus:    cur,
			ToStatus:      to,
			Rationale:     rationale,
			CreatedAt:     now,
		})
		cur = to
		return true
	}

	if status == "deferred" {
		if !addStep(contracts.TaskWaitingWorker, "consumer deferred: "+safeReport) {
			logger.Warn("cannot transition task to waiting_worker on deferred result", "task_id", cp.ID, "from", cur)
			return assistant.BackendOutcome{}, nil
		}
		events[len(events)-1].ID = recordEventID
		cp.Status = cur
		cp.Revision = task.Revision + 1
		cp.UpdatedAt = now
		if strings.TrimSpace(cp.Summary) == "" {
			cp.Summary = safeReport
		} else {
			cp.Summary = cp.Summary + "\n" + safeReport
		}
		logger.Info("deterministic consumer_result deferred", "task_id", cp.ID, "action_id", actionID, "worker", res.WorkerID)
		return assistant.BackendOutcome{Task: &cp, IsNewTask: false, Events: events}, nil
	}

	// Record per-action completion event before checking multi-action / child join state.
	events = append(events, contracts.TaskEvent{
		ID:            recordEventID,
		TaskID:        cp.ID,
		SignalSource:  sig.Source,
		SignalEventID: sig.EventID,
		FromStatus:    cur,
		ToStatus:      cur,
		Rationale:     "consumer " + status + ": " + safeReport,
		CreatedAt:     now,
	})

	waiting, anyFailed, _, err := joinTaskWork(ctx, store, cp.ID, actionID, nil)
	if err != nil {
		return assistant.BackendOutcome{}, fmt.Errorf("join task work for %s: %w", cp.ID, err)
	}
	if !waiting {
		if anyFailed {
			target = contracts.TaskFailed
		}
		if target == contracts.TaskCompleted && cur != contracts.TaskActive {
			if !addStep(contracts.TaskActive, "consumer succeeded: "+safeReport) {
				logger.Warn("cannot transition task to active on consumer_result", "task_id", cp.ID, "from", cur)
				return assistant.BackendOutcome{}, nil
			}
		}
		if !addStep(target, "all consumer work completed") {
			logger.Warn("cannot transition task on consumer_result", "task_id", cp.ID, "from", cur, "to", target)
			return assistant.BackendOutcome{}, nil
		}
	}

	cp.Status = cur
	cp.Revision = task.Revision + 1
	cp.UpdatedAt = now
	if strings.TrimSpace(cp.Summary) == "" {
		cp.Summary = safeReport
	} else {
		cp.Summary = cp.Summary + "\n" + safeReport
	}

	var additional []assistant.TaskCommitUpdate
	var outbox []contracts.OutboxAction

	if !waiting && strings.TrimSpace(cp.ParentTaskID) != "" {
		parent, err := store.GetTask(ctx, strings.TrimSpace(cp.ParentTaskID))
		if err != nil && !errors.Is(err, assistant.ErrNotFound) {
			return assistant.BackendOutcome{}, fmt.Errorf("load parent task %s: %w", cp.ParentTaskID, err)
		}
		if parent != nil && !isTerminalTaskStatus(parent.Status) {
			pcp := *parent
			childLine := fmt.Sprintf("child=%s status=%s | %s", cp.ID, cp.Status, safeReport)
			if strings.TrimSpace(pcp.Summary) == "" {
				pcp.Summary = childLine
			} else {
				pcp.Summary = pcp.Summary + "\n" + childLine
			}
			events = append(events, contracts.TaskEvent{
				ID:            fmt.Sprintf("ev-cr-parent-%d-%s", seq, cp.ID),
				TaskID:        pcp.ID,
				SignalSource:  sig.Source,
				SignalEventID: sig.EventID,
				FromStatus:    pcp.Status,
				ToStatus:      pcp.Status,
				Rationale:     childLine,
				CreatedAt:     now,
			})
			parentWaiting, parentFailed, parentChildren, err := joinTaskWork(ctx, store, pcp.ID, "", &cp)
			if err != nil {
				return assistant.BackendOutcome{}, fmt.Errorf("join parent task %s: %w", pcp.ID, err)
			}
			if !parentWaiting {
				pTarget := contracts.TaskCompleted
				if parentFailed {
					pTarget = contracts.TaskFailed
				}
				pCur := pcp.Status
				if pTarget == contracts.TaskCompleted && pCur != contracts.TaskActive && contracts.ValidTaskTransition(pCur, contracts.TaskActive) {
					events = append(events, contracts.TaskEvent{
						ID:            fmt.Sprintf("ev-cr-parent-%d-active", seq),
						TaskID:        pcp.ID,
						SignalSource:  sig.Source,
						SignalEventID: sig.EventID,
						FromStatus:    pCur,
						ToStatus:      contracts.TaskActive,
						Rationale:     "all children reported",
						CreatedAt:     now,
					})
					pCur = contracts.TaskActive
				}
				if contracts.ValidTaskTransition(pCur, pTarget) {
					events = append(events, contracts.TaskEvent{
						ID:            fmt.Sprintf("ev-cr-parent-%d-%s", seq, pTarget),
						TaskID:        pcp.ID,
						SignalSource:  sig.Source,
						SignalEventID: sig.EventID,
						FromStatus:    pCur,
						ToStatus:      pTarget,
						Rationale:     "all consumer work completed",
						CreatedAt:     now,
					})
					pCur = pTarget
				}
				pcp.Status = pCur
			}
			pcp.Revision = parent.Revision + 1
			pcp.UpdatedAt = now
			additional = append(additional, assistant.TaskCommitUpdate{Task: &pcp})
			if !parentWaiting {
				parentSafeSummary := fmt.Sprintf("all %d child task(s) finished (status=%s) | last=%s", parentChildren, pcp.Status, safeReport)
				if pcp.Status == contracts.TaskFailed {
					parentSafeSummary += fmt.Sprintf(" | inspect: /logs %s", cp.ID)
				}
				if replyAct, ok := buildChannelSafeReplyAction(seq, &pcp, parentSafeSummary, now); ok {
					outbox = append(outbox, replyAct)
				}
				if pcp.Status == contracts.TaskCompleted || pcp.Status == contracts.TaskFailed {
					notifyText := fmt.Sprintf("[Code Work %s] %s\n%s", pcp.Status, assistant.SanitizeNotificationLine(pcp.Title, 120), parentSafeSummary)
					outbox = append(outbox, assistant.BuildNotificationOutboxActions(effectiveNotifications(opts), assistant.NotifyEventCodeWorkDone, seq, pcp.ID, notifyText, "normal", pcp.OriginChannel, now)...)
				}
			}
		}
	} else if !waiting {
		userSafeSummary := safeReport
		if cp.Status == contracts.TaskFailed {
			userSafeSummary += fmt.Sprintf(" | inspect: /logs %s", cp.ID)
		}
		if replyAct, ok := buildChannelSafeReplyAction(seq, &cp, userSafeSummary, now); ok {
			outbox = append(outbox, replyAct)
		}
		if cp.Status == contracts.TaskCompleted || cp.Status == contracts.TaskFailed {
			notifyText := fmt.Sprintf("[Code Work %s] %s\n%s", cp.Status, assistant.SanitizeNotificationLine(cp.Title, 120), userSafeSummary)
			outbox = append(outbox, assistant.BuildNotificationOutboxActions(effectiveNotifications(opts), assistant.NotifyEventCodeWorkDone, seq, cp.ID, notifyText, "normal", cp.OriginChannel, now)...)
		}
	}

	if opts.Breaker != nil && strings.TrimSpace(res.WorkerID) != "" {
		switch status {
		case "succeeded":
			opts.Breaker.RecordSuccess(res.WorkerID, now)
		case "failed":
			reason := strings.TrimSpace(res.Error)
			if reason == "" {
				reason = "worker execution failed"
			}
			opts.Breaker.RecordFailure(res.WorkerID, reason, now)
		}
	}
	if opts.Affinity != nil && status == "succeeded" && strings.TrimSpace(res.WorkerID) != "" && strings.TrimSpace(cp.ConversationID) != "" {
		_ = opts.Affinity.Set(cp.ConversationID, res.WorkerID, cp.ConversationID, now)
	}
	if publisher != nil && !waiting && (cp.Status == contracts.TaskFailed || cp.Status == contracts.TaskCancelled) {
		if repo, num, ok := parseGitHubConversationRef(cp.ConversationID); ok && strings.HasPrefix(strings.ToLower(strings.TrimSpace(cp.Title)), "implement ") {
			syncGitHubIssueStatusBestEffort(ctx, publisher, repo, num, "Todo", logger)
		}
	}

	var afterCommit func()
	if (status == "succeeded" || status == "failed") &&
		(hasDeferredEvent || strings.EqualFold(strings.TrimSpace(sig.Actor), "dagu-reconciler")) {
		if privStore, ok := store.(assistant.PrivilegeStore); ok {
			var capAccount, capAction string
			for _, a := range taskActions {
				if a.ActionID != actionID {
					continue
				}
				var wi contracts.WorkIntent
				if json.Unmarshal(a.Payload, &wi) == nil {
					if wi.Account != "" && wi.Operation != "" {
						capAccount, capAction = wi.Account, wi.Operation
					} else if wi.ApprovalBinding != nil && wi.ApprovalBinding.Account != "" && wi.ApprovalBinding.Action != "" {
						capAccount, capAction = wi.ApprovalBinding.Account, wi.ApprovalBinding.Action
					}
				}
				if capAccount == "" && a.Consumer == dagu.ConsumerName && extractDaguDAGName(a.Payload) == "github-issue-fix" {
					capAccount = effectiveGitHubAccount(opts)
					capAction = "dispatch_github_issue"
				}
				break
			}
			if capAccount != "" && capAction != "" {
				outcomeCode := assistant.OutcomeSuccess
				if status == "failed" {
					outcomeCode = assistant.OutcomeFailure
				}
				afterCommit = func() {
					p, perr := privStore.GetPrivilege(context.Background(), capAccount, capAction)
					if perr != nil || p.PolicyRevision == "0" {
						return
					}
					if rerr := privStore.RecordOutcome(context.Background(), capAccount, capAction, outcomeCode); rerr != nil && logger != nil {
						logger.Warn("record reconciled capability outcome failed", "account", capAccount, "action", capAction, "outcome", outcomeCode, "error", rerr.Error())
					}
				}
			}
		}
	}

	logger.Info("deterministic consumer_result applied",
		"task_id", cp.ID, "action_id", actionID, "status", cp.Status, "waiting", waiting, "worker", res.WorkerID, "has_error", strings.TrimSpace(res.Error) != "")
	return assistant.BackendOutcome{
		Task:            &cp,
		IsNewTask:       false,
		AdditionalTasks: additional,
		Events:          events,
		Outbox:          outbox,
		AfterCommit:     afterCommit,
	}, nil
}

type githubSignalMeta struct {
	Event         string
	Action        string
	Repo          string
	Number        int
	Author        string
	Sender        string
	Merged        bool
	MergedBy      string
	HTMLURL       string
	Title         string
	Body          string
	ContentSHA256 string
	TagName       string
	Draft         bool
	LinkedIssues  []int
}

func parseGitHubSignalMeta(sig contracts.Signal) (githubSignalMeta, bool) {
	if !strings.EqualFold(strings.TrimSpace(sig.Provider), "github") {
		return githubSignalMeta{}, false
	}
	var payload struct {
		Text     string         `json:"text"`
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal(sig.Payload, &payload); err != nil || len(payload.Metadata) == 0 {
		return githubSignalMeta{}, false
	}
	ev, _ := payload.Metadata["github_event"].(string)
	action, _ := payload.Metadata["action"].(string)
	repo, _ := payload.Metadata["repo"].(string)
	author, _ := payload.Metadata["author"].(string)
	sender, _ := payload.Metadata["sender"].(string)
	merged, _ := payload.Metadata["merged"].(bool)
	mergedBy, _ := payload.Metadata["merged_by"].(string)
	htmlURL, _ := payload.Metadata["html_url"].(string)
	title, _ := payload.Metadata["title"].(string)
	body, _ := payload.Metadata["body"].(string)
	contentSHA, _ := payload.Metadata["issue_content_sha256"].(string)
	tagName, _ := payload.Metadata["tag_name"].(string)
	draft, _ := payload.Metadata["draft"].(bool)
	if strings.TrimSpace(title) == "" && strings.TrimSpace(payload.Text) != "" {
		firstLine := strings.SplitN(strings.TrimSpace(payload.Text), "\n", 2)[0]
		if idx := strings.Index(firstLine, ": "); idx >= 0 && idx+2 < len(firstLine) {
			title = strings.TrimSpace(firstLine[idx+2:])
		}
	}
	repo = strings.TrimSpace(repo)
	if !isSafeGitHubRepo(repo) {
		return githubSignalMeta{}, false
	}
	meta := githubSignalMeta{
		Event:         strings.ToLower(strings.TrimSpace(ev)),
		Action:        strings.ToLower(strings.TrimSpace(action)),
		Repo:          repo,
		Author:        strings.TrimSpace(author),
		Sender:        strings.TrimSpace(sender),
		Merged:        merged,
		MergedBy:      strings.TrimSpace(mergedBy),
		HTMLURL:       strings.TrimSpace(htmlURL),
		Title:         strings.TrimSpace(title),
		Body:          strings.TrimSpace(body),
		ContentSHA256: strings.TrimSpace(contentSHA),
		TagName:       strings.TrimSpace(tagName),
		Draft:         draft,
	}
	switch v := payload.Metadata["number"].(type) {
	case float64:
		meta.Number = int(v)
	case int:
		meta.Number = v
	}
	if rawLinked, ok := payload.Metadata["linked_issues"].([]any); ok {
		for _, item := range rawLinked {
			switch n := item.(type) {
			case float64:
				if int(n) > 0 {
					meta.LinkedIssues = append(meta.LinkedIssues, int(n))
				}
			case int:
				if n > 0 {
					meta.LinkedIssues = append(meta.LinkedIssues, n)
				}
			}
		}
	}
	return meta, meta.Event != ""
}

func parseGitHubConversationRef(convID string) (string, int, bool) {
	trimmed := strings.TrimSpace(convID)
	if !strings.HasPrefix(strings.ToLower(trimmed), "github:") {
		return "", 0, false
	}
	rest := trimmed[len("github:"):]
	idx := strings.LastIndexByte(rest, '#')
	if idx <= 0 || idx+1 >= len(rest) {
		return "", 0, false
	}
	repo := strings.TrimSpace(rest[:idx])
	num, err := strconv.Atoi(strings.TrimSpace(rest[idx+1:]))
	if err != nil || num <= 0 || !isSafeGitHubRepo(repo) {
		return "", 0, false
	}
	return repo, num, true
}

func appendDaguParam(raw json.RawMessage, key, val string) json.RawMessage {
	if strings.TrimSpace(key) == "" || strings.TrimSpace(val) == "" {
		return raw
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil || m == nil {
		return raw
	}
	params, _ := m["params"].(string)
	pair := fmt.Sprintf("%s=%s", strings.TrimSpace(key), strings.TrimSpace(val))
	if strings.Contains(params, key+"=") {
		return raw
	}
	if strings.TrimSpace(params) == "" {
		m["params"] = pair
	} else {
		m["params"] = strings.TrimSpace(params) + " " + pair
	}
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

func syncGitHubIssueStatusBestEffort(ctx context.Context, publisher *ghpub.Publisher, repo string, issueNum int, status string, logger *slog.Logger) {
	if publisher == nil || issueNum <= 0 || !isSafeGitHubRepo(repo) {
		return
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := publisher.UpdateIssueStatus(sctx, repo, issueNum, status)
	if err != nil {
		if logger != nil {
			logger.Warn("best-effort github issue status sync failed", "repo", repo, "issue", issueNum, "status", status, "error", err.Error())
		}
		return
	}
	if logger != nil {
		logger.Info("github issue status synced", "repo", repo, "issue", issueNum, "status", status, "http_status", res.HTTPStatus, "summary", res.Summary)
	}
}

type daguRunLookup interface {
	Lookup(ctx context.Context, dag, runID string) (dagu.HandoffRunObservation, error)
}

func extractDaguDAGName(rawPayload json.RawMessage) string {
	var intent contracts.WorkIntent
	if err := json.Unmarshal(rawPayload, &intent); err == nil && len(intent.Input) > 0 {
		var in struct {
			DAG string `json:"dag"`
		}
		if err := json.Unmarshal(intent.Input, &in); err == nil && strings.TrimSpace(in.DAG) != "" {
			return strings.TrimSpace(in.DAG)
		}
	}
	var bare struct {
		DAG string `json:"dag"`
	}
	if err := json.Unmarshal(rawPayload, &bare); err == nil {
		return strings.TrimSpace(bare.DAG)
	}
	return ""
}

func sanitizeSafeStepName(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' || r == ':' || r == '/' {
			b.WriteRune(r)
		} else if r == ' ' {
			b.WriteByte('_')
		}
		if b.Len() >= 64 {
			break
		}
	}
	return strings.Trim(b.String(), "_ ")
}

func normalizeReconciledDaguStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "succeeded", "success", "completed", "done":
		return "succeeded"
	case "failed", "error", "rejected", "partially_succeeded":
		return "failed"
	case "cancelled", "canceled", "aborted":
		return "cancelled"
	default:
		return ""
	}
}

func reconcileWaitingWorkerDaguTasks(
	ctx context.Context,
	store assistant.PriorityQueueStore,
	lookup daguRunLookup,
	now time.Time,
	logger *slog.Logger,
) int {
	if store == nil || lookup == nil {
		return 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	waitingWorker, err := store.ListTasks(ctx, assistant.TaskFilter{Status: contracts.TaskWaitingWorker, Limit: 50})
	if err != nil {
		if logger != nil {
			logger.Warn("waiting_worker dagu reconciler list tasks failed", "error", err.Error())
		}
		return 0
	}
	// Also scan waiting_consumer tasks whose Dagu outbox was already delivered (e.g., if
	// a :deferred signal was lost or a legacy stale update reverted status) so completed
	// Dagu runs cannot remain stranded forever.
	waitingConsumer, cerr := store.ListTasks(ctx, assistant.TaskFilter{Status: contracts.TaskWaitingConsumer, Limit: 50})
	if cerr != nil && logger != nil {
		logger.Warn("waiting_consumer dagu reconciler list tasks failed", "error", cerr.Error())
	}
	seenTasks := make(map[string]bool, len(waitingWorker)+len(waitingConsumer))
	tasks := make([]contracts.Task, 0, len(waitingWorker)+len(waitingConsumer))
	for _, t := range waitingWorker {
		if !seenTasks[t.ID] {
			seenTasks[t.ID] = true
			tasks = append(tasks, t)
		}
	}
	for _, t := range waitingConsumer {
		if !seenTasks[t.ID] {
			seenTasks[t.ID] = true
			tasks = append(tasks, t)
		}
	}
	reconciled := 0
	for _, task := range tasks {
		if ctx.Err() != nil {
			return reconciled
		}
		actions, err := store.ListOutboxByTask(ctx, task.ID)
		if err != nil {
			continue
		}
		completedEvents := make(map[string]bool)
		if events, err := store.ListTaskEvents(ctx, task.ID); err == nil {
			for _, ev := range events {
				completedEvents[ev.ID] = true
			}
		}
		for _, act := range actions {
			if act.Consumer != dagu.ConsumerName || act.Status != contracts.OutboxDelivered {
				continue
			}
			if completedEvents["ev-cr-res-"+act.ActionID] {
				continue
			}
			dagName := extractDaguDAGName(act.Payload)
			if dagName == "" || strings.TrimSpace(act.ActionID) == "" {
				continue
			}
			lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			obs, lerr := lookup.Lookup(lctx, dagName, act.ActionID)
			cancel()
			if lerr != nil {
				if logger != nil {
					logger.Warn("waiting_worker dagu lookup failed", "task_id", task.ID, "dag", dagName, "run_id", act.ActionID, "error", lerr.Error())
				}
				continue
			}
			if !obs.Found {
				continue
			}
			termStatus := normalizeReconciledDaguStatus(obs.Status)
			if termStatus == "" {
				continue
			}
			resPayload, merr := json.Marshal(contracts.ConsumerResult{
				ActionID:      act.ActionID,
				TaskID:        task.ID,
				Status:        termStatus,
				ExternalRunID: act.ActionID,
				WorkerID:      strings.TrimSpace(obs.WorkerID),
				FailedStep:    strings.TrimSpace(obs.FailedStep),
				Summary:       fmt.Sprintf("Reconciled Dagu DAG %s run %s (%s)", dagName, act.ActionID, termStatus),
			})
			if merr != nil {
				continue
			}
			p2 := contracts.PriorityEvent
			_, inserted, ierr := store.IngestPrioritySignal(ctx, contracts.Signal{
				SchemaVersion:  "1",
				Source:         dagu.ConsumerName,
				EventID:        fmt.Sprintf("%s:%s", act.ActionID, termStatus),
				EmittedAt:      now.UTC(),
				Actor:          "dagu-reconciler",
				Kind:           "consumer_result",
				Payload:        resPayload,
				Priority:       &p2,
				Lane:           contracts.LaneBackend,
				Provider:       dagu.ConsumerName,
				AccountID:      "reconciler",
				ConversationID: task.ConversationID,
				EventKind:      contracts.EventMessage,
			})
			if ierr != nil {
				if logger != nil {
					logger.Warn("waiting_worker dagu reconciler ingest failed", "task_id", task.ID, "action_id", act.ActionID, "error", ierr.Error())
				}
				continue
			}
			if inserted {
				reconciled++
				if logger != nil {
					logger.Info("reconciled waiting_worker dagu run",
						"task_id", task.ID, "dag", dagName, "run_id", act.ActionID, "status", termStatus, "worker", strings.TrimSpace(obs.WorkerID))
				}
			}
		}
	}
	return reconciled
}
