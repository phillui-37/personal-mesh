package assistant

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type DeviceIdentity struct {
	OwnerID    string `json:"owner_id"`
	DeviceID   string `json:"device_id"`
	Role       string `json:"role,omitempty"`
	CodeWorker bool   `json:"code_worker,omitempty"`
}

type authIdentityKey struct{}

// Server exposes the authenticated HTTP ingress, task query, and shared-memory ledger API for assistant-core.
type Server struct {
	embeddingCfg         embeddingHTTPConfig
	store                Store
	ledger               SharedMemoryStore
	authToken            string
	deviceTokens         map[string]DeviceIdentity
	logger               *slog.Logger
	mux                  *http.ServeMux
	reconciler           DaguReconciler
	routineScheduler     *RoutineScheduler
	clock                func() time.Time
	personaMu            sync.Mutex
	personaPath          string
	personaOwnerID       string
	personaOnUpdate      func(string)
	personaOnDocUpdate   func(PersonaDocument)
	webReplies           *WebReplyFeed
	taskAcks             *TaskAckStore
	githubWebhook        http.Handler
	cockpitCfg           CockpitConfig
	cockpitOwnerID       string
	cockpitSecrets       []string
	componentLogs        *ComponentLogStore
	logLimiter           *logIngestLimiter
	githubCredential     func() []string
	profiles             *deviceProfiles
	deviceTracker        *DeviceActivityTracker
	deviceStatusProvider DeviceStatusProvider
	deviceStatusOwnerID  string
	capabilityRegistry   *CapabilityRegistry
	capabilityOwnerID    string
	housekeepRunner      func(ctx context.Context, dryRun bool) (HousekeepReport, error)
	infoSourcesRunner    InfoSourcesRunner
	infoSourcesOwnerID   string
	selfEvolve           *SelfEvolveEngine
	selfEvolveOwnerID    string
	affectStore          *AffectStore
	affectOwnerID        string
	stickerStore         *StickerStore
	stickerOwnerID       string
	stickerGenEnq        StickerGenEnqueuer
	ownerProfileStore    *OwnerProfileStore
	ownerProfileOwnerID  string
	issueTemplateStore   *IssueTemplateStore
	issueTemplateOwnerID string
	a2aRoomStore         *A2ARoomStore
	a2aRoomOwnerID       string
	runtimeSettings      *RuntimeSettingsController
	proactiveCtrl        *ProactiveController
	memoryMaxTagsFn      func() int
	controlTowerCapsFn   func() []CapabilityPrivilege
}

// NewServer constructs an HTTP API handler backed by an embedded MemoryLedger for shared memory.
func NewServer(store Store, authToken string, logger *slog.Logger) *Server {
	return NewServerWithOptions(store, NewMemoryLedger(), authToken, nil, logger)
}

// NewServerWithLedger constructs an HTTP API handler with Bearer authentication and an explicit SharedMemoryStore.
func NewServerWithLedger(store Store, ledger SharedMemoryStore, authToken string, logger *slog.Logger) *Server {
	return NewServerWithOptions(store, ledger, authToken, nil, logger)
}

func NewServerWithOptions(store Store, ledger SharedMemoryStore, authToken string, deviceTokens map[string]DeviceIdentity, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	if ledger == nil {
		ledger = NewMemoryLedger()
	}
	s := &Server{
		store:         store,
		ledger:        ledger,
		authToken:     authToken,
		deviceTokens:  deviceTokens,
		logger:        logger,
		mux:           http.NewServeMux(),
		clock:         time.Now,
		deviceTracker: NewDeviceActivityTracker(deviceTokens),
		logLimiter:    newLogIngestLimiter(),
	}
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /v1/signals", s.requireAuth(s.handlePostSignal))
	s.mux.HandleFunc("POST /v1/ingress/channel", s.requireAuth(s.requireUserRole(s.handlePostChannelIngress)))
	s.mux.HandleFunc("POST /v1/ingress/webhook/github", s.handleGitHubWebhook)
	s.mux.HandleFunc("GET /v1/web/replies", s.requireAuth(s.requireUserRole(s.handleListWebReplies)))
	s.mux.HandleFunc("POST /v1/web/replies/{id}/ack", s.requireAuth(s.requireUserRole(s.handleAckWebReply)))
	for _, pattern := range []string{
		"GET /v1/persona/templates", "POST /v1/persona/templates",
		"GET /v1/persona/templates/{name}", "PUT /v1/persona/templates/{name}",
		"DELETE /v1/persona/templates/{name}",
		"DELETE /v1/persona/templates/{name}/versions/{version}",
		"POST /v1/persona/templates/{name}/versions/{version}/apply",
	} {
		s.mux.HandleFunc(pattern, s.requireAuth(s.requireUserRole(s.handlePersonaTemplates)))
	}
	s.mux.HandleFunc("GET /v1/persona/base", s.requireAuth(s.requireUserRole(s.handleGetPersonaBase)))
	s.mux.HandleFunc("PUT /v1/persona/base", s.requireAuth(s.requireUserRole(s.handlePutPersonaBase)))
	s.mux.HandleFunc("GET /v1/persona/owner-profile", s.requireAuth(s.requireUserRole(s.handleGetOwnerProfile)))
	s.mux.HandleFunc("PUT /v1/persona/owner-profile", s.requireAuth(s.requireUserRole(s.handlePutOwnerProfile)))
	s.mux.HandleFunc("GET /v1/persona/self-evolve", s.requireAuth(s.requireUserRole(s.handleSelfEvolveOverview)))
	s.mux.HandleFunc("PUT /v1/persona/self-evolve/settings", s.requireAuth(s.requireUserRole(s.handleSelfEvolvePutSettings)))
	s.mux.HandleFunc("GET /v1/persona/self-evolve/diary", s.requireAuth(s.requireUserRole(s.handleSelfEvolveDiary)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/diary", s.requireAuth(s.requireUserRole(s.handleSelfEvolveDiary)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/diary/review", s.requireAuth(s.requireUserRole(s.handleSelfEvolveRunDiaryReview)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/sleep", s.requireAuth(s.requireUserRole(s.handleSelfEvolveRunSleep)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/proposals/{id}/approve", s.requireAuth(s.requireUserRole(s.handleSelfEvolveProposalDecision)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/proposals/{id}/reject", s.requireAuth(s.requireUserRole(s.handleSelfEvolveProposalDecision)))
	s.mux.HandleFunc("POST /v1/persona/self-evolve/rollback", s.requireAuth(s.requireUserRole(s.handleSelfEvolveRollback)))
	s.mux.HandleFunc("GET /v1/persona/affect", s.requireAuth(s.requireUserRole(s.handleAffectOverview)))
	s.mux.HandleFunc("PUT /v1/persona/affect/settings", s.requireAuth(s.requireUserRole(s.handleAffectPutSettings)))
	s.mux.HandleFunc("POST /v1/persona/affect/reset", s.requireAuth(s.requireUserRole(s.handleAffectReset)))
	s.mux.HandleFunc("GET /v1/stickers", s.requireAuth(s.requireUserRole(s.handleListStickers)))
	s.mux.HandleFunc("PUT /v1/stickers/settings", s.requireAuth(s.requireUserRole(s.handlePutStickerSettings)))
	s.mux.HandleFunc("POST /v1/stickers/import", s.requireAuth(s.requireUserRole(s.handleImportSticker)))
	s.mux.HandleFunc("POST /v1/stickers/import-zip", s.requireAuth(s.requireUserRole(s.handleImportStickerZIP)))
	s.mux.HandleFunc("POST /v1/stickers/generate", s.requireAuth(s.requireUserRole(s.handleGenerateSticker)))
	s.mux.HandleFunc("PATCH /v1/stickers/{id}", s.requireAuth(s.requireUserRole(s.handlePatchSticker)))
	s.mux.HandleFunc("DELETE /v1/stickers/{id}", s.requireAuth(s.requireUserRole(s.handleDeleteSticker)))
	s.mux.HandleFunc("DELETE /v1/stickers/packs/{pack}", s.requireAuth(s.requireUserRole(s.handleDeleteStickerPack)))
	s.mux.HandleFunc("GET /v1/stickers/{id}/image", s.requireAuth(s.requireUserRole(s.handleGetStickerImage)))
	s.mux.HandleFunc("GET /v1/cockpit/github/issue-templates", s.requireAuth(s.requireUserRole(s.handleListIssueTemplates)))
	s.mux.HandleFunc("POST /v1/cockpit/github/issue-templates", s.requireAuth(s.requireUserRole(s.handleCreateIssueTemplate)))
	s.mux.HandleFunc("PUT /v1/cockpit/github/issue-templates/{id}", s.requireAuth(s.requireUserRole(s.handleUpdateIssueTemplate)))
	s.mux.HandleFunc("DELETE /v1/cockpit/github/issue-templates/{id}", s.requireAuth(s.requireUserRole(s.handleDeleteIssueTemplate)))
	s.mux.HandleFunc("POST /v1/cockpit/github/issue-templates/reset-defaults", s.requireAuth(s.requireUserRole(s.handleResetIssueTemplateDefaults)))
	s.mux.HandleFunc("GET /v1/cockpit/overview", s.requireAuth(s.requireUserRole(s.handleCockpitOverview)))
	s.mux.HandleFunc("GET /v1/control-tower/overview", s.requireAuth(s.requireUserRole(s.handleControlTower)))
	s.mux.HandleFunc("PUT /v1/control-tower/privileges", s.requireAuth(s.requireUserRole(s.handleControlTower)))
	s.mux.HandleFunc("GET /v1/control-tower/digest/preview", s.requireAuth(s.requireUserRole(s.handleDigestPreview)))
	for _, route := range []string{
		"GET /v1/control-tower/reminders",
		"POST /v1/control-tower/reminders/propose",
		"POST /v1/control-tower/reminders/proposals/{id}/approve",
		"POST /v1/control-tower/reminders/proposals/{id}/reject",
		"POST /v1/control-tower/reminders/{id}/complete",
	} {
		s.mux.HandleFunc(route, s.requireAuth(s.requireUserRole(s.handleReminders)))
	}
	s.mux.HandleFunc("GET /v1/cockpit/logs", s.requireAuth(s.requireUserRole(s.handleCockpitLogs)))
	s.mux.HandleFunc("GET /v1/cockpit/logs/sources", s.requireAuth(s.requireUserRole(s.handleCockpitLogSources)))
	s.mux.HandleFunc("GET /v1/cockpit/logs/query", s.requireAuth(s.requireUserRole(s.handleCockpitLogQuery)))
	s.mux.HandleFunc("POST /v1/devices/{device_id}/logs/ingest", s.requireAuth(s.handleIngestComponentLogs))
	s.mux.HandleFunc("GET /v1/settings", s.requireAuth(s.requireUserRole(s.handleGetRuntimeSettings)))
	s.mux.HandleFunc("PUT /v1/settings", s.requireAuth(s.requireUserRole(s.handlePutRuntimeSettings)))
	s.mux.HandleFunc("POST /v1/settings/reset", s.requireAuth(s.requireUserRole(s.handleResetRuntimeSettings)))
	s.mux.HandleFunc("GET /v1/settings/discovery", s.requireAuth(s.requireUserRole(s.handleDiscoverRuntimeSettings)))
	s.mux.HandleFunc("PUT /v1/settings/secrets/{name}", s.requireAuth(s.requireUserRole(s.handlePutRuntimeSecret)))
	s.mux.HandleFunc("DELETE /v1/settings/secrets/{name}", s.requireAuth(s.requireUserRole(s.handleDeleteRuntimeSecret)))
	s.mux.HandleFunc("POST /v1/settings/cron/{name}/run", s.requireAuth(s.requireUserRole(s.handleRunCronNow)))
	s.mux.HandleFunc("GET /v1/proactive/status", s.requireAuth(s.requireUserRole(s.handleGetProactiveStatus)))
	s.mux.HandleFunc("POST /v1/proactive/approvals/digest-now", s.requireAuth(s.requireUserRole(s.handlePostProactiveDigestNow)))
	s.mux.HandleFunc("POST /v1/proactive/chat/dry-run", s.requireAuth(s.requireUserRole(s.handlePostProactiveChatDryRun)))
	s.mux.HandleFunc("POST /v1/proactive/chat/trigger", s.requireAuth(s.requireUserRole(s.handlePostProactiveChatTrigger)))
	for _, pattern := range []string{"POST /v1/devices/managed", "PUT /v1/devices/managed/{id}", "DELETE /v1/devices/managed/{id}", "POST /v1/devices/managed/{id}/attach", "POST /v1/devices/managed/{id}/detach"} {
		s.mux.HandleFunc(pattern, s.requireAuth(s.requireUserRole(s.manageDevice)))
	}
	s.mux.HandleFunc("GET /v1/devices", s.requireAuth(s.requireUserRole(s.handleListDevices)))
	s.mux.HandleFunc("GET /v1/capabilities", s.requireAuth(s.requireUserRole(s.handleListCapabilities)))
	s.mux.HandleFunc("GET /v1/info-sources", s.requireAuth(s.requireUserRole(s.handleGetInfoSources)))
	s.mux.HandleFunc("PUT /v1/info-sources", s.requireAuth(s.requireUserRole(s.handlePutInfoSources)))
	s.mux.HandleFunc("POST /v1/info-sources/crawl", s.requireAuth(s.requireUserRole(s.handleCrawlInfoSources)))
	s.mux.HandleFunc("GET /v1/dlq", s.requireAuth(s.requireOperator(s.handleListDLQ)))
	s.mux.HandleFunc("POST /v1/dlq/{seq}/replay", s.requireAuth(s.requireOperator(s.handleReplayDLQ)))
	s.mux.HandleFunc("POST /v1/maintenance/housekeep", s.requireAuth(s.requireOperator(s.handleRunHousekeep)))
	s.mux.HandleFunc("GET /v1/tasks/ack/candidates", s.requireAuth(s.requireUserRole(s.handleTaskAckCandidates)))
	s.mux.HandleFunc("GET /v1/tasks", s.requireAuth(s.handleListTasks))
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.requireAuth(s.handleGetTask))
	s.mux.HandleFunc("POST /v1/tasks/{id}/ack", s.requireAuth(s.requireUserRole(s.handleAckTask)))

	// Thin private API for B-owned shared long-term memory and A-device outbox events (D16/M1).
	s.mux.HandleFunc("POST /v1/memory/mutations", s.requireAuth(s.requireUserRole(s.handlePostMemoryMutation)))
	s.mux.HandleFunc("GET /v1/memory/candidates", s.requireAuth(s.requireUserRole(s.handleMemoryCandidates)))
	s.mux.HandleFunc("GET /v1/memory/embeddings", s.requireAuth(s.requireUserRole(s.handleMemoryEmbeddings)))
	s.mux.HandleFunc("PUT /v1/memory/embeddings/settings", s.requireAuth(s.requireUserRole(s.handleMemoryEmbeddings)))
	s.mux.HandleFunc("POST /v1/memory/embeddings/reindex", s.requireAuth(s.requireUserRole(s.handleMemoryEmbeddings)))
	s.mux.HandleFunc("POST /v1/memory/candidates/{id}/approve", s.requireAuth(s.requireUserRole(s.handleMemoryCandidateDecision)))
	s.mux.HandleFunc("POST /v1/memory/candidates/{id}/dismiss", s.requireAuth(s.requireUserRole(s.handleMemoryCandidateDecision)))
	s.mux.HandleFunc("GET /v1/memory/claims/{id}", s.requireAuth(s.requireUserRole(s.handleGetMemoryClaim)))
	s.mux.HandleFunc("GET /v1/memory/claims/{id}/revisions", s.requireAuth(s.requireUserRole(s.handleListMemoryRevisions)))
	s.mux.HandleFunc("GET /v1/memory/sync", s.requireAuth(s.requireUserRole(s.handleSyncMemory)))
	s.mux.HandleFunc("GET /v1/memory/conflicts", s.requireAuth(s.requireUserRole(s.handleListMemoryConflicts)))
	s.mux.HandleFunc("POST /v1/memory/retrieve", s.requireAuth(s.requireUserRole(s.handleRetrieveMemory)))
	s.mux.HandleFunc("GET /v1/memory/audits", s.requireAuth(s.requireUserRole(s.handleListMemoryAudits)))
	s.mux.HandleFunc("GET /v1/memory/tags", s.requireAuth(s.requireUserRole(s.handleListMemoryTags)))
	s.mux.HandleFunc("POST /v1/memory/tags", s.requireAuth(s.requireUserRole(s.handleCreateMemoryTag)))
	s.mux.HandleFunc("PUT /v1/memory/tags/{tag_id}", s.requireAuth(s.requireUserRole(s.handleUpdateMemoryTag)))
	s.mux.HandleFunc("POST /v1/memory/tags/{tag_id}/merge", s.requireAuth(s.requireUserRole(s.handleMergeMemoryTag)))
	s.mux.HandleFunc("DELETE /v1/memory/tags/{tag_id}", s.requireAuth(s.requireUserRole(s.handleDeleteMemoryTag)))
	s.mux.HandleFunc("GET /v1/devices/{device_id}/outbox", s.requireAuth(s.handlePullDeviceOutbox))
	s.mux.HandleFunc("POST /v1/devices/{device_id}/outbox/{seq}/ack", s.requireAuth(s.handleAckDeviceOutbox))
	s.mux.HandleFunc("GET /v1/snapshot", s.requireAuth(s.handleSnapshotRead))
	s.mux.HandleFunc("GET /v1/memory/snapshot", s.requireAuth(s.handleSnapshotRead))
	s.mux.HandleFunc("POST /v1/snapshot/compile", s.requireAuth(s.handleSnapshotCompile))
	s.mux.HandleFunc("GET /v1/snapshot/aspect-proposals", s.requireAuth(s.handleSnapshotProposals))
	s.mux.HandleFunc("POST /v1/snapshot/aspect-proposals/{id}", s.requireAuth(s.handleSnapshotAspectDecision))
	s.mux.HandleFunc("POST /v1/snapshot/slots/{id}/decision", s.requireAuth(s.handleSnapshotSlotDecision))
	s.mux.HandleFunc("POST /v1/snapshot/rollback", s.requireAuth(s.handleSnapshotRollback))
	s.mux.HandleFunc("GET /v1/snapshot/digests", s.requireAuth(s.handleSnapshotDigests))
	s.mux.HandleFunc("POST /v1/snapshot/digests/publish", s.requireAuth(s.handleSnapshotPublishDigest))
	s.mux.HandleFunc("POST /v1/turns/{id}/manifest", s.requireAuth(s.handleSnapshotManifest))
	s.mux.HandleFunc("GET /v1/turns/{id}/trace", s.requireAuth(s.requireUserRole(s.handleSnapshotTrace)))
	s.registerHandoffRoutes()
	s.registerA2ARoomRoutes()
	return s
}

// DeviceTracker returns the server's live authenticated device activity tracker.
func (s *Server) DeviceTracker() *DeviceActivityTracker {
	return s.deviceTracker
}

func (s *Server) SetHandoffReconciler(r DaguReconciler) { s.reconciler = r }

// SetControlTowerCapabilities registers a read-only provider of configured runtime
// capability descriptors (for example, configured GitHub fallback operations) so fresh
// installations populate the Control Tower permission selector without writing to storage.
func (s *Server) SetControlTowerCapabilities(fn func() []CapabilityPrivilege) {
	s.personaMu.Lock()
	s.controlTowerCapsFn = fn
	s.personaMu.Unlock()
}

// SetPersonaStore binds the server's private base persona file path, its owning OwnerID,
// and an optional live reload callback (used exclusively by the Lane 1 interactive model client).
func (s *Server) SetPersonaStore(path, ownerID string, onUpdate func(string)) {
	s.personaMu.Lock()
	s.personaPath = strings.TrimSpace(path)
	s.personaOwnerID = strings.TrimSpace(ownerID)
	s.personaOnUpdate = onUpdate
	s.personaMu.Unlock()
}

// SetPersonaDocUpdateHook attaches an optional live reload callback receiving the full
// saved PersonaDocument (including UpdatedAt) after PUT /v1/persona/base or template apply.
func (s *Server) SetPersonaDocUpdateHook(onUpdate func(PersonaDocument)) {
	s.personaMu.Lock()
	s.personaOnDocUpdate = onUpdate
	s.personaMu.Unlock()
}

func (s *Server) SetOwnerProfileStore(store *OwnerProfileStore, ownerID string) {
	s.personaMu.Lock()
	s.ownerProfileStore = store
	s.ownerProfileOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) ownerProfileAccess(w http.ResponseWriter, r *http.Request) (*OwnerProfileStore, string, bool) {
	s.personaMu.Lock()
	store, owner := s.ownerProfileStore, s.ownerProfileOwnerID
	s.personaMu.Unlock()
	if store == nil || owner == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "unavailable", "error": "owner profile unavailable"})
		return nil, "", false
	}
	if identity, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound && (identity.Role != "user" || identity.OwnerID != owner) {
		writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "owner profile access restricted to owning principal"})
		return nil, "", false
	}
	return store, owner, true
}

func (s *Server) handleGetOwnerProfile(w http.ResponseWriter, r *http.Request) {
	store, owner, ok := s.ownerProfileAccess(w, r)
	if !ok {
		return
	}
	profile, err := store.Get(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to read owner profile"})
		return
	}
	writeJSON(w, http.StatusOK, profile)
}

func (s *Server) handlePutOwnerProfile(w http.ResponseWriter, r *http.Request) {
	store, owner, ok := s.ownerProfileAccess(w, r)
	if !ok {
		return
	}
	var request struct {
		DisplayName     string `json:"display_name"`
		ProfileMarkdown string `json:"profile_markdown"`
		ExpectedVersion int    `json:"expected_version"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 10<<10))
	if err := decoder.Decode(&request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid owner profile JSON payload"})
		return
	}
	if request.ExpectedVersion < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "expected_version must be non-negative"})
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid owner profile JSON payload"})
		return
	}
	profile, err := store.Save(r.Context(), owner, request.DisplayName, request.ProfileMarkdown, request.ExpectedVersion)
	switch {
	case errors.Is(err, ErrOwnerProfileConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"code": "version_conflict", "error": err.Error()})
	case errors.Is(err, ErrOwnerProfileInvalid), errors.Is(err, ErrOwnerProfileSecret), errors.Is(err, ErrOwnerProfileSafety):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to save owner profile"})
	default:
		writeJSON(w, http.StatusOK, profile)
	}
}

// SetWebReplyFeed attaches the durable feed for reply.web outbox deliveries.
func (s *Server) SetWebReplyFeed(feed *WebReplyFeed) {
	s.personaMu.Lock()
	s.webReplies = feed
	s.personaMu.Unlock()
}

// SetTaskAckStore attaches the durable acknowledgement store for dismissed terminal tasks.
func (s *Server) SetTaskAckStore(acks *TaskAckStore) {
	s.personaMu.Lock()
	s.taskAcks = acks
	s.personaMu.Unlock()
}

// SetGitHubWebhook mounts the HMAC-SHA256-verified GitHub webhook handler at
// POST /v1/ingress/webhook/github. When unset, the route fails closed with 503.
func (s *Server) SetGitHubWebhook(h http.Handler) {
	s.personaMu.Lock()
	s.githubWebhook = h
	s.personaMu.Unlock()
}

func (s *Server) handleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	h := s.githubWebhook
	s.personaMu.Unlock()
	if h == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "webhook_disabled", "error": "github webhook ingress is not configured"})
		return
	}
	h.ServeHTTP(w, r)
}

// SetHousekeepRunner attaches an operator-triggered database retention & vacuum runner.
func (s *Server) SetHousekeepRunner(fn func(ctx context.Context, dryRun bool) (HousekeepReport, error)) {
	s.personaMu.Lock()
	s.housekeepRunner = fn
	s.personaMu.Unlock()
}

func (s *Server) handleRunHousekeep(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	runner := s.housekeepRunner
	s.personaMu.Unlock()
	if runner == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "housekeep_unavailable", "error": "database housekeeping is not configured (in-memory store)"})
		return
	}
	dryRun := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("dry_run")), "true")
	rep, err := runner(r.Context(), dryRun)
	if err != nil {
		s.logger.Error("database housekeeping failed", "dry_run", dryRun, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "housekeep_failed", "error": "database housekeeping failed"})
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// SetCapabilityRegistry binds the runtime capability/tool catalog for GET /v1/capabilities.
func (s *Server) SetCapabilityRegistry(reg *CapabilityRegistry, ownerID string) {
	s.personaMu.Lock()
	s.capabilityRegistry = reg
	s.capabilityOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) handleListCapabilities(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	reg := s.capabilityRegistry
	ownerID := s.capabilityOwnerID
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if reg == nil {
		reg = NewCapabilityRegistry(nil)
	}
	cctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	writeJSON(w, http.StatusOK, reg.Snapshot(cctx))
}

// SetDeviceStatusProvider binds the live fleet status provider and single owning principal for GET /v1/devices.
func (s *Server) SetDeviceStatusProvider(provider DeviceStatusProvider, ownerID string) {
	s.personaMu.Lock()
	s.deviceStatusProvider = provider
	s.deviceStatusOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) handleListDevices(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	provider := s.deviceStatusProvider
	ownerID := s.deviceStatusOwnerID
	if s.profiles != nil && s.profiles.owner != "" {
		ownerID = s.profiles.owner
	}
	s.personaMu.Unlock()
	if _, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); !bound && len(s.deviceTokens) != 0 {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "device access requires owning principal"})
		return
	}
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	snap, err := s.liveDeviceFleet(r.Context(), provider, ownerID)
	if err != nil {
		s.logger.Error("list devices failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to load device fleet status"})
		return
	}
	s.mergeDeviceProfiles(&snap)
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) liveDeviceFleet(ctx context.Context, provider DeviceStatusProvider, ownerID string) (DeviceFleetSnapshot, error) {
	if provider == nil {
		pqStore, _ := s.store.(PriorityQueueStore)
		return BuildDeviceFleetSnapshot(ctx, pqStore, DeviceFleetConfig{Tracker: s.deviceTracker, OwnerID: ownerID}, s.clock().UTC())
	}
	dctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return provider(dctx)
}

// SetCockpit binds the owner-only Infra Cockpit probe and allowlisted log tail configuration.
func (s *Server) SetCockpit(cfg CockpitConfig, ownerID string, redactionSecrets []string) {
	s.personaMu.Lock()
	s.cockpitCfg = cfg
	s.cockpitOwnerID = strings.TrimSpace(ownerID)
	s.cockpitSecrets = append([]string(nil), redactionSecrets...)
	s.personaMu.Unlock()
}

// SetComponentLogStore attaches the opt-in centralized component log store.
func (s *Server) SetComponentLogStore(store *ComponentLogStore) {
	s.personaMu.Lock()
	s.componentLogs = store
	s.personaMu.Unlock()
}

// UpdateCockpitRuntime hot-reloads safe Cockpit fields while preserving the server-only log_dir.
func (s *Server) UpdateCockpitRuntime(next CockpitConfig) {
	s.personaMu.Lock()
	if s.cockpitCfg.Enabled {
		logDir := s.cockpitCfg.LogDir
		next.Enabled = true
		next.LogDir = logDir
		s.cockpitCfg = next
	}
	s.personaMu.Unlock()
}

// CurrentCockpitConfigAndSecrets returns a snapshot of the live Cockpit log config and all
// active redaction secrets (static config secrets, GitHub rotated tokens, and runtime secrets).
func (s *Server) CurrentCockpitConfigAndSecrets() (CockpitConfig, []string) {
	s.personaMu.Lock()
	cfg := s.cockpitCfg
	cfg.LogFiles = cloneStringMap(cfg.LogFiles)
	secrets := append([]string(nil), s.cockpitSecrets...)
	if s.githubCredential != nil {
		for _, tok := range s.githubCredential() {
			if tok != "" {
				secrets = append(secrets, tok)
			}
		}
	}
	if s.runtimeSettings != nil && s.runtimeSettings.secrets != nil {
		for _, tok := range s.runtimeSettings.secrets.RedactionSecrets() {
			if tok != "" {
				secrets = append(secrets, tok)
			}
		}
	}
	s.personaMu.Unlock()
	return cfg, secrets
}

func (s *Server) handleCockpitOverview(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	cfg := s.cockpitCfg
	ownerID := s.cockpitOwnerID
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if !cfg.Enabled {
		writeJSON(w, http.StatusOK, CockpitOverview{Enabled: false, Services: []CockpitServiceStatus{}, AllowedLogs: []string{}, AllowedDAGs: []string{}, CheckedAt: s.clock().UTC()})
		return
	}
	ov := ProbeCockpitOverview(r.Context(), cfg, nil)
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleCockpitLogs(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	cfg := s.cockpitCfg
	ownerID := s.cockpitOwnerID
	secrets := append([]string(nil), s.cockpitSecrets...)
	if s.githubCredential != nil {
		for _, tok := range s.githubCredential() {
			if tok != "" {
				secrets = append(secrets, tok)
			}
		}
	}
	if s.runtimeSettings != nil && s.runtimeSettings.secrets != nil {
		for _, tok := range s.runtimeSettings.secrets.RedactionSecrets() {
			if tok != "" {
				secrets = append(secrets, tok)
			}
		}
	}
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if !cfg.Enabled {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "cockpit_disabled", "error": "cockpit log viewer is not enabled"})
		return
	}
	svc := strings.TrimSpace(r.URL.Query().Get("service"))
	lines := int(parseQueryInt64(r.URL.Query().Get("lines"), defaultCockpitLogLines))
	tail, err := ReadCockpitLogTail(cfg.LogDir, cfg.LogFiles, svc, lines, secrets)
	if err != nil {
		if errors.Is(err, ErrInvalidMutation) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
			return
		}
		s.logger.Error("read cockpit log failed", "service", svc, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to read service log"})
		return
	}
	writeJSON(w, http.StatusOK, tail)
}

func (s *Server) handleIngestComponentLogs(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	ownerID := s.cockpitOwnerID
	logStore := s.componentLogs
	s.personaMu.Unlock()

	deviceID := strings.TrimSpace(r.PathValue("device_id"))
	var ownerCheck *string
	if ownerID != "" {
		o := ownerID
		ownerCheck = &o
	}
	if !enforceDeviceIdentity(w, r, ownerCheck, &deviceID) {
		return
	}
	if deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "device_id is required"})
		return
	}

	cfg, secrets := s.CurrentCockpitConfigAndSecrets()
	if !cfg.LogIngest.Enabled {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "log_ingest_disabled", "error": "central component log ingestion is disabled (opt-in)"})
		return
	}
	if logStore == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "log_store_unavailable", "error": "component log store is not configured"})
		return
	}

	normCfg := cfg.LogIngest.Normalized()
	now := s.clock().UTC()
	if !s.logLimiter.Allow(deviceID, normCfg.MaxRequestsPerMinute, now) {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"code": "rate_limited", "error": "device log ingest rate limit exceeded"})
		return
	}

	var req ComponentLogIngestRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxComponentLogBodyBytes))
	if err := decoder.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid log ingest JSON payload"})
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "unexpected trailing content in log ingest payload"})
		return
	}

	resp, err := logStore.IngestBatch(r.Context(), deviceID, req.Entries, normCfg, secrets, now)
	if err != nil {
		if errors.Is(err, ErrInvalidMutation) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
			return
		}
		s.logger.Error("ingest component logs failed", "device_id", deviceID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to store component logs"})
		return
	}
	s.deviceTracker.RecordSeen(deviceID, now)
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleCockpitLogSources(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	cfg := s.cockpitCfg
	ownerID := s.cockpitOwnerID
	logStore := s.componentLogs
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if !cfg.Enabled {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "cockpit_disabled", "error": "cockpit log viewer is not enabled"})
		return
	}
	now := s.clock().UTC()
	sources := []ComponentLogSource{}
	if logStore != nil {
		rawSources, err := logStore.ListSources(r.Context())
		if err != nil {
			s.logger.Error("list component log sources failed", "error", err.Error())
			writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to list component log sources"})
			return
		}
		sources = EnrichComponentLogSources(rawSources, s.deviceTracker, now)
	}
	allowedFiles := effectiveCockpitLogFiles(cfg.LogFiles)
	legacyServices := make([]string, 0, len(allowedFiles))
	for k := range allowedFiles {
		legacyServices = append(legacyServices, k)
	}
	sort.Strings(legacyServices)
	normCfg := cfg.LogIngest.Normalized()
	writeJSON(w, http.StatusOK, ComponentLogSourcesResponse{
		IngestEnabled:       cfg.LogIngest.Enabled,
		MinLevel:            normCfg.MinLevel,
		RetentionDays:       normCfg.RetentionDays,
		MaxEntriesPerSource: normCfg.MaxEntriesPerSource,
		Sources:             sources,
		LegacyServices:      legacyServices,
		CheckedAt:           now,
	})
}

func (s *Server) handleCockpitLogQuery(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	cfg := s.cockpitCfg
	ownerID := s.cockpitOwnerID
	logStore := s.componentLogs
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if !cfg.Enabled {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "cockpit_disabled", "error": "cockpit log viewer is not enabled"})
		return
	}
	q := r.URL.Query()
	now := s.clock().UTC()
	since, err := ParseLogSinceParam(q.Get("since"), now)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		return
	}
	until, err := ParseLogSinceParam(q.Get("until"), now)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		return
	}
	levelRaw := strings.TrimSpace(q.Get("level"))
	exactLevel := false
	if strings.HasPrefix(levelRaw, "=") {
		exactLevel = true
		levelRaw = strings.TrimPrefix(levelRaw, "=")
	}
	filter := ComponentLogQueryFilter{
		DeviceID:   strings.TrimSpace(q.Get("device_id")),
		Component:  strings.TrimSpace(q.Get("component")),
		Level:      levelRaw,
		ExactLevel: exactLevel,
		Query:      strings.TrimSpace(q.Get("q")),
		Since:      since,
		Until:      until,
		BeforeID:   parseQueryInt64(q.Get("before_id"), 0),
		Limit:      int(parseQueryInt64(q.Get("limit"), defaultComponentLogLimit)),
	}
	entries := []ComponentLogEntry{}
	var nextBeforeID int64
	hasMore := false
	var devStatus string
	var lastLogAt *time.Time
	if logStore != nil {
		entries, nextBeforeID, hasMore, err = logStore.Query(r.Context(), filter)
		if err != nil {
			s.logger.Error("query component logs failed", "error", err.Error())
			writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to query component logs"})
			return
		}
		if filter.DeviceID != "" && !strings.EqualFold(filter.DeviceID, "all") {
			if rawSources, serr := logStore.ListSources(r.Context()); serr == nil {
				enriched := EnrichComponentLogSources(rawSources, s.deviceTracker, now)
				for _, src := range enriched {
					if src.DeviceID != filter.DeviceID {
						continue
					}
					if filter.Component != "" && !strings.EqualFold(filter.Component, "all") && src.Component != strings.ToLower(filter.Component) {
						continue
					}
					devStatus = src.DeviceStatus
					if !src.LastLogAt.IsZero() && (lastLogAt == nil || src.LastLogAt.After(*lastLogAt)) {
						t := src.LastLogAt
						lastLogAt = &t
					}
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, ComponentLogQueryResponse{
		IngestEnabled: cfg.LogIngest.Enabled,
		DeviceID:      filter.DeviceID,
		Component:     filter.Component,
		DeviceStatus:  devStatus,
		LastLogAt:     lastLogAt,
		Entries:       entries,
		NextBeforeID:  nextBeforeID,
		HasMore:       hasMore,
	})
}

func (s *Server) handleListWebReplies(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	feed := s.webReplies
	defaultOwner := nonEmptyOr(strings.TrimSpace(s.personaOwnerID), strings.TrimSpace(s.cockpitOwnerID))
	s.personaMu.Unlock()
	if feed == nil {
		writeJSON(w, http.StatusOK, map[string]any{"replies": []WebReply{}})
		return
	}
	ownerID := defaultOwner
	deviceID := ""
	if id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		ownerID = strings.TrimSpace(id.OwnerID)
		deviceID = id.DeviceID
	}
	limit := int(parseQueryInt64(r.URL.Query().Get("limit"), 50))
	writeJSON(w, http.StatusOK, map[string]any{"replies": feed.ListForOwner(ownerID, deviceID, limit)})
}

func (s *Server) handleAckWebReply(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	feed := s.webReplies
	defaultOwner := nonEmptyOr(strings.TrimSpace(s.personaOwnerID), strings.TrimSpace(s.cockpitOwnerID))
	s.personaMu.Unlock()
	if feed == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": "web reply feed unavailable"})
		return
	}
	actionID := strings.TrimSpace(r.PathValue("id"))
	ownerID := defaultOwner
	deviceID := ""
	if id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		ownerID = strings.TrimSpace(id.OwnerID)
		deviceID = id.DeviceID
	}
	if err := feed.AckForOwner(actionID, ownerID, deviceID); err != nil {
		switch {
		case errors.Is(err, ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": "reply not found"})
		case strings.Contains(err.Error(), "different device") || strings.Contains(err.Error(), "different owner"):
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to acknowledge reply"})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"acked": true, "action_id": actionID})
}

func (s *Server) authorizePersonaOwner(w http.ResponseWriter, r *http.Request, ownerID string) bool {
	if id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		if ownerID == "" || id.OwnerID != ownerID {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "persona access restricted to owning principal"})
			return false
		}
	}
	return true
}

func (s *Server) handleGetPersonaBase(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	path := s.personaPath
	ownerID := s.personaOwnerID
	s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, ownerID) {
		return
	}
	if path == "" {
		writeJSON(w, http.StatusOK, PersonaDocument{Editable: false})
		return
	}
	doc, err := ReadPrivatePersonaDoc(path)
	if err != nil {
		s.logger.Error("read private persona failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to read persona base file"})
		return
	}
	writeJSON(w, http.StatusOK, doc)
}

func (s *Server) handlePutPersonaBase(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	if !s.authorizePersonaOwner(w, r, s.personaOwnerID) {
		return
	}
	if s.personaPath == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "persona_not_configured", "error": ErrPersonaNotConfigured.Error()})
		return
	}
	var req struct {
		Content        *string `json:"content"`
		ExpectedSHA256 string  `json:"expected_sha256"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid persona JSON payload"})
		return
	}
	if req.Content == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "content field is required"})
		return
	}
	s.savePersonaBase(w, *req.Content, req.ExpectedSHA256)
}

// Caller holds personaMu across the write and live reload.
func (s *Server) savePersonaBase(w http.ResponseWriter, content, expectedSHA256 string) {
	doc, err := SavePrivatePersona(s.personaPath, content, expectedSHA256)
	if err != nil {
		switch {
		case errors.Is(err, ErrPersonaConflict):
			writeJSON(w, http.StatusConflict, map[string]string{"code": "persona_conflict", "error": err.Error()})
		case errors.Is(err, ErrPersonaInvalid):
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		default:
			s.logger.Error("save private persona failed", "error", err.Error())
			writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to save persona base file"})
		}
		return
	}
	if s.personaOnUpdate != nil {
		s.personaOnUpdate(doc.Content)
	}
	if s.personaOnDocUpdate != nil {
		s.personaOnDocUpdate(doc)
	}
	s.logger.Info("private base persona updated", "bytes", doc.Bytes, "sha256", doc.SHA256[:12])
	writeJSON(w, http.StatusOK, doc)
}

func (s *Server) handlePostChannelIngress(w http.ResponseWriter, r *http.Request) {
	pq, ok := s.store.(PriorityQueueStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "priority queue ingress is not supported by this store"})
		return
	}
	var msg contracts.ChannelMessage
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&msg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid channel message JSON"})
		return
	}
	// When authenticated with a user device token (e.g. companiond), bind provider, account,
	// principal, and reply destination to the authenticated credential so a device cannot spoof
	// another principal or redirect replies to another channel.
	if id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		if msg.EventKind != "" && msg.EventKind != contracts.EventMessage && msg.EventKind != contracts.EventApproval {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "device token may only submit message or approval events"})
			return
		}
		msg.Provider = "web"
		msg.AccountID = id.DeviceID
		msg.PrincipalID = id.OwnerID
		msg.IsDirect = true
		msg.ReplyTarget = &contracts.ReplyTarget{Channel: "web", Address: id.DeviceID}
		prefix := "web:" + id.DeviceID + ":"
		if !strings.HasPrefix(strings.TrimSpace(msg.ConversationID), prefix) {
			msg.ConversationID = prefix + id.OwnerID
		}
	}
	agg, err := NewMessageAggregator(pq)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	agg.SetClock(s.clock)
	res, err := agg.Ingest(r.Context(), msg)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	status := http.StatusOK
	if res.Inserted {
		status = http.StatusAccepted
	}
	writeJSON(w, status, res)
}

func (s *Server) handleListDLQ(w http.ResponseWriter, r *http.Request) {
	pq, ok := s.store.(PriorityQueueStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "dead-letter queue is not supported by this store"})
		return
	}
	limit := int(parseQueryInt64(r.URL.Query().Get("limit"), 50))
	items, err := pq.ListDeadLetterSignals(r.Context(), limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"signals": items})
}

func (s *Server) handleReplayDLQ(w http.ResponseWriter, r *http.Request) {
	pq, ok := s.store.(PriorityQueueStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "dead-letter queue is not supported by this store"})
		return
	}
	seq, err := strconv.ParseInt(strings.TrimSpace(r.PathValue("seq")), 10, 64)
	if err != nil || seq <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid signal seq"})
		return
	}
	if err := pq.ReplayDeadLetterSignal(r.Context(), seq, s.clock()); err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "dead-letter signal not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replayed": true, "seq": seq})
}

func (s *Server) SetClock(fn func() time.Time) {
	if fn == nil {
		s.clock = time.Now
		return
	}
	s.clock = fn
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) requireAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.authToken == "" && len(s.deviceTokens) == 0 {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "server auth token not configured"})
			return
		}
		header := r.Header.Get("Authorization")
		if !strings.HasPrefix(header, "Bearer ") {
			s.logger.Warn("rejected unauthorized request", "path", r.URL.Path)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing bearer token"})
			return
		}
		provided := strings.TrimPrefix(header, "Bearer ")
		matched := false
		var identity DeviceIdentity
		for token, candidate := range s.deviceTokens {
			if subtle.ConstantTimeCompare([]byte(provided), []byte(token)) == 1 {
				matched = true
				identity = candidate
			}
		}
		legacyMatched := false
		if s.authToken != "" {
			legacyMatched = subtle.ConstantTimeCompare([]byte(provided), []byte(s.authToken)) == 1
		}
		if !matched && !legacyMatched {
			s.logger.Warn("rejected invalid bearer token", "path", r.URL.Path)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid bearer token"})
			return
		}
		if matched {
			if identity.Role == "" {
				identity.Role = "user"
			}
			s.deviceTracker.RecordSeen(identity.DeviceID, s.clock())
			ctx := context.WithValue(r.Context(), authIdentityKey{}, identity)
			if identity.Role != "user" {
				ctx = WithDomain(ctx, contracts.DomainOps)
			}
			r = r.WithContext(ctx)
		}
		next(w, r)
	}
}

func (s *Server) requireUserRole(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !legacyUserRole(w, r) {
			return
		}
		next(w, r)
	}
}

// requireOperator restricts sensitive operational endpoints (e.g. DLQ inspection and replay)
// strictly to the primary operator authToken, rejecting all device tokens (user/worker/verifier).
func (s *Server) requireOperator(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "operator privilege required"})
			return
		}
		next(w, r)
	}
}

func (s *Server) snapshotStore(w http.ResponseWriter) (SnapshotStore, bool) {
	ss, ok := s.ledger.(SnapshotStore)
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"code": "snapshot_unavailable", "error": "snapshot store unavailable"})
	}
	return ss, ok
}

func requestRole(r *http.Request) string {
	id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if !bound {
		return ""
	}
	if id.Role == "" {
		return "user"
	}
	return id.Role
}

func requireRole(w http.ResponseWriter, r *http.Request, allowed ...string) bool {
	role := requestRole(r)
	if role == "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "explicit device role binding required"})
		return false
	}
	for _, candidate := range allowed {
		if role == candidate {
			return true
		}
	}
	writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "device role is not authorized"})
	return false
}

func (s *Server) snapshotError(w http.ResponseWriter, err error) {
	var epochErr *LedgerEpochMismatchError
	switch {
	case errors.Is(err, ErrSnapshotInvalid), errors.Is(err, ErrInvalidMutation):
		writeJSON(w, 400, map[string]string{"code": "invalid_request", "error": err.Error()})
	case errors.As(err, &epochErr), errors.Is(err, ErrLedgerEpochMismatch):
		current := ""
		if epochErr != nil {
			current = epochErr.Current
		}
		writeJSON(w, 409, map[string]string{"code": "ledger_epoch_mismatch", "error": "ledger epoch changed", "ledger_epoch": current})
	case errors.Is(err, ErrSnapshotVersionMismatch):
		writeJSON(w, 409, map[string]string{"code": "snapshot_version_mismatch", "error": err.Error()})
	case errors.Is(err, ErrManifestConflict):
		writeJSON(w, 409, map[string]string{"code": "manifest_conflict", "error": err.Error()})
	case errors.Is(err, ErrIdempotencyMismatch):
		writeJSON(w, 422, map[string]string{"code": "idempotency_payload_mismatch", "error": err.Error()})
	case errors.Is(err, ErrSnapshotUnavailable):
		writeJSON(w, 503, map[string]string{"code": "snapshot_unavailable", "error": "snapshot store unavailable"})
	case errors.Is(err, ErrSnapshotNotFound), errors.Is(err, ErrNotFound):
		writeJSON(w, 404, map[string]string{"code": "not_found", "error": "resource not found"})
	default:
		s.logger.Error("snapshot request failed", "error", err.Error())
		writeJSON(w, 500, map[string]string{"code": "internal_error", "error": "internal error"})
	}
}

func decodeSnapshotBody(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(out); err != nil {
		writeJSON(w, 400, map[string]string{"code": "invalid_request", "error": "invalid JSON"})
		return false
	}
	return true
}

func (s *Server) handleSnapshotRead(w http.ResponseWriter, r *http.Request) {
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	id := contracts.Identity{OwnerID: q.Get("owner_id"), DeviceID: q.Get("device_id")}
	if !enforceDeviceIdentity(w, r, &id.OwnerID, &id.DeviceID) {
		return
	}
	aspect := contracts.AspectID(strings.TrimSpace(q.Get("aspect")))
	if aspect == "" {
		aspect = contracts.AspectID(strings.TrimSpace(q.Get("role")))
	}
	taskTags := NormalizeTaskTags(q["task_tags"])
	out, err := ss.ReadSnapshot(r.Context(), contracts.SnapshotQuery{Identity: id, Aspect: aspect, TaskTags: taskTags, Purpose: q.Get("purpose"), ModelRoute: q.Get("model_route")})
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotCompile(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "worker") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	var req contracts.CompileRequest
	if !decodeSnapshotBody(w, r, &req) {
		return
	}
	if !enforceDeviceIdentity(w, r, &req.OwnerID, &req.DeviceID) {
		return
	}
	out, err := ss.Compile(r.Context(), req)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotProposals(w http.ResponseWriter, r *http.Request) {
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	id := contracts.Identity{OwnerID: q.Get("owner_id"), DeviceID: q.Get("device_id")}
	if !enforceDeviceIdentity(w, r, &id.OwnerID, &id.DeviceID) {
		return
	}
	out, err := ss.ListProposals(r.Context(), id)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotAspectDecision(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "user") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	var req contracts.AspectDecision
	if !decodeSnapshotBody(w, r, &req) {
		return
	}
	req.ProposalID = r.PathValue("id")
	if !enforceDeviceIdentity(w, r, &req.Write.Identity.OwnerID, &req.Write.Identity.DeviceID) {
		return
	}
	out, err := ss.DecideAspect(r.Context(), req)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotSlotDecision(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "user") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	var req contracts.SlotDecision
	if !decodeSnapshotBody(w, r, &req) {
		return
	}
	req.SlotID = r.PathValue("id")
	if !enforceDeviceIdentity(w, r, &req.Write.Identity.OwnerID, &req.Write.Identity.DeviceID) {
		return
	}
	out, err := ss.DecideSlot(r.Context(), req)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotRollback(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "user") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	var req contracts.RollbackRequest
	if !decodeSnapshotBody(w, r, &req) {
		return
	}
	if !enforceDeviceIdentity(w, r, &req.Write.Identity.OwnerID, &req.Write.Identity.DeviceID) {
		return
	}
	out, err := ss.Rollback(r.Context(), req)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotDigests(w http.ResponseWriter, r *http.Request) {
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	id := contracts.Identity{OwnerID: q.Get("owner_id"), DeviceID: q.Get("device_id")}
	if !enforceDeviceIdentity(w, r, &id.OwnerID, &id.DeviceID) {
		return
	}
	out, err := ss.ListDigests(r.Context(), contracts.DigestQuery{Identity: id, AfterVersion: parseQueryInt64(q.Get("after_version"), 0)})
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotPublishDigest(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "worker", "dispatcher", "scheduler") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	pub, ok := ss.(interface {
		PublishSnapshotDigest(context.Context, string) (*contracts.SnapshotDigest, error)
	})
	if !ok {
		writeJSON(w, 501, map[string]string{"code": "not_implemented", "error": "snapshot digest publishing is not supported"})
		return
	}
	q := r.URL.Query()
	id := contracts.Identity{OwnerID: q.Get("owner_id"), DeviceID: q.Get("device_id")}
	if !enforceDeviceIdentity(w, r, &id.OwnerID, &id.DeviceID) {
		return
	}
	digest, err := pub.PublishSnapshotDigest(r.Context(), id.OwnerID)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	if digest == nil {
		writeJSON(w, 200, map[string]any{"published": false})
		return
	}
	writeJSON(w, 200, map[string]any{"published": true, "digest": digest})
}
func (s *Server) handleSnapshotManifest(w http.ResponseWriter, r *http.Request) {
	if !requireRole(w, r, "worker", "dispatcher") {
		return
	}
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	var req contracts.TurnContextManifest
	if !decodeSnapshotBody(w, r, &req) {
		return
	}
	if req.TurnID != "" && req.TurnID != r.PathValue("id") {
		writeJSON(w, 400, map[string]string{"code": "invalid_request", "error": "turn_id does not match path"})
		return
	}
	req.TurnID = r.PathValue("id")
	if !enforceDeviceIdentity(w, r, &req.OwnerID, &req.DeviceID) {
		return
	}
	out, err := ss.RecordManifest(r.Context(), req)
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}
func (s *Server) handleSnapshotTrace(w http.ResponseWriter, r *http.Request) {
	ss, ok := s.snapshotStore(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	id := contracts.Identity{OwnerID: q.Get("owner_id"), DeviceID: q.Get("device_id")}
	if !enforceDeviceIdentity(w, r, &id.OwnerID, &id.DeviceID) {
		return
	}
	out, err := ss.Trace(r.Context(), contracts.TurnTraceQuery{Identity: id, TurnID: r.PathValue("id"), LedgerEpoch: q.Get("ledger_epoch"), Passage: q.Get("passage")})
	if err != nil {
		s.snapshotError(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func enforceDeviceIdentity(w http.ResponseWriter, r *http.Request, ownerID, deviceID *string) bool {
	identity, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if !bound {
		return true
	}
	if ownerID != nil {
		*ownerID = strings.TrimSpace(*ownerID)
		if *ownerID != "" && *ownerID != identity.OwnerID {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "device_identity_mismatch", "error": "owner_id does not match authenticated device"})
			return false
		}
		if *ownerID == "" {
			*ownerID = identity.OwnerID
		}
	}
	if deviceID != nil {
		*deviceID = strings.TrimSpace(*deviceID)
		if *deviceID != "" && *deviceID != identity.DeviceID {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "device_identity_mismatch", "error": "device_id does not match authenticated device"})
			return false
		}
		if *deviceID == "" {
			*deviceID = identity.DeviceID
		}
	}
	return true
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handlePostSignal(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}

	var sig contracts.Signal
	if err := json.Unmarshal(body, &sig); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid signal JSON"})
		return
	}
	if strings.TrimSpace(sig.Source) == "" || strings.TrimSpace(sig.EventID) == "" || strings.TrimSpace(sig.Kind) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "source, event_id, and kind are required"})
		return
	}
	switch sig.Kind {
	case "consumer_result":
		_, err = decodeConsumerResult(sig.Payload)
	case "node.ready":
		_, err = decodeNodeReady(sig.Payload)
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if sig.SchemaVersion == "" {
		sig.SchemaVersion = "1"
	}
	if sig.EmittedAt.IsZero() {
		sig.EmittedAt = time.Now().UTC()
	}

	inserted, err := s.store.IngestSignal(r.Context(), sig)
	if err != nil {
		s.logger.Error("signal ingest failed", "source", sig.Source, "event_id", sig.EventID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to store signal"})
		return
	}

	s.logger.Info("signal received",
		"source", sig.Source,
		"event_id", sig.EventID,
		"kind", sig.Kind,
		"inserted", inserted,
	)

	if !inserted {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "duplicate",
			"inserted": false,
			"source":   sig.Source,
			"event_id": sig.EventID,
		})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":   "accepted",
		"inserted": true,
		"source":   sig.Source,
		"event_id": sig.EventID,
	})
}

func (s *Server) handleListTasks(w http.ResponseWriter, r *http.Request) {
	filter := TaskFilter{
		Status:          contracts.TaskStatus(strings.TrimSpace(r.URL.Query().Get("status"))),
		ExcludeTerminal: r.URL.Query().Get("exclude_terminal") == "true",
		Limit:           100,
	}
	tasks, err := s.store.ListTasks(r.Context(), filter)
	if err != nil {
		s.logger.Error("list tasks failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list tasks"})
		return
	}
	includeAcked := r.URL.Query().Get("include_acked") == "true"
	s.personaMu.Lock()
	acks := s.taskAcks
	s.personaMu.Unlock()
	if !includeAcked && acks != nil {
		filtered := make([]contracts.Task, 0, len(tasks))
		for _, task := range tasks {
			if acks.IsAcked(task.ID) {
				continue
			}
			filtered = append(filtered, task)
		}
		tasks = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) handleTaskAckCandidates(w http.ResponseWriter, r *http.Request) {
	const pageSize = 100
	candidates, err := s.store.ListTaskAckCandidateIDs(r.Context(), r.URL.Query().Get("after"), pageSize)
	if err != nil {
		s.logger.Error("list task ack candidates failed", "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list tasks"})
		return
	}
	s.personaMu.Lock()
	acks := s.taskAcks
	s.personaMu.Unlock()
	ids := make([]string, 0, len(candidates))
	for _, id := range candidates {
		if acks == nil || !acks.IsAcked(id) {
			ids = append(ids, id)
		}
	}
	next := ""
	if len(candidates) == pageSize {
		next = candidates[len(candidates)-1]
	}
	writeJSON(w, http.StatusOK, map[string]any{"ids": ids, "next": next})
}

func (s *Server) handleAckTask(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.PathValue("id"))
	if taskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "task id is required"})
		return
	}
	task, err := s.store.GetTask(r.Context(), taskID)
	if errors.Is(err, ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": "task not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to load task"})
		return
	}
	if task.Status != contracts.TaskCompleted && task.Status != contracts.TaskCancelled && task.Status != contracts.TaskFailed {
		writeJSON(w, http.StatusConflict, map[string]string{"code": "task_not_terminal", "error": "only completed, cancelled, or failed tasks can be acknowledged"})
		return
	}
	s.personaMu.Lock()
	acks := s.taskAcks
	if acks == nil {
		acks = NewTaskAckStore("")
		s.taskAcks = acks
	}
	s.personaMu.Unlock()
	if err := acks.Ack(taskID); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "failed to persist task acknowledgement"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"acked": true, "task_id": taskID})
}

func (s *Server) authorizeTaskAccess(w http.ResponseWriter, r *http.Request) bool {
	id, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity)
	if !bound {
		// Operator static auth_token has full control-plane access.
		return true
	}
	if id.Role != "" && id.Role != "user" && id.Role != "operator" {
		writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "device role is not authorized to inspect task traces"})
		return false
	}
	s.personaMu.Lock()
	ownerID := s.deviceStatusOwnerID
	if ownerID == "" {
		ownerID = s.cockpitOwnerID
	}
	s.personaMu.Unlock()
	if ownerID != "" && !strings.EqualFold(strings.TrimSpace(id.OwnerID), strings.TrimSpace(ownerID)) {
		writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "task trace access is restricted to the owning principal"})
		return false
	}
	if ownerID == "" && len(s.deviceTokens) > 1 {
		// Fail closed on multi-owner deployments when no single task owner is bound.
		owners := make(map[string]struct{})
		for _, tok := range s.deviceTokens {
			if tok.Role != "" && tok.Role != "user" {
				continue
			}
			if o := strings.ToLower(strings.TrimSpace(tok.OwnerID)); o != "" {
				owners[o] = struct{}{}
			}
		}
		if len(owners) > 1 {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "task trace access requires single-owner binding"})
			return false
		}
	}
	return true
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeTaskAccess(w, r) {
		return
	}
	taskID := r.PathValue("id")
	if strings.TrimSpace(taskID) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "task id is required"})
		return
	}
	task, err := s.store.GetTask(r.Context(), taskID)
	if errors.Is(err, ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	if err != nil {
		s.logger.Error("get task failed", "task_id", taskID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load task"})
		return
	}
	events, err := s.store.ListTaskEvents(r.Context(), taskID)
	if err != nil {
		s.logger.Error("list task events failed", "task_id", taskID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load task events"})
		return
	}
	outbox, err := s.store.ListOutboxByTask(r.Context(), taskID)
	if err != nil {
		s.logger.Error("list task outbox failed", "task_id", taskID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load task outbox"})
		return
	}
	writeJSON(w, http.StatusOK, TaskDetail{
		Task:   *task,
		Events: events,
		Outbox: outbox,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *Server) handlePostMemoryMutation(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}
	var req contracts.MemoryMutationRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid mutation JSON"})
		return
	}
	if !enforceDeviceIdentity(w, r, &req.OwnerID, &req.DeviceID) {
		return
	}

	receipt, err := s.ledger.ApplyMutation(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, ErrLedgerEpochMismatch):
			var epochErr *LedgerEpochMismatchError
			errors.As(err, &epochErr)
			writeJSON(w, http.StatusConflict, map[string]string{"code": "ledger_epoch_mismatch", "error": "ledger epoch changed", "ledger_epoch": epochErr.Current})
		case errors.Is(err, ErrEditConflict):
			s.logger.Warn("memory edit conflict", "owner_id", req.OwnerID, "memory_id", req.MemoryID, "device_id", req.DeviceID, "conflict_id", receipt.ConflictID)
			writeJSON(w, http.StatusConflict, receipt)
		case errors.Is(err, ErrIdempotencyMismatch):
			s.logger.Warn("memory idempotency payload mismatch", "device_id", req.DeviceID, "client_mutation_id", req.ClientMutationID)
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"code": "idempotency_payload_mismatch", "error": err.Error()})
		case errors.Is(err, ErrMemoryForgotten):
			writeJSON(w, http.StatusGone, map[string]string{"code": "memory_forgotten", "error": err.Error()})
		case errors.Is(err, ErrInvalidMutation), errors.Is(err, ErrSecretProhibited):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		case errors.Is(err, ErrNotFound), errors.Is(err, ErrConflictNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		default:
			s.logger.Error("memory mutation failed", "owner_id", req.OwnerID, "device_id", req.DeviceID, "error", err.Error())
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to apply memory mutation"})
		}
		return
	}

	s.logger.Info("memory mutation applied",
		"owner_id", req.OwnerID,
		"device_id", receipt.DeviceID,
		"memory_id", receipt.MemoryID,
		"server_revision", receipt.ServerRevision,
		"status", receipt.Status,
		"replayed", receipt.Replayed,
	)

	status := http.StatusCreated
	if receipt.Replayed {
		status = http.StatusOK
	}
	writeJSON(w, status, receipt)
}

func (s *Server) handleGetMemoryClaim(w http.ResponseWriter, r *http.Request) {
	memoryID := strings.TrimSpace(r.PathValue("id"))
	ownerID := strings.TrimSpace(r.URL.Query().Get("owner_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, nil) {
		return
	}
	if memoryID == "" || ownerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "memory id and owner_id are required"})
		return
	}
	claim, err := s.ledger.GetClaim(r.Context(), ownerID, memoryID)
	if errors.Is(err, ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "memory claim not found"})
		return
	}
	if err != nil {
		s.logger.Error("get memory claim failed", "memory_id", memoryID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load memory claim"})
		return
	}
	writeJSON(w, http.StatusOK, claim)
}

func (s *Server) handleListMemoryRevisions(w http.ResponseWriter, r *http.Request) {
	memoryID := strings.TrimSpace(r.PathValue("id"))
	ownerID := strings.TrimSpace(r.URL.Query().Get("owner_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, nil) {
		return
	}
	if memoryID == "" || ownerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "memory id and owner_id are required"})
		return
	}
	revs, err := s.ledger.ListRevisions(r.Context(), ownerID, memoryID)
	if errors.Is(err, ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "memory revisions not found"})
		return
	}
	if err != nil {
		s.logger.Error("list memory revisions failed", "memory_id", memoryID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to load memory revisions"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"memory_id": memoryID, "revisions": revs})
}

func (s *Server) handleSyncMemory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ownerID := strings.TrimSpace(q.Get("owner_id"))
	deviceID := strings.TrimSpace(q.Get("device_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, &deviceID) {
		return
	}
	if ownerID == "" || deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "owner_id and device_id are required"})
		return
	}
	sinceRev := parseQueryInt64(q.Get("since_revision"), 0)
	limit := clampQueryLimit(q.Get("limit"), 100)
	advanceCursor := q.Get("advance_cursor") != "false"

	resp, err := s.ledger.SyncSince(r.Context(), ownerID, deviceID, sinceRev, limit, advanceCursor)
	if err != nil {
		if errors.Is(err, ErrInvalidMutation) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		s.logger.Error("memory sync failed", "owner_id", ownerID, "device_id", deviceID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to sync memory"})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListMemoryConflicts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ownerID := strings.TrimSpace(q.Get("owner_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, nil) {
		return
	}
	if ownerID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "owner_id is required"})
		return
	}
	status := strings.TrimSpace(q.Get("status"))
	conflicts, err := s.ledger.ListConflicts(r.Context(), ownerID, status)
	if err != nil {
		s.logger.Error("list conflicts failed", "owner_id", ownerID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list conflicts"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"conflicts": conflicts})
}

func (s *Server) handleRetrieveMemory(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}
	var req contracts.MemoryRetrieveRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid retrieve JSON"})
		return
	}
	if !enforceDeviceIdentity(w, r, &req.OwnerID, &req.DeviceID) {
		return
	}
	req.MaxItems = min(req.MaxItems, maxLedgerLimit)
	resp, err := s.ledger.Retrieve(r.Context(), req)
	if err != nil {
		if errors.Is(err, ErrInvalidMutation) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		s.logger.Error("retrieve memory failed", "owner_id", req.OwnerID, "request_id", req.RequestID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to retrieve memory"})
		return
	}
	s.logger.Info("memory retrieved",
		"owner_id", req.OwnerID,
		"request_id", req.RequestID,
		"model_route", req.ModelRoute,
		"audit_id", resp.AuditID,
		"supplied_count", len(resp.SuppliedRevisions),
		"excluded_count", resp.ExcludedCount,
	)
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListMemoryAudits(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ownerID := strings.TrimSpace(q.Get("owner_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, nil) {
		return
	}
	limit := clampQueryLimit(q.Get("limit"), 50)
	audits, err := s.ledger.ListRetrievalAudits(r.Context(), ownerID, limit)
	if err != nil {
		s.logger.Error("list memory audits failed", "owner_id", ownerID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list audits"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"audits": audits})
}

func (s *Server) handlePullDeviceOutbox(w http.ResponseWriter, r *http.Request) {
	if !legacyUserRole(w, r) {
		return
	}
	deviceID := strings.TrimSpace(r.PathValue("device_id"))
	q := r.URL.Query()
	ownerID := strings.TrimSpace(q.Get("owner_id"))
	if !enforceDeviceIdentity(w, r, &ownerID, &deviceID) {
		return
	}
	if ownerID == "" || deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "owner_id and device_id are required"})
		return
	}
	sinceSeq := parseQueryInt64(q.Get("since_seq"), 0)
	limit := clampQueryLimit(q.Get("limit"), 50)
	includeAcked := q.Get("include_acked") == "true"

	events, err := s.ledger.PullDeviceOutbox(r.Context(), ownerID, deviceID, sinceSeq, limit, includeAcked)
	if err != nil {
		if errors.Is(err, ErrInvalidMutation) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		s.logger.Error("pull device outbox failed", "owner_id", ownerID, "device_id", deviceID, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to pull device outbox"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"device_id": deviceID, "events": events})
}

func (s *Server) handleAckDeviceOutbox(w http.ResponseWriter, r *http.Request) {
	if !legacyUserRole(w, r) {
		return
	}
	deviceID := strings.TrimSpace(r.PathValue("device_id"))
	seqStr := strings.TrimSpace(r.PathValue("seq"))
	seq, err := strconv.ParseInt(seqStr, 10, 64)
	if err != nil || seq <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "valid event seq is required"})
		return
	}
	ownerID := strings.TrimSpace(r.URL.Query().Get("owner_id"))
	body, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
	bodyOwnerID := ""
	if len(body) > 0 {
		var payload struct {
			OwnerID string `json:"owner_id"`
		}
		if err := json.Unmarshal(body, &payload); err == nil {
			bodyOwnerID = strings.TrimSpace(payload.OwnerID)
		}
	}
	if !enforceDeviceIdentity(w, r, &ownerID, &deviceID) {
		return
	}
	if !enforceDeviceIdentity(w, r, &bodyOwnerID, nil) {
		return
	}
	if ownerID == "" {
		ownerID = bodyOwnerID
	}
	if ownerID == "" || deviceID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "owner_id and device_id are required"})
		return
	}
	if err := s.ledger.AckDeviceOutbox(r.Context(), ownerID, deviceID, seq); err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "outbox event not found"})
			return
		}
		s.logger.Error("ack device outbox failed", "owner_id", ownerID, "device_id", deviceID, "seq", seq, "error", err.Error())
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to ack device outbox"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "acked", "device_id": deviceID, "event_seq": seq})
}

func parseQueryInt64(raw string, fallback int64) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func clampQueryLimit(raw string, fallback int64) int {
	v := parseQueryInt64(raw, fallback)
	if v <= 0 {
		v = fallback
	}
	if v > maxLedgerLimit {
		v = maxLedgerLimit
	}
	return int(v)
}

func (s *Server) SetGitHubIntegration(h http.Handler, owner string, credentials func() []string) {
	s.githubCredential = credentials
	for _, pattern := range []string{"GET /v1/cockpit/github/token", "PUT /v1/cockpit/github/token", "DELETE /v1/cockpit/github/token", "GET /v1/cockpit/github/repos", "PUT /v1/cockpit/github/repos", "PUT /v1/cockpit/github/repos/bulk"} {
		s.mux.HandleFunc(pattern, s.requireAuth(s.requireUserRole(func(w http.ResponseWriter, r *http.Request) {
			if s.authorizePersonaOwner(w, r, owner) {
				h.ServeHTTP(w, r)
			}
		})))
	}
}
