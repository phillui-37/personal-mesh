package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
)

const maxRuntimeSettingsBodyBytes = 256 << 10

// RuntimeSettingsOptions configures the Server's Cockpit Settings control plane.
type RuntimeSettingsOptions struct {
	DigestSchedule func() (string, reply.QuietHours)
	BaseConfig    Config
	Store         *RuntimeSettingsStore
	Secrets       *RuntimeSecretStore
	EnvSecrets    map[string]string
	OwnerID       string
	OnApply       func(ctx context.Context, effective Config, changedKeys []string) (hotReloaded []string, restartRequired []string)
	Discover      func(ctx context.Context) RuntimeSettingsDiscovery
	CronTrigger   func(ctx context.Context, name string) (bool, error)
}

// RuntimeSettingsController coordinates versioned runtime settings persistence,
// write-only secrets, discovery, and live hot-reload hooks.
type RuntimeSettingsController struct {
	digestSchedule func() (string, reply.QuietHours)
	mu            sync.RWMutex
	base          Config
	store         *RuntimeSettingsStore
	secrets       *RuntimeSecretStore
	envSecrets    map[string]string
	ownerID       string
	onApply       func(ctx context.Context, effective Config, changedKeys []string) (hotReloaded []string, restartRequired []string)
	discover      func(ctx context.Context) RuntimeSettingsDiscovery
	cronTrigger   func(ctx context.Context, name string) (bool, error)
}

// RuntimeSettingsView is returned by GET/PUT /v1/settings and POST /v1/settings/reset.
type RuntimeSettingsView struct {
	Scope            string                         `json:"scope"`
	Version          int                            `json:"version"`
	UpdatedAt        time.Time                      `json:"updated_at,omitempty"`
	UpdatedBy        string                         `json:"updated_by,omitempty"`
	Effective        RuntimeSettingsEffective       `json:"effective"`
	Overrides        RuntimeSettingsOverride        `json:"overrides"`
	Secrets          map[string]RuntimeSecretStatus `json:"secrets"`
	ServerOnlyFields []string                       `json:"server_only_fields"`
	HotReloaded      []string                       `json:"hot_reloaded,omitempty"`
	RestartRequired  []string                       `json:"restart_required,omitempty"`
	Audit            []RuntimeSettingsAuditEntry    `json:"audit"`
}

// SetRuntimeSettings attaches the Cockpit Settings control plane to Server.
func (s *Server) SetRuntimeSettings(opts RuntimeSettingsOptions) {
	envCopy := make(map[string]string, len(opts.EnvSecrets))
	for k, v := range opts.EnvSecrets {
		envCopy[k] = v
	}
	ctrl := &RuntimeSettingsController{
		digestSchedule: opts.DigestSchedule,
		base:        opts.BaseConfig,
		store:       opts.Store,
		secrets:     opts.Secrets,
		envSecrets:  envCopy,
		ownerID:     strings.TrimSpace(opts.OwnerID),
		onApply:     opts.OnApply,
		discover:    opts.Discover,
		cronTrigger: opts.CronTrigger,
	}
	s.personaMu.Lock()
	s.runtimeSettings = ctrl
	s.personaMu.Unlock()
}

func (s *Server) runtimeSettingsCtrl() *RuntimeSettingsController {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.runtimeSettings
}

func (s *Server) requireRuntimeSettingsOwner(w http.ResponseWriter, r *http.Request) (*RuntimeSettingsController, string, bool) {
	ctrl := s.runtimeSettingsCtrl()
	if ctrl == nil || ctrl.store == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "runtime settings control plane is not enabled"})
		return nil, "", false
	}
	if !s.authorizePersonaOwner(w, r, ctrl.ownerID) {
		return nil, "", false
	}
	actor := "owner"
	if id, ok := r.Context().Value(authIdentityKey{}).(DeviceIdentity); ok {
		if id.DeviceID != "" {
			actor = id.OwnerID + "/" + id.DeviceID
		} else if id.OwnerID != "" {
			actor = id.OwnerID
		}
	}
	return ctrl, actor, true
}

func (ctrl *RuntimeSettingsController) hasSecret(key string) bool {
	if ctrl.secrets != nil && ctrl.secrets.Get(key) != "" {
		return true
	}
	return strings.TrimSpace(ctrl.envSecrets[key]) != ""
}

func (ctrl *RuntimeSettingsController) buildView(ctx context.Context, rec RuntimeSettingsRecord, hotReloaded, restartRequired []string) (RuntimeSettingsView, error) {
	eff := ApplyRuntimeOverrides(ctrl.base, rec.Overrides)
	sanitized := SanitizeEffectiveConfig(eff)
	if rec.Overrides.DiaryLocalOnly != nil {
		sanitized.DiaryLocalOnly = *rec.Overrides.DiaryLocalOnly
	}
	if rec.Overrides.OpsLogsEnabled != nil {
		sanitized.OpsLogsEnabled = *rec.Overrides.OpsLogsEnabled
	}
	if rec.Overrides.OpsLogsLocalOnly != nil {
		sanitized.OpsLogsLocalOnly = *rec.Overrides.OpsLogsLocalOnly
	}
	if ctrl.hasSecret(SecretReplyWebhookURL) {
		sanitized.Consumers.ReplyWebhookConfigured = true
	}
	if ctrl.hasSecret(SecretReplyEmailWebhookURL) {
		sanitized.Consumers.ReplyEmailWebhookConfigured = true
	}
	audit, err := ctrl.store.ListAudit(ctx, 25)
	if err != nil {
		return RuntimeSettingsView{}, err
	}
	if audit == nil {
		audit = []RuntimeSettingsAuditEntry{}
	}
	var secretStatus map[string]RuntimeSecretStatus
	if ctrl.secrets != nil {
		secretStatus = ctrl.secrets.Status(ctrl.envSecrets)
	} else {
		secretStatus = (&RuntimeSecretStore{}).Status(ctrl.envSecrets)
	}
	return RuntimeSettingsView{
		Scope:            rec.Scope,
		Version:          rec.Version,
		UpdatedAt:        rec.UpdatedAt,
		UpdatedBy:        rec.UpdatedBy,
		Effective:        sanitized,
		Overrides:        rec.Overrides,
		Secrets:          secretStatus,
		ServerOnlyFields: ServerOnlySettingsFields(),
		HotReloaded:      hotReloaded,
		RestartRequired:  restartRequired,
		Audit:            audit,
	}, nil
}

func (s *Server) handleGetRuntimeSettings(w http.ResponseWriter, r *http.Request) {
	ctrl, _, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	rec, err := ctrl.store.Load(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	view, err := ctrl.buildView(r.Context(), rec, nil, nil)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handlePutRuntimeSettings(w http.ResponseWriter, r *http.Request) {
	ctrl, actor, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRuntimeSettingsBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return
	}
	if len(body) > maxRuntimeSettingsBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "settings payload exceeds size limit"})
		return
	}
	patch, changedKeys, err := ParseRuntimeSettingsOverride(body)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrRuntimeSettingsForbidden) {
			status = http.StatusForbidden
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}

	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()

	cur, err := ctrl.store.Load(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	merged := MergeRuntimeSettingsOverride(cur.Overrides, patch)
	eff, err := ValidateRuntimeSettingsOverride(ctrl.base, merged, ctrl.hasSecret)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrRuntimeSettingsForbidden) {
			status = http.StatusForbidden
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}

	summary := fmt.Sprintf("Updated %d setting section(s): %s", len(changedKeys), strings.Join(changedKeys, ", "))
	rec, err := ctrl.store.Save(r.Context(), actor, merged, changedKeys, summary)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	var hotReloaded, restartRequired []string
	if ctrl.onApply != nil {
		hotReloaded, restartRequired = ctrl.onApply(r.Context(), eff, changedKeys)
	}
	view, err := ctrl.buildView(r.Context(), rec, hotReloaded, restartRequired)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleResetRuntimeSettings(w http.ResponseWriter, r *http.Request) {
	ctrl, actor, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()

	rec, err := ctrl.store.Reset(r.Context(), actor)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	eff := ApplyRuntimeOverrides(ctrl.base, RuntimeSettingsOverride{})
	var hotReloaded, restartRequired []string
	if ctrl.onApply != nil {
		hotReloaded, restartRequired = ctrl.onApply(r.Context(), eff, []string{"*"})
	}
	view, err := ctrl.buildView(r.Context(), rec, hotReloaded, restartRequired)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleDiscoverRuntimeSettings(w http.ResponseWriter, r *http.Request) {
	ctrl, _, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	disc := RuntimeSettingsDiscovery{
		Models:   []string{},
		DaguDAGs: []string{},
	}
	if ctrl.discover != nil {
		disc = ctrl.discover(r.Context())
		if disc.Models == nil {
			disc.Models = []string{}
		}
		if disc.DaguDAGs == nil {
			disc.DaguDAGs = []string{}
		}
		sort.Strings(disc.Models)
		sort.Strings(disc.DaguDAGs)
	}
	writeJSON(w, http.StatusOK, disc)
}

func (s *Server) handlePutRuntimeSecret(w http.ResponseWriter, r *http.Request) {
	ctrl, actor, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	if ctrl.secrets == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "runtime secret store is not enabled"})
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	if !IsAllowedRuntimeSecretKey(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("secret key %q is not allowed", name)})
		return
	}
	var body struct {
		Value string `json:"value"`
	}
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid secret payload"})
		return
	}
	if err := ctrl.secrets.Set(name, body.Value); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	_ = ctrl.store.RecordAudit(r.Context(), actor, "secret_set", []string{"secret." + name}, fmt.Sprintf("Updated write-only secret %q", name))
	writeJSON(w, http.StatusOK, map[string]any{
		"name":             name,
		"status":           ctrl.secrets.Status(ctrl.envSecrets)[name],
		"restart_required": secretRestartRequired(name),
	})
}

func (s *Server) handleDeleteRuntimeSecret(w http.ResponseWriter, r *http.Request) {
	ctrl, actor, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	if ctrl.secrets == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "runtime secret store is not enabled"})
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	if !IsAllowedRuntimeSecretKey(name) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("secret key %q is not allowed", name)})
		return
	}
	if err := ctrl.secrets.Delete(name); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	_ = ctrl.store.RecordAudit(r.Context(), actor, "secret_delete", []string{"secret." + name}, fmt.Sprintf("Cleared Cockpit override for secret %q", name))
	writeJSON(w, http.StatusOK, map[string]any{
		"name":             name,
		"status":           ctrl.secrets.Status(ctrl.envSecrets)[name],
		"restart_required": secretRestartRequired(name),
	})
}

func (s *Server) handleRunCronNow(w http.ResponseWriter, r *http.Request) {
	ctrl, actor, ok := s.requireRuntimeSettingsOwner(w, r)
	if !ok {
		return
	}
	if ctrl.cronTrigger == nil {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "cron emitter is not configured"})
		return
	}
	name := strings.TrimSpace(r.PathValue("name"))
	if name == "" || strings.ContainsAny(name, " \t\r\n/\\;\"'`$") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid cron job name"})
		return
	}
	inserted, err := ctrl.cronTrigger(r.Context(), name)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	_ = ctrl.store.RecordAudit(r.Context(), actor, "cron_run", []string{"cron_jobs." + name}, fmt.Sprintf("Manually triggered cron job %q", name))
	writeJSON(w, http.StatusOK, map[string]any{
		"job":      name,
		"enqueued": inserted,
	})
}
