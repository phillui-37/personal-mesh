package companion

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

//go:embed web/index.html
var indexHTML []byte

// Server exposes the localhost API and embedded companion interface.
type Server struct {
	d *Daemon
}

// NewServer creates the local companion HTTP handler.
func NewServer(daemon *Daemon) http.Handler {
	server := &Server{d: daemon}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", server.handleIndex)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		write(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /local/status", server.status)
	mux.HandleFunc("POST /local/chat", server.requireLocalGuard(server.sendChat))
	mux.HandleFunc("GET /local/chat/replies", server.requireLocalGuard(server.listWebReplies))
	mux.HandleFunc("POST /local/chat/replies/{id}/ack", server.requireLocalGuard(server.ackWebReply))
	mux.HandleFunc("GET /local/tasks/ack/candidates", server.requireLocalGuard(server.taskAckCandidates))
	mux.HandleFunc("GET /local/tasks", server.requireLocalGuard(server.listTasks))
	mux.HandleFunc("GET /local/tasks/{id}", server.requireLocalGuard(server.getTaskDetail))
	mux.HandleFunc("POST /local/tasks/{id}/action", server.requireLocalGuard(server.taskAction))
	mux.HandleFunc("POST /local/tasks/{id}/ack", server.requireLocalGuard(server.ackTask))
	for _, pattern := range []string{"POST /local/devices/managed", "PUT /local/devices/managed/{id}", "DELETE /local/devices/managed/{id}", "POST /local/devices/managed/{id}/attach", "POST /local/devices/managed/{id}/detach"} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.manageDevice))
	}
	mux.HandleFunc("GET /local/devices", server.requireLocalGuard(server.getDevices))
	mux.HandleFunc("GET /local/capabilities", server.requireLocalGuard(server.getCapabilities))
	mux.HandleFunc("GET /local/persona/base", server.requireLocalGuard(server.getPersonaBase))
	mux.HandleFunc("PUT /local/persona/base", server.requireLocalGuard(server.putPersonaBase))
	mux.HandleFunc("GET /local/persona/owner-profile", server.requireLocalGuard(server.proxyOwnerProfile))
	mux.HandleFunc("PUT /local/persona/owner-profile", server.requireLocalGuard(server.proxyOwnerProfile))
	for _, pattern := range []string{
		"GET /local/persona/templates",
		"POST /local/persona/templates",
		"GET /local/persona/templates/{name}",
		"PUT /local/persona/templates/{name}",
		"DELETE /local/persona/templates/{name}",
		"DELETE /local/persona/templates/{name}/versions/{version}",
		"POST /local/persona/templates/{name}/versions/{version}/apply",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyPersonaTemplates))
	}
	for _, pattern := range []string{
		"GET /local/persona/self-evolve",
		"PUT /local/persona/self-evolve/settings",
		"GET /local/persona/self-evolve/diary",
		"POST /local/persona/self-evolve/diary",
		"POST /local/persona/self-evolve/diary/review",
		"POST /local/persona/self-evolve/sleep",
		"POST /local/persona/self-evolve/proposals/{id}/approve",
		"POST /local/persona/self-evolve/proposals/{id}/reject",
		"POST /local/persona/self-evolve/rollback",
		"GET /local/persona/affect",
		"PUT /local/persona/affect/settings",
		"POST /local/persona/affect/reset",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxySelfEvolve))
	}
	for _, pattern := range []string{
		"GET /local/stickers",
		"PUT /local/stickers/settings",
		"POST /local/stickers/import",
		"POST /local/stickers/import-zip",
		"POST /local/stickers/generate",
		"PATCH /local/stickers/{id}",
		"DELETE /local/stickers/{id}",
		"DELETE /local/stickers/packs/{pack}",
		"GET /local/stickers/{id}/image",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyStickers))
	}
	mux.HandleFunc("GET /local/info-sources", server.requireLocalGuard(server.getInfoSources))
	mux.HandleFunc("PUT /local/info-sources", server.requireLocalGuard(server.putInfoSources))
	mux.HandleFunc("POST /local/info-sources/crawl", server.requireLocalGuard(server.crawlInfoSources))
	for _, pattern := range []string{"GET /local/cockpit/github/token", "PUT /local/cockpit/github/token", "DELETE /local/cockpit/github/token", "GET /local/cockpit/github/repos", "PUT /local/cockpit/github/repos", "PUT /local/cockpit/github/repos/bulk"} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyGitHub))
	}
	for _, pattern := range []string{
		"GET /local/cockpit/github/issue-templates",
		"POST /local/cockpit/github/issue-templates",
		"PUT /local/cockpit/github/issue-templates/{id}",
		"DELETE /local/cockpit/github/issue-templates/{id}",
		"POST /local/cockpit/github/issue-templates/reset-defaults",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyGitHubIssueTemplates))
	}
	for _, pattern := range []string{
		"GET /local/a2a/rooms",
		"POST /local/a2a/rooms",
		"GET /local/a2a/rooms/{id}",
		"POST /local/a2a/rooms/{id}/join",
		"GET /local/a2a/rooms/{id}/messages",
		"POST /local/a2a/rooms/{id}/messages",
		"POST /local/a2a/rooms/{id}/ask",
		"POST /local/a2a/rooms/{id}/memory/search",
		"POST /local/a2a/rooms/{id}/sweep",
		"POST /local/a2a/rooms/{id}/close",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyA2ARooms))
	}
	for _, pattern := range []string{
		"GET /local/settings",
		"PUT /local/settings",
		"POST /local/settings/reset",
		"GET /local/settings/discovery",
		"PUT /local/settings/secrets/{name}",
		"DELETE /local/settings/secrets/{name}",
		"POST /local/settings/cron/{name}/run",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyRuntimeSettings))
	}
	for _, pattern := range []string{
		"GET /local/proactive/status",
		"POST /local/proactive/approvals/digest-now",
		"POST /local/proactive/chat/dry-run",
		"POST /local/proactive/chat/trigger",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyProactive))
	}
	mux.HandleFunc("GET /local/cockpit/overview", server.requireLocalGuard(server.getCockpitOverview))
	for _, route := range []string{
		"GET /local/control-tower/overview",
		"PUT /local/control-tower/privileges",
		"GET /local/control-tower/digest/preview",
		"GET /local/control-tower/reminders",
		"POST /local/control-tower/reminders/propose",
		"POST /local/control-tower/reminders/proposals/{id}/approve",
		"POST /local/control-tower/reminders/proposals/{id}/reject",
		"POST /local/control-tower/reminders/{id}/complete",
	} {
		mux.HandleFunc(route, server.requireLocalGuard(server.controlTowerProxy))
	}
	mux.HandleFunc("GET /local/cockpit/logs", server.requireLocalGuard(server.getCockpitLogs))
	mux.HandleFunc("GET /local/cockpit/logs/sources", server.requireLocalGuard(server.getCockpitLogSources))
	mux.HandleFunc("GET /local/cockpit/logs/query", server.requireLocalGuard(server.queryCockpitLogs))
	mux.HandleFunc("GET /local/memories", server.memories)
	mux.HandleFunc("POST /local/memories", server.addMemory)
	mux.HandleFunc("POST /local/memories/{id}/forget", server.forgetMemory)
	mux.HandleFunc("GET /local/candidates", server.candidates)
	mux.HandleFunc("GET /local/memory-candidates", server.proxyMemoryCandidates)
	mux.HandleFunc("POST /local/memory-candidates/{id}/approve", server.proxyMemoryCandidates)
	mux.HandleFunc("POST /local/memory-candidates/{id}/dismiss", server.proxyMemoryCandidates)
	for _, pattern := range []string{"GET /local/memory/embeddings", "PUT /local/memory/embeddings/settings", "POST /local/memory/embeddings/reindex"} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyMemoryEmbeddings))
	}
	for _, pattern := range []string{
		"GET /local/memory/tags",
		"POST /local/memory/tags",
		"PUT /local/memory/tags/{tag_id}",
		"POST /local/memory/tags/{tag_id}/merge",
		"DELETE /local/memory/tags/{tag_id}",
	} {
		mux.HandleFunc(pattern, server.requireLocalGuard(server.proxyMemoryTags))
	}
	mux.HandleFunc("POST /local/candidates", server.addCandidate)
	mux.HandleFunc("POST /local/candidates/{id}/confirm", server.confirm)
	mux.HandleFunc("POST /local/candidates/{id}/dismiss", server.dismiss)
	mux.HandleFunc("GET /local/conflicts", server.conflicts)
	mux.HandleFunc("POST /local/conflicts/{id}/resolve", server.resolveConflict)
	mux.HandleFunc("GET /local/outbox", server.outbox)
	mux.HandleFunc("POST /local/handoffs", server.submitHandoff)
	mux.HandleFunc("GET /local/handoffs", server.listHandoffs)
	mux.HandleFunc("GET /local/handoffs/{id}", server.getHandoff)
	mux.HandleFunc("GET /local/routines", server.listRoutines)
	mux.HandleFunc("POST /local/routines", server.createRoutine)
	mux.HandleFunc("POST /local/mutations/{id}/epoch-review", server.reviewEpoch)
	mux.HandleFunc("POST /local/outbox/{seq}/ack", server.ack)
	mux.HandleFunc("POST /local/sync/now", server.sync)
	mux.HandleFunc("GET /local/snapshot", server.snapshotRead)
	mux.HandleFunc("GET /local/snapshot/aspect-proposals", server.snapshotProposals)
	mux.HandleFunc("POST /local/snapshot/aspect-proposals/{id}", server.snapshotAspectDecision)
	mux.HandleFunc("POST /local/snapshot/slots/{id}/decision", server.snapshotSlotDecision)
	mux.HandleFunc("POST /local/snapshot/rollback", server.snapshotRollback)
	mux.HandleFunc("GET /local/snapshot/digests", server.snapshotDigests)
	mux.HandleFunc("GET /local/turns/{id}/trace", server.turnTrace)
	return mux
}

func (s *Server) submitHandoff(w http.ResponseWriter, r *http.Request) {
	var offer contracts.HandoffOffer
	if !decodeLocalJSON(w, r, &offer) {
		return
	}
	record, existed, err := s.d.SubmitLocalHandoff(r.Context(), offer)
	if errors.Is(err, ErrHandoffIdempotencyMismatch) {
		write(w, http.StatusConflict, map[string]string{"code": "idempotency_mismatch", "error": err.Error()})
		return
	}
	if record.Status == "rejected" {
		status := record.RejectedStatus
		if status == 0 {
			status = http.StatusBadRequest
		}
		write(w, status, map[string]string{"code": "invalid_request", "error": record.LastError})
		return
	}
	if err != nil {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		return
	}
	if existed {
		write(w, http.StatusOK, record)
		return
	}
	if record.Status == "pending" {
		write(w, http.StatusAccepted, record)
		return
	}
	write(w, http.StatusCreated, record)
}

func (s *Server) listHandoffs(w http.ResponseWriter, r *http.Request) {
	records, err := s.d.ListLocalHandoffs(r.Context())
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"handoffs": records})
}

func (s *Server) getHandoff(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameters"})
		return
	}
	record, err := s.d.GetLocalHandoff(r.Context(), r.PathValue("id"), query["by"]...)
	if errors.Is(err, errInvalidHandoffLookup) {
		write(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if errors.Is(err, ErrLocalHandoffAmbiguous) {
		write(w, http.StatusConflict, map[string]string{"code": "handoff_id_ambiguous", "error": err.Error()})
		return
	}
	var apiErr *APIError
	if errors.Is(err, ErrLocalHandoffNotFound) || (errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound) {
		write(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"record": record, "handoff": record.Handoff, "stale": record.Stale})
}

func (s *Server) listRoutines(w http.ResponseWriter, r *http.Request) {
	routines, stale, err := s.d.ListLocalRoutines(r.Context())
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"routines": routines, "stale": stale})
}

func (s *Server) createRoutine(w http.ResponseWriter, r *http.Request) {
	var definition contracts.RoutineDefinition
	if !decodeLocalJSON(w, r, &definition) {
		return
	}
	routine, code, err := s.d.CreateLocalRoutine(r.Context(), definition)
	if err != nil {
		status := code
		if status < 400 {
			status = http.StatusServiceUnavailable
		}
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			status = apiErr.StatusCode
		}
		write(w, status, map[string]string{"code": "offline", "error": err.Error()})
		return
	}
	write(w, code, routine)
}

func write(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(indexHTML)
}

func (s *Server) status(w http.ResponseWriter, _ *http.Request) {
	status, err := s.d.Status()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, status)
}

func (s *Server) memories(w http.ResponseWriter, r *http.Request) {
	memories, err := s.d.ListMemories()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	tagFilter := contracts.NormalizeMemoryTags(r.URL.Query()["tag"])
	scopeFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("scope")))
	typeFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("record_type")))
	if q != "" || len(tagFilter) > 0 || scopeFilter != "" || typeFilter != "" {
		filtered := make([]MemoryView, 0, len(memories))
		for _, m := range memories {
			if scopeFilter != "" && strings.ToLower(strings.TrimSpace(m.Scope)) != scopeFilter {
				continue
			}
			if typeFilter != "" && strings.ToLower(strings.TrimSpace(string(m.RecordType))) != typeFilter {
				continue
			}
			if len(tagFilter) > 0 && !contracts.ClaimHasAllTags(m.Tags, tagFilter) {
				continue
			}
			if q != "" {
				haystack := strings.ToLower(m.Scope + "\n" + m.Subject + "\n" + m.ContentBody + "\n" + string(m.RecordType) + "\n" + strings.Join(m.Tags, " "))
				if !strings.Contains(haystack, q) {
					continue
				}
			}
			filtered = append(filtered, m)
		}
		memories = filtered
	}
	write(w, http.StatusOK, map[string]any{"memories": memories})
}

func (s *Server) addMemory(w http.ResponseWriter, r *http.Request) {
	var request contracts.MemoryMutationRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	item, err := s.d.EnqueueMutation(request)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrReservedMutationID) {
			status = http.StatusBadRequest
		}
		write(w, status, map[string]string{"error": err.Error()})
		return
	}
	if r.URL.Query().Get("sync") == "true" {
		summary, err := s.d.SyncNow(r.Context())
		if err != nil {
			write(w, http.StatusAccepted, map[string]any{
				"sync_state": item.State,
				"item":       item,
				"summary":    summary,
			})
			return
		}
		write(w, http.StatusOK, map[string]any{
			"sync_state": "synced",
			"item":       item,
			"summary":    summary,
		})
		return
	}

	write(w, http.StatusAccepted, map[string]any{
		"sync_state": item.State,
		"item":       item,
	})
	go s.syncInBackground()
}

func (s *Server) forgetMemory(w http.ResponseWriter, r *http.Request) {
	item, err := s.d.EnqueueMutation(contracts.MemoryMutationRequest{
		Operation: contracts.MutationForget,
		MemoryID:  r.PathValue("id"),
	})
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if r.URL.Query().Get("sync") == "true" {
		summary, syncErr := s.d.SyncNow(r.Context())
		if syncErr != nil {
			write(w, http.StatusAccepted, map[string]any{
				"item":    item,
				"summary": summary,
				"error":   syncErr.Error(),
			})
			return
		}
		write(w, http.StatusOK, map[string]any{"item": item, "summary": summary})
		return
	}
	write(w, http.StatusAccepted, map[string]any{"item": item})
	go s.syncInBackground()
}

func (s *Server) candidates(w http.ResponseWriter, _ *http.Request) {
	candidates, err := s.d.ListCandidates()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"candidates": candidates})
}

func (s *Server) addCandidate(w http.ResponseWriter, r *http.Request) {
	var candidate CandidateCard
	if err := json.NewDecoder(r.Body).Decode(&candidate); err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	created, err := s.d.AddCandidate(candidate)
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusCreated, created)
}

func (s *Server) confirm(w http.ResponseWriter, r *http.Request) {
	var override *CandidateCard
	body, err := io.ReadAll(r.Body)
	if err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
		return
	}
	if len(body) > 0 {
		var value CandidateCard
		if err := json.Unmarshal(body, &value); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		override = &value
	}
	candidate, item, err := s.d.ConfirmCandidate(r.PathValue("id"), override)
	if err != nil {
		write(w, candidateErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	if r.URL.Query().Get("sync") == "true" {
		summary, syncErr := s.d.SyncNow(r.Context())
		if syncErr != nil {
			write(w, http.StatusAccepted, map[string]any{
				"candidate": candidate,
				"item":      item,
				"summary":   summary,
				"error":     syncErr.Error(),
			})
			return
		}
		write(w, http.StatusOK, map[string]any{
			"candidate": candidate,
			"item":      item,
			"summary":   summary,
		})
		return
	}
	write(w, http.StatusAccepted, map[string]any{"candidate": candidate, "item": item})
	go s.syncInBackground()
}

func (s *Server) dismiss(w http.ResponseWriter, r *http.Request) {
	if err := s.d.DismissCandidate(r.PathValue("id")); err != nil {
		write(w, candidateErrorStatus(err), map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]string{"status": "dismissed"})
}

func candidateErrorStatus(err error) int {
	switch {
	case errors.Is(err, ErrCandidateNotFound):
		return http.StatusNotFound
	case errors.Is(err, ErrCandidateDismissed),
		errors.Is(err, ErrCandidateAlreadyConfirmed),
		errors.Is(err, ErrMutationIDCollision):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) conflicts(w http.ResponseWriter, _ *http.Request) {
	conflicts, err := s.d.ListConflicts()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"conflicts": conflicts})
}

func (s *Server) resolveConflict(w http.ResponseWriter, r *http.Request) {
	var resolution ConflictResolveRequest
	if err := json.NewDecoder(r.Body).Decode(&resolution); err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	item, summary, synced, err := s.d.ResolveConflict(
		r.Context(),
		r.PathValue("id"),
		resolution,
	)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrLocalConflictNotFound) {
			status = http.StatusNotFound
		}
		write(w, status, map[string]string{"error": err.Error()})
		return
	}
	status := http.StatusAccepted
	if synced {
		status = http.StatusOK
	}
	write(w, status, map[string]any{
		"item":    item,
		"summary": summary,
		"synced":  synced,
	})
}

func (s *Server) outbox(w http.ResponseWriter, r *http.Request) {
	items, err := s.d.store.LoadOutbox()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	cache, err := s.d.store.LoadCache()
	if err != nil {
		write(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]any{"events": cache.DeviceOutbox, "mutations": items})
}

func (s *Server) reviewEpoch(w http.ResponseWriter, r *http.Request) {
	var review EpochReviewRequest
	if err := json.NewDecoder(r.Body).Decode(&review); err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	result, err := s.d.ReviewEpoch(r.Context(), r.PathValue("id"), review)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrLocalConflictNotFound) {
			status = http.StatusNotFound
		}
		write(w, status, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, result)
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request) {
	sequence, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid seq"})
		return
	}
	if err := s.d.AckOutboxEvent(r.Context(), sequence); err != nil {
		write(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	write(w, http.StatusOK, map[string]string{"status": "acked"})
}

func (s *Server) sync(w http.ResponseWriter, r *http.Request) {
	summary, err := s.d.SyncNow(r.Context())
	if err != nil {
		write(w, http.StatusServiceUnavailable, map[string]any{
			"summary": summary,
			"error":   err.Error(),
		})
		return
	}
	write(w, http.StatusOK, summary)
}

func (s *Server) syncInBackground() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, _ = s.d.SyncNow(ctx)
}

func (s *Server) controlTowerProxy(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	if id == "." || id == ".." || strings.ContainsAny(id, "/\\") {
		write(w, http.StatusBadRequest, map[string]string{"error": "invalid reminder ID"})
		return
	}
	_, route, _ := strings.Cut(r.Pattern, " /local/")
	path := "/v1/" + strings.Replace(route, "{id}", url.PathEscape(id), 1)
	var body any
	if r.Method == http.MethodPut || r.Method == http.MethodPost {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil || (len(raw) != 0 || id == "") && !json.Valid(raw) {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid control tower payload"})
			return
		}
		if len(raw) > 0 {
			body = json.RawMessage(raw)
		}
	}
	s.snapshotProxy(w, r, path, body)
}

func (s *Server) snapshotProxy(w http.ResponseWriter, r *http.Request, remotePath string, body any) {
	code, raw, err := s.d.proxySnapshot(r.Context(), r.Method, remotePath, body)
	if err != nil {
		write(w, http.StatusServiceUnavailable, map[string]string{"code": "offline", "error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) identityQuery(w http.ResponseWriter, r *http.Request) (url.Values, bool) {
	query := r.URL.Query()
	for key, configured := range map[string]string{"owner_id": s.d.cfg.OwnerID, "device_id": s.d.cfg.DeviceID} {
		if supplied := query.Get(key); supplied != "" && supplied != configured {
			write(w, http.StatusForbidden, map[string]string{"code": "device_identity_mismatch", "error": key + " does not match configured device"})
			return nil, false
		}
		query.Set(key, configured)
	}
	return query, true
}

func (s *Server) snapshotRead(w http.ResponseWriter, r *http.Request) {
	q, ok := s.identityQuery(w, r)
	if !ok {
		return
	}
	s.snapshotProxy(w, r, "/v1/snapshot?"+q.Encode(), nil)
}

func (s *Server) snapshotProposals(w http.ResponseWriter, r *http.Request) {
	q, ok := s.identityQuery(w, r)
	if !ok {
		return
	}
	s.snapshotProxy(w, r, "/v1/snapshot/aspect-proposals?"+q.Encode(), nil)
}

func (s *Server) snapshotDigests(w http.ResponseWriter, r *http.Request) {
	q, ok := s.identityQuery(w, r)
	if !ok {
		return
	}
	s.snapshotProxy(w, r, "/v1/snapshot/digests?"+q.Encode(), nil)
}

func (s *Server) turnTrace(w http.ResponseWriter, r *http.Request) {
	q, ok := s.identityQuery(w, r)
	if !ok {
		return
	}
	s.snapshotProxy(w, r, "/v1/turns/"+url.PathEscape(r.PathValue("id"))+"/trace?"+q.Encode(), nil)
}

func (s *Server) snapshotAspectDecision(w http.ResponseWriter, r *http.Request) {
	var request contracts.AspectDecision
	if !decodeLocalJSON(w, r, &request) {
		return
	}
	if !s.injectWriteIdentity(w, &request.Write) {
		return
	}
	request.ProposalID = r.PathValue("id")
	if request.Write.CommandID == "" {
		request.Write.CommandID = localCommandID()
	}
	s.snapshotProxy(w, r, "/v1/snapshot/aspect-proposals/"+url.PathEscape(request.ProposalID), request)
}

func (s *Server) snapshotSlotDecision(w http.ResponseWriter, r *http.Request) {
	var request contracts.SlotDecision
	if !decodeLocalJSON(w, r, &request) {
		return
	}
	if !s.injectWriteIdentity(w, &request.Write) {
		return
	}
	request.SlotID = r.PathValue("id")
	if request.Write.CommandID == "" {
		request.Write.CommandID = localCommandID()
	}
	s.snapshotProxy(w, r, "/v1/snapshot/slots/"+url.PathEscape(request.SlotID)+"/decision", request)
}

func (s *Server) snapshotRollback(w http.ResponseWriter, r *http.Request) {
	var request contracts.RollbackRequest
	if !decodeLocalJSON(w, r, &request) {
		return
	}
	if !s.injectWriteIdentity(w, &request.Write) {
		return
	}
	if request.Write.CommandID == "" {
		request.Write.CommandID = localCommandID()
	}
	s.snapshotProxy(w, r, "/v1/snapshot/rollback", request)
}

func (s *Server) injectWriteIdentity(w http.ResponseWriter, writeRequest *contracts.Write) bool {
	if writeRequest.Identity.OwnerID != "" && writeRequest.Identity.OwnerID != s.d.cfg.OwnerID ||
		writeRequest.Identity.DeviceID != "" && writeRequest.Identity.DeviceID != s.d.cfg.DeviceID {
		write(w, http.StatusForbidden, map[string]string{"code": "device_identity_mismatch", "error": "identity does not match configured device"})
		return false
	}
	writeRequest.Identity.OwnerID = s.d.cfg.OwnerID
	writeRequest.Identity.DeviceID = s.d.cfg.DeviceID
	if writeRequest.ExpectedLedgerEpoch == "" {
		cache, err := s.d.store.LoadCache()
		if err != nil {
			write(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
			return false
		}
		writeRequest.ExpectedLedgerEpoch = cache.LedgerEpoch
	}
	return true
}

func decodeLocalJSON(w http.ResponseWriter, r *http.Request, output any) bool {
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(output); err != nil {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid JSON"})
		return false
	}
	return true
}

func localCommandID() string {
	identifier := make([]byte, 16)
	if _, err := rand.Read(identifier); err != nil {
		return "local-" + strconv.FormatInt(time.Now().UTC().UnixNano(), 10)
	}
	return "local-" + hex.EncodeToString(identifier)
}

func writeUpstreamErr(w http.ResponseWriter, err error) {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		code := apiErr.Code
		if code == "" {
			code = "upstream_error"
		}
		write(w, apiErr.StatusCode, map[string]string{"code": code, "error": apiErr.Message})
		return
	}
	write(w, http.StatusServiceUnavailable, map[string]string{"code": "offline", "error": err.Error()})
}

func isLoopbackHost(hostPort string) bool {
	h := strings.TrimSpace(hostPort)
	if h == "" {
		return false
	}
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// requireLocalGuard protects credentialed local portal routes against DNS rebinding
// and cross-origin simple-request CSRF (e.g. text/plain POST from a foreign web page).
func (s *Server) requireLocalGuard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !isLoopbackHost(r.Host) {
			write(w, http.StatusForbidden, map[string]string{"code": "forbidden_host", "error": "host must be loopback"})
			return
		}
		if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodDelete || r.Method == http.MethodPatch {
			if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
				parsed, err := url.Parse(origin)
				if err != nil || !isLoopbackHost(parsed.Host) {
					write(w, http.StatusForbidden, map[string]string{"code": "forbidden_origin", "error": "cross-origin mutation rejected"})
					return
				}
			}
			ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
			isStickerUpload := r.Method == http.MethodPost && (r.URL.Path == "/local/stickers/import" || r.URL.Path == "/local/stickers/import-zip")
			if isStickerUpload && strings.HasPrefix(ct, "multipart/form-data") {
				// Require a custom non-simple header on multipart uploads so cross-origin HTML forms cannot CSRF.
				if strings.TrimSpace(r.Header.Get("X-Companion-Upload")) != "1" {
					write(w, http.StatusForbidden, map[string]string{"code": "forbidden_upload", "error": "X-Companion-Upload: 1 header is required for multipart upload"})
					return
				}
			} else if !strings.HasPrefix(ct, "application/json") {
				write(w, http.StatusUnsupportedMediaType, map[string]string{"code": "unsupported_media_type", "error": "Content-Type must be application/json"})
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) listWebReplies(w http.ResponseWriter, r *http.Request) {
	replies, err := s.d.ListLocalWebReplies(r.Context(), 50)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	if replies == nil {
		replies = []WebReplyItem{}
	}
	write(w, http.StatusOK, map[string]any{"replies": replies})
}

func (s *Server) ackWebReply(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "reply id is required"})
		return
	}
	if err := s.d.AckLocalWebReply(r.Context(), id); err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"acked": true, "action_id": id})
}

func (s *Server) ackTask(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "task id is required"})
		return
	}
	if err := s.d.AckLocalTask(r.Context(), id); err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"acked": true, "task_id": id})
}

func (s *Server) sendChat(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Text string `json:"text"`
	}
	if !decodeLocalJSON(w, r, &req) {
		return
	}
	receipt, err := s.d.SendLocalChat(r.Context(), req.Text)
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			writeUpstreamErr(w, err)
			return
		}
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		return
	}
	write(w, http.StatusAccepted, receipt)
}

func (s *Server) taskAckCandidates(w http.ResponseWriter, r *http.Request) {
	s.snapshotProxy(w, r, "/v1/tasks/ack/candidates?after="+url.QueryEscape(r.URL.Query().Get("after")), nil)
}

func (s *Server) listTasks(w http.ResponseWriter, r *http.Request) {
	tasks, err := s.d.ListLocalTasks(r.Context(), r.URL.Query().Get("status"))
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	if tasks == nil {
		tasks = []contracts.Task{}
	}
	write(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Server) getTaskDetail(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "task id is required"})
		return
	}
	detail, err := s.d.GetLocalTaskDetail(r.Context(), id)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, detail)
}

func (s *Server) getDevices(w http.ResponseWriter, r *http.Request) {
	snap, err := s.d.GetLocalDevices(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, snap)
}

func (s *Server) taskAction(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Action string `json:"action"`
		Note   string `json:"note"`
	}
	if !decodeLocalJSON(w, r, &req) {
		return
	}
	receipt, err := s.d.SendLocalTaskAction(r.Context(), r.PathValue("id"), req.Action, req.Note)
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			writeUpstreamErr(w, err)
			return
		}
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
		return
	}
	write(w, http.StatusAccepted, receipt)
}

func (s *Server) getCapabilities(w http.ResponseWriter, r *http.Request) {
	raw, err := s.d.GetLocalCapabilities(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Server) getPersonaBase(w http.ResponseWriter, r *http.Request) {
	doc, err := s.d.GetLocalPersonaBase(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, doc)
}

func (s *Server) putPersonaBase(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Content        string `json:"content"`
		ExpectedSHA256 string `json:"expected_sha256"`
	}
	if !decodeLocalJSON(w, r, &req) {
		return
	}
	doc, err := s.d.UpdateLocalPersonaBase(r.Context(), req.Content, req.ExpectedSHA256)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, doc)
}

func (s *Server) proxyPersonaTemplates(w http.ResponseWriter, r *http.Request) {
	path := "/v1/persona/templates"
	if name := r.PathValue("name"); name != "" {
		if name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid template name"})
			return
		}
		path += "/" + url.PathEscape(name)
	}
	if rawVersion := r.PathValue("version"); rawVersion != "" {
		version, err := strconv.Atoi(rawVersion)
		if err != nil || version <= 0 {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid template version"})
			return
		}
		path += "/versions/" + strconv.Itoa(version)
		if r.Method == http.MethodPost {
			path += "/apply"
		}
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		const maxTemplatePayload = 6*(32<<10) + 1024
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxTemplatePayload))
		if err != nil || !json.Valid(raw) {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid template payload"})
			return
		}
		body = json.RawMessage(raw)
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "persona templates unavailable"})
		return
	}
	if code == http.StatusNoContent {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxySelfEvolve(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	if (!strings.HasPrefix(path, "/v1/persona/self-evolve") && !strings.HasPrefix(path, "/v1/persona/affect")) || strings.Contains(path, "..") {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid persona path"})
		return
	}
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid self-evolve payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid self-evolve JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "self-evolve unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyOwnerProfile(w http.ResponseWriter, r *http.Request) {
	var body any
	if r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 10<<10))
		if err != nil || !json.Valid(raw) {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid owner profile payload"})
			return
		}
		body = json.RawMessage(raw)
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, "/v1/persona/owner-profile", body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "owner profile unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyMemoryCandidates(w http.ResponseWriter, r *http.Request) {
	path := "/v1/memory/candidates"
	if id := r.PathValue("id"); id != "" {
		if strings.ContainsAny(id, "/\\") || id == "." || id == ".." {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid candidate id"})
			return
		}
		switch {
		case strings.HasSuffix(r.URL.Path, "/approve"):
			path += "/" + url.PathEscape(id) + "/approve"
		case strings.HasSuffix(r.URL.Path, "/dismiss"):
			path += "/" + url.PathEscape(id) + "/dismiss"
		default:
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid candidate action"})
			return
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, nil)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"error": "memory candidates unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyMemoryEmbeddings(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	var body any
	if r.Method == http.MethodPut {
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid embedding settings"})
			return
		}
		body = payload
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"error": "memory embeddings unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyStickers(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	if !strings.HasPrefix(path, "/v1/stickers") || strings.Contains(path, "..") {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid stickers path"})
		return
	}
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}

	// Binary PNG image fetch.
	if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/image") {
		code, ct, raw, err := s.d.client.callRaw(r.Context(), http.MethodGet, path, "", nil, 1<<20)
		if err != nil {
			write(w, http.StatusBadGateway, map[string]string{"code": "upstream_error", "error": err.Error()})
			return
		}
		if ct == "" {
			ct = "image/png"
		}
		w.Header().Set("Content-Type", ct)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if code == http.StatusOK {
			w.Header().Set("Cache-Control", "private, max-age=86400")
		}
		w.WriteHeader(code)
		_, _ = w.Write(raw)
		return
	}

	// Multipart single/ZIP upload proxy.
	if r.Method == http.MethodPost && (r.URL.Path == "/local/stickers/import" || r.URL.Path == "/local/stickers/import-zip") {
		limit := int64(12 << 20)
		if r.URL.Path == "/local/stickers/import-zip" {
			limit = int64(64 << 20)
		}
		limited := http.MaxBytesReader(w, r.Body, limit)
		code, ct, raw, err := s.d.client.callRaw(r.Context(), http.MethodPost, path, r.Header.Get("Content-Type"), limited, 4<<20)
		if err != nil {
			write(w, http.StatusBadGateway, map[string]string{"code": "upstream_error", "error": err.Error()})
			return
		}
		if ct == "" {
			ct = "application/json"
		}
		w.Header().Set("Content-Type", ct)
		w.WriteHeader(code)
		_, _ = w.Write(raw)
		return
	}

	// Standard JSON sticker management endpoints.
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid stickers payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid stickers JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "upstream_error", "error": err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyRuntimeSettings(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	if !strings.HasPrefix(path, "/v1/settings") || strings.Contains(path, "..") {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid settings path"})
		return
	}
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid settings payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid settings JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "settings control plane unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyProactive(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	if !strings.HasPrefix(path, "/v1/proactive") || strings.Contains(path, "..") {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid proactive path"})
		return
	}
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid proactive payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid proactive JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "proactive control plane unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyMemoryTags(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(r.URL.Path, "/local/", "/v1/", 1)
	if !strings.HasPrefix(path, "/v1/memory/tags") || strings.Contains(path, "..") {
		write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid memory tags path"})
		return
	}
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid memory tag payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid memory tag JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"code": "offline", "error": "memory tag registry unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) getCockpitOverview(w http.ResponseWriter, r *http.Request) {
	ov, err := s.d.GetLocalCockpitOverview(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, ov)
}

func (s *Server) getCockpitLogs(w http.ResponseWriter, r *http.Request) {
	svc := r.URL.Query().Get("service")
	lines, _ := strconv.Atoi(r.URL.Query().Get("lines"))
	tail, err := s.d.GetLocalCockpitLogs(r.Context(), svc, lines)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, tail)
}

func (s *Server) getCockpitLogSources(w http.ResponseWriter, r *http.Request) {
	raw, err := s.d.GetLocalCockpitLogSources(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Server) queryCockpitLogs(w http.ResponseWriter, r *http.Request) {
	raw, err := s.d.QueryLocalCockpitLogs(r.Context(), r.URL.RawQuery)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (s *Server) getInfoSources(w http.ResponseWriter, r *http.Request) {
	doc, err := s.d.GetLocalInfoSources(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, doc)
}

func (s *Server) putInfoSources(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Sources        json.RawMessage `json:"sources"`
		ExpectedSHA256 string          `json:"expected_sha256,omitempty"`
	}
	if !decodeLocalJSON(w, r, &req) {
		return
	}
	if len(req.Sources) == 0 || string(req.Sources) == "null" {
		write(w, http.StatusBadRequest, map[string]string{"error": "sources array is required"})
		return
	}
	doc, err := s.d.UpdateLocalInfoSources(r.Context(), req.Sources, req.ExpectedSHA256)
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	write(w, http.StatusOK, doc)
}

func (s *Server) crawlInfoSources(w http.ResponseWriter, r *http.Request) {
	rep, err := s.d.CrawlLocalInfoSources(r.Context())
	if err != nil {
		writeUpstreamErr(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(rep)
}

func (s *Server) manageDevice(w http.ResponseWriter, r *http.Request) {
	path := "/v1/devices/managed"
	if id := r.PathValue("id"); id != "" {
		if id == "." || id == ".." || strings.ContainsAny(id, "/\\") {
			write(w, 400, map[string]string{"error": "invalid device ID"})
			return
		}
		path += "/" + url.PathEscape(id)
		if r.Method == http.MethodPost {
			if strings.HasSuffix(r.Pattern, "/attach") {
				path += "/attach"
			} else {
				path += "/detach"
			}
		}
	}
	var body any
	if r.Method == http.MethodPut || path == "/v1/devices/managed" {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil || !json.Valid(raw) {
			write(w, 400, map[string]string{"error": "invalid device profile"})
			return
		}
		body = json.RawMessage(raw)
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, 502, map[string]string{"error": "device management unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(raw)
}

func (s *Server) proxyGitHub(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var body any
	if r.Method == "PUT" {
		limit := int64(8192)
		if strings.HasSuffix(r.URL.Path, "/repos/bulk") {
			limit = 128 << 10
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		if err != nil || !json.Valid(raw) {
			write(w, 400, map[string]string{"error": "invalid GitHub settings"})
			return
		}
		body = json.RawMessage(raw)
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, "/v1"+strings.TrimPrefix(r.URL.Path, "/local"), body)
	if err != nil {
		write(w, 502, map[string]string{"error": "GitHub integration unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(raw)
}

func (s *Server) proxyGitHubIssueTemplates(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	path := "/v1" + strings.TrimPrefix(r.URL.Path, "/local")
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid issue template payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"error": "invalid issue template JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"error": "issue templates service unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(raw)
}

func (s *Server) proxyA2ARooms(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if id := r.PathValue("id"); id != "" {
		if id == "." || id == ".." || strings.ContainsAny(id, "/\\") {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid room ID"})
			return
		}
	}
	path := "/v1" + strings.TrimPrefix(r.URL.Path, "/local")
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	var body any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid a2a room payload"})
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if !json.Valid(raw) {
				write(w, http.StatusBadRequest, map[string]string{"error": "invalid a2a room JSON"})
				return
			}
			body = json.RawMessage(raw)
		}
	}
	code, raw, err := s.d.client.call(r.Context(), r.Method, path, body)
	if err != nil {
		write(w, http.StatusBadGateway, map[string]string{"error": "a2a room service unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(raw)
}
