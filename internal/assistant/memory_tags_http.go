package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// SetMemoryTagSettings binds live max-active-tag lookup for Cockpit Tag Manager endpoints.
func (s *Server) SetMemoryTagSettings(maxActiveFn func() int) {
	s.personaMu.Lock()
	s.memoryMaxTagsFn = maxActiveFn
	s.personaMu.Unlock()
}

func (s *Server) requireMemoryTagRegistry(w http.ResponseWriter, r *http.Request) (MemoryTagRegistry, string, int, bool) {
	reg, ok := s.ledger.(MemoryTagRegistry)
	if !ok || reg == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "memory tag registry is unavailable on this ledger",
		})
		return nil, "", 0, false
	}
	owner := ""
	if identity, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		if identity.Role != "user" {
			writeJSON(w, http.StatusForbidden, map[string]string{"code": "forbidden", "error": "memory tag management requires user role"})
			return nil, "", 0, false
		}
		owner = strings.TrimSpace(identity.OwnerID)
	}
	if owner == "" {
		owner = strings.TrimSpace(r.URL.Query().Get("owner_id"))
	}
	if owner == "" {
		s.personaMu.Lock()
		owner = strings.TrimSpace(s.personaOwnerID)
		if owner == "" {
			owner = strings.TrimSpace(s.selfEvolveOwnerID)
		}
		s.personaMu.Unlock()
	}
	if owner == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "owner_id is required"})
		return nil, "", 0, false
	}
	s.personaMu.Lock()
	maxFn := s.memoryMaxTagsFn
	s.personaMu.Unlock()
	maxActive := DefaultMaxActiveMemoryTags
	if maxFn != nil {
		if v := maxFn(); v > 0 {
			maxActive = v
		}
	}
	return reg, owner, maxActive, true
}

func (s *Server) handleListMemoryTags(w http.ResponseWriter, r *http.Request) {
	reg, owner, _, ok := s.requireMemoryTagRegistry(w, r)
	if !ok {
		return
	}
	includeArchived := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("include_archived")), "true")
	tags, err := reg.ListTags(r.Context(), owner, includeArchived, "local")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
		return
	}
	if tags == nil {
		tags = []MemoryTag{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"tags": tags})
}

func (s *Server) handleCreateMemoryTag(w http.ResponseWriter, r *http.Request) {
	reg, owner, maxActive, ok := s.requireMemoryTagRegistry(w, r)
	if !ok {
		return
	}
	var req MemoryTagCreateRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid tag JSON payload"})
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "trailing JSON data"})
		return
	}
	tag, err := reg.CreateTag(r.Context(), owner, req, maxActive)
	switch {
	case errors.Is(err, ErrMemoryTagInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case errors.Is(err, ErrMemoryTagConflict), errors.Is(err, ErrMemoryTagCapHit):
		writeJSON(w, http.StatusConflict, map[string]string{"code": "conflict", "error": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
	default:
		writeJSON(w, http.StatusCreated, tag)
	}
}

func (s *Server) handleUpdateMemoryTag(w http.ResponseWriter, r *http.Request) {
	reg, owner, _, ok := s.requireMemoryTagRegistry(w, r)
	if !ok {
		return
	}
	tagID := strings.TrimSpace(r.PathValue("tag_id"))
	var req MemoryTagUpdateRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid tag update JSON"})
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "trailing JSON data"})
		return
	}
	tag, err := reg.UpdateTag(r.Context(), owner, tagID, req)
	switch {
	case errors.Is(err, ErrMemoryTagNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": err.Error()})
	case errors.Is(err, ErrMemoryTagInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case errors.Is(err, ErrMemoryTagConflict), errors.Is(err, ErrMemoryTagCapHit):
		writeJSON(w, http.StatusConflict, map[string]string{"code": "conflict", "error": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
	default:
		writeJSON(w, http.StatusOK, tag)
	}
}

func (s *Server) handleMergeMemoryTag(w http.ResponseWriter, r *http.Request) {
	reg, owner, _, ok := s.requireMemoryTagRegistry(w, r)
	if !ok {
		return
	}
	sourceID := strings.TrimSpace(r.PathValue("tag_id"))
	var req struct {
		TargetTagID string `json:"target_tag_id"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<10))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid merge JSON payload"})
		return
	}
	tag, err := reg.MergeTag(r.Context(), owner, sourceID, req.TargetTagID)
	switch {
	case errors.Is(err, ErrMemoryTagNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": err.Error()})
	case errors.Is(err, ErrMemoryTagInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
	default:
		writeJSON(w, http.StatusOK, tag)
	}
}

func (s *Server) handleDeleteMemoryTag(w http.ResponseWriter, r *http.Request) {
	reg, owner, _, ok := s.requireMemoryTagRegistry(w, r)
	if !ok {
		return
	}
	tagID := strings.TrimSpace(r.PathValue("tag_id"))
	err := reg.DeleteTag(r.Context(), owner, tagID)
	switch {
	case errors.Is(err, ErrMemoryTagNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": err.Error()})
	case errors.Is(err, ErrMemoryTagInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case err != nil:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": err.Error()})
	default:
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "tag_id": tagID})
	}
}
