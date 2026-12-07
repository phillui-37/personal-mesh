package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// SetAffectStore binds the opt-in Lane 1 persona affect engine store to Server.
func (s *Server) SetAffectStore(store *AffectStore, ownerID string) {
	s.personaMu.Lock()
	s.affectStore = store
	s.affectOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) getAffect() (*AffectStore, string) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.affectStore, s.affectOwnerID
}

func (s *Server) handleAffectOverview(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getAffect()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "affect_disabled", "error": "affect engine is not configured"})
		return
	}
	ov, err := st.Overview(r.Context(), owner, r.URL.Query().Get("persona_id"))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleAffectPutSettings(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getAffect()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "affect_disabled", "error": "affect engine is not configured"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "affect settings payload exceeds size limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read affect settings payload"})
		return
	}
	var req struct {
		Enabled bool   `json:"enabled"`
		Mode    string `json:"mode"`
	}
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid affect settings payload"})
		return
	}
	saved, err := st.SaveSettings(r.Context(), owner, req.Enabled, req.Mode)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrAffectInvalid) {
			status = http.StatusBadRequest
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleAffectReset(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getAffect()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "affect_disabled", "error": "affect engine is not configured"})
		return
	}
	reset, err := st.ResetState(r.Context(), owner, r.URL.Query().Get("persona_id"))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, reset)
}
