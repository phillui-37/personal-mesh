package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// SetSelfEvolveEngine attaches the optional SelfEvolveEngine and its bound owning principal
// to the assistant HTTP API server.
func (s *Server) SetSelfEvolveEngine(engine *SelfEvolveEngine, ownerID string) {
	s.personaMu.Lock()
	s.selfEvolve = engine
	s.selfEvolveOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) getSelfEvolve() (*SelfEvolveEngine, string) {
	s.personaMu.Lock()
	eng := s.selfEvolve
	owner := s.selfEvolveOwnerID
	if owner == "" {
		owner = s.personaOwnerID
	}
	s.personaMu.Unlock()
	return eng, owner
}

func (s *Server) handleSelfEvolveOverview(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	persona := strings.TrimSpace(r.URL.Query().Get("persona"))
	ov, err := eng.Store().BuildOverview(r.Context(), owner, persona)
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleSelfEvolvePutSettings(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	var req SelfEvolveSettings
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid self-evolve settings payload"})
		return
	}
	req.OwnerID = owner
	saved, err := eng.Store().SaveSettings(r.Context(), req)
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleSelfEvolveDiary(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	persona := strings.TrimSpace(r.URL.Query().Get("persona"))
	if r.Method == http.MethodGet {
		q := r.URL.Query().Get("q")
		date := strings.TrimSpace(r.URL.Query().Get("date"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		entries, err := eng.Store().SearchDiary(r.Context(), owner, persona, q, date, limit, offset)
		if err != nil {
			writeSelfEvolveErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
		return
	}
	var req struct {
		PersonaID string `json:"persona_id,omitempty"`
		Content   string `json:"content"`
		Summary   string `json:"summary,omitempty"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid diary entry payload"})
		return
	}
	if req.PersonaID != "" {
		persona = req.PersonaID
	}
	entry, err := eng.Store().AppendDiary(r.Context(), owner, persona, req.Content, req.Summary, "cockpit")
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, entry)
}

func (s *Server) handleSelfEvolveRunSleep(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	var req struct {
		PersonaID string `json:"persona_id,omitempty"`
		ForceIdle bool   `json:"force_idle,omitempty"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"code": "payload_too_large", "error": "sleep trigger payload exceeds size limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "failed to read sleep trigger payload"})
		return
	}
	if len(strings.TrimSpace(string(body))) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if jerr := dec.Decode(&req); jerr != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid sleep trigger payload"})
			return
		}
	}
	res, err := eng.RunSleep(r.Context(), RunSleepOptions{
		OwnerID:   owner,
		PersonaID: req.PersonaID,
		ForceIdle: req.ForceIdle,
	})
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSelfEvolveRunDiaryReview(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	var req struct {
		PersonaID string `json:"persona_id,omitempty"`
		Force     *bool  `json:"force,omitempty"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"code": "payload_too_large", "error": "diary review trigger payload exceeds size limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "failed to read diary review trigger payload"})
		return
	}
	if len(strings.TrimSpace(string(body))) > 0 {
		dec := json.NewDecoder(strings.NewReader(string(body)))
		dec.DisallowUnknownFields()
		if jerr := dec.Decode(&req); jerr != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid diary review trigger payload"})
			return
		}
	}
	force := true
	if req.Force != nil {
		force = *req.Force
	}
	res, err := eng.RunDailyDiaryReview(r.Context(), RunDiaryReviewOptions{
		OwnerID:   owner,
		PersonaID: req.PersonaID,
		Force:     force,
	})
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSelfEvolveProposalDecision(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if strings.HasSuffix(r.URL.Path, "/approve") {
		prop, state, err := eng.Store().ApproveProposal(r.Context(), owner, id)
		if err != nil {
			writeSelfEvolveErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"proposal": prop, "state": state})
		return
	}
	prop, err := eng.Store().RejectProposal(r.Context(), owner, id)
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"proposal": prop})
}

func (s *Server) handleSelfEvolveRollback(w http.ResponseWriter, r *http.Request) {
	eng, owner := s.getSelfEvolve()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if eng == nil || eng.Store() == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "self_evolve_disabled", "error": "self-evolve storage is not configured"})
		return
	}
	var req struct {
		PersonaID     string `json:"persona_id,omitempty"`
		TargetVersion int    `json:"target_version"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": "invalid rollback payload"})
		return
	}
	state, err := eng.Store().RollbackPersonaVersion(r.Context(), owner, req.PersonaID, req.TargetVersion)
	if err != nil {
		writeSelfEvolveErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func writeSelfEvolveErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrSelfEvolveInvalid), errors.Is(err, ErrSelfEvolveSecret), errors.Is(err, ErrSelfEvolveSafetyBlock):
		writeJSON(w, http.StatusBadRequest, map[string]string{"code": "invalid_request", "error": err.Error()})
	case errors.Is(err, ErrSelfEvolveNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"code": "not_found", "error": err.Error()})
	case errors.Is(err, ErrSelfEvolveConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"code": "self_evolve_conflict", "error": err.Error()})
	case errors.Is(err, ErrSelfEvolveDailyCap):
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"code": "daily_limit_reached", "error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"code": "internal_error", "error": "self-evolve operation failed"})
	}
}
