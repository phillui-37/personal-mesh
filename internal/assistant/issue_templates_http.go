package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// SetIssueTemplateStore binds the Cockpit-editable GitHub issue template store to Server.
func (s *Server) SetIssueTemplateStore(store *IssueTemplateStore, ownerID string) {
	s.personaMu.Lock()
	s.issueTemplateStore = store
	s.issueTemplateOwnerID = strings.TrimSpace(ownerID)
	s.personaMu.Unlock()
}

func (s *Server) getIssueTemplateStore() (*IssueTemplateStore, string) {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	return s.issueTemplateStore, s.issueTemplateOwnerID
}

func (s *Server) handleListIssueTemplates(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getIssueTemplateStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "issue_templates_disabled", "error": "issue template store is not configured"})
		return
	}
	q := r.URL.Query()
	filter := IssueTemplateListFilter{
		Repo: strings.TrimSpace(q.Get("repo")),
	}
	if rawEn := strings.TrimSpace(q.Get("enabled")); rawEn != "" {
		if parsed, err := strconv.ParseBool(rawEn); err == nil {
			filter.Enabled = &parsed
		}
	}
	items, seeded, err := st.List(r.Context(), owner, filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if items == nil {
		items = []IssueTemplate{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"templates":       items,
		"defaults_seeded": seeded,
	})
}

func (s *Server) handleCreateIssueTemplate(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getIssueTemplateStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "issue_templates_disabled", "error": "issue template store is not configured"})
		return
	}
	in, ok := decodeIssueTemplatePayload(w, r)
	if !ok {
		return
	}
	created, err := st.Create(r.Context(), owner, in)
	if err != nil {
		writeIssueTemplateStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleUpdateIssueTemplate(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getIssueTemplateStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "issue_templates_disabled", "error": "issue template store is not configured"})
		return
	}
	in, ok := decodeIssueTemplatePayload(w, r)
	if !ok {
		return
	}
	updated, err := st.Update(r.Context(), owner, r.PathValue("id"), in)
	if err != nil {
		writeIssueTemplateStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteIssueTemplate(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getIssueTemplateStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "issue_templates_disabled", "error": "issue template store is not configured"})
		return
	}
	id := r.PathValue("id")
	if err := st.Delete(r.Context(), owner, id); err != nil {
		writeIssueTemplateStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

func (s *Server) handleResetIssueTemplateDefaults(w http.ResponseWriter, r *http.Request) {
	st, owner := s.getIssueTemplateStore()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	if st == nil || owner == "" {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"code": "issue_templates_disabled", "error": "issue template store is not configured"})
		return
	}
	restored, items, err := st.ResetDefaults(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if items == nil {
		items = []IssueTemplate{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"restored":  restored,
		"templates": items,
	})
}

func decodeIssueTemplatePayload(w http.ResponseWriter, r *http.Request) (IssueTemplateInput, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "issue template payload exceeds 32 KiB limit"})
			return IssueTemplateInput{}, false
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read issue template payload"})
		return IssueTemplateInput{}, false
	}
	var in IssueTemplateInput
	dec := json.NewDecoder(strings.NewReader(string(body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid issue template payload"})
		return IssueTemplateInput{}, false
	}
	return in, true
}

func writeIssueTemplateStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrIssueTemplateInvalid):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	case errors.Is(err, ErrIssueTemplateNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	case errors.Is(err, ErrIssueTemplateConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
}
