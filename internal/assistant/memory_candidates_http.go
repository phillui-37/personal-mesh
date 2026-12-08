package assistant

import (
	"net/http"
	"strings"
)

func (s *Server) handleMemoryCandidates(w http.ResponseWriter, r *http.Request) {
	ownerID := s.memoryCandidateOwner(r)
	if ownerID == "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "owner identity is required"})
		return
	}
	store := memoryCandidateStoreFor(s.ledger)
	items, err := store.ListPending(r.Context(), ownerID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list memory candidates"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"candidates": items})
}

func (s *Server) handleMemoryCandidateDecision(w http.ResponseWriter, r *http.Request) {
	ownerID := s.memoryCandidateOwner(r)
	id := strings.TrimSpace(r.PathValue("id"))
	if ownerID == "" || id == "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "owner identity is required"})
		return
	}
	store := memoryCandidateStoreFor(s.ledger)
	var candidate MemoryCandidate
	var err error
	if strings.HasSuffix(r.URL.Path, "/approve") {
		candidate, err = store.Approve(r.Context(), ownerID, id, s.ledger)
	} else {
		candidate, err = store.Dismiss(r.Context(), ownerID, id)
	}
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "candidate is unavailable or already decided"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"candidate": candidate})
}

func (s *Server) memoryCandidateOwner(r *http.Request) string {
	if identity, ok := r.Context().Value(authIdentityKey{}).(DeviceIdentity); ok {
		return strings.TrimSpace(identity.OwnerID)
	}
	return ""
}
