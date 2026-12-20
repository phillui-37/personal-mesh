package assistant

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path"
)

type reminderList struct {
	Reminders        []Reminder         `json:"reminders"`
	PendingProposals []ReminderProposal `json:"pending_proposals"`
}

func (s *Server) handleReminders(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	owner := s.controlTowerOwner()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	store, ok := s.store.(ReminderStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "store_unavailable", "reminder store unavailable")
		return
	}
	ctx := r.Context()
	var result any
	var err error
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		var list reminderList
		list.Reminders, err = store.ListReminders(ctx, owner)
		if err == nil {
			list.PendingProposals, err = store.ListPendingReminderProposals(ctx, owner, s.clock())
		}
		result = list
	} else {
		action, id := path.Base(r.URL.Path), r.PathValue("id")
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		dec.DisallowUnknownFields()
		if action == "propose" {
			var input ReminderInput
			if dec.Decode(&input) != nil || dec.Decode(new(any)) != io.EOF {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid reminder proposal")
				return
			}
			result, err = store.ProposeReminder(ctx, owner, input, s.clock)
		} else {
			// Decisions take only the path ID. Never accept a replacement payload.
			var empty *struct{}
			if e := dec.Decode(&empty); e != io.EOF && (e != nil || empty == nil || dec.Decode(new(any)) != io.EOF) {
				writeAPIError(w, http.StatusBadRequest, "invalid_request", "expected an empty request")
				return
			}
			switch action {
			case "approve":
				result, err = store.ApproveReminderProposal(ctx, owner, id, s.clock)
			case "reject":
				result, err = store.RejectReminderProposal(ctx, owner, id, s.clock)
			case "complete":
				result, err = store.CompleteReminder(ctx, owner, id, s.clock)
			default:
				http.NotFound(w, r)
				return
			}
		}
	}
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, ErrInvalidReminder):
		writeAPIError(w, http.StatusBadRequest, "invalid_reminder", "provide a title of 1–256 characters and notes up to 4096 characters")
	case errors.Is(err, ErrForbidden):
		writeAPIError(w, http.StatusForbidden, "forbidden", "owner access required")
	case errors.Is(err, ErrReminderDisabled):
		writeAPIError(w, http.StatusForbidden, "reminder_disabled", ErrReminderDisabled.Error())
	case errors.Is(err, ErrReminderNotFound):
		writeAPIError(w, http.StatusNotFound, "not_found", ErrReminderNotFound.Error())
	case errors.Is(err, ErrApprovalExpired):
		writeAPIError(w, http.StatusConflict, "proposal_expired", "reminder proposal expired")
	case errors.Is(err, ErrReminderStale):
		writeAPIError(w, http.StatusConflict, "proposal_stale", ErrReminderStale.Error())
	case errors.Is(err, ErrReminderDecided):
		writeAPIError(w, http.StatusConflict, "already_decided", ErrReminderDecided.Error())
	default:
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "unable to process reminder")
	}
}
