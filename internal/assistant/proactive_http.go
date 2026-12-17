package assistant

import (
	"context"
	"net/http"
	"strings"
)

// ProactiveStatusResponse summarizes live proactive delivery state and recent outreach turns.
type ProactiveStatusResponse struct {
	OwnerID                   string          `json:"owner_id"`
	ChannelOrder              []string        `json:"channel_order"`
	ResolvedChannel           string          `json:"resolved_channel"`
	TelegramReady             bool            `json:"telegram_ready"`
	QuietHoursActive          bool            `json:"quiet_hours_active"`
	QuietHoursTimezone        string                 `json:"quiet_hours_timezone"`
	UnnotifiedSelfEvolveCount int                    `json:"unnotified_self_evolve_count"`
	PreGate                   *ProactivePreGateState `json:"pre_gate,omitempty"`
	RecentTurns               []ProactiveTurnRecord  `json:"recent_turns"`
}

// ProactiveDigestResult summarizes one manual or scheduled self-evolve approval digest dispatch.
type ProactiveDigestResult struct {
	Dispatched  bool     `json:"dispatched"`
	ProposalIDs []string `json:"proposal_ids"`
	Channel     string   `json:"channel,omitempty"`
	TurnID      string   `json:"turn_id,omitempty"`
	Message     string   `json:"message"`
}

// ProactiveController exposes status inspection and manual digest/chat actions for Cockpit.
type ProactiveController struct {
	OwnerID     string
	Status      func(ctx context.Context, ownerID string) (ProactiveStatusResponse, error)
	DigestNow   func(ctx context.Context, ownerID string) (ProactiveDigestResult, error)
	DryRunChat  func(ctx context.Context, ownerID string) (ProactiveChatRunResult, error)
	TriggerChat func(ctx context.Context, ownerID string) (ProactiveChatRunResult, error)
}

// SetProactiveController attaches proactive outreach status/action handlers to the API server.
func (s *Server) SetProactiveController(ctrl *ProactiveController) {
	s.personaMu.Lock()
	s.proactiveCtrl = ctrl
	s.personaMu.Unlock()
}

func (s *Server) requireProactiveOwner(w http.ResponseWriter, r *http.Request) (*ProactiveController, string, bool) {
	s.personaMu.Lock()
	ctrl := s.proactiveCtrl
	s.personaMu.Unlock()
	if ctrl == nil || strings.TrimSpace(ctrl.OwnerID) == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "proactive outreach controller is not configured",
		})
		return nil, "", false
	}
	owner := strings.TrimSpace(ctrl.OwnerID)
	if identity, bound := r.Context().Value(authIdentityKey{}).(DeviceIdentity); bound {
		if identity.Role != "user" || strings.TrimSpace(identity.OwnerID) != owner {
			writeJSON(w, http.StatusForbidden, map[string]string{
				"code":  "forbidden",
				"error": "proactive outreach access restricted to owning principal",
			})
			return nil, "", false
		}
	}
	return ctrl, owner, true
}

func (s *Server) handleGetProactiveStatus(w http.ResponseWriter, r *http.Request) {
	ctrl, owner, ok := s.requireProactiveOwner(w, r)
	if !ok {
		return
	}
	if ctrl.Status == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "proactive status provider unavailable",
		})
		return
	}
	resp, err := ctrl.Status(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"code":  "internal_error",
			"error": "failed to load proactive status",
		})
		return
	}
	if resp.RecentTurns == nil {
		resp.RecentTurns = []ProactiveTurnRecord{}
	}
	if resp.ChannelOrder == nil {
		resp.ChannelOrder = []string{"telegram", "web"}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handlePostProactiveDigestNow(w http.ResponseWriter, r *http.Request) {
	ctrl, owner, ok := s.requireProactiveOwner(w, r)
	if !ok {
		return
	}
	if ctrl.DigestNow == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "proactive approval digest trigger unavailable",
		})
		return
	}
	res, err := ctrl.DigestNow(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"code":  "internal_error",
			"error": err.Error(),
		})
		return
	}
	if res.ProposalIDs == nil {
		res.ProposalIDs = []string{}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handlePostProactiveChatDryRun(w http.ResponseWriter, r *http.Request) {
	ctrl, owner, ok := s.requireProactiveOwner(w, r)
	if !ok {
		return
	}
	if ctrl.DryRunChat == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "proactive chat engine is not configured",
		})
		return
	}
	res, err := ctrl.DryRunChat(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"code":  "internal_error",
			"error": err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handlePostProactiveChatTrigger(w http.ResponseWriter, r *http.Request) {
	ctrl, owner, ok := s.requireProactiveOwner(w, r)
	if !ok {
		return
	}
	if ctrl.TriggerChat == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"code":  "unavailable",
			"error": "proactive chat engine is not configured",
		})
		return
	}
	res, err := ctrl.TriggerChat(r.Context(), owner)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"code":  "internal_error",
			"error": err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, res)
}
