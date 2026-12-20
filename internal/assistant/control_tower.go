package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

type towerDomain struct {
	Capabilities    []CapabilityStatus      `json:"capabilities"`
	Recommendations []HygieneRecommendation `json:"recommendations"`
}

// Only expose the fields needed for navigation, never task inputs or approval payloads.
type towerTask struct {
	ID     string               `json:"id"`
	Title  string               `json:"title"`
	Status contracts.TaskStatus `json:"status"`
}

type towerWorkers struct {
	Total int `json:"total"`
	Online int `json:"online"`
}

type towerOverview struct {
	CalendarConfigured bool `json:"calendar_configured"`
	DigestTime string `json:"digest_time"`
	Timezone string `json:"timezone"`
	Ops struct {
		towerDomain
		Workers towerWorkers `json:"workers"`
		PendingApprovalCount int         `json:"pending_approval_count"`
		PendingApprovals     []towerTask `json:"pending_approvals"`
		ActiveTaskCount      int         `json:"active_task_count"`
		ActiveTasks          []towerTask `json:"-"`
		FailedTasks          []towerTask `json:"-"`
		RecentTasks          []towerTask `json:"recent_tasks"`
	} `json:"ops"`
	Personal towerDomain `json:"personal"`
}

func (s *Server) controlTowerOwner() string {
	s.personaMu.Lock()
	defer s.personaMu.Unlock()
	owner := s.cockpitOwnerID
	if owner == "" {
		owner = s.deviceStatusOwnerID
	}
	if owner == "" && s.profiles != nil {
		owner = s.profiles.owner
	}
	if owner == "" && s.runtimeSettings != nil {
		owner = s.runtimeSettings.ownerID
	}
	return owner
}

func (s *Server) handleControlTower(w http.ResponseWriter, r *http.Request) {
	owner := s.controlTowerOwner()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	store, ok := s.store.(PrivilegeStore)
	if !ok {
		writeAPIError(w, http.StatusServiceUnavailable, "store_unavailable", "privilege store unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodPut {
		var req struct {
			Account string                   `json:"account"`
			Action  string                   `json:"action"`
			Domain  contracts.Domain         `json:"domain"`
			Level   contracts.PrivilegeLevel `json:"level"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF {
			writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid privilege request")
			return
		}
		p, err := store.SetPrivilege(r.Context(), req.Account, req.Action, req.Domain, req.Level, "owner")
		if errors.Is(err, ErrInvalidPrivilege) {
			writeAPIError(w, http.StatusBadRequest, "invalid_privilege", "invalid capability, domain or level")
			return
		}
		if err != nil {
			writeAPIError(w, http.StatusInternalServerError, "internal_error", "could not update privilege")
			return
		}
		writeJSON(w, http.StatusOK, p)
		return
	}
	overview, err := s.controlTowerOverview(r.Context(), store, owner)
	if err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "overview_unavailable", "could not load control tower overview")
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

func (s *Server) controlTowerOverview(ctx context.Context, store PrivilegeStore, owner string) (*towerOverview, error) {
	s.personaMu.Lock()
	provider, extraCapsFn := s.deviceStatusProvider, s.controlTowerCapsFn
	s.personaMu.Unlock()
	capabilities, err := store.ListCapabilities(ctx)
	if err != nil {
		return nil, err
	}
	recs := evaluateHygieneRecommendations(capabilities, s.clock().UTC())
	var view towerOverview
	ops := &view.Ops
	for _, section := range []*towerDomain{&ops.towerDomain, &view.Personal} {
		section.Capabilities = []CapabilityStatus{}
		section.Recommendations = []HygieneRecommendation{}
	}
	sections := make(map[capabilityKey]*towerDomain)
	capIndex := make(map[capabilityKey]int)
	for _, c := range capabilities {
		section := &ops.towerDomain
		if c.Domain == contracts.DomainPersonal {
			section = &view.Personal
		}
		key := capabilityKey{c.Account, c.Action}
		sections[key] = section
		capIndex[key] = len(section.Capabilities)
		section.Capabilities = append(section.Capabilities, c)
	}
	if extraCapsFn != nil {
		for _, desc := range extraCapsFn() {
			if !validCapabilityKey(desc.Account, desc.Action) {
				continue
			}
			section := &ops.towerDomain
			if desc.Domain == contracts.DomainPersonal {
				section = &view.Personal
			} else {
				desc.Domain = contracts.DomainOps
			}
			key := capabilityKey{desc.Account, desc.Action}
			if existingSection := sections[key]; existingSection == nil {
				sections[key] = section
				capIndex[key] = len(section.Capabilities)
				section.Capabilities = append(section.Capabilities, CapabilityStatus{
					CapabilityPrivilege: desc,
				})
			} else if idx, ok := capIndex[key]; ok {
				// Telemetry rows can exist at policy_revision=0 before the owner sets an explicit
				// policy; expose the active fallback level without mutating stored state.
				if existingSection.Capabilities[idx].PolicyRevision == "0" && desc.Level != "" && desc.Level != contracts.PrivilegeL0 {
					existingSection.Capabilities[idx].Level = desc.Level
				}
			}
		}
	}
	// An overview is inert. No enrollment, provider reads or telemetry here.
	describe := func(section *towerDomain, account, action string) {
		key := capabilityKey{account, action}
		if sections[key] != nil {
			return
		}
		sections[key] = section
		capIndex[key] = len(section.Capabilities)
		section.Capabilities = append(section.Capabilities, CapabilityStatus{
			CapabilityPrivilege: disabledPrivilege(account, action),
		})
	}
	describe(&view.Personal, defaultCalendarAccount, defaultCalendarAction)
	describe(&view.Personal, reminderAccount, reminderAction)
	if ctrl := s.runtimeSettingsCtrl(); ctrl != nil {
		for _, dag := range ctrl.base.Consumers.RoutineAllowedDAGs {
			describe(&ops.towerDomain, "dagu", "routine:"+dag)
		}
		view.CalendarConfigured = ctrl.base.Calendar.URL != "" || ctrl.secrets.Get(SecretCalendarFeed) != ""
	}
	at, quiet := s.digestSchedule()
	view.DigestTime, view.Timezone = at, quiet.Timezone
	for _, rec := range recs {
		if section := sections[capabilityKey{rec.Account, rec.Action}]; section != nil {
			section.Recommendations = append(section.Recommendations, rec)
		}
	}

	fleet, err := s.liveDeviceFleet(ctx, provider, owner)
	if err != nil {
		return nil, err
	}
	for _, device := range fleet.Devices {
		if device.CodeWorker || device.Role == "worker" {
			ops.Workers.Total++
			if device.Status == DeviceBusy || device.Status == DeviceIdle {
				ops.Workers.Online++
			}
		}
	}
	active, err := s.store.ListTasks(ctx, TaskFilter{ExcludeTerminal: true})
	if err != nil {
		return nil, err
	}
	recent, err := s.store.ListTasks(ctx, TaskFilter{Limit: 10})
	if err != nil {
		return nil, err
	}
	isOps := func(t contracts.Task) bool {
		if t.Domain == contracts.DomainPersonal {
			return false
		}
		b := t.ApprovalBinding
		// Unbound conversation titles can be the owner's private input.
		if b == nil && t.Domain != contracts.DomainOps && (t.ConversationID != "" || t.OriginChannel != nil) {
			return false
		}
		return b == nil || (!personalCapability(b.Account, b.Action) && sections[capabilityKey{b.Account, b.Action}] != &view.Personal)
	}
	failed, err := s.store.ListTasks(ctx, TaskFilter{Status: contracts.TaskFailed, Limit: 10})
	if err != nil {
		return nil, err
	}
	ops.FailedTasks = []towerTask{}
	since := s.clock().Add(-24 * time.Hour)
	for _, task := range failed {
		if !task.UpdatedAt.Before(since) && isOps(task) {
			ops.FailedTasks = append(ops.FailedTasks, towerTask{task.ID, task.Title, task.Status})
		}
	}
	ops.PendingApprovals = []towerTask{}
	ops.ActiveTasks = []towerTask{}
	ops.RecentTasks = []towerTask{}
	for _, task := range active {
		if !isOps(task) {
			continue
		}
		ops.ActiveTaskCount++
		ops.ActiveTasks = append(ops.ActiveTasks, towerTask{task.ID, task.Title, task.Status})
		if task.Status == contracts.TaskWaitingApproval {
			ops.PendingApprovals = append(ops.PendingApprovals, towerTask{task.ID, task.Title, task.Status})
		}
	}
	ops.PendingApprovalCount = len(ops.PendingApprovals)
	for _, task := range recent {
		if isOps(task) {
			ops.RecentTasks = append(ops.RecentTasks, towerTask{task.ID, task.Title, task.Status})
		}
	}
	return &view, nil
}
