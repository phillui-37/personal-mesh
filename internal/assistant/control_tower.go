package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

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

type towerOverview struct {
	Ops struct {
		towerDomain
		Workers struct {
			Total  int `json:"total"`
			Online int `json:"online"`
		} `json:"workers"`
		PendingApprovalCount int         `json:"pending_approval_count"`
		PendingApprovals     []towerTask `json:"pending_approvals"`
		ActiveTaskCount      int         `json:"active_task_count"`
		RecentTasks          []towerTask `json:"recent_tasks"`
	} `json:"ops"`
	Personal towerDomain `json:"personal"`
}

func (s *Server) handleControlTower(w http.ResponseWriter, r *http.Request) {
	s.personaMu.Lock()
	owner, provider := s.cockpitOwnerID, s.deviceStatusProvider
	if owner == "" {
		owner = s.deviceStatusOwnerID
	}
	if owner == "" && s.profiles != nil {
		owner = s.profiles.owner
	}
	s.personaMu.Unlock()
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
	overview, err := s.controlTowerOverview(r.Context(), store, provider, owner)
	if err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "overview_unavailable", "could not load control tower overview")
		return
	}
	writeJSON(w, http.StatusOK, overview)
}

func (s *Server) controlTowerOverview(ctx context.Context, store PrivilegeStore, provider DeviceStatusProvider, owner string) (*towerOverview, error) {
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
	for _, c := range capabilities {
		section := &ops.towerDomain
		if c.Domain == contracts.DomainPersonal {
			section = &view.Personal
		}
		sections[capabilityKey{c.Account, c.Action}] = section
		section.Capabilities = append(section.Capabilities, c)
	}
	// A compiled-in, offline descriptor. Reading the dashboard must never enroll
	// an account, poll a provider, or count as an owner using the adapter.
	calendar := capabilityKey{defaultCalendarAccount, defaultCalendarAction}
	if sections[calendar] == nil {
		sections[calendar] = &view.Personal
		view.Personal.Capabilities = append(view.Personal.Capabilities, CapabilityStatus{
			CapabilityPrivilege: disabledPrivilege(calendar.account, calendar.action),
		})
	}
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
		b := t.ApprovalBinding
		return b == nil || sections[capabilityKey{b.Account, b.Action}] != &view.Personal
	}
	ops.PendingApprovals = []towerTask{}
	ops.RecentTasks = []towerTask{}
	for _, task := range active {
		if !isOps(task) {
			continue
		}
		ops.ActiveTaskCount++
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
