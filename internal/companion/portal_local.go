package companion

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func newLocalEventID(prefix string) string {
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("%s-%d-%s", prefix, time.Now().UTC().UnixMilli(), hex.EncodeToString(buf[:]))
}

// SendLocalChat submits an interactive chat message from the local Companion Web Portal
// to assistant-core via the authenticated channel ingress.
func (d *Daemon) SendLocalChat(ctx context.Context, text string) (ChannelIngressReceipt, error) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return ChannelIngressReceipt{}, errors.New("chat message text is required")
	}
	msg := contracts.ChannelMessage{
		Provider:       "web",
		AccountID:      d.cfg.DeviceID,
		SourceEventID:  newLocalEventID("web-chat"),
		PrincipalID:    d.cfg.OwnerID,
		EventKind:      contracts.EventMessage,
		ConversationID: fmt.Sprintf("web:%s:%s", d.cfg.DeviceID, d.cfg.OwnerID),
		ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: d.cfg.DeviceID},
		Text:           trimmed,
		IsDirect:       true,
		EmittedAt:      time.Now().UTC(),
	}
	return d.client.SendChannelMessage(ctx, msg)
}

// SendLocalTaskAction submits a deterministic owner task command (approve, edit, reject, cancel)
// through assistant-core's fail-closed Lane 1 channel ingress.
func (d *Daemon) SendLocalTaskAction(ctx context.Context, taskID, action, note string) (ChannelIngressReceipt, error) {
	id := strings.TrimSpace(taskID)
	if id == "" {
		return ChannelIngressReceipt{}, errors.New("task id is required")
	}
	act := strings.ToLower(strings.TrimSpace(action))
	switch act {
	case "approve", "edit", "reject", "cancel":
	default:
		return ChannelIngressReceipt{}, fmt.Errorf("unsupported task action %q", action)
	}
	cmdText := fmt.Sprintf("/%s %s", act, id)
	if trimmedNote := strings.TrimSpace(note); trimmedNote != "" {
		cmdText += " " + trimmedNote
	}
	evKind := contracts.EventApproval
	if act == "cancel" {
		evKind = contracts.EventMessage
	}
	msg := contracts.ChannelMessage{
		Provider:       "web",
		AccountID:      d.cfg.DeviceID,
		SourceEventID:  newLocalEventID("web-" + act),
		PrincipalID:    d.cfg.OwnerID,
		EventKind:      evKind,
		ConversationID: fmt.Sprintf("web:%s:%s", d.cfg.DeviceID, d.cfg.OwnerID),
		ReplyTarget:    &contracts.ReplyTarget{Channel: "web", Address: d.cfg.DeviceID},
		Text:           cmdText,
		IsDirect:       true,
		EmittedAt:      time.Now().UTC(),
	}
	return d.client.SendChannelMessage(ctx, msg)
}

// ListLocalTasks retrieves active and recent tasks from assistant-core.
func (d *Daemon) ListLocalTasks(ctx context.Context, statusFilter string) ([]contracts.Task, error) {
	return d.client.ListTasks(ctx, statusFilter)
}

// ListLocalWebReplies retrieves actual persisted reply.web messages for this device.
func (d *Daemon) ListLocalWebReplies(ctx context.Context, limit int) ([]WebReplyItem, error) {
	return d.client.ListWebReplies(ctx, limit)
}

// AckLocalWebReply marks a reply.web entry as dismissed on assistant-core.
func (d *Daemon) AckLocalWebReply(ctx context.Context, actionID string) error {
	return d.client.AckWebReply(ctx, actionID)
}

// AckLocalTask marks a terminal task as acknowledged on assistant-core.
func (d *Daemon) AckLocalTask(ctx context.Context, taskID string) error {
	return d.client.AckTask(ctx, taskID)
}

// GetLocalPersonaBase fetches the private Lane-1 base persona card from assistant-core.
func (d *Daemon) GetLocalPersonaBase(ctx context.Context) (PersonaBaseDoc, error) {
	return d.client.GetPersonaBase(ctx)
}

// UpdateLocalPersonaBase updates and hot-reloads the private Lane-1 base persona card on assistant-core.
func (d *Daemon) UpdateLocalPersonaBase(ctx context.Context, content, expectedSHA256 string) (PersonaBaseDoc, error) {
	return d.client.UpdatePersonaBase(ctx, content, expectedSHA256)
}

// GetLocalInfoSources proxies GET /v1/info-sources for the Cockpit Knowledge panel.
func (d *Daemon) GetLocalInfoSources(ctx context.Context) (InfoSourcesDoc, error) {
	return d.client.GetInfoSources(ctx)
}

// UpdateLocalInfoSources proxies PUT /v1/info-sources for the Cockpit Knowledge panel.
func (d *Daemon) UpdateLocalInfoSources(ctx context.Context, rawSources json.RawMessage, expectedSHA256 string) (InfoSourcesDoc, error) {
	return d.client.UpdateInfoSources(ctx, rawSources, expectedSHA256)
}

// CrawlLocalInfoSources proxies POST /v1/info-sources/crawl for the Cockpit Knowledge panel.
func (d *Daemon) CrawlLocalInfoSources(ctx context.Context) (json.RawMessage, error) {
	return d.client.CrawlInfoSources(ctx)
}

// GetLocalCockpitOverview proxies the owner-only Infra Cockpit service status overview.
func (d *Daemon) GetLocalCockpitOverview(ctx context.Context) (CockpitOverview, error) {
	return d.client.GetCockpitOverview(ctx)
}

// GetLocalCockpitLogs proxies redacted trailing logs for an allowlisted VPS service.
func (d *Daemon) GetLocalCockpitLogs(ctx context.Context, service string, lines int) (CockpitLogTail, error) {
	return d.client.GetCockpitLogs(ctx, service, lines)
}

// GetLocalCockpitLogSources proxies GET /v1/cockpit/logs/sources for multi-device log inspection.
func (d *Daemon) GetLocalCockpitLogSources(ctx context.Context) (json.RawMessage, error) {
	return d.client.GetCockpitLogSources(ctx)
}

// QueryLocalCockpitLogs proxies GET /v1/cockpit/logs/query with server-side filters.
func (d *Daemon) QueryLocalCockpitLogs(ctx context.Context, rawQuery string) (json.RawMessage, error) {
	return d.client.QueryCockpitLogs(ctx, rawQuery)
}

// GetLocalTaskDetail proxies GET /v1/tasks/{id} for the click-to-audit trace viewer.
func (d *Daemon) GetLocalTaskDetail(ctx context.Context, taskID string) (TaskDetailDoc, error) {
	return d.client.GetTaskDetail(ctx, taskID)
}

// GetLocalDevices proxies GET /v1/devices for the live mesh flow diagram and node filter.
func (d *Daemon) GetLocalDevices(ctx context.Context) (DeviceFleetSnapshotDoc, error) {
	return d.client.GetDevices(ctx)
}

// GetLocalCapabilities proxies GET /v1/capabilities for local tools/skills discovery.
func (d *Daemon) GetLocalCapabilities(ctx context.Context) (json.RawMessage, error) {
	return d.client.GetCapabilities(ctx)
}
