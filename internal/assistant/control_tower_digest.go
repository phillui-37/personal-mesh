package assistant

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/reply"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// The feed URL can itself contain a credential. Replace URL and auth together
// so changing hosts can never forward the old host's token to the new one.
// Only bootstrap config may refer to an environment variable or a local file.
func parseCalendarFeed(raw string) (CalendarConfig, error) {
	var feed struct {
		URL      string `json:"url"`
		Mode     string `json:"mode"`
		Username string `json:"username"`
		Token    string `json:"token"`
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&feed) != nil || dec.Decode(new(any)) != io.EOF || feed.URL == "" {
		return CalendarConfig{}, errors.New("invalid calendar feed")
	}
	cfg := CalendarConfig{URL: feed.URL, Mode: feed.Mode, Username: feed.Username, Token: feed.Token}
	return cfg, cfg.Validate()
}

func (s *Server) digestSchedule() (string, reply.QuietHours) {
	ctrl := s.runtimeSettingsCtrl()
	if ctrl == nil {
		return "", reply.QuietHours{Timezone: "UTC"}
	}
	if ctrl.digestSchedule != nil {
		return ctrl.digestSchedule()
	}
	cfg := ctrl.base
	return cfg.Proactive.ControlTowerDigestTime, reply.QuietHours{
		Start: cfg.Consumers.QuietHoursStart, End: cfg.Consumers.QuietHoursEnd,
		Timezone: cfg.Proactive.EffectiveTimezone(cfg.Consumers),
	}
}

type DigestSeverity string

const (
	DigestInfo     DigestSeverity = "info"
	DigestWarn     DigestSeverity = "warn"
	DigestCritical DigestSeverity = "critical"
)

type DigestRoute struct {
	Domain      contracts.Domain `json:"domain"`
	Severity    DigestSeverity   `json:"severity"`
	Recipient   string           `json:"recipient"`
	DedupKey    string           `json:"dedup_key"`
	QuietHours  bool             `json:"quiet_hours"`
	BypassQuiet bool             `json:"bypass_quiet"`
	Deferred    bool             `json:"deferred"`
}

type digestReminder struct {
	ID    string     `json:"id"`
	Title string     `json:"title"`
	DueAt *time.Time `json:"due_at,omitempty"`
}

type PersonalDigest struct {
	DigestRoute
	Calendar            CalendarSchedule `json:"calendar"`
	CalendarUnavailable bool             `json:"calendar_unavailable,omitempty"`
	Reminders           []digestReminder `json:"reminders"`
	Text                string           `json:"text"`
}

type OpsDigest struct {
	DigestRoute
	Workers              towerWorkers `json:"workers"`
	PendingApprovalCount int          `json:"pending_approval_count"`
	PendingApprovals     []towerTask  `json:"pending_approvals"`
	ActiveTaskCount      int          `json:"active_task_count"`
	ActiveTasks          []towerTask  `json:"active_tasks"`
	FailedTasks          []towerTask  `json:"failed_tasks"`
	Text                 string       `json:"text"`
}

// DailyDigest is an owner view. No section is submitted to the signal,
// memory, model, worker or notification fan-out pipelines.
type DailyDigest struct {
	Personal     PersonalDigest `json:"personal"`
	Ops          OpsDigest      `json:"ops"`
	RenderedText string         `json:"rendered_text"`
	GeneratedAt  time.Time      `json:"generated_at"`
}

func digestRoute(domain contracts.Domain, severity DigestSeverity, owner string, local time.Time, quiet bool) DigestRoute {
	bypass := domain == contracts.DomainOps && severity == DigestCritical
	return DigestRoute{
		Domain: domain, Severity: severity, Recipient: "owner.web",
		DedupKey:   fmt.Sprintf("digest-%x-%s-%s", sha256.Sum256([]byte(owner)), domain, local.Format(time.DateOnly)),
		QuietHours: quiet, BypassQuiet: bypass, Deferred: quiet && !bypass,
	}
}

// User and external text cannot introduce a second section or extra commands.
func digestLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func (s *Server) personalDigest(ctx context.Context, owner string, local time.Time, quiet, ownerView bool) (PersonalDigest, error) {
	ctx = WithDomain(ctx, contracts.DomainPersonal)
	p := PersonalDigest{Reminders: []digestReminder{}}
	store, ok := s.store.(ReminderStore)
	if !ok || DomainFromContext(ctx) != contracts.DomainPersonal || owner == "" {
		return p, errors.New("personal digest unavailable")
	}
	items, err := store.ListReminders(ctx, owner)
	if err != nil {
		return p, err
	}
	start := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location())
	var cfg CalendarConfig
	if ctrl := s.runtimeSettingsCtrl(); ctrl != nil {
		cfg = ctrl.base.Calendar
		if feed := ctrl.secrets.Get(SecretCalendarFeed); feed != "" {
			cfg, err = parseCalendarFeed(feed)
			if err != nil {
				return p, err
			}
		}
	}
	registry, _ := s.store.(PrivilegeStore)
	p.Calendar, err = (CalendarAdapter{Config: cfg, Store: registry}).Read(ctx, start, start.AddDate(0, 0, 1), ownerView)
	severity := DigestInfo
	var b strings.Builder
	b.WriteString("Personal")
	if err != nil {
		p.CalendarUnavailable, severity = true, DigestWarn
		b.WriteString("\nCalendar unavailable")
	}
	for _, e := range p.Calendar.Events {
		when := e.Start.In(local.Location()).Format("15:04")
		if e.AllDay {
			when = "All day"
		}
		fmt.Fprintf(&b, "\n• %s · %s", when, digestLine(e.Summary))
		if e.Location != "" {
			fmt.Fprintf(&b, " · %s", digestLine(e.Location))
		}
	}
	for _, r := range items {
		if r.Status != "open" || r.OwnerID != owner {
			continue
		}
		p.Reminders = append(p.Reminders, digestReminder{r.ID, r.Title, r.DueAt})
		fmt.Fprintf(&b, "\n• Reminder · %s", digestLine(r.Title))
		if r.DueAt != nil {
			fmt.Fprintf(&b, " · %s", r.DueAt.In(local.Location()).Format("Jan 2, 15:04"))
			if r.DueAt.Before(local) {
				severity = DigestWarn
			}
		}
	}
	if len(p.Reminders) == 0 && len(p.Calendar.Events) == 0 && !p.CalendarUnavailable {
		b.WriteString("\nNo events or open reminders")
	}
	p.Text = b.String()
	p.DigestRoute = digestRoute(contracts.DomainPersonal, severity, owner, local, quiet)
	return p, nil
}

func (s *Server) opsDigest(ctx context.Context, owner string, local time.Time, quiet bool) (OpsDigest, error) {
	ctx = WithDomain(ctx, contracts.DomainOps)
	registry, ok := s.store.(PrivilegeStore)
	if !ok {
		return OpsDigest{}, ErrPrivilegeStore
	}
	view, err := s.controlTowerOverview(ctx, registry, owner)
	if err != nil {
		return OpsDigest{}, err
	}
	o := view.Ops
	d := OpsDigest{
		Workers: o.Workers, PendingApprovalCount: o.PendingApprovalCount, PendingApprovals: o.PendingApprovals,
		ActiveTaskCount: o.ActiveTaskCount, ActiveTasks: o.ActiveTasks, FailedTasks: o.FailedTasks,
	}
	severity := DigestInfo
	switch {
	case o.Workers.Total > 0 && o.Workers.Online == 0:
		severity = DigestCritical
	case o.Workers.Online < o.Workers.Total || len(d.FailedTasks) > 0 || d.PendingApprovalCount > 0:
		severity = DigestWarn
	}
	d.DigestRoute = digestRoute(contracts.DomainOps, severity, owner, local, quiet)
	var b strings.Builder
	fmt.Fprintf(&b, "Ops\nWorkers online %d/%d · Pending approvals %d · Active tasks %d · Recent failures %d",
		o.Workers.Online, o.Workers.Total, d.PendingApprovalCount, d.ActiveTaskCount, len(d.FailedTasks))
	for _, tasks := range [][]towerTask{d.ActiveTasks, d.FailedTasks} {
		for _, task := range tasks {
			fmt.Fprintf(&b, "\n• %s · %s", task.Status, digestLine(task.Title))
		}
	}
	d.Text = b.String()
	return d, nil
}

func (s *Server) handleDigestPreview(w http.ResponseWriter, r *http.Request) {
	owner := s.controlTowerOwner()
	if !s.authorizePersonaOwner(w, r, owner) {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	_, hours := s.digestSchedule()
	d, err := s.dailyDigest(r.Context(), owner, s.clock(), hours)
	if err != nil {
		writeAPIError(w, http.StatusServiceUnavailable, "digest_unavailable", "daily digest unavailable")
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) dailyDigest(ctx context.Context, owner string, now time.Time, hours reply.QuietHours) (DailyDigest, error) {
	d := DailyDigest{GeneratedAt: now.UTC()}
	loc, err := time.LoadLocation(hours.Timezone)
	if err != nil {
		return d, err
	}
	quiet, err := hours.ActiveAt(now)
	if err != nil {
		return d, err
	}
	d.Ops, err = s.opsDigest(ctx, owner, now.In(loc), quiet)
	if err != nil {
		return d, err
	}
	d.Personal, err = s.personalDigest(ctx, owner, now.In(loc), quiet, true)
	if err != nil {
		return d, err
	}
	d.RenderedText = d.Personal.Text + "\n\n" + d.Ops.Text
	return d, nil
}

// RunDailyDigest is a direct owner-only timer. It never creates a cron signal
// (which could enter the ops queue), a worker task or a public webhook.
func (s *Server) RunDailyDigest(ctx context.Context) {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	var run digestRun
	for {
		if err := run.tick(ctx, s, s.clock()); err != nil && ctx.Err() == nil {
			s.logger.Warn("daily digest unavailable")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

type digestRun struct {
	slot                  string
	opsSent, personalSent bool
}

func parseDigestHHMM(raw string) (int, int, bool) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	if len(parts) != 2 || len(parts[0]) != 2 || len(parts[1]) != 2 {
		return 0, 0, false
	}
	h, err1 := strconv.Atoi(parts[0])
	m, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return 0, 0, false
	}
	return h, m, true
}

func (run *digestRun) tick(ctx context.Context, s *Server, now time.Time) error {
	at, hours := s.digestSchedule()
	at = strings.TrimSpace(at)
	owner := s.controlTowerOwner()
	if at == "" || owner == "" {
		return nil
	}
	atHour, atMin, ok := parseDigestHHMM(at)
	if !ok {
		return nil
	}
	loc, err := time.LoadLocation(hours.Timezone)
	if err != nil {
		return err
	}
	local := now.In(loc)
	// Derive the logical slot from the scheduled occurrence rather than the current calendar date,
	// keeping a quiet-hours-deferred occurrence alive past midnight until both sections deliver.
	todayAt := time.Date(local.Year(), local.Month(), local.Day(), atHour, atMin, 0, 0, loc)
	slot := todayAt
	if local.Before(todayAt) {
		yesterdayAt := todayAt.AddDate(0, 0, -1)
		yesterdayKey := yesterdayAt.Format(time.DateOnly)
		inFlight := run.slot == yesterdayKey && (!run.opsSent || !run.personalSent)
		quietAtScheduled, qerr := hours.ActiveAt(yesterdayAt)
		if !inFlight && (qerr != nil || !quietAtScheduled) {
			return nil
		}
		slot = yesterdayAt
	}
	key := slot.Format(time.DateOnly)
	if run.slot != key {
		*run = digestRun{slot: key}
	}
	if run.opsSent && run.personalSent {
		return nil
	}
	quiet, err := hours.ActiveAt(now)
	if err != nil {
		return err
	}
	s.personaMu.Lock()
	feed := s.webReplies
	s.personaMu.Unlock()
	if feed == nil {
		return errors.New("owner feed unavailable")
	}
	// Deduplicate per domain, including across a restart and DST clock changes.
	// A critical ops delivery never lifts the quiet-hours gate on personal data.
	send := func(domain contracts.Domain, sent *bool) error {
		if *sent || domain == contracts.DomainPersonal && quiet {
			return nil
		}
		id := digestRoute(domain, DigestInfo, owner, slot, quiet).DedupKey
		if feed.hasDigest(id) {
			*sent = true
			return nil
		}
		item := WebReply{ActionID: id, OwnerID: owner, Kind: "daily_digest_" + string(domain), DeliveredAt: now.UTC()}
		if domain == contracts.DomainOps {
			ops, err := s.opsDigest(ctx, owner, local, quiet)
			if err != nil || ops.Deferred {
				return err
			}
			item.Text = ops.Text
			if ops.BypassQuiet {
				item.Urgency = "urgent"
			}
		} else {
			personal, err := s.personalDigest(ctx, owner, local, quiet, false)
			if err != nil {
				return err
			}
			item.Text = personal.Text
		}
		// Keep serialized messages within the durable feed's record size.
		if len(item.Text) > 32000 {
			item.Text = strings.ToValidUTF8(item.Text[:32000], "") + "…"
		}
		if err := feed.Append(item); err != nil {
			return err
		}
		*sent = true
		return nil
	}
	return errors.Join(send(contracts.DomainOps, &run.opsSent), send(contracts.DomainPersonal, &run.personalSent))
}
