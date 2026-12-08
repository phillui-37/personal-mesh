package assistant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const (
	OpsLogsSkillName       = "ops_logs"
	defaultOpsLogLines     = 60
	maxOpsLogLines         = 150
	defaultOpsLogLimit     = 8
	maxOpsLogLimit         = 20
	defaultOpsLogMaxBytes  = 5000
	maxOpsLogMaxBytes      = 8000
	telegramOpsLogMaxBytes = 3800
	maxDaguLogHTTPBytes    = 256 << 10
	defaultOpsLogTimeout      = 4 * time.Second
	opsLogHeadTruncatedPrefix = "[earlier lines truncated]...\n"
)

var (
	ansiEscapeRe     = regexp.MustCompile(`\x1b\[[0-9;?]*[ -/]*[@-~]`)
	bearerHeaderRe   = regexp.MustCompile(`(?i)\b(authorization\s*[:=]\s*bearer\s+|bearer\s+)([A-Za-z0-9._~+/=-]{8,})`)
	ghTokenRe        = regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9_]{16,}|github_pat_[A-Za-z0-9_]{20,})\b`)
	apiKeyPrefixRe   = regexp.MustCompile(`\b(?:sk-[A-Za-z0-9_-]{16,}|dagu_[A-Za-z0-9_-]{12,})\b`)
	telegramBotURLRe = regexp.MustCompile(`\bbot[0-9]{6,}:[A-Za-z0-9_-]{20,}\b`)
	urlUserInfoRe    = regexp.MustCompile(`(https?://)([^:@/\s]+):([^@/\s]+)@`)
	kvSecretRe       = regexp.MustCompile(`(?i)\b((?:api[_-]?key|(?:(?:access|auth|bot|refresh|session)[_-]?)?token|secret(?:_key)?|password|passwd|webhook[_-]?secret)\s*[:=]\s*["']?)([^\s"',;}{]{8,})(["']?)`)
)

// OpsLogsConfig configures the read-only Lane 1 ops_logs skill and deterministic /logs command.
type OpsLogsConfig struct {
	Store            PriorityQueueStore
	DaguBaseURL      string
	DaguToken        string
	HTTPClient       *http.Client
	CockpitConfig    func() CockpitConfig
	RedactionSecrets func() []string
	Enabled          func() bool
	MaxLines         int
	MaxOutputBytes   int
	Timeout          time.Duration
}

// OpsLogsSkill provides strictly read-only inspection of failed tasks, outbox dispatch records,
// dead-letter signals, Dagu run/step logs (GET-only), and allowlisted Cockpit service logs.
type OpsLogsSkill struct {
	store            PriorityQueueStore
	daguBaseURL      string
	daguToken        string
	client           *http.Client
	cockpitConfig    func() CockpitConfig
	redactionSecrets func() []string
	enabled          func() bool
	maxLines         int
	maxOutputBytes   int
	timeout          time.Duration
}

// NewOpsLogsSkill constructs a bounded, redacted, strictly read-only ops log inspector.
func NewOpsLogsSkill(cfg OpsLogsConfig) *OpsLogsSkill {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultOpsLogTimeout
	}
	client := safeNoRedirectClient(cfg.HTTPClient, timeout)
	maxLines := cfg.MaxLines
	if maxLines <= 0 {
		maxLines = defaultOpsLogLines
	}
	if maxLines > maxOpsLogLines {
		maxLines = maxOpsLogLines
	}
	maxBytes := cfg.MaxOutputBytes
	if maxBytes <= 0 {
		maxBytes = defaultOpsLogMaxBytes
	}
	if maxBytes > maxOpsLogMaxBytes {
		maxBytes = maxOpsLogMaxBytes
	}
	return &OpsLogsSkill{
		store:            cfg.Store,
		daguBaseURL:      strings.TrimRight(strings.TrimSpace(cfg.DaguBaseURL), "/"),
		daguToken:        strings.TrimSpace(cfg.DaguToken),
		client:           client,
		cockpitConfig:    cfg.CockpitConfig,
		redactionSecrets: cfg.RedactionSecrets,
		enabled:          cfg.Enabled,
		maxLines:         maxLines,
		maxOutputBytes:   maxBytes,
		timeout:          timeout,
	}
}

// IsEnabled reports whether ops log inspection is currently enabled by runtime policy.
func (s *OpsLogsSkill) IsEnabled() bool {
	if s == nil {
		return false
	}
	if s.enabled != nil {
		return s.enabled()
	}
	return true
}

// Spec advertises the ops_logs read-only skill in CapabilityRegistry (/tools and Lane 1 prompt).
func (s *OpsLogsSkill) Spec() CapabilitySpec {
	return CapabilitySpec{
		Name: OpsLogsSkillName,
		Kind: "skill",
		Description: `Read-only diagnostics for failed tasks, dispatch/outbox history, dead-letter signals, Dagu run/step stderr+stdout logs, and allowlisted service logs. ` +
			`Use when the user asks why a task/run failed or asks to inspect logs. ` +
			`Input JSON: {"source":"auto|task|dispatch|dagu_runs|dagu_log|dlq|service","task_id":"...","dag":"...","run_id":"...","step":"...","stream":"stderr|stdout|both","service":"...","status":"...","lines":60,"limit":8}`,
	}
}

type opsLogsRequest struct {
	Source  string `json:"source,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
	DAG     string `json:"dag,omitempty"`
	RunID   string `json:"run_id,omitempty"`
	Step    string `json:"step,omitempty"`
	Stream  string `json:"stream,omitempty"`
	Service string `json:"service,omitempty"`
	Status  string `json:"status,omitempty"`
	Lines   int    `json:"lines,omitempty"`
	Limit   int    `json:"limit,omitempty"`
}

// Execute runs one bounded read-only log lookup and returns redacted text.
func (s *OpsLogsSkill) Execute(ctx context.Context, input json.RawMessage) (string, error) {
	if !s.IsEnabled() {
		return "", errors.New("ops_logs is disabled in Cockpit runtime settings")
	}
	var req opsLogsRequest
	if len(bytes.TrimSpace(input)) > 0 {
		if err := json.Unmarshal(input, &req); err != nil {
			return "", errors.New("invalid ops_logs input JSON")
		}
	}
	out, err := s.executeRequest(ctx, req, s.maxOutputBytes)
	if err != nil {
		return "", err
	}
	return truncateSkillUTF8(s.redact(out), s.maxOutputBytes), nil
}

// FormatOwnerCommand handles deterministic $0 `/logs ...` commands directly for the owner.
func (s *OpsLogsSkill) FormatOwnerCommand(ctx context.Context, rawArgs string) (string, error) {
	if !s.IsEnabled() {
		return "Read-only ops log inspection is disabled in Cockpit runtime settings.", nil
	}
	fields := strings.Fields(strings.TrimSpace(rawArgs))
	req := opsLogsRequest{Source: "auto"}
	if len(fields) > 0 {
		head := strings.ToLower(strings.TrimSpace(fields[0]))
		switch head {
		case "help", "-h", "--help":
			return formatLogsCommandHelp(), nil
		case "auto", "latest", "failed":
			req.Source = "auto"
			if len(fields) >= 2 {
				req.Lines = parsePositiveInt(fields[1], 0)
			}
		case "task":
			req.Source = "task"
			if len(fields) >= 2 {
				req.TaskID = fields[1]
			}
			if len(fields) >= 3 {
				req.Lines = parsePositiveInt(fields[2], 0)
			}
		case "dispatch", "outbox":
			req.Source = "dispatch"
			if len(fields) >= 2 {
				req.Limit = parsePositiveInt(fields[1], 0)
			}
		case "dlq":
			req.Source = "dlq"
			if len(fields) >= 2 {
				req.Limit = parsePositiveInt(fields[1], 0)
			}
		case "dagu":
			if len(fields) == 1 {
				req.Source = "dagu_runs"
			} else if len(fields) == 2 {
				if isDaguStatusFilter(fields[1]) {
					req.Source = "dagu_runs"
					req.Status = fields[1]
				} else {
					req.Source = "dagu_runs"
					req.DAG = fields[1]
				}
			} else {
				req.Source = "dagu_log"
				req.DAG = fields[1]
				req.RunID = fields[2]
				if len(fields) >= 4 {
					req.Step = fields[3]
				}
				if len(fields) >= 5 {
					req.Lines = parsePositiveInt(fields[4], 0)
				}
			}
		case "service", "svc":
			req.Source = "service"
			if len(fields) >= 2 {
				req.Service = fields[1]
			}
			if len(fields) >= 3 {
				req.Lines = parsePositiveInt(fields[2], 0)
			}
		default:
			// Treat `/logs <task_id> [lines]` as a direct correlated task lookup.
			req.Source = "task"
			req.TaskID = fields[0]
			if len(fields) >= 2 {
				req.Lines = parsePositiveInt(fields[1], 0)
			}
		}
	}
	out, err := s.executeRequest(ctx, req, telegramOpsLogMaxBytes)
	if err != nil {
		return fmt.Sprintf("Log inspection failed: %s", s.redact(err.Error())), nil
	}
	return truncateSkillUTF8(s.redact(out), telegramOpsLogMaxBytes), nil
}

func formatLogsCommandHelp() string {
	return strings.Join([]string{
		"Read-only /logs usage ($0, redacted):",
		"- /logs — latest failed task + dispatch outbox + correlated Dagu step stderr/stdout + DLQ summary",
		"- /logs <task_id> [lines] — inspect a specific task, its dispatch events, and correlated Dagu run log",
		"- /logs dispatch [limit] — recent tasks with outbox dispatch status/errors and DLQ",
		"- /logs dagu [dag|status] — list recent Dagu runs",
		"- /logs dagu <dag> <run_id|latest> [step] [lines] — inspect Dagu run details and step logs",
		"- /logs service [name] [lines] — tail an allowlisted Cockpit service log",
		"- /logs dlq [limit] — inspect dead-letter signals",
	}, "\n")
}

func (s *OpsLogsSkill) executeRequest(ctx context.Context, req opsLogsRequest, maxBytes int) (string, error) {
	if maxBytes <= 0 {
		maxBytes = s.maxOutputBytes
	}
	lines := req.Lines
	if lines <= 0 {
		lines = s.maxLines
	}
	if lines > maxOpsLogLines {
		lines = maxOpsLogLines
	}
	limit := req.Limit
	if limit <= 0 {
		limit = defaultOpsLogLimit
	}
	if limit > maxOpsLogLimit {
		limit = maxOpsLogLimit
	}

	source := strings.ToLower(strings.TrimSpace(req.Source))
	if source == "" {
		switch {
		case strings.TrimSpace(req.TaskID) != "":
			source = "task"
		case strings.TrimSpace(req.Service) != "":
			source = "service"
		case strings.TrimSpace(req.DAG) != "" && strings.TrimSpace(req.RunID) != "":
			source = "dagu_log"
		case strings.TrimSpace(req.DAG) != "":
			source = "dagu_runs"
		default:
			source = "auto"
		}
	}

	switch source {
	case "auto":
		return s.inspectAuto(ctx, lines, limit, maxBytes)
	case "task":
		return s.inspectTask(ctx, strings.TrimSpace(req.TaskID), strings.TrimSpace(req.Step), strings.TrimSpace(req.Stream), lines, maxBytes)
	case "dispatch", "outbox":
		return s.inspectDispatch(ctx, limit)
	case "dlq":
		return s.inspectDLQ(ctx, limit)
	case "dagu_runs", "runs":
		return s.inspectDaguRuns(ctx, strings.TrimSpace(req.DAG), strings.TrimSpace(req.Status), limit)
	case "dagu_log", "dagu":
		return s.inspectDaguLog(ctx, strings.TrimSpace(req.DAG), strings.TrimSpace(req.RunID), strings.TrimSpace(req.Step), strings.TrimSpace(req.Stream), lines, maxBytes)
	case "service", "cockpit":
		return s.inspectServiceLog(strings.TrimSpace(req.Service), lines, maxBytes)
	default:
		return "", fmt.Errorf("unsupported ops_logs source %q (supported: auto, task, dispatch, dagu_runs, dagu_log, dlq, service)", req.Source)
	}
}

func (s *OpsLogsSkill) inspectAuto(ctx context.Context, lines, limit, maxBytes int) (string, error) {
	var b strings.Builder
	var targetTask *contracts.Task
	var dlq []StoredSignal

	if s.store != nil {
		if failedTasks, err := s.store.ListTasks(ctx, TaskFilter{Status: contracts.TaskFailed, Limit: 5}); err == nil && len(failedTasks) > 0 {
			cp := failedTasks[0]
			targetTask = &cp
			fmt.Fprintf(&b, "Recent failed tasks: %d (inspecting latest: %s)\n", len(failedTasks), cp.ID)
		}
		if d, err := s.store.ListDeadLetterSignals(ctx, 5); err == nil {
			dlq = d
		}
	}

	if targetTask != nil {
		var dlqSection string
		if len(dlq) > 0 {
			var dlqBuf strings.Builder
			fmt.Fprintf(&dlqBuf, "\n\nDead-letter signals (%d recent):", len(dlq))
			for _, sig := range dlq {
				fmt.Fprintf(&dlqBuf, "\n- seq=%d source=%s kind=%s attempts=%d err=%s",
					sig.Seq, sig.Signal.Source, sig.Signal.Kind, sig.Attempts, singleLineTrim(sig.LastError, 180))
			}
			dlqSection = s.redact(dlqBuf.String())
			if dlqCap := maxBytes / 5; dlqCap > 120 && len(dlqSection) > dlqCap {
				dlqSection = truncateSkillUTF8(dlqSection, dlqCap)
			}
		}
		taskBudget := maxBytes - len(s.redact(b.String())) - len(dlqSection)
		detail, err := s.formatTaskWithCorrelatedDagu(ctx, targetTask, "", "both", lines, taskBudget)
		if err != nil {
			return "", err
		}
		b.WriteString(detail)
		if dlqSection != "" {
			b.WriteString(dlqSection)
		}
		return b.String(), nil
	}

	b.WriteString("No failed assistant tasks found.\n")
	if len(dlq) > 0 {
		fmt.Fprintf(&b, "\nDead-letter signals (%d recent):", len(dlq))
		for _, sig := range dlq {
			fmt.Fprintf(&b, "\n- seq=%d source=%s kind=%s attempts=%d err=%s",
				sig.Seq, sig.Signal.Source, sig.Signal.Kind, sig.Attempts, singleLineTrim(sig.LastError, 180))
		}
		b.WriteByte('\n')
	}
	if s.daguBaseURL != "" {
		runsText, err := s.inspectDaguRuns(ctx, "", "", limit)
		if err == nil {
			b.WriteByte('\n')
			b.WriteString(runsText)
		} else {
			fmt.Fprintf(&b, "\nDagu runs unavailable: %s\n", err.Error())
		}
	}
	if s.store != nil {
		if active, err := s.store.ListTasks(ctx, TaskFilter{Limit: 5}); err == nil && len(active) > 0 {
			b.WriteString("\nRecent assistant tasks:")
			for _, t := range active {
				fmt.Fprintf(&b, "\n- [%s] %s (%s) updated=%s", t.Status, t.ID, singleLineTrim(t.Title, 80), t.UpdatedAt.UTC().Format(time.RFC3339))
			}
		}
	}
	return strings.TrimSpace(b.String()), nil
}

func (s *OpsLogsSkill) inspectTask(ctx context.Context, taskID, step, stream string, lines, maxBytes int) (string, error) {
	if s.store == nil {
		return "", errors.New("task store is not configured")
	}
	var task *contracts.Task
	var err error
	if taskID == "" {
		failed, lerr := s.store.ListTasks(ctx, TaskFilter{Status: contracts.TaskFailed, Limit: 1})
		if lerr != nil {
			return "", fmt.Errorf("list failed tasks: %w", lerr)
		}
		if len(failed) == 0 {
			recent, rerr := s.store.ListTasks(ctx, TaskFilter{Limit: 1})
			if rerr != nil {
				return "", fmt.Errorf("list recent tasks: %w", rerr)
			}
			if len(recent) == 0 {
				return "No tasks recorded in assistant store.", nil
			}
			cp := recent[0]
			task = &cp
		} else {
			cp := failed[0]
			task = &cp
		}
	} else {
		task, err = s.store.GetTask(ctx, taskID)
		if errors.Is(err, ErrNotFound) {
			return fmt.Sprintf("Task %q not found.", taskID), nil
		}
		if err != nil {
			return "", fmt.Errorf("load task %q: %w", taskID, err)
		}
	}
	return s.formatTaskWithCorrelatedDagu(ctx, task, step, stream, lines, maxBytes)
}

func (s *OpsLogsSkill) formatTaskWithCorrelatedDagu(ctx context.Context, task *contracts.Task, step, stream string, lines, maxBytes int) (string, error) {
	var b strings.Builder
	fmt.Fprintf(&b, "Task: %s\nStatus: %s | Title: %s\nUpdated: %s",
		task.ID, task.Status, singleLineTrim(task.Title, 120), task.UpdatedAt.UTC().Format(time.RFC3339))
	if conv := strings.TrimSpace(task.ConversationID); conv != "" {
		fmt.Fprintf(&b, " | Conversation: %s", conv)
	}
	if sum := strings.TrimSpace(task.Summary); sum != "" {
		fmt.Fprintf(&b, "\nSummary: %s", singleLineTrim(sum, 260))
	}

	if events, err := s.store.ListTaskEvents(ctx, task.ID); err == nil && len(events) > 0 {
		start := 0
		if len(events) > 8 {
			start = len(events) - 8
		}
		b.WriteString("\n\nTask events:")
		for _, ev := range events[start:] {
			fmt.Fprintf(&b, "\n- %s %s->%s (%s): %s",
				ev.CreatedAt.UTC().Format("15:04:05Z"),
				ev.FromStatus, ev.ToStatus,
				nonEmptyOr(ev.SignalSource, "internal"),
				singleLineTrim(ev.Rationale, 180),
			)
		}
	}

	var daguDAG, daguRunID string
	if actions, err := s.store.ListOutboxByTask(ctx, task.ID); err == nil && len(actions) > 0 {
		b.WriteString("\n\nDispatch / Outbox actions:")
		for _, act := range actions {
			dag := extractOutboxDaguDAG(act.Payload)
			fmt.Fprintf(&b, "\n- %s consumer=%s op=%s status=%s attempts=%d",
				act.ActionID, act.Consumer, act.Operation, act.Status, act.Attempts)
			if dag != "" {
				fmt.Fprintf(&b, " dag=%s", dag)
			}
			if lastErr := strings.TrimSpace(act.LastError); lastErr != "" {
				fmt.Fprintf(&b, " last_error=%q", singleLineTrim(lastErr, 200))
			}
			if strings.EqualFold(strings.TrimSpace(act.Consumer), "consumer.dagu") && dag != "" {
				daguDAG = dag
				daguRunID = act.ActionID
			}
		}
	}

	if daguDAG != "" && daguRunID != "" {
		if s.daguBaseURL == "" {
			b.WriteString("\n\nDagu log: unavailable (Dagu endpoint not configured).")
		} else {
			daguBudget := 0
			if maxBytes > 0 {
				daguBudget = maxBytes - len(s.redact(b.String())) - 2
			}
			daguText, derr := s.inspectDaguLog(ctx, daguDAG, daguRunID, step, stream, lines, daguBudget)
			b.WriteString("\n\n")
			if derr != nil {
				fmt.Fprintf(&b, "Correlated Dagu run %s/%s lookup error: %s", daguDAG, daguRunID, derr.Error())
			} else {
				b.WriteString(daguText)
			}
		}
	}
	return b.String(), nil
}

func (s *OpsLogsSkill) inspectDispatch(ctx context.Context, limit int) (string, error) {
	if s.store == nil {
		return "", errors.New("task store is not configured")
	}
	tasks, err := s.store.ListTasks(ctx, TaskFilter{Limit: limit})
	if err != nil {
		return "", fmt.Errorf("list tasks: %w", err)
	}
	dlq, _ := s.store.ListDeadLetterSignals(ctx, limit)

	var b strings.Builder
	fmt.Fprintf(&b, "Dispatch log (recent tasks: %d | DLQ: %d):", len(tasks), len(dlq))
	if len(tasks) == 0 {
		b.WriteString("\n- No tasks found.")
	}
	for _, t := range tasks {
		fmt.Fprintf(&b, "\n\n[%s] %s — %s (%s)", t.Status, t.ID, singleLineTrim(t.Title, 90), t.UpdatedAt.UTC().Format(time.RFC3339))
		actions, aerr := s.store.ListOutboxByTask(ctx, t.ID)
		if aerr != nil {
			fmt.Fprintf(&b, "\n  outbox error: %s", aerr.Error())
			continue
		}
		if len(actions) == 0 {
			b.WriteString("\n  (no outbox dispatches)")
			continue
		}
		for _, act := range actions {
			dag := extractOutboxDaguDAG(act.Payload)
			fmt.Fprintf(&b, "\n  • %s consumer=%s status=%s attempts=%d", act.ActionID, act.Consumer, act.Status, act.Attempts)
			if dag != "" {
				fmt.Fprintf(&b, " dag=%s", dag)
			}
			if lastErr := strings.TrimSpace(act.LastError); lastErr != "" {
				fmt.Fprintf(&b, " err=%q", singleLineTrim(lastErr, 160))
			}
		}
	}
	if len(dlq) > 0 {
		b.WriteString("\n\nDead-letter signals:")
		for _, sig := range dlq {
			fmt.Fprintf(&b, "\n- seq=%d source=%s kind=%s attempts=%d err=%s",
				sig.Seq, sig.Signal.Source, sig.Signal.Kind, sig.Attempts, singleLineTrim(sig.LastError, 180))
		}
	}
	return b.String(), nil
}

func (s *OpsLogsSkill) inspectDLQ(ctx context.Context, limit int) (string, error) {
	if s.store == nil {
		return "", errors.New("task store is not configured")
	}
	dlq, err := s.store.ListDeadLetterSignals(ctx, limit)
	if err != nil {
		return "", fmt.Errorf("list dead-letter signals: %w", err)
	}
	if len(dlq) == 0 {
		return "Dead-letter queue is empty (0 signals).", nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Dead-letter signals (%d):", len(dlq))
	for _, sig := range dlq {
		ts := sig.ReceivedAt.UTC().Format(time.RFC3339)
		if sig.DeadLetteredAt != nil && !sig.DeadLetteredAt.IsZero() {
			ts = sig.DeadLetteredAt.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(&b, "\n- seq=%d at=%s source=%s kind=%s event_id=%s attempts=%d/%d error=%s",
			sig.Seq, ts, sig.Signal.Source, sig.Signal.Kind, sig.Signal.EventID, sig.Attempts, sig.MaxAttempts, singleLineTrim(sig.LastError, 240))
	}
	return b.String(), nil
}

type daguRunDetails struct {
	Name        string          `json:"name"`
	DAGName     string          `json:"dagName"`
	DAGRunID    string          `json:"dagRunId"`
	Status      json.RawMessage `json:"status"`
	StatusLabel string          `json:"statusLabel"`
	WorkerID    string          `json:"workerId"`
	StartedAt   string          `json:"startedAt"`
	FinishedAt  string          `json:"finishedAt"`
	Error       string          `json:"error"`
	Nodes       []daguRunNode   `json:"nodes"`
}

type daguRunNode struct {
	Step struct {
		Name string `json:"name"`
	} `json:"step"`
	Status      json.RawMessage `json:"status"`
	StatusLabel string          `json:"statusLabel"`
	StartedAt   string          `json:"startedAt"`
	FinishedAt  string          `json:"finishedAt"`
	Error       string          `json:"error"`
}

type daguLogResp struct {
	Content    string `json:"content"`
	LineCount  int    `json:"lineCount"`
	TotalLines int    `json:"totalLines"`
	HasMore    bool   `json:"hasMore"`
}

func (s *OpsLogsSkill) inspectDaguRuns(ctx context.Context, dagFilter, statusFilter string, limit int) (string, error) {
	if s.daguBaseURL == "" {
		return "", errors.New("dagu endpoint is not configured")
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(limit))
	if dagFilter != "" {
		if !isSafeDaguSegment(dagFilter) {
			return "", fmt.Errorf("invalid dag name %q", dagFilter)
		}
		q.Set("name", dagFilter)
	}
	if statusFilter != "" {
		q.Set("status", strings.ToLower(statusFilter))
	}
	endpoint := s.daguBaseURL + "/api/v1/dag-runs?" + q.Encode()
	body, code, err := s.daguGet(ctx, endpoint)
	if err != nil {
		return "", err
	}
	if code < 200 || code >= 300 {
		return "", fmt.Errorf("dagu list runs returned HTTP %d", code)
	}
	var parsed struct {
		DAGRuns []struct {
			Name        string          `json:"name"`
			DAGName     string          `json:"dagName"`
			DAGRunID    string          `json:"dagRunId"`
			Status      json.RawMessage `json:"status"`
			StatusLabel string          `json:"statusLabel"`
			WorkerID    string          `json:"workerId"`
			StartedAt   string          `json:"startedAt"`
			FinishedAt  string          `json:"finishedAt"`
		} `json:"dagRuns"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode dagu runs: %w", err)
	}
	if len(parsed.DAGRuns) == 0 {
		return "No Dagu runs matched.", nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Recent Dagu runs (%d):", len(parsed.DAGRuns))
	for _, r := range parsed.DAGRuns {
		name := nonEmptyOr(r.Name, r.DAGName)
		st := decodeOpsDaguStatus(r.StatusLabel, r.Status)
		worker := nonEmptyOr(r.WorkerID, "-")
		ts := nonEmptyOr(r.FinishedAt, r.StartedAt)
		fmt.Fprintf(&b, "\n- [%s] %s/%s worker=%s at=%s", st, name, r.DAGRunID, worker, nonEmptyOr(ts, "-"))
	}
	return b.String(), nil
}

func (s *OpsLogsSkill) inspectDaguLog(ctx context.Context, dag, runID, step, stream string, lines, maxBytes int) (string, error) {
	if s.daguBaseURL == "" {
		return "", errors.New("dagu endpoint is not configured")
	}
	if dag == "" {
		// Auto-resolve the latest failed (or latest overall) Dagu run when dag is omitted.
		latestDAG, latestRun, err := s.findLatestDaguRun(ctx)
		if err != nil {
			return "", err
		}
		dag = latestDAG
		if runID == "" {
			runID = latestRun
		}
	}
	if runID == "" {
		runID = "latest"
	}
	if !isSafeDaguSegment(dag) {
		return "", fmt.Errorf("invalid dag name %q", dag)
	}
	if !isSafeDaguSegment(runID) {
		return "", fmt.Errorf("invalid run_id %q", runID)
	}
	if step != "" && !isSafeDaguSegment(step) {
		return "", fmt.Errorf("invalid step name %q", step)
	}

	detailsURL := fmt.Sprintf("%s/api/v1/dag-runs/%s/%s", s.daguBaseURL, url.PathEscape(dag), url.PathEscape(runID))
	body, code, err := s.daguGet(ctx, detailsURL)
	if err != nil {
		return "", err
	}
	if code == http.StatusNotFound {
		return fmt.Sprintf("Dagu run %s/%s not found.", dag, runID), nil
	}
	if code < 200 || code >= 300 {
		return "", fmt.Errorf("dagu run details returned HTTP %d", code)
	}
	details, err := decodeDaguRunDetails(body)
	if err != nil {
		return "", err
	}
	resolvedRunID := nonEmptyOr(details.DAGRunID, runID)
	runStatus := decodeOpsDaguStatus(details.StatusLabel, details.Status)

	var b strings.Builder
	fmt.Fprintf(&b, "Dagu Run: %s/%s\nStatus: %s | Worker: %s", dag, resolvedRunID, nonEmptyOr(runStatus, "unknown"), nonEmptyOr(details.WorkerID, "-"))
	if details.StartedAt != "" {
		fmt.Fprintf(&b, " | Started: %s", details.StartedAt)
	}
	if details.FinishedAt != "" {
		fmt.Fprintf(&b, " | Finished: %s", details.FinishedAt)
	}
	if topErr := strings.TrimSpace(details.Error); topErr != "" {
		fmt.Fprintf(&b, "\nRun Error: %s", singleLineHeadTailTrim(s.redact(topErr), 400))
	}

	targetStep := step
	if len(details.Nodes) > 0 {
		b.WriteString("\nSteps:")
		var fallbackStep string
		for _, n := range details.Nodes {
			sName := strings.TrimSpace(n.Step.Name)
			sStatus := decodeOpsDaguStatus(n.StatusLabel, n.Status)
			fmt.Fprintf(&b, "\n- %s [%s]", nonEmptyOr(sName, "(unnamed)"), nonEmptyOr(sStatus, "unknown"))
			if e := strings.TrimSpace(n.Error); e != "" {
				fmt.Fprintf(&b, " error=%s", singleLineHeadTailTrim(s.redact(e), 280))
			}
			if targetStep == "" && sName != "" && (sStatus == "failed" || (strings.TrimSpace(n.Error) != "" && sStatus != "succeeded")) {
				targetStep = sName
			}
			if sName != "" && sStatus != "not_started" {
				fallbackStep = sName
			}
		}
		if targetStep == "" {
			targetStep = fallbackStep
		}
	}

	logBudget := 0
	if maxBytes > 0 {
		logBudget = maxBytes - len(s.redact(b.String()))
		if logBudget < 0 {
			logBudget = 0
		}
	}

	streamMode := strings.ToLower(strings.TrimSpace(stream))
	if streamMode == "" {
		streamMode = "both"
	}
	type fetchedStepLog struct {
		stream  string
		header  string
		content string
	}
	var fetched []fetchedStepLog
	if targetStep != "" && isSafeDaguSegment(targetStep) {
		var streams []string
		switch streamMode {
		case "stderr":
			streams = []string{"stderr"}
		case "stdout":
			streams = []string{"stdout"}
		default:
			streams = []string{"stderr", "stdout"}
		}
		for _, st := range streams {
			logResp, lerr := s.fetchDaguStepLog(ctx, dag, resolvedRunID, targetStep, st, lines)
			if lerr != nil {
				continue
			}
			content := strings.TrimSpace(s.redact(logResp.Content))
			if content == "" {
				continue
			}
			fetched = append(fetched, fetchedStepLog{
				stream:  st,
				header:  fmt.Sprintf("\n\nStep %q %s (tail %d):\n", targetStep, st, lines),
				content: content,
			})
		}
	}
	wroteLog := false
	if len(fetched) == 1 {
		wroteLog = true
		body := fetched[0].content
		if maxBytes > 0 {
			if alloc := logBudget - len(fetched[0].header); alloc > 0 {
				body = truncateLogTailUTF8(body, alloc)
			} else {
				body = ""
			}
		}
		if body != "" {
			b.WriteString(fetched[0].header)
			b.WriteString(body)
		}
	} else if len(fetched) >= 2 {
		wroteLog = true
		// Prioritize stderr (fetched[0]) while keeping stdout tail whenever budget allows.
		first, second := fetched[0], fetched[1]
		if maxBytes <= 0 {
			b.WriteString(first.header)
			b.WriteString(first.content)
			b.WriteString(second.header)
			b.WriteString(second.content)
		} else {
			availBoth := logBudget - len(first.header) - len(second.header)
			if availBoth <= 128 {
				// Very tight budget: devote all remaining bytes to stderr tail so the final exception survives.
				if alloc := logBudget - len(first.header); alloc > 0 {
					b.WriteString(first.header)
					b.WriteString(truncateLogTailUTF8(first.content, alloc))
				}
			} else {
				firstNeed := len(first.content)
				secondNeed := len(second.content)
				firstTarget := (availBoth * 70) / 100
				var firstAlloc, secondAlloc int
				switch {
				case firstNeed+secondNeed <= availBoth:
					firstAlloc = firstNeed
					secondAlloc = secondNeed
				case firstNeed <= firstTarget:
					firstAlloc = firstNeed
					secondAlloc = availBoth - firstAlloc
				case secondNeed <= availBoth-firstTarget:
					secondAlloc = secondNeed
					firstAlloc = availBoth - secondAlloc
				default:
					firstAlloc = firstTarget
					secondAlloc = availBoth - firstAlloc
				}
				b.WriteString(first.header)
				b.WriteString(truncateLogTailUTF8(first.content, firstAlloc))
				b.WriteString(second.header)
				b.WriteString(truncateLogTailUTF8(second.content, secondAlloc))
			}
		}
	}
	if !wroteLog {
		runLog, lerr := s.fetchDaguRunLog(ctx, dag, resolvedRunID, lines)
		if lerr == nil && strings.TrimSpace(runLog.Content) != "" {
			hdr := fmt.Sprintf("\n\nRun log (tail %d):\n", lines)
			body := strings.TrimSpace(s.redact(runLog.Content))
			if maxBytes > 0 {
				if alloc := logBudget - len(hdr); alloc > 0 {
					body = truncateLogTailUTF8(body, alloc)
				} else {
					body = ""
				}
			}
			if body != "" {
				b.WriteString(hdr)
				b.WriteString(body)
			}
		} else if lerr != nil {
			fmt.Fprintf(&b, "\n\nRun/step log unavailable: %s", lerr.Error())
		} else {
			b.WriteString("\n\n(No stdout/stderr log lines recorded for this run.)")
		}
	}
	return b.String(), nil
}

func (s *OpsLogsSkill) findLatestDaguRun(ctx context.Context) (string, string, error) {
	endpoint := s.daguBaseURL + "/api/v1/dag-runs?limit=15"
	body, code, err := s.daguGet(ctx, endpoint)
	if err != nil {
		return "", "", err
	}
	if code < 200 || code >= 300 {
		return "", "", fmt.Errorf("dagu list runs returned HTTP %d", code)
	}
	var parsed struct {
		DAGRuns []struct {
			Name        string          `json:"name"`
			DAGName     string          `json:"dagName"`
			DAGRunID    string          `json:"dagRunId"`
			Status      json.RawMessage `json:"status"`
			StatusLabel string          `json:"statusLabel"`
		} `json:"dagRuns"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", "", fmt.Errorf("decode dagu runs: %w", err)
	}
	if len(parsed.DAGRuns) == 0 {
		return "", "", errors.New("no Dagu runs found")
	}
	for _, r := range parsed.DAGRuns {
		if decodeOpsDaguStatus(r.StatusLabel, r.Status) == "failed" {
			return nonEmptyOr(r.Name, r.DAGName), r.DAGRunID, nil
		}
	}
	first := parsed.DAGRuns[0]
	return nonEmptyOr(first.Name, first.DAGName), first.DAGRunID, nil
}

func (s *OpsLogsSkill) fetchDaguStepLog(ctx context.Context, dag, runID, step, stream string, tail int) (daguLogResp, error) {
	q := url.Values{}
	q.Set("stream", stream)
	q.Set("tail", strconv.Itoa(tail))
	endpoint := fmt.Sprintf("%s/api/v1/dag-runs/%s/%s/steps/%s/log?%s",
		s.daguBaseURL, url.PathEscape(dag), url.PathEscape(runID), url.PathEscape(step), q.Encode())
	body, code, err := s.daguGet(ctx, endpoint)
	if err != nil {
		return daguLogResp{}, err
	}
	if code < 200 || code >= 300 {
		return daguLogResp{}, fmt.Errorf("HTTP %d", code)
	}
	var out daguLogResp
	if err := json.Unmarshal(body, &out); err != nil {
		return daguLogResp{}, err
	}
	return out, nil
}

func (s *OpsLogsSkill) fetchDaguRunLog(ctx context.Context, dag, runID string, tail int) (daguLogResp, error) {
	q := url.Values{}
	q.Set("tail", strconv.Itoa(tail))
	endpoint := fmt.Sprintf("%s/api/v1/dag-runs/%s/%s/log?%s",
		s.daguBaseURL, url.PathEscape(dag), url.PathEscape(runID), q.Encode())
	body, code, err := s.daguGet(ctx, endpoint)
	if err != nil {
		return daguLogResp{}, err
	}
	if code < 200 || code >= 300 {
		return daguLogResp{}, fmt.Errorf("HTTP %d", code)
	}
	var out daguLogResp
	if err := json.Unmarshal(body, &out); err != nil {
		return daguLogResp{}, err
	}
	return out, nil
}

func (s *OpsLogsSkill) daguGet(ctx context.Context, endpoint string) ([]byte, int, error) {
	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, err
	}
	if s.daguToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.daguToken)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("dagu GET failed: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxDaguLogHTTPBytes))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return body, resp.StatusCode, nil
}

func (s *OpsLogsSkill) inspectServiceLog(service string, lines, maxBytes int) (string, error) {
	if s.cockpitConfig == nil {
		return "", errors.New("service log inspection is not configured")
	}
	cfg := s.cockpitConfig()
	if !cfg.Enabled || strings.TrimSpace(cfg.LogDir) == "" {
		return "", errors.New("cockpit log_dir is not enabled on this server")
	}
	allowed := effectiveCockpitLogFiles(cfg.LogFiles)
	names := make([]string, 0, len(allowed))
	for k := range allowed {
		names = append(names, k)
	}
	sort.Strings(names)
	if service == "" {
		if _, ok := allowed["assistant-core"]; ok {
			service = "assistant-core"
		} else if len(names) > 0 {
			service = names[0]
		} else {
			return "", errors.New("no allowlisted service log files configured")
		}
	}
	tail, err := ReadCockpitLogTail(cfg.LogDir, cfg.LogFiles, service, lines, s.collectSecrets())
	if err != nil {
		return "", fmt.Errorf("%w (allowed services: %s)", err, strings.Join(names, ", "))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Service log: %s (lines=%d, allowed=[%s])", tail.Service, len(tail.Lines), strings.Join(names, ", "))
	if !tail.UpdatedAt.IsZero() {
		fmt.Fprintf(&b, " updated=%s", tail.UpdatedAt.UTC().Format(time.RFC3339))
	}
	if len(tail.Lines) == 0 {
		b.WriteString("\n(empty)")
		return b.String(), nil
	}
	b.WriteByte('\n')
	body := s.redact(strings.Join(tail.Lines, "\n"))
	if maxBytes > 0 {
		if alloc := maxBytes - len(s.redact(b.String())); alloc > 0 {
			body = truncateLogTailUTF8(body, alloc)
		} else {
			body = ""
		}
	}
	b.WriteString(body)
	return b.String(), nil
}

func (s *OpsLogsSkill) collectSecrets() []string {
	var out []string
	if s.redactionSecrets != nil {
		out = append(out, s.redactionSecrets()...)
	}
	if s.daguToken != "" {
		out = append(out, s.daguToken)
	}
	return out
}

func (s *OpsLogsSkill) redact(text string) string {
	return RedactOpsLogText(text, s.collectSecrets())
}

// RedactOpsLogText strips ANSI sequences and redacts both known runtime secrets and common token patterns.
func RedactOpsLogText(text string, secrets []string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = ansiEscapeRe.ReplaceAllString(text, "")
	for _, secret := range secrets {
		if len(secret) >= 6 {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	text = bearerHeaderRe.ReplaceAllString(text, "${1}[redacted]")
	text = ghTokenRe.ReplaceAllString(text, "[redacted-gh-token]")
	text = apiKeyPrefixRe.ReplaceAllString(text, "[redacted-api-key]")
	text = telegramBotURLRe.ReplaceAllString(text, "bot[redacted]")
	text = urlUserInfoRe.ReplaceAllString(text, "${1}[redacted]:[redacted]@")
	text = kvSecretRe.ReplaceAllString(text, "${1}[redacted]${3}")
	return text
}

func decodeDaguRunDetails(raw []byte) (daguRunDetails, error) {
	var env struct {
		DAGRunDetails *daguRunDetails `json:"dagRunDetails"`
	}
	if err := json.Unmarshal(raw, &env); err == nil && env.DAGRunDetails != nil {
		return *env.DAGRunDetails, nil
	}
	var direct daguRunDetails
	if err := json.Unmarshal(raw, &direct); err != nil {
		return daguRunDetails{}, fmt.Errorf("decode dagu run details: %w", err)
	}
	return direct, nil
}

func decodeOpsDaguStatus(label string, raw json.RawMessage) string {
	if trimmed := strings.ToLower(strings.TrimSpace(label)); trimmed != "" {
		return trimmed
	}
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.ToLower(strings.TrimSpace(s))
	}
	var code int
	if err := json.Unmarshal(raw, &code); err == nil {
		switch code {
		case 0:
			return "not_started"
		case 1:
			return "running"
		case 2:
			return "failed"
		case 3:
			return "aborted"
		case 4:
			return "succeeded"
		case 5:
			return "queued"
		case 6:
			return "partially_succeeded"
		case 7:
			return "waiting"
		case 8:
			return "rejected"
		}
	}
	return ""
}

func isSafeDaguSegment(seg string) bool {
	seg = strings.TrimSpace(seg)
	if seg == "" || len(seg) > 128 || seg == "." || seg == ".." || !utf8.ValidString(seg) {
		return false
	}
	if strings.Contains(seg, "..") || strings.ContainsAny(seg, `/\?#%`) {
		return false
	}
	return !strings.ContainsFunc(seg, func(r rune) bool {
		return unicode.IsControl(r)
	})
}

func isDaguStatusFilter(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "running", "succeeded", "failed", "queued", "aborted", "cancelled", "waiting", "not_started", "partially_succeeded":
		return true
	default:
		return false
	}
}

func extractOutboxDaguDAG(rawPayload json.RawMessage) string {
	if len(rawPayload) == 0 {
		return ""
	}
	var intent struct {
		Input json.RawMessage `json:"input"`
	}
	if err := json.Unmarshal(rawPayload, &intent); err == nil && len(intent.Input) > 0 {
		var in struct {
			DAG string `json:"dag"`
		}
		if err := json.Unmarshal(intent.Input, &in); err == nil && strings.TrimSpace(in.DAG) != "" {
			return strings.TrimSpace(in.DAG)
		}
	}
	var direct struct {
		DAG string `json:"dag"`
	}
	if err := json.Unmarshal(rawPayload, &direct); err == nil {
		return strings.TrimSpace(direct.DAG)
	}
	return ""
}

func singleLineTrim(s string, maxBytes int) string {
	s = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(s, "\r\n", " "), "\n", " "))
	return truncateSkillUTF8(s, maxBytes)
}

// singleLineHeadTailTrim collapses newlines into spaces and preserves both the leading
// prefix (e.g. exit status) and the trailing exception/message when over maxBytes.
func singleLineHeadTailTrim(s string, maxBytes int) string {
	s = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(s, "\r\n", " "), "\n", " "))
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	const sep = " ... "
	if maxBytes <= len(sep)+16 {
		return truncateLogTailUTF8(s, maxBytes)
	}
	avail := maxBytes - len(sep)
	headMax := avail / 4
	if headMax < 24 {
		headMax = 24
	}
	if headMax > 80 {
		headMax = 80
	}
	if headMax >= avail-8 {
		headMax = avail / 3
	}
	tailMax := avail - headMax
	headEnd := headMax
	for headEnd > 0 && !utf8.RuneStart(s[headEnd]) {
		headEnd--
	}
	tailStart := len(s) - tailMax
	for tailStart < len(s) && !utf8.RuneStart(s[tailStart]) {
		tailStart++
	}
	if tailStart <= headEnd {
		return s
	}
	return strings.TrimRight(s[:headEnd], " \t") + sep + strings.TrimLeft(s[tailStart:], " \t")
}

// truncateLogTailUTF8 trims older leading bytes so the newest trailing lines (such as
// stack-trace exception lines or recent service log entries) are preserved within maxBytes.
func truncateLogTailUTF8(text string, maxBytes int) string {
	text = strings.TrimSpace(text)
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	if maxBytes <= len(opsLogHeadTruncatedPrefix) {
		start := len(text) - maxBytes
		for start < len(text) && !utf8.RuneStart(text[start]) {
			start++
		}
		return text[start:]
	}
	budget := maxBytes - len(opsLogHeadTruncatedPrefix)
	start := len(text) - budget
	for start < len(text) && !utf8.RuneStart(text[start]) {
		start++
	}
	tail := text[start:]
	// Prefer starting on a clean line boundary if doing so drops at most 25% of the tail
	// and never discards the final line.
	if nl := strings.IndexByte(tail, '\n'); nl >= 0 && nl < len(tail)-1 && nl <= len(tail)/4 {
		tail = tail[nl+1:]
	}
	return opsLogHeadTruncatedPrefix + tail
}

func parsePositiveInt(raw string, fallback int) int {
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}
