package assistant

import (
	"fmt"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

// GitHubIssueSnapshot captures the current state of an open GitHub issue for dangling/backlog reconciliation.
type GitHubIssueSnapshot struct {
	Repo           string
	Number         int
	Title          string
	Body           string
	HTMLURL        string
	Author         string
	Status         string // Backlog | Todo | In progress | In review
	UpdatedAt      time.Time
	HasOpenPR      bool
	LinkedPRMerged bool
}

// IssueReconcileConfig controls reconciliation thresholds and per-sweep concurrency bounds.
type IssueReconcileConfig struct {
	MaxDispatchPerSweep int
	StaleInProgressAge  time.Duration
	BacklogReviewAge    time.Duration
}

// IssueReconcilePlan lists concrete actions decided by one deterministic reconciliation sweep.
type IssueReconcilePlan struct {
	ToDispatch     []GitHubIssueSnapshot
	ToHoldApproval []GitHubIssueSnapshot
	ToResetTodo    []GitHubIssueSnapshot
	ToMarkDone     []GitHubIssueSnapshot
	BacklogDigest  []GitHubIssueSnapshot
}

// ReconcileGitHubIssues evaluates open issues against active control-plane tasks:
// - Todo with no active task or open PR -> bounded ToDispatch (trusted owner) or ToHoldApproval (untrusted/missing author)
// - In progress with no active task past StaleInProgressAge -> ToResetTodo (dangling recovery)
// - Backlog untouched past BacklogReviewAge -> BacklogDigest ONLY (never auto-dispatched)
// - In review with LinkedPRMerged -> ToMarkDone
func ReconcileGitHubIssues(
	issues []GitHubIssueSnapshot,
	activeTasks []contracts.Task,
	cfg IssueReconcileConfig,
	now time.Time,
) IssueReconcilePlan {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	now = now.UTC()
	maxDispatch := cfg.MaxDispatchPerSweep
	if maxDispatch <= 0 {
		maxDispatch = 2
	}
	staleAge := cfg.StaleInProgressAge
	if staleAge <= 0 {
		staleAge = 45 * time.Minute
	}
	backlogAge := cfg.BacklogReviewAge
	if backlogAge <= 0 {
		backlogAge = 7 * 24 * time.Hour
	}

	activeByConv := make(map[string]bool, len(activeTasks))
	for _, t := range activeTasks {
		if t.Status == contracts.TaskCompleted || t.Status == contracts.TaskFailed || t.Status == contracts.TaskCancelled {
			continue
		}
		if conv := strings.ToLower(strings.TrimSpace(t.ConversationID)); conv != "" {
			activeByConv[conv] = true
		}
	}

	plan := IssueReconcilePlan{}
	for _, iss := range issues {
		if iss.Number <= 0 || strings.TrimSpace(iss.Repo) == "" {
			continue
		}
		convKey := fmt.Sprintf("github:%s#%d", strings.ToLower(strings.TrimSpace(iss.Repo)), iss.Number)
		hasActive := activeByConv[convKey]
		st := strings.ToLower(strings.TrimSpace(iss.Status))

		switch st {
		case "todo":
			if !hasActive && !iss.HasOpenPR {
				if strings.TrimSpace(iss.Author) != "" && IsTrustedGitHubActor(iss.Author, iss.Repo, nil) {
					if len(plan.ToDispatch) < maxDispatch {
						plan.ToDispatch = append(plan.ToDispatch, iss)
					}
				} else if len(plan.ToHoldApproval) < maxDispatch {
					plan.ToHoldApproval = append(plan.ToHoldApproval, iss)
				}
			}
		case "in progress":
			if !hasActive && !iss.HasOpenPR && !iss.UpdatedAt.IsZero() && now.Sub(iss.UpdatedAt) >= staleAge {
				plan.ToResetTodo = append(plan.ToResetTodo, iss)
			}
		case "in review":
			if iss.LinkedPRMerged {
				plan.ToMarkDone = append(plan.ToMarkDone, iss)
			}
		case "backlog", "":
			// Never auto-dispatch Backlog issues; surface stale items in owner digest only.
			if !hasActive && !iss.HasOpenPR && !iss.UpdatedAt.IsZero() && now.Sub(iss.UpdatedAt) >= backlogAge {
				plan.BacklogDigest = append(plan.BacklogDigest, iss)
			}
		}
	}
	return plan
}
