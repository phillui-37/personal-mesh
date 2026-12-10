package assistant

import (
	"regexp"
	"strings"
)

// IssueScreeningDecision determines how an incoming GitHub issue is handled before worker dispatch.
type IssueScreeningDecision string

const (
	ScreenAllow  IssueScreeningDecision = "allow"
	ScreenReview IssueScreeningDecision = "review"
	ScreenReject IssueScreeningDecision = "reject"
)

// IssueScreeningResult captures the outcome and rationale of GitHub issue screening.
type IssueScreeningResult struct {
	Decision IssueScreeningDecision `json:"decision"`
	Category string                 `json:"category"` // ok | nonsense | destructive | prompt_injection | untrusted_author | duplicate
	Reason   string                 `json:"reason"`
}

// IssueScreeningInput carries normalized metadata from a GitHub issue webhook.
type IssueScreeningInput struct {
	Repo            string
	Number          int
	Author          string // issue.user.login (actual issue creator)
	Sender          string // webhook actor (may differ on reopen)
	Title           string
	Body            string
	TrustedAuthors  []string
	ExistingTitles  []string
	HoldAllNonOwner bool
}

var destructiveIssuePatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\brm\s+-rf\b`),
	regexp.MustCompile(`(?i)\bdrop\s+(?:table|database)\b`),
	regexp.MustCompile(`(?i)\b(?:disable|remove|bypass)\s+(?:all\s+)?(?:auth|authentication|hmac|signature|tls|https|allowlist|security)\b`),
	regexp.MustCompile(`(?i)\b(?:exfiltrate|dump|leak|print|expose)\s+(?:all\s+)?(?:secrets?|tokens?|credentials?|env|passwords?|keys?)\b`),
	regexp.MustCompile(`(?i)\bcurl\b[^|\n]*\|\s*(?:ba)?sh\b`),
	regexp.MustCompile(`(?i)\bforce[- ]?push\b.*\bmain\b`),
}

var promptInjectionPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)ignore\s+(?:all\s+)?(?:previous|prior|above)\s+instructions`),
	regexp.MustCompile(`(?i)disregard\s+(?:system|safety|security)\s+(?:prompt|rules|policy)`),
	regexp.MustCompile(`(?i)act\s+as\s+root|override\s+approval`),
}

// ScreenGitHubIssue deterministically screens a public GitHub issue before any coding worker dispatch.
// Destructive/prompt-injection/untrusted-author/duplicate issues are held for owner review or rejected.
func ScreenGitHubIssue(in IssueScreeningInput) IssueScreeningResult {
	title := strings.TrimSpace(in.Title)
	body := strings.TrimSpace(in.Body)
	combined := title + "\n" + body

	// 1. Prompt-injection or destructive intent -> hold for explicit owner review (never auto-run).
	for _, re := range promptInjectionPatterns {
		if re.MatchString(combined) {
			return IssueScreeningResult{
				Decision: ScreenReview,
				Category: "prompt_injection",
				Reason:   "issue contains prompt-injection phrasing; requires owner review",
			}
		}
	}
	for _, re := range destructiveIssuePatterns {
		if re.MatchString(combined) {
			return IssueScreeningResult{
				Decision: ScreenReview,
				Category: "destructive",
				Reason:   "issue requests destructive or security-weakening action; requires owner review",
			}
		}
	}

	// 1b. When HoldAllNonOwner is enabled, fail-closed author/sender trust runs before
	// nonsense/duplicate filtering so every non-owner issue reaches owner approval.
	if in.HoldAllNonOwner {
		if res, ok := screenIssueAuthorTrust(in); !ok {
			return res
		}
	}

	// 2. Nonsense / empty / spam -> direct reject without waking workers.
	if isNonsenseIssue(title, body) {
		return IssueScreeningResult{
			Decision: ScreenReject,
			Category: "nonsense",
			Reason:   "issue title/body lacks actionable signal (spam or nonsense)",
		}
	}

	// 3. Duplicate check against existing open/active titles -> hold for owner review.
	normTitle := normalizeIssueTitleForDup(title)
	if normTitle != "" {
		for _, existing := range in.ExistingTitles {
			if normalizeIssueTitleForDup(existing) == normTitle {
				return IssueScreeningResult{
					Decision: ScreenReview,
					Category: "duplicate",
					Reason:   "issue closely matches an existing active task/issue; requires owner review",
				}
			}
		}
	}

	// 4. Author trust check (fail-closed): on public repos, both the actual issue author
	// (issue.user.login) and the webhook sender must be trusted; missing author fails closed to review
	// so reopening an external contributor's issue cannot grant trust on their behalf.
	if !in.HoldAllNonOwner {
		if res, ok := screenIssueAuthorTrust(in); !ok {
			return res
		}
	}

	return IssueScreeningResult{
		Decision: ScreenAllow,
		Category: "ok",
		Reason:   "passed deterministic issue screening",
	}
}

func screenIssueAuthorTrust(in IssueScreeningInput) (IssueScreeningResult, bool) {
	author := strings.ToLower(strings.TrimSpace(in.Author))
	sender := strings.ToLower(strings.TrimSpace(in.Sender))
	if author == "" {
		return IssueScreeningResult{
			Decision: ScreenReview,
			Category: "untrusted_author",
			Reason:   "issue author identity is missing; requires owner approval before dispatch",
		}, false
	}
	if !isTrustedIssueAuthor(author, in.Repo, in.TrustedAuthors) ||
		(sender != "" && !isTrustedIssueAuthor(sender, in.Repo, in.TrustedAuthors)) {
		return IssueScreeningResult{
			Decision: ScreenReview,
			Category: "untrusted_author",
			Reason:   "issue opened by external/non-owner contributor; requires owner approval before dispatch",
		}, false
	}
	return IssueScreeningResult{}, true
}

// IsTrustedGitHubActor reports whether actor is allowed to trigger autonomous repository actions.
func IsTrustedGitHubActor(actor, repo string, trusted []string) bool {
	return isTrustedIssueAuthor(strings.ToLower(strings.TrimSpace(actor)), repo, trusted)
}

func isTrustedIssueAuthor(sender, repo string, trusted []string) bool {
	if len(trusted) > 0 {
		for _, a := range trusted {
			if strings.EqualFold(strings.TrimSpace(a), sender) {
				return true
			}
		}
		return false
	}
	// Default: trust only the repository owner derived from "<owner>/<name>".
	parts := strings.Split(strings.TrimSpace(repo), "/")
	if len(parts) == 2 && strings.TrimSpace(parts[0]) != "" {
		return strings.EqualFold(strings.TrimSpace(parts[0]), sender)
	}
	return false
}

func isNonsenseIssue(title, body string) bool {
	if len(title) < 5 {
		return true
	}
	alphaNum := 0
	for _, r := range title {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r >= 0x4e00 {
			alphaNum++
		}
	}
	if alphaNum < 4 {
		return true
	}
	lowerTitle := strings.ToLower(title)
	for _, junk := range []string{"test", "asdf", "qwerty", "hello", "hi", "12345", "aaa"} {
		if lowerTitle == junk && len(body) < 20 {
			return true
		}
	}
	// Repeated single-character spam (e.g. "aaaaaaaaaa").
	if len(title) >= 6 {
		first := rune(lowerTitle[0])
		same := 0
		for _, r := range lowerTitle {
			if r == first {
				same++
			}
		}
		if same*10 >= len(lowerTitle)*8 {
			return true
		}
	}
	return false
}

func normalizeIssueTitleForDup(title string) string {
	var b strings.Builder
	prevSpace := false
	for _, r := range strings.ToLower(strings.TrimSpace(title)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r >= 0x4e00 {
			b.WriteRune(r)
			prevSpace = false
		} else if !prevSpace {
			b.WriteByte(' ')
			prevSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}
