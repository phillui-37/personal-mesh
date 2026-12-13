package assistant

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/phillui-37/personal-mesh/internal/sources"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

const sourcesUsageText = "Personal info sources commands:\n" +
	"- /sources — list configured sources & update frequencies\n" +
	"- /sources add blog <url> [tag1,tag2]\n" +
	"- /sources add rss <feed_url> [tag1,tag2]\n" +
	"- /sources add x <@handle|url> [feed_url] [tag1,tag2]\n" +
	"- /sources freq <id> <default|hourly|6h|daily|weekly|seconds>\n" +
	"- /sources remove <id>\n" +
	"- /sources crawl — crawl now into shared memory"

func handleSourcesOwnerCommand(ctx context.Context, sig contracts.Signal, cmd OwnerCommand, opts ReceptionistOptions) (TriageOutcome, error) {
	// Authorize strictly against the configured info_sources owner (falling back to single fleet owner).
	expectedOwner := strings.TrimSpace(opts.InfoSourcesOwnerID)
	if expectedOwner == "" {
		expectedOwner = strings.TrimSpace(opts.AuthorizedOwnerID)
	}
	// Fail closed on multi-owner deployments, untrusted channels, or mismatched web principals.
	if opts.RequireSingleOwner && expectedOwner == "" {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Unauthorized: /sources requires a single owning principal."},
		}, nil
	}
	srcLower := strings.ToLower(strings.TrimSpace(sig.Source))
	isWeb := strings.HasPrefix(srcLower, "web:")
	isTelegram := strings.HasPrefix(srcLower, "telegram:")
	if !isWeb && !isTelegram {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Unauthorized: /sources is only permitted from authenticated web or Telegram owner sessions."},
		}, nil
	}
	if isWeb && expectedOwner != "" && strings.TrimSpace(sig.Actor) != expectedOwner {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Unauthorized: /sources is restricted to the configured info_sources owner."},
		}, nil
	}
	if isTelegram {
		actor := strings.TrimSpace(sig.Actor)
		if actor == "" {
			return TriageOutcome{
				Reply: &ReplyPayload{Text: "Unauthorized: /sources requires an authenticated actor."},
			}, nil
		}
		// Telegram senders are not bound per-owner in multi-owner fleets; require a single matching fleet owner.
		if opts.RequireSingleOwner && strings.TrimSpace(opts.AuthorizedOwnerID) == "" {
			return TriageOutcome{
				Reply: &ReplyPayload{Text: "Unauthorized: /sources Telegram access requires a single fleet owner."},
			}, nil
		}
		if opts.InfoSourcesOwnerID != "" && opts.AuthorizedOwnerID != "" && opts.InfoSourcesOwnerID != opts.AuthorizedOwnerID {
			return TriageOutcome{
				Reply: &ReplyPayload{Text: "Unauthorized: /sources Telegram access requires matching single owner binding."},
			}, nil
		}
		// Require explicit Telegram owner actor allowlist binding (fail closed when absent or unmatched).
		if len(opts.AllowedTelegramActors) == 0 {
			return TriageOutcome{
				Reply: &ReplyPayload{Text: "Unauthorized: /sources requires an allowlisted Telegram owner binding."},
			}, nil
		}
		allowed := false
		for _, a := range opts.AllowedTelegramActors {
			if strings.TrimSpace(a) == actor {
				allowed = true
				break
			}
		}
		if !allowed {
			return TriageOutcome{
				Reply: &ReplyPayload{Text: "Unauthorized: Telegram sender is not bound as the info_sources owner."},
			}, nil
		}
	}
	if opts.InfoSources == nil {
		return TriageOutcome{
			Reply: &ReplyPayload{Text: "Info sources crawler is not enabled on assistant-core."},
		}, nil
	}

	args := strings.Fields(strings.TrimSpace(cmd.Note))
	if len(args) == 0 || strings.EqualFold(args[0], "list") || strings.EqualFold(args[0], "ls") {
		list, err := opts.InfoSources.ListSources()
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Failed to load info sources: %v", err)}}, nil
		}
		return TriageOutcome{Reply: &ReplyPayload{Text: formatInfoSourcesList(list)}}, nil
	}

	sub := strings.ToLower(args[0])
	switch sub {
	case "help":
		return TriageOutcome{Reply: &ReplyPayload{Text: sourcesUsageText}}, nil

	case "add":
		if len(args) < 3 {
			return TriageOutcome{Reply: &ReplyPayload{Text: sourcesUsageText}}, nil
		}
		kind := strings.ToLower(strings.TrimSpace(args[1]))
		var addedSrc sources.Source
		var alreadyExisted bool
		var parseErr string
		saved, err := opts.InfoSources.MutateSources(func(existing []sources.Source) ([]sources.Source, error) {
			candidate, pErr := buildSourceFromIMArgs(kind, args[2:], existing)
			if pErr != "" {
				parseErr = pErr
				return nil, fmt.Errorf("invalid args")
			}
			// Normalize candidate via ValidateSources (e.g., extract X handle from https://x.com/user) before duplicate check.
			normalized, vErr := sources.ValidateSources([]sources.Source{candidate})
			if vErr != nil {
				return nil, vErr
			}
			candidate = normalized[0]
			// Idempotency: if an equivalent source is already registered, do not allocate a duplicate on replay.
			for _, cur := range existing {
				if sameInfoSourceTarget(cur, candidate) {
					addedSrc = cur
					alreadyExisted = true
					return existing, nil
				}
			}
			addedSrc = candidate
			return append(existing, candidate), nil
		})
		if parseErr != "" {
			return TriageOutcome{Reply: &ReplyPayload{Text: parseErr}}, nil
		}
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Invalid source: %s", redactErrorURLs(err.Error()))}}, nil
		}
		if alreadyExisted {
			return TriageOutcome{
				Reply: &ReplyPayload{
					Text: fmt.Sprintf("Source `%s` (%s) is already configured. Total sources: %d.",
						addedSrc.ID, addedSrc.Name, len(saved)),
				},
			}, nil
		}
		return TriageOutcome{
			Reply: &ReplyPayload{
				Text: fmt.Sprintf("Added %s source `%s` (%s, %s). Total sources: %d.\nRun `/sources crawl` to crawl immediately or `/sources freq %s <hourly|6h|daily|weekly>` to customize.",
					addedSrc.Kind, addedSrc.ID, addedSrc.Name, sources.FormatIntervalHuman(addedSrc.EffectiveIntervalSeconds()), len(saved), addedSrc.ID),
			},
		}, nil

	case "freq", "frequency", "interval":
		if len(args) < 3 {
			return TriageOutcome{Reply: &ReplyPayload{Text: "Usage: /sources freq <id> <default|hourly|6h|daily|weekly|seconds>"}}, nil
		}
		targetID := strings.ToLower(strings.TrimSpace(args[1]))
		intervalSecs, pErr := sources.ParseIntervalToken(args[2])
		if pErr != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Invalid frequency: %s", pErr.Error())}}, nil
		}
		found := false
		var updatedSrc sources.Source
		_, err := opts.InfoSources.MutateSources(func(existing []sources.Source) ([]sources.Source, error) {
			next := make([]sources.Source, len(existing))
			copy(next, existing)
			for i := range next {
				if strings.EqualFold(next[i].ID, targetID) {
					next[i].IntervalSeconds = intervalSecs
					updatedSrc = next[i]
					found = true
					break
				}
			}
			if !found {
				return existing, nil
			}
			return next, nil
		})
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Failed to update source frequency: %s", redactErrorURLs(err.Error()))}}, nil
		}
		if !found {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Source `%s` not found.", targetID)}}, nil
		}
		label := sources.FormatIntervalHuman(updatedSrc.EffectiveIntervalSeconds())
		if updatedSrc.IntervalSeconds == 0 {
			label += " (default)"
		}
		return TriageOutcome{
			Reply: &ReplyPayload{Text: fmt.Sprintf("Updated `%s` crawl frequency to %s.", updatedSrc.ID, label)},
		}, nil

	case "remove", "rm", "del", "delete":
		if len(args) < 2 {
			return TriageOutcome{Reply: &ReplyPayload{Text: "Usage: /sources remove <id>"}}, nil
		}
		targetID := strings.ToLower(strings.TrimSpace(args[1]))
		found := false
		saved, err := opts.InfoSources.MutateSources(func(existing []sources.Source) ([]sources.Source, error) {
			filtered := make([]sources.Source, 0, len(existing))
			for _, s := range existing {
				if strings.EqualFold(s.ID, targetID) {
					found = true
					continue
				}
				filtered = append(filtered, s)
			}
			if !found {
				return existing, nil
			}
			return filtered, nil
		})
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Failed to update sources: %s", redactErrorURLs(err.Error()))}}, nil
		}
		if !found {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Source `%s` not found.", targetID)}}, nil
		}
		return TriageOutcome{
			Reply: &ReplyPayload{Text: fmt.Sprintf("Removed source `%s`. Remaining sources: %d.", targetID, len(saved))},
		}, nil

	case "crawl", "run", "sync":
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		rep, err := opts.InfoSources.CrawlNow(cctx)
		if err != nil {
			return TriageOutcome{Reply: &ReplyPayload{Text: fmt.Sprintf("Crawl failed: %s", redactErrorURLs(err.Error()))}}, nil
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Info sources crawl complete: checked %d, added %d new memory claim(s), deduplicated %d, errors %d.",
			rep.SourcesChecked, rep.Added, rep.Deduplicated, len(rep.Errors))
		for i, ce := range rep.Errors {
			if i >= 3 {
				fmt.Fprintf(&b, "\n...and %d more error(s).", len(rep.Errors)-3)
				break
			}
			fmt.Fprintf(&b, "\n- %s (%s): %s", ce.SourceID, ce.Kind, SanitizeNotificationLine(redactErrorURLs(ce.Error), 140))
		}
		return TriageOutcome{Reply: &ReplyPayload{Text: b.String()}}, nil

	default:
		return TriageOutcome{Reply: &ReplyPayload{Text: sourcesUsageText}}, nil
	}
}

func buildSourceFromIMArgs(kind string, rest []string, existing []sources.Source) (sources.Source, string) {
	switch kind {
	case sources.KindBlog:
		rawURL := strings.TrimSpace(rest[0])
		tags := parseCommaTags(rest[1:])
		baseSlug := slugFromURL(rawURL, "blog")
		id := uniqueSourceID(baseSlug, existing)
		return sources.Source{
			ID:   id,
			Kind: sources.KindBlog,
			Name: displayHost(rawURL, id),
			URL:  rawURL,
			Tags: tags,
		}, ""
	case sources.KindRSS:
		rawURL := strings.TrimSpace(rest[0])
		tags := parseCommaTags(rest[1:])
		baseSlug := slugFromURL(rawURL, "rss")
		id := uniqueSourceID(baseSlug, existing)
		return sources.Source{
			ID:      id,
			Kind:    sources.KindRSS,
			Name:    displayHost(rawURL, id),
			FeedURL: rawURL,
			Tags:    tags,
		}, ""
	case sources.KindX:
		target := strings.TrimSpace(rest[0])
		var src sources.Source
		src.Kind = sources.KindX
		if strings.HasPrefix(strings.ToLower(target), "http://") || strings.HasPrefix(strings.ToLower(target), "https://") {
			src.URL = target
		} else {
			src.Handle = strings.TrimPrefix(target, "@")
		}
		tagStart := 1
		if len(rest) >= 2 && (strings.HasPrefix(strings.ToLower(rest[1]), "http://") || strings.HasPrefix(strings.ToLower(rest[1]), "https://")) {
			src.FeedURL = strings.TrimSpace(rest[1])
			tagStart = 2
		}
		src.Tags = parseCommaTags(rest[tagStart:])
		baseSlug := "x-" + strings.ToLower(src.Handle)
		if src.Handle == "" {
			baseSlug = slugFromURL(src.URL, "x")
		}
		src.ID = uniqueSourceID(sanitizeSourceSlug(baseSlug, "x"), existing)
		if src.Handle != "" {
			src.Name = "@" + src.Handle
		} else {
			src.Name = src.ID
		}
		return src, ""
	default:
		return sources.Source{}, fmt.Sprintf("Unsupported source kind %q. Supported: blog, rss, x.\n\n%s", kind, sourcesUsageText)
	}
}

func formatInfoSourcesList(list []sources.Source) string {
	if len(list) == 0 {
		return "No personal info sources configured yet.\n\n" + sourcesUsageText
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Personal info sources (%d):", len(list))
	for _, s := range list {
		target := ""
		switch {
		case s.Handle != "":
			target = "@" + s.Handle
		case s.FeedURL != "":
			target = redactURLForDisplay(s.FeedURL)
		default:
			target = redactURLForDisplay(s.URL)
		}
		tagStr := ""
		if len(s.Tags) > 0 {
			tagStr = " [" + strings.Join(s.Tags, ", ") + "]"
		}
		freqStr := sources.FormatIntervalHuman(s.EffectiveIntervalSeconds())
		fmt.Fprintf(&b, "\n- %s (%s): %s%s · %s", s.ID, s.Kind, target, tagStr, freqStr)
	}
	b.WriteString("\n\nTip: /sources add <blog|rss|x> ... | /sources freq <id> <hourly|daily|...> | /sources remove <id> | /sources crawl")
	return b.String()
}

func redactURLForDisplay(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "[redacted-url]"
	}
	u.User = nil
	u.RawQuery = ""
	u.ForceQuery = false
	u.Fragment = ""
	return u.String()
}

func redactErrorURLs(msg string) string {
	words := strings.Fields(msg)
	for i, w := range words {
		trimmed := strings.Trim(w, `"'.,;()[]`)
		low := strings.ToLower(trimmed)
		if strings.HasPrefix(low, "http://") || strings.HasPrefix(low, "https://") {
			words[i] = strings.Replace(w, trimmed, redactURLForDisplay(trimmed), 1)
		}
	}
	return strings.Join(words, " ")
}

func canonicalURLForCompare(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err != nil {
		return s
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	return u.String()
}

func sameInfoSourceTarget(a, b sources.Source) bool {
	if !strings.EqualFold(a.Kind, b.Kind) {
		return false
	}
	switch strings.ToLower(a.Kind) {
	case sources.KindX:
		if a.Handle != "" && b.Handle != "" && strings.EqualFold(a.Handle, b.Handle) {
			return true
		}
		return a.FeedURL != "" && b.FeedURL != "" && canonicalURLForCompare(a.FeedURL) == canonicalURLForCompare(b.FeedURL)
	case sources.KindRSS:
		return canonicalURLForCompare(a.FeedURL) == canonicalURLForCompare(b.FeedURL)
	case sources.KindBlog:
		return canonicalURLForCompare(a.URL) == canonicalURLForCompare(b.URL) &&
			canonicalURLForCompare(a.FeedURL) == canonicalURLForCompare(b.FeedURL)
	default:
		return false
	}
}

func parseCommaTags(parts []string) []string {
	var out []string
	for _, p := range parts {
		for _, tok := range strings.Split(p, ",") {
			t := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(tok, "#")))
			if t != "" {
				out = append(out, t)
			}
		}
	}
	return out
}

func displayHost(rawURL, fallback string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || strings.TrimSpace(u.Hostname()) == "" {
		return fallback
	}
	return strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
}

func slugFromURL(rawURL, prefix string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || strings.TrimSpace(u.Hostname()) == "" {
		return prefix
	}
	host := strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	base := host
	if p := strings.Trim(u.Path, "/"); p != "" {
		seg := strings.Split(p, "/")[0]
		if seg != "" && seg != "feed" && seg != "rss" && seg != "feed.xml" && seg != "atom.xml" {
			base += "-" + seg
		}
	}
	return sanitizeSourceSlug(base, prefix)
}

func sanitizeSourceSlug(raw, fallback string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
		if b.Len() >= 48 {
			break
		}
	}
	s := strings.Trim(b.String(), "-")
	if s == "" {
		return fallback
	}
	return s
}

func uniqueSourceID(base string, existing []sources.Source) string {
	used := make(map[string]struct{}, len(existing))
	for _, s := range existing {
		used[strings.ToLower(s.ID)] = struct{}{}
	}
	if _, exists := used[base]; !exists {
		return base
	}
	for i := 2; i < 100; i++ {
		cand := fmt.Sprintf("%s-%d", base, i)
		if _, exists := used[cand]; !exists {
			return cand
		}
	}
	return base
}
