package dreaming

import (
	"regexp"
	"strconv"
	"time"
)

var (
	reDayBeforeYesterday = regexp.MustCompile(`(?i)\bday before yesterday\b`)
	reDayAfterTomorrow   = regexp.MustCompile(`(?i)\bday after tomorrow\b`)
	reYesterday          = regexp.MustCompile(`(?i)\byesterday\b`)
	reTomorrow           = regexp.MustCompile(`(?i)\btomorrow\b`)
	reToday              = regexp.MustCompile(`(?i)\btoday\b`)
	reNextWeek           = regexp.MustCompile(`(?i)\bnext week\b`)
	reLastWeek           = regexp.MustCompile(`(?i)\blast week\b`)
	reInNDays            = regexp.MustCompile(`(?i)\bin (\d+) days?\b`)
	reNDaysAgo           = regexp.MustCompile(`(?i)\b(\d+) days? ago\b`)
	reInNWeeks           = regexp.MustCompile(`(?i)\bin (\d+) weeks?\b`)
	reNWeeksAgo          = regexp.MustCompile(`(?i)\b(\d+) weeks? ago\b`)
)

// NormalizeTemporalReferences converts relative date anchors (e.g. "yesterday", "tomorrow",
// "next week", "in 3 days") into absolute ISO-8601 calendar dates (YYYY-MM-DD) anchored to anchor.
func NormalizeTemporalReferences(text string, anchor time.Time) string {
	if text == "" || anchor.IsZero() {
		return text
	}
	base := anchor.UTC()
	iso := func(days int) string {
		return base.AddDate(0, 0, days).Format("2006-01-02")
	}

	out := text
	out = reDayBeforeYesterday.ReplaceAllString(out, iso(-2))
	out = reDayAfterTomorrow.ReplaceAllString(out, iso(2))
	out = reYesterday.ReplaceAllString(out, iso(-1))
	out = reTomorrow.ReplaceAllString(out, iso(1))
	out = reToday.ReplaceAllString(out, iso(0))
	out = reNextWeek.ReplaceAllString(out, iso(7))
	out = reLastWeek.ReplaceAllString(out, iso(-7))

	out = reInNDays.ReplaceAllStringFunc(out, func(m string) string {
		sub := reInNDays.FindStringSubmatch(m)
		if len(sub) != 2 {
			return m
		}
		n, err := strconv.Atoi(sub[1])
		if err != nil {
			return m
		}
		return "on " + iso(n)
	})
	out = reNDaysAgo.ReplaceAllStringFunc(out, func(m string) string {
		sub := reNDaysAgo.FindStringSubmatch(m)
		if len(sub) != 2 {
			return m
		}
		n, err := strconv.Atoi(sub[1])
		if err != nil {
			return m
		}
		return "on " + iso(-n)
	})
	out = reInNWeeks.ReplaceAllStringFunc(out, func(m string) string {
		sub := reInNWeeks.FindStringSubmatch(m)
		if len(sub) != 2 {
			return m
		}
		n, err := strconv.Atoi(sub[1])
		if err != nil {
			return m
		}
		return "on " + iso(n*7)
	})
	out = reNWeeksAgo.ReplaceAllStringFunc(out, func(m string) string {
		sub := reNWeeksAgo.FindStringSubmatch(m)
		if len(sub) != 2 {
			return m
		}
		n, err := strconv.Atoi(sub[1])
		if err != nil {
			return m
		}
		return "on " + iso(-n*7)
	})

	return out
}
