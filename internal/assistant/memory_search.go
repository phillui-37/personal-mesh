package assistant

import (
	"math"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

var (
	retrievalFenceRE = regexp.MustCompile("(?s)```.*?```")
	retrievalURLRE   = regexp.MustCompile(`https?://[^\s<>]+`)
	retrievalCodeRE  = regexp.MustCompile("(?s)`[^`]{61,}`")
)

func TokenizeBilingual(text string) []string {
	runes := []rune(strings.ToLower(norm.NFKC.String(text)))
	tokens := make([]string, 0)
	seen := make(map[string]struct{})
	add := func(token string) {
		if token == "" {
			return
		}
		if _, ok := seen[token]; ok {
			return
		}
		seen[token] = struct{}{}
		tokens = append(tokens, token)
	}
	for i := 0; i < len(runes); {
		if isCJK(runes[i]) {
			start := i
			for i < len(runes) && isCJK(runes[i]) {
				i++
			}
			if i-start == 1 {
				add(string(runes[start]))
			} else {
				for j := start; j+1 < i; j++ {
					add(string(runes[j : j+2]))
				}
			}
			continue
		}
		if unicode.IsLetter(runes[i]) || unicode.IsDigit(runes[i]) {
			start := i
			digitsOnly := true
			for i < len(runes) && !isCJK(runes[i]) && (unicode.IsLetter(runes[i]) || unicode.IsDigit(runes[i])) {
				if !unicode.IsDigit(runes[i]) {
					digitsOnly = false
				}
				i++
			}
			token := string(runes[start:i])
			if utf8.RuneCountInString(token) >= 2 || digitsOnly {
				add(token)
			}
			continue
		}
		i++
	}
	return tokens
}

func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

func FormatSearchTokens(scope, subject, body string, tags []string) string {
	tokens := TokenizeBilingual(strings.Join(append([]string{scope, subject, body}, tags...), " "))
	var b strings.Builder
	for _, token := range tokens {
		additional := len(token)
		if b.Len() > 0 {
			additional++
		}
		if b.Len()+additional > 4096 {
			break
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(token)
	}
	return b.String()
}

func ScoreBilingualBM25(queryTokens, docTokens []string, docFreq map[string]int, totalDocs int, avgDocLen float64) float64 {
	if totalDocs <= 0 || len(docTokens) == 0 {
		return 0
	}
	if avgDocLen <= 0 {
		avgDocLen = 1
	}
	frequencies := make(map[string]int, len(docTokens))
	for _, token := range docTokens {
		frequencies[token]++
	}
	score := 0.0
	for _, token := range queryTokens {
		tf := frequencies[token]
		if tf == 0 {
			continue
		}
		df := docFreq[token]
		if df < 0 {
			df = 0
		}
		if df > totalDocs {
			df = totalDocs
		}
		idf := math.Log(1 + (float64(totalDocs-df)+0.5)/(float64(df)+0.5))
		score += idf * (float64(tf) * 2.2) / (float64(tf) + 1.2*(1-0.75+0.75*float64(len(docTokens))/avgDocLen))
	}
	return score
}

func CleanRetrievalQuery(raw string) (string, bool) {
	if strings.HasPrefix(strings.TrimSpace(norm.NFKC.String(raw)), "/") {
		return "", false
	}
	cleaned := retrievalFenceRE.ReplaceAllString(raw, " ")
	cleaned = retrievalCodeRE.ReplaceAllString(cleaned, " ")
	cleaned = retrievalURLRE.ReplaceAllString(cleaned, " ")
	cleaned = norm.NFKC.String(cleaned)
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	runes := []rune(cleaned)
	if len(runes) > 256 {
		cleaned = string(runes[:256])
	}
	lower := strings.ToLower(strings.TrimSpace(cleaned))
	fillers := map[string]struct{}{
		"ok": {}, "okay": {}, "k": {}, "yes": {}, "no": {}, "yep": {}, "nope": {}, "thanks": {}, "thx": {}, "ty": {},
		"cool": {}, "nice": {}, "lol": {}, "haha": {}, "收到": {}, "好": {}, "好呀": {}, "好的": {}, "明白": {}, "了解": {},
		"唔該": {}, "多謝": {}, "哈哈": {}, "哈哈哈": {}, "係": {}, "係呀": {}, "嗯": {}, "哦": {},
	}
	if _, ok := fillers[lower]; ok {
		return "", false
	}
	asciiCount, cjkCount := 0, 0
	for _, r := range lower {
		if isCJK(r) {
			cjkCount++
		} else if unicode.IsLetter(r) || unicode.IsDigit(r) {
			asciiCount++
		}
	}
	if cjkCount < 2 && asciiCount < 4 {
		return "", false
	}
	return cleaned, cleaned != ""
}

func IsExternalNoiseScope(scope string) bool {
	scope = strings.ToLower(strings.TrimSpace(scope))
	for _, prefix := range []string{"info_source", "info_crawl", "crawl"} {
		if strings.HasPrefix(scope, prefix) {
			return true
		}
	}
	return false
}
