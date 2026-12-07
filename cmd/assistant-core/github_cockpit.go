package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

type githubWatch struct {
	Repo        string   `json:"repo"`
	Enabled     bool     `json:"enabled"`
	Events      []string `json:"events"`
	Mode        string   `json:"mode"`
	Allowlisted bool     `json:"allowlisted,omitempty"`
}

var pickerEvents = []string{"issues", "issue_comment", "pull_request", "check_suite", "release"}

type githubIntegration struct {
	staticHooks, staticPublisher    []string
	pollingEnabled                  bool
	writes                          sync.Mutex
	mu                              sync.RWMutex
	db                              *sql.DB
	path, base, hook, secret, token string
	watches                         map[string]githubWatch
	baseline                        []string
	client                          *http.Client
}

func (g *githubIntegration) load(ctx context.Context) error {
	g.client = &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if g.base == "" {
		g.base = "https://api.github.com"
	}
	if g.hook != "" {
		u, err := url.Parse(g.hook)
		if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("invalid github webhook public_url")
		}
		if u.Path == "" || u.Path == "/" {
			u.Path = "/v1/ingress/webhook/github"
		}
		if u.Path != "/v1/ingress/webhook/github" {
			return errors.New("invalid github webhook path")
		}
		g.hook = u.String()
	}
	b, err := os.ReadFile(g.path)
	if err == nil {
		g.token = string(b)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	rows, err := g.db.QueryContext(ctx, "SELECT repo,enabled,events,mode FROM github_watches")
	if err != nil {
		return err
	}
	defer rows.Close()
	g.watches = map[string]githubWatch{}
	for rows.Next() {
		var w githubWatch
		var events string
		if err := rows.Scan(&w.Repo, &w.Enabled, &events, &w.Mode); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(events), &w.Events); err != nil {
			return err
		}
		g.watches[w.Repo] = w
	}
	return rows.Err()
}

func (g *githubIntegration) currentToken() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.token
}

func (g *githubIntegration) override(repo, event string) (bool, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	repo = strings.ToLower(repo)
	w, ok := g.watches[repo]
	if !ok {
		owner, _, _ := strings.Cut(repo, "/")
		w, ok = g.watches[owner+"/*"]
	}
	return w.Enabled && (event == "" || slices.Contains(w.Events, event)), ok
}

func (g *githubIntegration) dispatchAllowed(repo string) bool {
	if allow, ok := g.override(repo, ""); ok {
		return allow
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return (len(g.watches) == 0 && len(g.baseline) == 0) || repoMatchesAllowlist(g.baseline, repo)
}

func (g *githubIntegration) monitored() []githubWatch {
	g.mu.RLock()
	defer g.mu.RUnlock()
	all := map[string]githubWatch{}
	for _, r := range g.baseline {
		r = strings.ToLower(strings.TrimSpace(r))
		owner, _, _ := strings.Cut(r, "/")
		ownerRule, overridden := g.watches[owner+"/*"]
		if isSafeGitHubRepo(r) && (!overridden || ownerRule.Enabled) && (repoMatchesAllowlist(g.staticHooks, r) || repoMatchesAllowlist(g.staticPublisher, r)) {
			all[r] = githubWatch{Repo: r, Enabled: true, Mode: "static"}
		}
	}
	for r, w := range g.watches {
		if strings.HasSuffix(r, "/*") {
			continue
		}
		if w.Enabled {
			all[r] = w
		} else {
			delete(all, r)
		}
	}
	out := make([]githubWatch, 0, len(all))
	for _, w := range all {
		out = append(out, w)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Repo < out[j].Repo })
	return out
}

func (g *githubIntegration) api(ctx context.Context, token, method, path string, in, out any) (http.Header, error) {
	if token == "" {
		return nil, errors.New("token required")
	}
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(g.base, "/")+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	res, err := g.client.Do(req)
	if err != nil {
		return nil, errors.New("GitHub unavailable")
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GitHub returned HTTP %d", res.StatusCode)
	}
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(out); err != nil {
			return nil, errors.New("invalid GitHub response")
		}
	}
	return res.Header, nil
}

func (g *githubIntegration) provision(ctx context.Context, w githubWatch) string {
	if g.secret == "" || g.hook == "" {
		return "polling"
	}
	path := "/repos/" + w.Repo + "/hooks"
	method := "POST"
	for page := 1; ; page++ {
		var hooks []struct {
			ID     int64
			Config struct{ URL string }
		}
		_, err := g.api(ctx, g.currentToken(), "GET", fmt.Sprintf("%s?per_page=100&page=%d", path, page), nil, &hooks)
		if err != nil {
			return "polling"
		}
		for _, h := range hooks {
			if h.Config.URL == g.hook {
				path += fmt.Sprintf("/%d", h.ID)
				method = "PATCH"
				break
			}
		}
		if method == "PATCH" || len(hooks) < 100 {
			break
		}
	}
	hook := map[string]any{
		"active": true,
		"events": w.Events,
		"config": map[string]string{
			"url":          g.hook,
			"content_type": "json",
			"secret":       g.secret,
			"insecure_ssl": "0",
		},
	}
	if method == http.MethodPost {
		hook["name"] = "web"
	}
	_, err := g.api(ctx, g.currentToken(), method, path, hook, nil)
	if err != nil {
		return "polling"
	}
	return "webhook"
}

func (g *githubIntegration) metadata(ctx context.Context, token string) (map[string]any, error) {
	login := ""
	suffix := ""
	scopes := []string{}
	if token != "" {
		var user struct{ Login string }
		h, err := g.api(ctx, token, "GET", "/user", nil, &user)
		if err != nil || user.Login == "" || strings.Contains(user.Login, token) || strings.Contains(h.Get("X-OAuth-Scopes"), token) {
			return nil, errors.New("GitHub token verification failed")
		}
		login = user.Login
		if len(token) > 4 {
			suffix = token[len(token)-4:]
		}
		for _, s := range strings.Split(h.Get("X-OAuth-Scopes"), ",") {
			if s = strings.TrimSpace(s); s != "" {
				scopes = append(scopes, s)
			}
		}
	}
	return map[string]any{"configured": token != "", "login": login, "masked_suffix": suffix, "scopes": scopes}, nil
}

func (g *githubIntegration) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")

	if r.Method != "GET" {
		g.writes.Lock()
		defer g.writes.Unlock()
	}
	if strings.HasSuffix(r.URL.Path, "/token") {
		g.credentialHTTP(w, r)
		return
	}
	if r.Method == http.MethodGet {
		g.listRepos(w, r)
		return
	}
	g.saveWatch(w, r)
}

func githubFailure(w http.ResponseWriter, code int, msg string) {
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func (g *githubIntegration) credentialHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	token := g.currentToken()
	if r.Method == "PUT" {
		var data struct{ Token string }
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&data) != nil || strings.TrimSpace(data.Token) == "" {
			githubFailure(w, 400, "invalid credential")
			return
		}
		token = strings.TrimSpace(data.Token)
	} else if r.Method == "DELETE" {
		token = ""
	}
	meta, err := g.metadata(ctx, token)
	if err != nil {
		githubFailure(w, 502, err.Error())
		return
	}
	if r.Method != "GET" {
		f, err := os.CreateTemp(filepath.Dir(g.path), ".github-credential-*")
		if err == nil {
			defer os.Remove(f.Name())
			_, err = f.WriteString(token)
			cerr := f.Close()
			if err == nil {
				err = cerr
			}
			if err == nil {
				err = os.Rename(f.Name(), g.path)
			}
		}
		if err != nil {
			githubFailure(w, 500, "credential storage failed")
			return
		}
		g.mu.Lock()
		g.token = token
		g.mu.Unlock()
	}
	json.NewEncoder(w).Encode(meta)
}

func (g *githubIntegration) listRepos(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	token := g.currentToken()
	seen := map[string]bool{}
	out := []githubWatch{}
	for page := 1; token != ""; page++ {
		var repos []struct {
			FullName string `json:"full_name"`
		}
		_, err := g.api(ctx, token, "GET", fmt.Sprintf("/user/repos?per_page=100&page=%d", page), nil, &repos)
		if err != nil {
			githubFailure(w, 502, "repository listing failed")
			return
		}
		for _, repo := range repos {
			r := strings.ToLower(repo.FullName)
			if !isSafeGitHubRepo(r) {
				continue
			}
			g.mu.RLock()
			entry, ok := g.watches[r]
			g.mu.RUnlock()
			if !ok {
				entry = githubWatch{Repo: r, Enabled: slices.ContainsFunc(g.baseline, func(b string) bool { return strings.EqualFold(strings.TrimSpace(b), r) }), Events: pickerEvents, Mode: "disabled"}
				if entry.Enabled {
					entry.Mode = "static"
				}
				entry.Allowlisted = repoMatchesAllowlist(g.baseline, r)
				if allowed, ok := g.override(r, ""); ok {
					if !allowed {
						entry.Enabled = false
						entry.Mode = "disabled"
					}
					entry.Allowlisted = allowed
				}
			}
			seen[r] = true
			out = append(out, g.effective(entry, token))
		}
		if len(repos) < 100 {
			break
		}
	}
	for _, entry := range g.monitored() {
		if !seen[entry.Repo] {
			out = append(out, g.effective(entry, token))
		}
	}
	g.mu.RLock()
	for pattern, entry := range g.watches {
		if strings.HasSuffix(pattern, "/*") {
			out = append(out, entry)
		}
	}
	g.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Repo < out[j].Repo })
	json.NewEncoder(w).Encode(out)
}

func (g *githubIntegration) saveWatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	token := g.currentToken()
	var entry githubWatch
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&entry) != nil {
		githubFailure(w, 400, "invalid repository selection")
		return
	}
	owner, wild := strings.CutSuffix(entry.Repo, "/*")
	if !(isSafeGitHubRepo(entry.Repo) || wild && isSafeGitHubRepo(owner+"/repo")) || strings.Contains("/"+entry.Repo+"/", "/./") {
		githubFailure(w, 400, "invalid repository")
		return
	}
	entry.Repo = strings.ToLower(entry.Repo)
	if entry.Enabled && len(entry.Events) == 0 {
		githubFailure(w, 400, "choose at least one event")
		return
	}
	for _, e := range entry.Events {
		if !slices.Contains(pickerEvents, e) {
			githubFailure(w, 400, "invalid event")
			return
		}
	}
	entry.Allowlisted = false
	entry.Mode = "disabled"
	if wild && entry.Enabled {
		entry.Mode = "allowlist only"
	} else if entry.Enabled {
		if _, err := g.api(ctx, token, "GET", "/repos/"+entry.Repo, nil, nil); err != nil {
			githubFailure(w, 400, "repository inaccessible")
			return
		}
		entry.Mode = g.provision(ctx, entry)
	}
	events, _ := json.Marshal(entry.Events)
	_, err := g.db.ExecContext(ctx, `INSERT INTO github_watches(repo,enabled,events,mode) VALUES($1,$2,$3,$4) ON CONFLICT(repo) DO UPDATE SET enabled=excluded.enabled,events=excluded.events,mode=excluded.mode`, entry.Repo, entry.Enabled, string(events), entry.Mode)
	if err != nil {
		githubFailure(w, 500, "repository storage failed")
		return
	}
	g.mu.Lock()
	g.watches[entry.Repo] = entry
	g.mu.Unlock()
	json.NewEncoder(w).Encode(g.effective(entry, token))
}

func (g *githubIntegration) monitoringNote() string {
	var repos []string
	for _, w := range g.monitored() {
		w = g.effective(w, g.currentToken())
		repos = append(repos, w.Repo+" ("+w.Mode+")")
	}
	if len(repos) == 0 {
		return "No concrete GitHub repositories monitored."
	}
	return "Monitored GitHub repositories: " + strings.Join(repos, ", ")
}

func (g *githubIntegration) pollTargets() []string {
	if !g.pollingEnabled || g.currentToken() == "" {
		return nil
	}
	var repos []string
	for _, w := range g.monitored() {
		if (w.Mode == "static" && repoMatchesAllowlist(g.staticPublisher, w.Repo)) || slices.Contains(w.Events, "issues") {
			repos = append(repos, w.Repo)
		}
	}
	return repos
}

func (g *githubIntegration) defaultRepo() string {
	for _, r := range g.baseline {
		if isSafeGitHubRepo(r) {
			if enabled, ok := g.override(r, ""); !ok || enabled {
				return r
			}
		}
	}
	if repos := g.monitored(); len(repos) > 0 {
		return repos[0].Repo
	}
	return ""
}

func (g *githubIntegration) effective(w githubWatch, token string) githubWatch {
	if w.Mode == "static" {
		modes := []string{}
		if repoMatchesAllowlist(g.staticHooks, w.Repo) {
			modes = append(modes, "static webhook (unverified)")
		}
		if token != "" && g.pollingEnabled && repoMatchesAllowlist(g.staticPublisher, w.Repo) {
			modes = append(modes, "polling")
		}
		if len(modes) == 0 {
			w.Mode = "paused: static monitoring unavailable"
		} else {
			w.Mode = strings.Join(modes, ", ")
		}
		return w
	}
	if w.Mode == "webhook" && (g.hook == "" || g.secret == "") {
		w.Mode = "polling"
	}
	if w.Mode == "polling" {
		switch {
		case token == "":
			w.Mode = "paused: token required"
		case !g.pollingEnabled:
			w.Mode = "paused: two-lane issue reconciler disabled"
		case !slices.Contains(w.Events, "issues"):
			w.Mode = "paused: polling only supports issues"
		}
	}
	return w
}
