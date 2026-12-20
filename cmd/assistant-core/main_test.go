package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/adapters/consumers/dagu"
	ghpub "github.com/phillui-37/personal-mesh/adapters/consumers/github"
	"github.com/phillui-37/personal-mesh/adapters/emitters"
	"github.com/phillui-37/personal-mesh/adapters/emitters/cron"
	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/dreaming"
	"github.com/phillui-37/personal-mesh/internal/memory"
	"github.com/phillui-37/personal-mesh/internal/sources"
	"github.com/phillui-37/personal-mesh/pkg/config"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
	"github.com/phillui-37/personal-mesh/pkg/logging"
)

func TestDaguCredentialIsolation(t *testing.T) {
	const (
		consumerTokenEnv   = "TEST_ASSISTANT_CONSUMER_DAGU_TOKEN"
		reconcilerTokenEnv = "TEST_ASSISTANT_RECONCILER_DAGU_TOKEN"
		consumerSentinel   = "consumer-dagu-sentinel"
		reconcilerSentinel = "reconciler-dagu-sentinel"
	)
	for _, tc := range []struct {
		name               string
		consumerToken      string
		reconcilerToken    string
		consumerFromFile   bool
		reconcilerFromFile bool
	}{
		{name: "both configured via file and env", consumerToken: consumerSentinel, reconcilerToken: reconcilerSentinel, consumerFromFile: true},
		{name: "consumer only", consumerToken: consumerSentinel},
		{name: "reconciler only", reconcilerToken: reconcilerSentinel, reconcilerFromFile: true},
		{name: "neither configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(consumerTokenEnv, "")
			t.Setenv(consumerTokenEnv+"_FILE", "")
			t.Setenv(reconcilerTokenEnv, "")
			t.Setenv(reconcilerTokenEnv+"_FILE", "")
			setToken := func(env, token string, fromFile bool) {
				if token == "" {
					return
				}
				if !fromFile {
					t.Setenv(env, token)
					return
				}
				path := filepath.Join(t.TempDir(), "dagu-token")
				if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				t.Setenv(env+"_FILE", path)
			}
			setToken(consumerTokenEnv, tc.consumerToken, tc.consumerFromFile)
			setToken(reconcilerTokenEnv, tc.reconcilerToken, tc.reconcilerFromFile)

			type recordedHeaders struct {
				mu      sync.Mutex
				headers []string
			}
			consumerHeaders := &recordedHeaders{}
			reconcilerHeaders := &recordedHeaders{}
			newServer := func(rec *recordedHeaders) *httptest.Server {
				return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					rec.mu.Lock()
					rec.headers = append(rec.headers, r.Header.Get("Authorization"))
					rec.mu.Unlock()
					_ = json.NewEncoder(w).Encode(map[string]string{
						"dag": "build", "dagRunId": "handoff-run", "workerId": "worker-a", "status": "queued",
					})
				}))
			}
			consumerServer := newServer(consumerHeaders)
			defer consumerServer.Close()
			reconcilerServer := newServer(reconcilerHeaders)
			defer reconcilerServer.Close()

			cfg := assistant.Config{
				Consumers:    assistant.ConsumerEndpoints{DaguBaseURL: consumerServer.URL, DaguTokenEnv: consumerTokenEnv},
				DaguBaseURL:  reconcilerServer.URL,
				DaguTokenEnv: reconcilerTokenEnv,
			}
			if tc.consumerToken == "" {
				cfg.Consumers.DaguTokenEnv = ""
			}
			if tc.reconcilerToken == "" {
				cfg.DaguTokenEnv = ""
			}
			creds, secrets, err := resolveDaguCredentials(cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			var logOutput bytes.Buffer
			logger := logging.NewJSONLogger(&logOutput, 0, secrets...)
			store := assistant.NewMemoryStore()
			ledger := assistant.NewMemoryLedger()
			dispatcher := assistant.NewDispatcher(store, 1, logger)
			apiServer := assistant.NewServerWithOptions(store, ledger, "", nil, logger)
			_, adapter := wireDagu(dispatcher, apiServer, ledger, cfg, nil, "", "", "", creds, "")

			ctx := context.Background()
			if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "test", EventID: "dagu-credentials"}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
				SignalSource: "test", SignalEventID: "dagu-credentials",
				OutboxActions: []contracts.OutboxAction{{
					ActionID: "consumer-action", TaskID: "task", Consumer: dagu.ConsumerName,
					Operation: "enqueue_dag", Payload: json.RawMessage(`{"input":{"dag":"build"}}`), Status: contracts.OutboxPending,
				}},
			}); err != nil {
				t.Fatal(err)
			}
			if delivered, err := dispatcher.DispatchBatch(ctx, 1); err != nil || delivered != 1 {
				t.Fatalf("consumer dispatch delivered=%d err=%v", delivered, err)
			}
			observation, err := adapter.Enqueue(ctx, assistant.RunKey{DAG: "build", RunID: "handoff-run"}, "route", contracts.HandoffOffer{})
			if err != nil || !observation.Found {
				t.Fatalf("reconciler dispatch observation=%+v err=%v", observation, err)
			}

			consumerHeaders.mu.Lock()
			gotConsumerHeaders := append([]string(nil), consumerHeaders.headers...)
			consumerHeaders.mu.Unlock()
			reconcilerHeaders.mu.Lock()
			gotReconcilerHeaders := append([]string(nil), reconcilerHeaders.headers...)
			reconcilerHeaders.mu.Unlock()

			if len(gotConsumerHeaders) != 1 {
				t.Fatalf("consumer request count=%d (%v), want 1", len(gotConsumerHeaders), gotConsumerHeaders)
			}
			if len(gotReconcilerHeaders) != 1 {
				t.Fatalf("reconciler request count=%d (%v), want 1", len(gotReconcilerHeaders), gotReconcilerHeaders)
			}
			consumerAuthorizationValue := gotConsumerHeaders[0]
			reconcilerAuthorizationValue := gotReconcilerHeaders[0]
			wantConsumerAuthorization := ""
			if tc.consumerToken != "" {
				wantConsumerAuthorization = "Bearer " + tc.consumerToken
			}
			if consumerAuthorizationValue != wantConsumerAuthorization {
				t.Fatalf("consumer Authorization=%q, want %q", consumerAuthorizationValue, wantConsumerAuthorization)
			}
			if tc.reconcilerToken != "" && strings.Contains(consumerAuthorizationValue, tc.reconcilerToken) {
				t.Fatalf("consumer received reconciler credential: %q", consumerAuthorizationValue)
			}
			wantReconcilerAuthorization := ""
			if tc.reconcilerToken != "" {
				wantReconcilerAuthorization = "Bearer " + tc.reconcilerToken
			}
			if reconcilerAuthorizationValue != wantReconcilerAuthorization {
				t.Fatalf("reconciler Authorization=%q, want %q", reconcilerAuthorizationValue, wantReconcilerAuthorization)
			}
			if tc.consumerToken != "" && strings.Contains(reconcilerAuthorizationValue, tc.consumerToken) {
				t.Fatalf("reconciler received consumer credential: %q", reconcilerAuthorizationValue)
			}

			logger.Info("resolved Dagu credentials", "consumer_value", tc.consumerToken, "reconciler_value", tc.reconcilerToken)
			for _, token := range []string{tc.consumerToken, tc.reconcilerToken} {
				if token != "" && strings.Contains(logOutput.String(), token) {
					t.Fatalf("logger leaked %q: %s", token, logOutput.String())
				}
			}
			redactions := 0
			for _, token := range []string{tc.consumerToken, tc.reconcilerToken} {
				if token != "" {
					redactions++
				}
			}
			if got := strings.Count(logOutput.String(), logging.RedactedValue); got != redactions {
				t.Fatalf("redaction count=%d, want %d: %s", got, redactions, logOutput.String())
			}
		})
	}
}

func TestStartupRejectsMissingDatabaseURLFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TEST_DATABASE_URL_FILE", filepath.Join(dir, "missing-database-url"))
	t.Setenv("TEST_STARTUP_AUTH_TOKEN_FILE", "")
	t.Setenv("TEST_STARTUP_AUTH_TOKEN", "startup-test-token")
	t.Setenv("TEST_STARTUP_HUB_TOKEN_FILE", "")

	// The out-of-range port prevents serving if startup ignores the secret error.
	cfgPath := filepath.Join(dir, "assistant.json")
	cfgJSON := `{
		"listen_addr": "127.0.0.1:65536",
		"auth_token_env": "TEST_STARTUP_AUTH_TOKEN",
		"model_hub_url": "http://127.0.0.1:14000",
		"model_hub_token_env": "TEST_STARTUP_HUB_TOKEN",
		"database_url_env": "TEST_DATABASE_URL"
	}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	err := run([]string{"-config", cfgPath})
	if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "TEST_DATABASE_URL_FILE") {
		t.Fatalf("startup error = %v, want missing TEST_DATABASE_URL_FILE", err)
	}
}

func TestDaemonStartupAndGracefulShutdown(t *testing.T) {
	dir := t.TempDir()
	secretPath := filepath.Join(dir, "auth_token")
	if err := os.WriteFile(secretPath, []byte("daemon-file-secret-123\n"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}
	t.Setenv("TEST_ASSISTANT_TOKEN_FILE", secretPath)

	cfgPath := filepath.Join(dir, "assistant.json")
	cfgJSON := `{
		"listen_addr": "127.0.0.1:0",
		"auth_token_env": "TEST_ASSISTANT_TOKEN",
		"model_hub_url": "http://127.0.0.1:14000",
		"default_model": "pool/local-fast",
		"poll_interval_ms": 50,
		"dispatch_interval_ms": 50
	}`
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}

	cfg, err := config.LoadStrictJSON[assistant.Config](cfgPath)
	if err != nil {
		t.Fatalf("LoadStrictJSON failed: %v", err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	token, err := config.ResolveSecret(cfg.AuthTokenEnv, true)
	if err != nil || token != "daemon-file-secret-123" {
		t.Fatalf("ResolveSecret failed: token=%q err=%v", token, err)
	}

	logger := logging.NewJSONLogger(os.Stdout, 0, token)
	store := assistant.NewMemoryStore()
	engine := assistant.NewEngine(store, assistant.NewOpenAIModelClient(cfg.ModelHubURL, "", cfg.DefaultModel), logger)
	dispatcher := assistant.NewDispatcher(store, cfg.MaxOutboxAttempts, logger)
	cronEmitter := cron.NewEmitter(emitters.FuncSink(store.IngestSignal), nil, logger)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	httpSrv := &http.Server{Handler: assistant.NewServer(store, token, logger)}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveDaemon(ctx, httpSrv, ln, engine, dispatcher, cronEmitter, cfg, logger)
	}()

	resp, err := http.Get("http://" + ln.Addr().String() + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("healthz check failed: resp=%v err=%v", resp, err)
	}
	resp.Body.Close()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not shut down within timeout")
	}
}

func TestDaemonStartupRunsRoutineSchedulerWithoutManualTick(t *testing.T) {
	now := time.Now().UTC()
	probe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer probe.Close()
	var enqueues atomic.Int32
	daguServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/dags/build/enqueue" {
			http.NotFound(w, r)
			return
		}
		enqueues.Add(1)
		var request struct {
			DAGRunID string `json:"dagRunId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&request)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"dag": "build", "dagRunId": request.DAGRunID, "workerId": "worker-a", "status": "queued",
		})
	}))
	defer daguServer.Close()

	dir := t.TempDir()
	ledger, err := assistant.NewPersistentMemoryLedger(filepath.Join(dir, "ledger"))
	if err != nil {
		t.Fatal(err)
	}
	ledger.SetRouteResolver(assistant.RouteEnvelopeResolver{Routes: map[string]assistant.RoutePolicy{
		"build": {DAG: "build", PrimaryWorker: "worker-a", PrimaryRoute: "route"},
	}})
	definition := contracts.RoutineDefinition{
		Schedule: "daily " + now.Format("15:04"), Timezone: "UTC",
		OverlapPolicy: "queue", MissedRunPolicy: "catch_up", DeadlineSeconds: 3600,
		WorkerUnavailablePolicy: "defer",
		HandoffTemplate: contracts.HandoffTemplate{
			ContractVersion: "1", DaguDAG: "build",
			AllowedTools: []string{}, AllowedDestinations: []string{}, AcceptanceChecks: []string{"check-a"},
		},
	}
	if _, err := ledger.CreateRoutine(context.Background(), assistant.DeviceIdentity{OwnerID: "owner", DeviceID: "user", Role: "user"}, definition, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}

	probeTokens := map[string]assistant.DeviceIdentity{"user-token": {OwnerID: "owner", DeviceID: "user", Role: "user"}}
	owners := routineOwners(probeTokens)
	adapter := assistant.NewDaguReconcilerAdapter(dagu.NewHandoffReconciler(dagu.HandoffReconcilerConfig{
		BaseURL: daguServer.URL, ProbeURLs: map[string]string{"route": probe.URL},
	}))
	scheduler := assistant.NewRoutineScheduler(ledger, adapter, func() time.Time { return now })
	store := assistant.NewMemoryStore()
	logger := logging.NewJSONLogger(os.Stdout, 0)
	cfg := assistant.Config{PollIntervalMS: 100, DispatchIntervalMS: 100, MaxOutboxAttempts: 1, RoutineTickIntervalMs: 25}
	engine := assistant.NewEngine(store, assistant.NewOpenAIModelClient("http://127.0.0.1:1", "", "model"), logger)
	dispatcher := assistant.NewDispatcher(store, 1, logger)
	cronEmitter := cron.NewEmitter(emitters.FuncSink(store.IngestSignal), nil, logger)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := &http.Server{Handler: http.NewServeMux()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveDaemonWithScheduler(ctx, httpSrv, ln, engine, dispatcher, cronEmitter, cfg, logger, scheduler, owners)
	}()

	deadline := time.NewTimer(3 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	for enqueues.Load() == 0 {
		select {
		case <-deadline.C:
			cancel()
			t.Fatal("scheduler did not enqueue a due occurrence")
		case <-ticker.C:
		}
	}
	if enqueues.Load() != 1 {
		cancel()
		t.Fatalf("enqueue count=%d want=1", enqueues.Load())
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("daemon shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop scheduler after cancellation")
	}
}

func TestAssistantCoreStateDirDurableRestart(t *testing.T) {
	if path := os.Getenv("ASSISTANT_RESTART_TEST_CONFIG"); path != "" {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
		if err := runContext(ctx, []string{"-config", path}); err != nil {
			t.Fatal(err)
		}
		return
	}
	replies := make(chan map[string]string, 4)
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reply map[string]string
		if err := json.NewDecoder(r.Body).Decode(&reply); err != nil {
			t.Error(err)
			return
		}
		replies <- reply
	}))
	defer webhook.Close()
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Messages []struct{ Content string } }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) < 2 {
			t.Errorf("model request: %v", err)
			return
		}
		var triage assistant.TriageRequest
		if err := json.Unmarshal([]byte(body.Messages[1].Content), &triage); err != nil {
			t.Error(err)
			return
		}
		decision := assistant.TriageDecision{Decision: assistant.DecisionClarify, TaskTitle: "Restart test", ReplyText: "Which day?"}
		if triage.Signal.EventID == "follow-up" {
			if len(triage.ActiveTasks) != 1 || triage.ActiveTasks[0].Status != contracts.TaskWaitingUser {
				t.Errorf("waiting task after restart: %+v", triage.ActiveTasks)
				return
			}
			complete := true
			decision = assistant.TriageDecision{Decision: assistant.DecisionFastReply, TaskID: triage.ActiveTasks[0].ID, ReplyText: "Tuesday confirmed", CompleteTask: &complete}
		}
		payload, _ := json.Marshal(decision)
		json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]string{"content": string(payload)}}}})
	}))
	defer hub.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	dir := t.TempDir()
	cfg := assistant.Config{StateDir: dir, ListenAddr: addr, AuthTokenEnv: "RESTART_TOKEN", ModelHubURL: hub.URL, PollIntervalMS: 10, DispatchIntervalMS: 10, Consumers: assistant.ConsumerEndpoints{ReplyEmailWebhookURL: webhook.URL}}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESTART_TOKEN", "test-token")
	start := func() func() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestAssistantCoreStateDirDurableRestart$")
		cmd.Env = append(os.Environ(), "ASSISTANT_RESTART_TEST_CONFIG="+path)
		var log bytes.Buffer
		cmd.Stdout = &log
		cmd.Stderr = &log
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		stop := sync.OnceFunc(func() {
			stdin.Close()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("daemon: %v\n%s", err, log.String())
				}
			case <-time.After(5 * time.Second):
				cmd.Process.Kill()
				<-done
				t.Errorf("shutdown timed out\n%s", log.String())
			}
		})
		t.Cleanup(stop)
		for until := time.Now().Add(5 * time.Second); time.Now().Before(until); {
			resp, err := http.Get("http://" + addr + "/healthz")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					return stop
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("daemon startup timed out")
		return nil
	}
	request := func(method, path string, body []byte) *http.Response {
		req, err := http.NewRequest(method, "http://"+addr+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer test-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode/100 != 2 {
			resp.Body.Close()
			t.Fatalf("%s %s: %s", method, path, resp.Status)
		}
		return resp
	}
	post := func(id string) map[string]string {
		sig := contracts.Signal{Source: "email", EventID: id, Kind: "message", ReplyTarget: &contracts.ReplyTarget{Channel: "email", Address: "thread:42"}, Payload: json.RawMessage(`{"text":"Tuesday"}`)}
		raw, _ := json.Marshal(sig)
		request("POST", "/v1/signals", raw).Body.Close()
		select {
		case reply := <-replies:
			return reply
		case <-time.After(5 * time.Second):
			t.Fatalf("missing reply for %s", id)
			return nil
		}
	}
	stop := start()
	first := post("initial")
	for deadline := time.Now().Add(5 * time.Second); ; {
		resp := request("GET", "/v1/tasks/"+first["task_id"], nil)
		var detail assistant.TaskDetail
		err := json.NewDecoder(resp.Body).Decode(&detail)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if detail.Task.Status == contracts.TaskWaitingUser && len(detail.Outbox) == 1 && detail.Outbox[0].Status == "delivered" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("first delivery not acknowledged", detail)
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	start()
	final := post("follow-up")
	if first["task_id"] == "" || first["text"] != "Which day?" || first["task_id"] != final["task_id"] || final["channel"] != "email" || final["address"] != "thread:42" || final["text"] != "Tuesday confirmed" {
		t.Fatal(first, final)
	}
	resp := request("GET", "/v1/tasks/"+final["task_id"], nil)
	defer resp.Body.Close()
	var detail struct{ Task contracts.Task }
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil || detail.Task.Status != contracts.TaskCompleted {
		t.Fatal(detail, err)
	}
}

func TestResolveDaguDelegateInput(t *testing.T) {
	// 1. Issues webhook without LLM-supplied dag name -> resolves to github-issue-fix.
	issueSig := contracts.Signal{
		Provider: "github",
		Payload:  json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":6}}`),
	}
	got, ok := resolveDaguDelegateInput(issueSig, json.RawMessage(`{}`))
	if !ok {
		t.Fatal("expected github-issue-fix resolution")
	}
	var parsed map[string]string
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["dag"] != "github-issue-fix" || parsed["params"] != "REPO=example/personal-mesh ISSUE_NUMBER=6" {
		t.Fatalf("got = %+v", parsed)
	}

	// 2. Pull request webhook -> resolves to github-pr-review with validated SHAs.
	base := strings.Repeat("a", 40)
	head := strings.Repeat("b", 40)
	prSig := contracts.Signal{
		Provider: "github",
		Payload:  json.RawMessage(fmt.Sprintf(`{"metadata":{"github_event":"pull_request","repo":"example/personal-mesh","number":7,"base_sha":"%s","head_sha":"%s"}}`, base, head)),
	}
	gotPR, ok := resolveDaguDelegateInput(prSig, nil)
	if !ok {
		t.Fatal("expected github-pr-review resolution")
	}
	parsed = nil
	if err := json.Unmarshal(gotPR, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["dag"] != "github-pr-review" || !strings.Contains(parsed["params"], "PR_NUMBER=7") {
		t.Fatalf("gotPR = %+v", parsed)
	}

	// 3. Unsafe repo path traversal must fail closed.
	badSig := contracts.Signal{
		Provider: "github",
		Payload:  json.RawMessage(`{"metadata":{"github_event":"issues","repo":"../evil","number":1}}`),
	}
	if _, ok := resolveDaguDelegateInput(badSig, nil); ok {
		t.Fatal("unsafe repo must be rejected")
	}
}

type stubTriageModel struct {
	decision assistant.TriageDecision
}

func (s stubTriageModel) Triage(_ context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
	return s.decision, nil
}

func TestDeterministicConsumerResultCompletesWebhookTaskWithoutReplyChannel(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	// Seed a GitHub webhook task waiting on consumer.dagu (no OriginChannel).
	_, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:example/personal-mesh",
		EventID:        "gh-issue-13",
		Provider:       "github",
		ConversationID: "github:example/personal-mesh:issue:13",
		Kind:           "github.webhook",
		Lane:           contracts.LaneBackend,
		Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":13}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Second))
	if err != nil || leased == nil {
		t.Fatalf("claim seed signal: %v %v", leased, err)
	}
	task := &contracts.Task{
		ID:             "task-bg-13",
		Title:          "Implement personal-mesh issue #13",
		Status:         contracts.TaskWaitingConsumer,
		ConversationID: "github:example/personal-mesh:issue:13",
		Pool:           contracts.PoolCodingStandard,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource:  leased.Signal.Source,
		SignalEventID: leased.Signal.EventID,
		Task:          task,
		IsNewTask:     true,
		CommittedAt:   now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Simulate consumer.dagu callback routed to LaneBackend -> PoolDeterministic.
	resPayload, _ := json.Marshal(contracts.ConsumerResult{
		ActionID:      "act-bg-13-delegate",
		TaskID:        task.ID,
		Status:        "succeeded",
		ExternalRunID: "act-bg-13-delegate",
		WorkerID:      "worker-edge",
		Summary:       "Dagu DAG github-issue-fix succeeded",
	})
	handler := buildBackendPoolHandler(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0))
	outcome, err := handler(ctx, assistant.StoredSignal{
		Seq: 200,
		Signal: contracts.Signal{
			SchemaVersion: "1",
			Source:        "consumer.dagu",
			EventID:       "act-bg-13-delegate:succeeded",
			Kind:          "consumer_result",
			Lane:          contracts.LaneBackend,
			Payload:       resPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic, Reason: "consumer_result"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if outcome.Task == nil || outcome.Task.Status != contracts.TaskCompleted {
		t.Fatalf("outcome.Task = %+v, want status=completed", outcome.Task)
	}
	if len(outcome.Events) != 3 || outcome.Events[0].ID != "ev-cr-res-act-bg-13-delegate" || outcome.Events[1].ToStatus != contracts.TaskActive || outcome.Events[2].ToStatus != contracts.TaskCompleted {
		t.Fatalf("events = %+v, want record+active+completed", outcome.Events)
	}
	if len(outcome.Outbox) != 0 {
		t.Fatalf("expected 0 reply outbox actions for webhook task without OriginChannel, got %d", len(outcome.Outbox))
	}
}

func TestDeterministicConsumerResultMultiActionJoinAndReplyOrder(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	// Seed a task with BOTH a reply.web action and two non-reply consumer.dagu actions.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev", EventID: "seed-multi", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	leased, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	task := &contracts.Task{
		ID:            "task-multi-1",
		Title:         "Multi action task",
		Status:        contracts.TaskWaitingConsumer,
		OriginChannel: &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource:  leased.Signal.Source,
		SignalEventID: leased.Signal.EventID,
		Task:          task,
		IsNewTask:     true,
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-reply-1", TaskID: task.ID, Consumer: "reply.web", Operation: "send", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
			{ActionID: "act-dagu-1", TaskID: task.ID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
			{ActionID: "act-dagu-2", TaskID: task.ID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Payload: json.RawMessage(`{}`), Status: contracts.OutboxPending, CreatedAt: now},
		},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	handler := buildBackendPoolHandler(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0))

	// 1. Reply callback arriving first must NOT complete the task while Dagu actions remain pending.
	replyPayload, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-reply-1", TaskID: task.ID, Status: "succeeded"})
	outReply, err := handler(ctx, assistant.StoredSignal{
		Seq:    201,
		Signal: contracts.Signal{SchemaVersion: "1", Source: "reply.web", EventID: "act-reply-1:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: replyPayload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil || outReply.Task != nil {
		t.Fatalf("reply callback should be ignored, got task=%+v err=%v", outReply.Task, err)
	}

	// 2. First Dagu action succeeds -> task must stay waiting_consumer while act-dagu-2 is still pending.
	d1Payload, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-dagu-1", TaskID: task.ID, Status: "succeeded", WorkerID: "w-1"})
	out1, err := handler(ctx, assistant.StoredSignal{
		Seq:    202,
		Signal: contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-dagu-1:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: d1Payload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatal(err)
	}
	if out1.Task == nil || out1.Task.Status != contracts.TaskWaitingConsumer || len(out1.Outbox) != 0 {
		t.Fatalf("expected task to stay waiting_consumer after 1/2 dagu actions, got task=%+v outbox=%d", out1.Task, len(out1.Outbox))
	}
	// Persist step 2 result into store (simulating orchestrator commit).
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-dagu-1:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: d1Payload})
	l2, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Second))
	if _, err := store.CompleteLeasedSignal(ctx, l2.Seq, "w1", assistant.DecisionCommit{
		SignalSource: l2.Signal.Source, SignalEventID: l2.Signal.EventID, Task: out1.Task, Events: out1.Events, CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// 3. Second Dagu action fails with a secret sentinel in Error -> task transitions to failed,
	//    and the outbound reply MUST NOT contain the raw secret error string.
	const secretSentinel = "SUPER_SECRET_TOKEN_SENTINEL_999"
	d2Payload, _ := json.Marshal(contracts.ConsumerResult{
		ActionID: "act-dagu-2", TaskID: task.ID, Status: "failed", WorkerID: "w-2",
		Error: "upstream failed with bearer " + secretSentinel,
	})
	out2, err := handler(ctx, assistant.StoredSignal{
		Seq:    203,
		Signal: contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-dagu-2:failed", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: d2Payload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatal(err)
	}
	if out2.Task == nil || out2.Task.Status != contracts.TaskFailed {
		t.Fatalf("expected task failed after 2nd action failed, got %+v", out2.Task)
	}
	if len(out2.Outbox) != 1 {
		t.Fatalf("expected 1 channel-safe reply, got %d", len(out2.Outbox))
	}
	if strings.Contains(string(out2.Outbox[0].Payload), secretSentinel) || strings.Contains(out2.Task.Summary, secretSentinel) {
		t.Fatalf("secret sentinel leaked into reply or summary: summary=%q payload=%s", out2.Task.Summary, string(out2.Outbox[0].Payload))
	}
}

func TestDeterministicConsumerResultChildCompletesParentAndRepliesOnce(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	// Seed parent + 2 children.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev", EventID: "seed-parent", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	leased, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	parent := &contracts.Task{
		ID: "task-parent-1", Title: "Parent fan-out", Status: contracts.TaskWaitingConsumer,
		OriginChannel: &contracts.ReplyTarget{Channel: "telegram", Address: "42"}, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	c1 := &contracts.Task{ID: "task-child-1", ParentTaskID: parent.ID, Title: "Child 1", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now}
	c2 := &contracts.Task{ID: "task-child-2", ParentTaskID: parent.ID, Title: "Child 2", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource: leased.Signal.Source, SignalEventID: leased.Signal.EventID,
		Task: parent, IsNewTask: true,
		AdditionalTasks: []assistant.TaskCommitUpdate{{Task: c1, IsNewTask: true}, {Task: c2, IsNewTask: true}},
		CommittedAt:     now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{PollInterval: 5 * time.Millisecond},
		nil,
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{
			contracts.PoolDeterministic: buildBackendPoolHandler(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0)),
		},
		logging.NewJSONLogger(io.Discard, 0),
	)
	if err != nil {
		t.Fatal(err)
	}

	// Child 1 finishes -> parent stays waiting_consumer with 0 replies.
	p1, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-c1", TaskID: c1.ID, Status: "succeeded", WorkerID: "w1", Summary: "c1 ok"})
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-c1:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: p1})
	if claimed, err := orch.StepLane(ctx, contracts.LaneBackend, "b1"); err != nil || !claimed {
		t.Fatalf("step child 1: claimed=%v err=%v", claimed, err)
	}
	pAfter1, _ := store.GetTask(ctx, parent.ID)
	if pAfter1.Status != contracts.TaskWaitingConsumer {
		t.Fatalf("parent after child 1 = %s, want waiting_consumer", pAfter1.Status)
	}
	if acts, _ := store.ListOutboxByTask(ctx, parent.ID); len(acts) != 0 {
		t.Fatalf("expected 0 parent replies after 1/2 children, got %d", len(acts))
	}

	// Child 2 finishes -> parent transitions to completed and emits exactly 1 reply.
	p2, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-c2", TaskID: c2.ID, Status: "succeeded", WorkerID: "w2", Summary: "c2 ok"})
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-c2:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: p2})
	if claimed, err := orch.StepLane(ctx, contracts.LaneBackend, "b1"); err != nil || !claimed {
		t.Fatalf("step child 2: claimed=%v err=%v", claimed, err)
	}
	pAfter2, _ := store.GetTask(ctx, parent.ID)
	if pAfter2.Status != contracts.TaskCompleted {
		t.Fatalf("parent after child 2 = %s, want completed", pAfter2.Status)
	}
	acts, _ := store.ListOutboxByTask(ctx, parent.ID)
	if len(acts) != 1 || acts[0].Consumer != "reply.telegram" {
		t.Fatalf("parent outbox after child 2 = %+v, want 1 reply.telegram action", acts)
	}
}

func TestDeterministicConsumerResultDeferredSiblingAndSafeParentReply(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()
	handler := buildBackendPoolHandler(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0))

	// 1. Sibling action A deferred, sibling action B (later timestamp, different work) succeeds -> task must stay waiting.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev", EventID: "seed-def", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	l1, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	tDef := &contracts.Task{ID: "task-def-1", Title: "Deferred sibling", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := store.CompleteLeasedSignal(ctx, l1.Seq, "w1", assistant.DecisionCommit{
		SignalSource: l1.Signal.Source, SignalEventID: l1.Signal.EventID, Task: tDef, IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{
			{ActionID: "act-a", TaskID: tDef.ID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Payload: json.RawMessage(`{"input":{"dag":"job-a"}}`), Status: contracts.OutboxDelivered, CreatedAt: now},
			{ActionID: "act-b", TaskID: tDef.ID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag", Payload: json.RawMessage(`{"input":{"dag":"job-b"}}`), Status: contracts.OutboxDelivered, CreatedAt: now.Add(time.Second)},
		},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}
	aPayload, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-a", TaskID: tDef.ID, Status: "deferred", Summary: "worker busy"})
	outA, err := handler(ctx, assistant.StoredSignal{
		Seq: 209, Signal: contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-a:deferred", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: aPayload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil || outA.Task == nil || outA.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("defer act-a: task=%+v err=%v", outA.Task, err)
	}
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-a:deferred", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: aPayload})
	lDef, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	if _, err := store.CompleteLeasedSignal(ctx, lDef.Seq, "w1", assistant.DecisionCommit{
		SignalSource: lDef.Signal.Source, SignalEventID: lDef.Signal.EventID, Task: outA.Task, Events: outA.Events, CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}
	bPayload, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-b", TaskID: tDef.ID, Status: "succeeded"})
	outB, err := handler(ctx, assistant.StoredSignal{
		Seq: 210, Signal: contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-b:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: bPayload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatal(err)
	}
	if outB.Task == nil || outB.Task.Status != contracts.TaskWaitingWorker {
		t.Fatalf("expected task to stay waiting_worker while deferred sibling act-a is unresolved, got %+v", outB.Task)
	}

	// 2. Parent with pre-upgrade raw secret in Summary + free-form secret in child Summary must NOT leak in final parent reply.
	const legacySecret = "LEGACY_PREUPGRADE_SECRET_777"
	const summarySecret = "CHILD_SUMMARY_SECRET_888"
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "web:dev", EventID: "seed-psec", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	l2, _ := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Second))
	pSec := &contracts.Task{
		ID: "task-psec", Title: "Parent secret guard", Status: contracts.TaskWaitingConsumer,
		Summary:       "prior child failed: " + legacySecret,
		OriginChannel: &contracts.ReplyTarget{Channel: "web", Address: "dev-1"}, Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	cSec := &contracts.Task{ID: "task-csec", ParentTaskID: pSec.ID, Title: "Final child", Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := store.CompleteLeasedSignal(ctx, l2.Seq, "w1", assistant.DecisionCommit{
		SignalSource: l2.Signal.Source, SignalEventID: l2.Signal.EventID, Task: pSec, IsNewTask: true,
		AdditionalTasks: []assistant.TaskCommitUpdate{{Task: cSec, IsNewTask: true}},
		CommittedAt:     now,
	}, nil); err != nil {
		t.Fatal(err)
	}
	cPayload, _ := json.Marshal(contracts.ConsumerResult{ActionID: "act-csec", TaskID: cSec.ID, Status: "succeeded", WorkerID: "w1", Summary: "leaked " + summarySecret})
	outP, err := handler(ctx, assistant.StoredSignal{
		Seq: 211, Signal: contracts.Signal{SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-csec:succeeded", Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: cPayload},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatal(err)
	}
	if len(outP.Outbox) != 1 {
		t.Fatalf("expected 1 parent reply, got %d", len(outP.Outbox))
	}
	if strings.Contains(string(outP.Outbox[0].Payload), legacySecret) || strings.Contains(string(outP.Outbox[0].Payload), summarySecret) {
		t.Fatalf("secret leaked into parent reply: %s", string(outP.Outbox[0].Payload))
	}
}

func TestGitHubWebhookFallsBackToDeterministicDaguDelegateOnIgnore(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	handler := buildBackendPoolHandler(
		store,
		stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
	)
	outcome, err := handler(ctx, assistant.StoredSignal{
		Seq: 178,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "delivery-12",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh:issue:12",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":12,"author":"example","sender":"example","title":"Live task view"}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard, Reason: "github code/issue event"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if outcome.Task == nil || !outcome.IsNewTask || outcome.Task.Status != contracts.TaskWaitingConsumer {
		t.Fatalf("outcome.Task = %+v (isNew=%v), want new waiting_consumer task", outcome.Task, outcome.IsNewTask)
	}
	if len(outcome.Outbox) != 1 || outcome.Outbox[0].Consumer != dagu.ConsumerName {
		t.Fatalf("outbox = %+v, want 1 consumer.dagu action", outcome.Outbox)
	}
}

func TestGitHubWebhookStripsLLMWorkerSelector(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	handler := buildBackendPoolHandler(
		store,
		stubTriageModel{decision: assistant.TriageDecision{
			Decision:  assistant.DecisionDelegate,
			TaskTitle: "Implement personal-mesh issue #13",
			Delegate: &assistant.DelegateSpec{
				Consumer:  dagu.ConsumerName,
				Operation: "enqueue_dag",
				Constraints: contracts.ConsumerConstraints{
					DataPolicy:     "local_only",
					WorkerSelector: map[string]string{"node": "local"},
				},
			},
		}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
	)
	outcome, err := handler(ctx, assistant.StoredSignal{
		Seq: 179,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "delivery-13",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh:issue:13",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":13}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard, Reason: "github code/issue event"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(outcome.Outbox) != 1 {
		t.Fatalf("expected 1 outbox action, got %d", len(outcome.Outbox))
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(outcome.Outbox[0].Payload, &intent); err != nil {
		t.Fatal(err)
	}
	if len(intent.Constraints.WorkerSelector) != 0 {
		t.Fatalf("expected LLM worker_selector to be stripped for GitHub DAG, got %+v", intent.Constraints.WorkerSelector)
	}
}

func TestSelectDaguStatusEndpointPairsURLAndToken(t *testing.T) {
	cfg := assistant.Config{
		DaguBaseURL: "http://127.0.0.1:8090",
		Consumers:   assistant.ConsumerEndpoints{DaguBaseURL: "http://127.0.0.1:8091"},
	}
	creds := daguCredentials{
		reconcilerToken: "",
		consumerToken:   "consumer-secret-only",
	}
	u, tok := selectDaguStatusEndpoint(cfg, creds)
	if u != "http://127.0.0.1:8090" || tok != "" {
		t.Fatalf("got (%q, %q), must not send consumer token to reconciler URL", u, tok)
	}
	cfg.DaguBaseURL = ""
	u2, tok2 := selectDaguStatusEndpoint(cfg, creds)
	if u2 != "http://127.0.0.1:8091" || tok2 != "consumer-secret-only" {
		t.Fatalf("fallback got (%q, %q), want consumer pair", u2, tok2)
	}
}

func TestDevicesFailsClosedWithMultipleOwners(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	deviceTokens := map[string]assistant.DeviceIdentity{
		"tok-1": {OwnerID: "owner-1", DeviceID: "dev-1", Role: "user"},
		"tok-2": {OwnerID: "owner-2", DeviceID: "dev-2", Role: "user"},
	}
	fleetOwner := singleOwnerID(deviceTokens)
	if fleetOwner != "" {
		t.Fatalf("expected empty singleOwnerID for multi-owner tokens, got %q", fleetOwner)
	}
	providerCalled := false
	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{PollInterval: 5 * time.Millisecond},
		assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
			AuthorizedOwnerID:  fleetOwner,
			RequireSingleOwner: len(deviceTokens) > 0,
			DeviceStatus: func(_ context.Context) (assistant.DeviceFleetSnapshot, error) {
				providerCalled = true
				return assistant.DeviceFleetSnapshot{}, nil
			},
		}),
		assistant.RuleFirstClassifier{},
		nil,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1",
		Source:        "web:dev-1",
		EventID:       "cmd-devices-multi-owner",
		Provider:      "web",
		Actor:         "owner-1",
		Lane:          contracts.LaneInteractive,
		ReplyTarget:   &contracts.ReplyTarget{Channel: "web", Address: "dev-1"},
		Kind:          "user.message",
		Payload:       json.RawMessage(`{"text":"/devices"}`),
	})
	if claimed, err := orch.StepLane(ctx, contracts.LaneInteractive, "l1"); err != nil || !claimed {
		t.Fatalf("StepLane failed: claimed=%v err=%v", claimed, err)
	}
	if providerCalled {
		t.Fatal("device status provider must not run when multiple distinct user owners are configured")
	}
}

func TestGitHubPRReviewAndReworkDoNotPinWorkerAndRespectCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	breaker := assistant.NewWorkerCircuitBreaker(assistant.CircuitBreakerConfig{
		FailureThreshold: 1,
		Cooldown:         10 * time.Minute,
	})
	affinity := assistant.NewWorkerAffinityStore(t.TempDir())
	if err := affinity.Set("github:example/personal-mesh#24", "macbook-pro", "github:example/personal-mesh#24", now); err != nil {
		t.Fatal(err)
	}

	handler := buildBackendPoolHandlerWithOptions(
		store,
		stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{Breaker: breaker, Affinity: affinity},
	)

	prReviewSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:example/personal-mesh",
		EventID:        "gh-pr-1",
		Provider:       "github",
		ConversationID: "github:example/personal-mesh#24",
		Kind:           "github.webhook",
		Lane:           contracts.LaneBackend,
		Payload:        json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"opened","repo":"example/personal-mesh","number":24,"base_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","head_sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`),
	}
	reworkSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:example/personal-mesh",
		EventID:        "gh-rev-1",
		Provider:       "github",
		ConversationID: "github:example/personal-mesh#24",
		Kind:           "github.webhook",
		Lane:           contracts.LaneBackend,
		Payload:        json.RawMessage(`{"metadata":{"github_event":"pull_request_review","review_state":"changes_requested","repo":"example/personal-mesh","number":24,"head_sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`),
	}

	// 1. Even when sticky affinity is recorded for a healthy worker, both PR review and PR rework
	// stay unpinned (empty WorkerSelector) so any idle coding worker can pick them up immediately.
	for _, tc := range []struct {
		name string
		seq  int64
		sig  contracts.Signal
	}{
		{"pr_review", 500, prReviewSig},
		{"pr_rework", 501, reworkSig},
	} {
		out, err := handler(ctx, assistant.StoredSignal{Seq: tc.seq, Signal: tc.sig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
		if err != nil {
			t.Fatalf("%s error: %v", tc.name, err)
		}
		if len(out.Outbox) != 1 {
			t.Fatalf("%s expected 1 outbox action, got %d", tc.name, len(out.Outbox))
		}
		var intent contracts.WorkIntent
		if err := json.Unmarshal(out.Outbox[0].Payload, &intent); err != nil {
			t.Fatal(err)
		}
		if len(intent.Constraints.WorkerSelector) != 0 {
			t.Fatalf("%s expected unpinned empty WorkerSelector, got %+v", tc.name, intent.Constraints.WorkerSelector)
		}
		if strings.Contains(string(intent.Input), "REUSE_WORKSPACE_KEY=") {
			t.Fatalf("%s must not force REUSE_WORKSPACE_KEY when unpinned, got %s", tc.name, string(intent.Input))
		}
	}

	// 2. Trip meltdown on macbook-pro -> still unpinned and passes EXCLUDE_WORKERS=macbook-pro.
	breaker.TripMeltdown("macbook-pro", "overheating", time.Now().UTC())
	out2, err := handler(ctx, assistant.StoredSignal{Seq: 502, Signal: reworkSig}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("circuit-open rework error: %v", err)
	}
	var intent2 contracts.WorkIntent
	if err := json.Unmarshal(out2.Outbox[0].Payload, &intent2); err != nil {
		t.Fatal(err)
	}
	if len(intent2.Constraints.WorkerSelector) != 0 {
		t.Fatalf("expected empty selector on circuit-open worker, got %+v", intent2.Constraints.WorkerSelector)
	}
	if !strings.Contains(string(intent2.Input), "EXCLUDE_WORKERS=macbook-pro") {
		t.Fatalf("expected EXCLUDE_WORKERS=macbook-pro, got %s", string(intent2.Input))
	}
}

func TestGitHubIssueScreeningGateAndOwnerApprovalDispatch(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()

	var statusCalls []string
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		statusCalls = append(statusCalls, fmt.Sprintf("%s %s status=%v", r.Method, r.URL.Path, body["status"]))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ghAPI.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      ghAPI.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/personal-mesh"},
	})
	if err != nil {
		t.Fatal(err)
	}

	codingHandler := buildBackendPoolHandlerWithOptions(
		store,
		stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}},
		pub,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{},
	)
	detHandler := buildBackendPoolHandlerWithOptions(
		store,
		nil,
		pub,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{},
	)

	// 1. Nonsense/spam issue -> direct reject, zero task/outbox.
	spamOut, err := codingHandler(ctx, assistant.StoredSignal{
		Seq: 601,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "gh-spam-1",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh#101",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":101,"sender":"example","title":"asdf","body":"hi"}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatal(err)
	}
	if spamOut.Task != nil || len(spamOut.Outbox) != 0 {
		t.Fatalf("nonsense issue must be rejected directly, got task=%+v outbox=%d", spamOut.Task, len(spamOut.Outbox))
	}

	// 2. Destructive / external issue -> held in TaskWaitingApproval with cryptographic binding, zero Dagu outbox.
	reviewOut, err := codingHandler(ctx, assistant.StoredSignal{
		Seq: 602,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "gh-ext-1",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh#102",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","repo":"example/personal-mesh","number":102,"sender":"stranger","title":"Add webhook metrics","body":"Please add Prometheus metrics"}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatal(err)
	}
	if reviewOut.Task == nil || reviewOut.Task.Status != contracts.TaskWaitingApproval || len(reviewOut.Outbox) != 0 {
		t.Fatalf("external issue must be held in waiting_approval without outbox, got task=%+v outbox=%d", reviewOut.Task, len(reviewOut.Outbox))
	}
	if reviewOut.Task.ApprovalBinding == nil || reviewOut.Task.ApprovalBinding.Action != "dispatch_github_issue" {
		t.Fatalf("expected dispatch_github_issue approval binding, got %+v", reviewOut.Task.ApprovalBinding)
	}

	// 3. Persist the held task and simulate owner approval -> PoolDeterministic dispatches consumer.dagu + sets status In progress.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{SchemaVersion: "1", Source: "seed", EventID: "seed-102", Lane: contracts.LaneBackend, Payload: []byte(`{}`)})
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, time.Now().UTC().Add(time.Second))
	if err != nil || leased == nil {
		t.Fatalf("claim seed: %v %v", leased, err)
	}
	approvedTask := *reviewOut.Task
	approvedTask.Status = contracts.TaskActive
	approvedTask.Revision = 2
	approvedBinding := *reviewOut.Task.ApprovalBinding
	approvedBinding.TaskRevision = 2
	approvedTask.ApprovalBinding = &approvedBinding
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource:  leased.Signal.Source,
		SignalEventID: leased.Signal.EventID,
		Task:          &approvedTask,
		IsNewTask:     true,
		CommittedAt:   time.Now().UTC(),
	}, nil); err != nil {
		t.Fatal(err)
	}

	approvalPayload, _ := json.Marshal(map[string]any{
		"task_id":           approvedTask.ID,
		"action":            approvedBinding.Action,
		"approved":          true,
		"expected_revision": 2,
		"approval_binding":  approvedBinding,
	})
	execOut, err := detHandler(ctx, assistant.StoredSignal{
		Seq: 603,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "assistant:approval",
			EventID:        "approve-102",
			EventKind:      contracts.EventApproval,
			ConversationID: approvedTask.ConversationID,
			Payload:        approvalPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("approved dispatch failed: %v", err)
	}
	if execOut.Task == nil || execOut.Task.Status != contracts.TaskWaitingConsumer || len(execOut.Outbox) != 1 || execOut.Outbox[0].Consumer != dagu.ConsumerName {
		t.Fatalf("expected consumer.dagu dispatch on owner approval, got task=%+v outbox=%+v", execOut.Task, execOut.Outbox)
	}
	if len(statusCalls) != 1 || !strings.Contains(statusCalls[0], "/repos/example/personal-mesh/issues/102 status=In progress") {
		t.Fatalf("expected GitHub issue status sync to In progress, got %+v", statusCalls)
	}
}

func TestLane2OffloadCompletesWaitingWorkerTaskWithoutDelegation(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	// Seed a task in waiting_worker (as created by Lane 1 offload).
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "seed", EventID: "seed-ww", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	if err != nil || leased == nil {
		t.Fatalf("claim seed: %v %v", leased, err)
	}
	parentTask := &contracts.Task{
		ID: "task-ww-1", Title: "Offloaded chat query", Status: contracts.TaskWaitingWorker,
		OriginChannel: &contracts.ReplyTarget{Channel: "telegram", Address: "12345"},
		Revision:      1, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource: leased.Signal.Source, SignalEventID: leased.Signal.EventID,
		Task: parentTask, IsNewTask: true, CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// Lane 2 replies directly without a valid Dagu delegation; task must transition
	// waiting_worker -> active -> completed rather than stranding in waiting_worker.
	handler := buildBackendPoolHandler(
		store,
		stubTriageModel{decision: assistant.TriageDecision{
			Decision:  assistant.DecisionFastReply,
			ReplyText: "Handled directly in Lane 2.",
		}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
	)
	offloadPayload, _ := json.Marshal(map[string]any{"task_id": parentTask.ID, "text": "summarize this"})
	out, err := handler(ctx, assistant.StoredSignal{
		Seq: 701,
		Signal: contracts.Signal{
			SchemaVersion: "1",
			Source:        "assistant:offload",
			EventID:       "offload-ww-1",
			Kind:          "backend.job",
			Lane:          contracts.LaneBackend,
			ReplyTarget:   parentTask.OriginChannel,
			Payload:       offloadPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatalf("handler failed: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected task to transition to completed, got %+v", out.Task)
	}
	if len(out.Events) != 2 || out.Events[0].ToStatus != contracts.TaskActive || out.Events[1].ToStatus != contracts.TaskCompleted {
		t.Fatalf("expected waiting_worker->active->completed events, got %+v", out.Events)
	}

	// Verify Lane 2 rejects unregistered workflow names and never auto-completes waiting_approval tasks.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "seed", EventID: "seed-wa", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	leasedWA, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(2*time.Second))
	if err != nil || leasedWA == nil {
		t.Fatalf("claim seed-wa: %v %v", leasedWA, err)
	}
	heldTask := &contracts.Task{
		ID: "task-wa-1", Title: "Held for approval", Status: contracts.TaskWaitingApproval,
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, leasedWA.Seq, "w1", assistant.DecisionCommit{
		SignalSource: leasedWA.Signal.Source, SignalEventID: leasedWA.Signal.EventID,
		Task: heldTask, IsNewTask: true, CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}
	capReg := assistant.NewCapabilityRegistry([]assistant.CapabilitySpec{{
		Name: "dagu-workflows", Kind: "consumer", Consumer: dagu.ConsumerName,
		Operations: []string{"enqueue_dag"}, Workflows: []string{"github-issue-fix"},
	}})
	guardedHandler := buildBackendPoolHandlerWithOptions(
		store,
		stubTriageModel{decision: assistant.TriageDecision{
			Decision: assistant.DecisionDelegate,
			Delegate: &assistant.DelegateSpec{
				Consumer:  dagu.ConsumerName,
				Operation: "enqueue_dag",
				Input:     json.RawMessage(`{"dag":"unlisted-dag"}`),
			},
		}},
		nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{Capabilities: capReg},
	)
	waPayload, _ := json.Marshal(map[string]any{"task_id": heldTask.ID, "text": "retry"})
	waOut, err := guardedHandler(ctx, assistant.StoredSignal{
		Seq: 702,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "assistant:offload", EventID: "offload-wa-1",
			Kind: "backend.job", Lane: contracts.LaneBackend, Payload: waPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatalf("guardedHandler failed: %v", err)
	}
	if len(waOut.Outbox) != 0 {
		t.Fatalf("expected waiting_approval hold to emit no outbox actions, got outbox=%+v", waOut.Outbox)
	}
	if waOut.Task != nil && waOut.Task.Status != contracts.TaskWaitingApproval {
		t.Fatalf("expected waiting_approval hold to remain preserved, got %+v", waOut.Task)
	}
	storedHeld, err := store.GetTask(ctx, heldTask.ID)
	if err != nil || storedHeld.Status != contracts.TaskWaitingApproval {
		t.Fatalf("expected stored task to remain waiting_approval, got %+v err=%v", storedHeld, err)
	}

	// Verify Lane 2 blocks unregistered DAG delegation on an active/waiting_worker task.
	unregPayload, _ := json.Marshal(map[string]any{"task_id": parentTask.ID, "text": "run unlisted dag"})
	unregOut, err := guardedHandler(ctx, assistant.StoredSignal{
		Seq: 703,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "assistant:offload", EventID: "offload-unreg-1",
			Kind: "backend.job", Lane: contracts.LaneBackend, Payload: unregPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatalf("guardedHandler unlisted dag failed: %v", err)
	}
	if len(unregOut.Outbox) != 0 {
		t.Fatalf("expected unregistered DAG to be blocked in Lane 2, got outbox=%+v", unregOut.Outbox)
	}
	if unregOut.Task == nil || unregOut.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected blocked unlisted DAG offload to complete cleanly, got %+v", unregOut.Task)
	}
}

func TestBuildRuntimeCapabilityRegistryAlignment(t *testing.T) {
	// Reconciler-only DaguBaseURL must NOT advertise consumer.dagu.
	reconcilerOnly := buildRuntimeCapabilityRegistry(assistant.Config{
		DaguBaseURL:     "http://127.0.0.1:8090",
		GitHubPublisher: assistant.GitHubPublisherConfig{Enabled: true},
	}, daguCredentials{}, nil)
	if len(reconcilerOnly.Snapshot(context.Background()).Skills) != 0 {
		t.Fatal("expected no skills when skill registry is nil")
	}
	withSkill := buildRuntimeCapabilityRegistry(assistant.Config{}, daguCredentials{}, assistant.NewSkillRegistry(
		assistant.NewMagpieWebSearchSkill(assistant.WebSearchConfig{Enabled: true}, "http://127.0.0.1:3425"),
	))
	if snap := withSkill.Snapshot(context.Background()); len(snap.Skills) != 1 || snap.Skills[0].Name != "web_search" {
		t.Fatalf("expected web_search skill in capability snapshot, got %+v", snap.Skills)
	}
	withMedia := buildRuntimeCapabilityRegistry(assistant.Config{
		Vision:   assistant.VisionConfig{Enabled: true},
		ImageGen: assistant.ImageGenConfig{Enabled: true, MagpieFallback: true},
	}, daguCredentials{}, nil)
	if snap := withMedia.Snapshot(context.Background()); len(snap.Skills) != 1 || snap.Skills[0].Name != "image_vision" {
		t.Fatalf("expected image_vision skill in snapshot, got %+v", snap.Skills)
	}
	if ok, reason := withMedia.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  assistant.ImageGenConsumerName,
		Operation: "generate_image",
		Input:     json.RawMessage(`{"prompt":"cat"}`),
	}); !ok {
		t.Fatalf("expected consumer.image_gen delegate to validate, got %q", reason)
	}
	if ok, _ := reconcilerOnly.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  dagu.ConsumerName,
		Operation: "enqueue_dag",
		Input:     json.RawMessage(`{"dag":"github-issue-fix"}`),
	}); ok {
		t.Fatal("reconciler-only DaguBaseURL must not advertise executable consumer.dagu")
	}
	// GitHub publisher capability must advertise post_comment (not create_comment).
	if ok, reason := reconcilerOnly.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  "consumer.github",
		Operation: "post_comment",
		Input:     json.RawMessage(`{}`),
	}); !ok {
		t.Fatalf("expected post_comment to be accepted, got %q", reason)
	}
	if ok, _ := reconcilerOnly.ValidateDelegate(&assistant.DelegateSpec{
		Consumer:  "consumer.github",
		Operation: "create_comment",
		Input:     json.RawMessage(`{}`),
	}); ok {
		t.Fatal("create_comment must not be accepted (publisher uses post_comment)")
	}
}

type stubImageGen struct {
	res assistant.ImageGenResult
	err error
}

func (s stubImageGen) Generate(_ context.Context, _ assistant.ImageGenRequest) (assistant.ImageGenResult, error) {
	return s.res, s.err
}

func TestHandleLane2ImageGenEmitsTelegramPhotoOutbox(t *testing.T) {
	now := time.Now().UTC()
	parent := &contracts.Task{
		ID:            "task-img-1",
		Title:         "Draw cat",
		Status:        contracts.TaskWaitingWorker,
		OriginChannel: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Revision:      1,
	}
	sig := contracts.Signal{
		Source:      "assistant:offload",
		EventID:     "offload-img-1",
		ReplyTarget: &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
	}
	out, err := handleLane2ImageGen(context.Background(), sig, parent, "purple catgirl", "1024x1024", stubImageGen{
		res: assistant.ImageGenResult{
			PhotoPath:      "/var/lib/assistant/media/task-img-1.png",
			PhotoFilename:  "task-img-1.png",
			Backend:        "magpie",
			FallbackReason: "windows guard blocked (fullscreen-active:chrome)",
		},
	}, now)
	if err != nil {
		t.Fatalf("handleLane2ImageGen error: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskCompleted || len(out.Outbox) != 1 || out.Outbox[0].Consumer != "reply.telegram" {
		t.Fatalf("unexpected outcome: task=%+v outbox=%+v", out.Task, out.Outbox)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(out.Outbox[0].Payload, &intent); err != nil {
		t.Fatal(err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatal(err)
	}
	if rp.PhotoPath != "/var/lib/assistant/media/task-img-1.png" || !strings.Contains(rp.Text, "fallback") {
		t.Fatalf("unexpected reply payload: %+v", rp)
	}
}

func TestLifecycleNotificationsForCodeWorkDoneAndPRMerged(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	notifyCfg := assistant.NotificationsConfig{
		Enabled: true,
		Targets: []assistant.NotificationTarget{
			{Channel: "telegram", Address: "100001"},
			{Channel: "discord", Address: "chan-builds"},
		},
	}

	// 1. GitHub-triggered code work finishes (OriginChannel == nil) -> broadcasts to telegram + discord.
	_, _, _ = store.IngestPrioritySignal(ctx, contracts.Signal{
		SchemaVersion: "1", Source: "seed", EventID: "seed-notify-cw", Kind: "message", Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
	})
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w1", time.Minute, now.Add(time.Second))
	if err != nil || leased == nil {
		t.Fatalf("claim seed: %v %v", leased, err)
	}
	cwTask := &contracts.Task{
		ID: "task-cw-notify", Title: "Implement example/personal-mesh issue #42", Status: contracts.TaskWaitingConsumer,
		ConversationID: "github:example/personal-mesh#42", Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w1", assistant.DecisionCommit{
		SignalSource: leased.Signal.Source, SignalEventID: leased.Signal.EventID,
		Task: cwTask, IsNewTask: true,
		OutboxActions: []contracts.OutboxAction{{
			ActionID: "act-cw-42", TaskID: cwTask.ID, Consumer: dagu.ConsumerName,
			Operation: "enqueue_dag", Payload: json.RawMessage(`{"input":{"dag":"github-issue-fix"}}`),
			Status: contracts.OutboxDelivered, CreatedAt: now,
		}},
		CommittedAt: now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	detHandler := buildBackendPoolHandlerWithOptions(
		store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{Notifications: notifyCfg, AllowedRepos: []string{"example/personal-mesh"}},
	)
	resPayload, _ := json.Marshal(contracts.ConsumerResult{
		ActionID: "act-cw-42", TaskID: cwTask.ID, Status: "succeeded", WorkerID: "xps-worker", ExternalRunID: "run-42",
	})
	cwOut, err := detHandler(ctx, assistant.StoredSignal{
		Seq: 801,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: dagu.ConsumerName, EventID: "act-cw-42:succeeded",
			Kind: "consumer_result", Lane: contracts.LaneBackend, Payload: resPayload,
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("consumer_result failed: %v", err)
	}
	if cwOut.Task == nil || cwOut.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected completed task, got %+v", cwOut.Task)
	}
	if len(cwOut.Outbox) != 2 || cwOut.Outbox[0].Consumer != "reply.telegram" || cwOut.Outbox[1].Consumer != "reply.discord" {
		t.Fatalf("expected telegram + discord notifications, got %+v", cwOut.Outbox)
	}

	// 2. PR merged webhook classifies as PoolDeterministic and broadcasts PR merged notification.
	prSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:example/personal-mesh",
		EventID:        "gh-pr-merged-33",
		Provider:       "github",
		ConversationID: "github:example/personal-mesh#33",
		Kind:           "github.webhook",
		Lane:           contracts.LaneBackend,
		Payload:        json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"closed","merged":true,"merged_by":"example","repo":"example/personal-mesh","number":33,"title":"Add notifications","html_url":"https://github.com/example/personal-mesh/pull/33"}}`),
	}
	cls, err := (assistant.RuleFirstClassifier{}).Classify(ctx, assistant.StoredSignal{Seq: 802, Signal: prSig})
	if err != nil || cls.Pool != contracts.PoolDeterministic {
		t.Fatalf("expected PR merged to classify as deterministic, got %+v err=%v", cls, err)
	}
	prOut, err := detHandler(ctx, assistant.StoredSignal{Seq: 802, Signal: prSig}, cls)
	if err != nil {
		t.Fatalf("pr_merged handler failed: %v", err)
	}
	if prOut.Task == nil || prOut.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected completed audit task for pr_merged, got %+v", prOut.Task)
	}
	if len(prOut.Outbox) != 2 || !strings.Contains(string(prOut.Outbox[0].Payload), "[PR Merged] example/personal-mesh#33") {
		t.Fatalf("expected 2 PR merged notifications, got %+v", prOut.Outbox)
	}
	// Verify every emitted TaskEvent satisfies contracts.ValidTaskTransition (matching SQLStore enforcement).
	for _, ev := range prOut.Events {
		if !contracts.ValidTaskTransition(ev.FromStatus, ev.ToStatus) {
			t.Fatalf("pr_merged emitted invalid transition %s -> %s", ev.FromStatus, ev.ToStatus)
		}
	}

	// 3. Verify manual /dispatch also emits strictly valid transitions (TaskNew -> TaskActive -> TaskWaitingConsumer).
	dispSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "assistant:dispatch",
		EventID:        "disp-34",
		Kind:           "backend.job",
		Lane:           contracts.LaneBackend,
		ConversationID: "github:example/personal-mesh#34",
		Payload:        json.RawMessage(`{"action":"manual_dispatch_issue","pool_hint":"deterministic","repo":"example/personal-mesh","issue_number":34}`),
	}
	dispOut, err := detHandler(ctx, assistant.StoredSignal{Seq: 803, Signal: dispSig}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("manual dispatch failed: %v", err)
	}
	if dispOut.Task == nil || dispOut.Task.Status != contracts.TaskWaitingConsumer || len(dispOut.Events) != 2 {
		t.Fatalf("expected 2-step waiting_consumer dispatch, got task=%+v events=%+v", dispOut.Task, dispOut.Events)
	}
	for _, ev := range dispOut.Events {
		if !contracts.ValidTaskTransition(ev.FromStatus, ev.ToStatus) {
			t.Fatalf("manual dispatch emitted invalid transition %s -> %s", ev.FromStatus, ev.ToStatus)
		}
	}

	// 4. PR merged with linked issues: trusted author + trusted merger comments & closes issue;
	// untrusted external PR author does NOT close linked issues even if merged by owner.
	var ghCalls []string
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ghCalls = append(ghCalls, r.Method+" "+r.URL.Path)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer ghSrv.Close()
	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase: ghSrv.URL, Token: "tok", AllowedRepos: []string{"example/personal-mesh"}, HTTPClient: ghSrv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	detWithPub := buildBackendPoolHandlerWithOptions(
		store, nil, pub, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{Notifications: notifyCfg, AllowedRepos: []string{"example/personal-mesh"}},
	)
	untrustedPR := contracts.Signal{
		SchemaVersion: "1", Source: "github:example/personal-mesh", EventID: "gh-pr-untrusted-40",
		Provider: "github", ConversationID: "github:example/personal-mesh#40", Kind: "github.webhook", Lane: contracts.LaneBackend,
		Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"closed","merged":true,"author":"external-user","merged_by":"example","repo":"example/personal-mesh","number":40,"title":"External PR","linked_issues":[34],"html_url":"https://github.com/example/personal-mesh/pull/40"}}`),
	}
	if _, err := detWithPub(ctx, assistant.StoredSignal{Seq: 804, Signal: untrustedPR}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic}); err != nil {
		t.Fatalf("untrusted pr_merged failed: %v", err)
	}
	if len(ghCalls) != 0 {
		t.Fatalf("untrusted PR author must not trigger issue close/comment, got calls=%+v", ghCalls)
	}

	trustedPR := contracts.Signal{
		SchemaVersion: "1", Source: "github:example/personal-mesh", EventID: "gh-pr-trusted-41",
		Provider: "github", ConversationID: "github:example/personal-mesh#41", Kind: "github.webhook", Lane: contracts.LaneBackend,
		Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"closed","merged":true,"author":"example","merged_by":"example","repo":"example/personal-mesh","number":41,"title":"Fix #34","linked_issues":[34],"html_url":"https://github.com/example/personal-mesh/pull/41"}}`),
	}
	trustedOut, err := detWithPub(ctx, assistant.StoredSignal{Seq: 805, Signal: trustedPR}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("trusted pr_merged failed: %v", err)
	}
	if len(ghCalls) < 3 || !strings.Contains(string(trustedOut.Outbox[0].Payload), "Closed issues: #34") {
		t.Fatalf("expected comment+close+status calls and Closed issues note, calls=%+v outbox=%+v", ghCalls, trustedOut.Outbox)
	}
}

type mockInfoSourcesRunner struct {
	calls int
}

func (m *mockInfoSourcesRunner) ListSources() ([]sources.Source, error) { return nil, nil }
func (m *mockInfoSourcesRunner) SaveSources(list []sources.Source) ([]sources.Source, error) {
	return list, nil
}
func (m *mockInfoSourcesRunner) MutateSources(fn func([]sources.Source) ([]sources.Source, error)) ([]sources.Source, error) {
	return fn(nil)
}
func (m *mockInfoSourcesRunner) CrawlNow(_ context.Context) (sources.CrawlReport, error) {
	m.calls++
	return sources.CrawlReport{SourcesChecked: 1, Added: 1}, nil
}

func TestCronInfoCrawlRejectsUntrustedSignalSource(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	mockRunner := &mockInfoSourcesRunner{}
	handler := buildBackendPoolHandlerWithOptions(
		store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{InfoSources: mockRunner},
	)

	// Arbitrary POST /v1/signals caller supplying kind="cron.info_crawl" must be rejected.
	untrusted := contracts.Signal{
		SchemaVersion: "1", Source: "web:other-user", EventID: "sig-spoof-1", Kind: "cron.info_crawl", Lane: contracts.LaneBackend,
	}
	if _, err := handler(ctx, assistant.StoredSignal{Seq: 901, Signal: untrusted}, assistant.ClassificationResult{Pool: contracts.PoolMechanical}); err != nil {
		t.Fatalf("unexpected error on untrusted signal: %v", err)
	}
	if mockRunner.calls != 0 {
		t.Fatalf("untrusted signal must not trigger info crawl, got calls=%d", mockRunner.calls)
	}

	// Trusted cron scheduler ingress triggers crawl.
	trusted := contracts.Signal{
		SchemaVersion: "1", Source: "cron", EventID: "cron-info-1", Kind: "cron.info_crawl", EventKind: contracts.EventCron, Lane: contracts.LaneBackend,
	}
	out, err := handler(ctx, assistant.StoredSignal{Seq: 902, Signal: trusted}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatalf("trusted cron.info_crawl failed: %v", err)
	}
	if mockRunner.calls != 1 || out.Task == nil || out.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected 1 crawl call and completed task, calls=%d out=%+v", mockRunner.calls, out)
	}

	// Trusted cron scheduler ingress with unprefixed "info_crawl" also triggers crawl.
	unprefixed := contracts.Signal{
		SchemaVersion: "1", Source: "cron", EventID: "cron-info-2", Kind: "info_crawl", Lane: contracts.LaneBackend,
	}
	out2, err := handler(ctx, assistant.StoredSignal{Seq: 903, Signal: unprefixed}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatalf("trusted unprefixed info_crawl failed: %v", err)
	}
	if mockRunner.calls != 2 || out2.Task == nil || out2.Task.Status != contracts.TaskCompleted {
		t.Fatalf("expected 2 crawl calls and completed task, calls=%d out=%+v", mockRunner.calls, out2)
	}
}

func TestFileInfoSourcesDueSchedulerAndHotReloadFallback(t *testing.T) {
	ctx := context.Background()
	primaryDown := true
	primarySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if primaryDown {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Primary</title><item><title>From Primary</title><link>https://x.com/u/status/10</link><guid>10</guid></item></channel></rss>`))
	}))
	defer primarySrv.Close()

	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Fallback</title><item><title>From Mac Fallback</title><link>https://x.com/u/status/11</link><guid>11</guid></item></channel></rss>`))
	}))
	defer fallbackSrv.Close()

	dir := t.TempDir()
	srcPath := filepath.Join(dir, "info-sources.json")
	ledger := assistant.NewMemoryLedger()
	runner := &fileInfoSourcesRunner{
		path:      srcPath,
		statePath: sources.StateFilePathForSources(srcPath),
		ledger:    ledger,
		ownerID:   "owner-1",
		opts: sources.CrawlOptions{
			XFeedBaseURL: primarySrv.URL + "/twitter/user/{handle}",
		},
	}
	if _, err := runner.SaveSources([]sources.Source{
		{ID: "x-dev", Kind: sources.KindX, Handle: "dev"},
	}); err != nil {
		t.Fatalf("SaveSources: %v", err)
	}

	// Hot-reload adds Mac fallback URL via UpdateCrawlOptions (and runtimeHotReloadRefs).
	refs := &runtimeHotReloadRefs{
		infoSourcesRunner:         runner,
		startupInfoSourcesEnabled: true,
	}
	eff := assistant.Config{
		InfoSources: assistant.InfoSourcesConfig{
			Enabled:           true,
			XFeedBaseURL:      primarySrv.URL + "/twitter/user/{handle}",
			XFeedFallbackURLs: []string{fallbackSrv.URL + "/twitter/user/{handle}"},
			DefaultScope:      "info-sources",
			MaxItemsPerSource: 5,
		},
	}
	reloaded, restartReq := refs.apply(ctx, eff, []string{"info_sources"})
	if len(reloaded) != 1 || reloaded[0] != "info_sources" || len(restartReq) != 0 {
		t.Fatalf("expected info_sources hot-reloaded without restart, reloaded=%v restart=%v", reloaded, restartReq)
	}

	// Due scheduler emits a trusted cron signal when due.
	var emitted []contracts.Signal
	sink := func(_ context.Context, sig contracts.Signal) (bool, error) {
		emitted = append(emitted, sig)
		return true, nil
	}
	now := time.Now().UTC()
	inserted, err := emitDueInfoCrawlTick(ctx, runner, sink, now, logging.NewJSONLogger(io.Discard, 0))
	if err != nil || !inserted || len(emitted) != 1 || emitted[0].Source != "cron" {
		t.Fatalf("expected 1 due cron signal emitted, inserted=%v err=%v emitted=%+v", inserted, err, emitted)
	}

	// Execute the emitted due signal through the backend handler -> falls back to secondary bridge and succeeds.
	store := assistant.NewMemoryStore()
	handler := buildBackendPoolHandlerWithOptions(
		store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{InfoSources: runner},
	)
	out, err := handler(ctx, assistant.StoredSignal{Seq: 950, Signal: emitted[0]}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil || out.Task == nil || !strings.Contains(out.Task.Summary, "1 new memory claim") {
		t.Fatalf("expected due crawl to succeed via fallback bridge, err=%v out=%+v", err, out)
	}

	// Immediately afterward, no sources are due -> emitDueInfoCrawlTick is a noop.
	inserted2, err := emitDueInfoCrawlTick(ctx, runner, sink, time.Now().UTC(), logging.NewJSONLogger(io.Discard, 0))
	if err != nil || inserted2 || len(emitted) != 1 {
		t.Fatalf("expected no second signal immediately after successful crawl, inserted=%v err=%v count=%d", inserted2, err, len(emitted))
	}

	// SourceStatuses exposes effective interval and recorded last_crawled_at.
	statuses, err := runner.SourceStatuses(time.Now().UTC())
	if err != nil || statuses["x-dev"].EffectiveIntervalSeconds != sources.DefaultXIntervalSeconds || statuses["x-dev"].LastCrawledAt.IsZero() {
		t.Fatalf("unexpected source statuses: err=%v statuses=%+v", err, statuses)
	}
}

func TestReconcileWaitingWorkerDaguTasks(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	daguSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer dagu-tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/dag-runs/github-issue-fix/act-1":
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"github-issue-fix","dagRunId":"act-1","statusLabel":"succeeded","workerId":"xps-9520"}}`))
		case "/api/v1/dag-runs/github-issue-fix/act-2":
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"github-issue-fix","dagRunId":"act-2","statusLabel":"failed","workerId":"macbook-pro","nodes":[{"step":{"name":"run-tests"},"statusLabel":"failed","error":"raw secret should never leak to summary"}]}}`))
		case "/api/v1/dag-runs/github-issue-fix/act-3":
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"github-issue-fix","dagRunId":"act-3","statusLabel":"running","workerId":"xps-9520"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer daguSrv.Close()

	seedWaitingTask := func(taskID, actionID, convID string) {
		t.Helper()
		_, _, err := store.IngestPrioritySignal(ctx, contracts.Signal{
			SchemaVersion: "1", Source: "seed", EventID: "seed-" + taskID, EmittedAt: now, Kind: "github.webhook",
			Lane: contracts.LaneBackend, Payload: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		rawIntent, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1",
			ActionID:      actionID,
			TaskID:        taskID,
			Consumer:      dagu.ConsumerName,
			Operation:     "enqueue_dag",
			Input:         json.RawMessage(`{"dag":"github-issue-fix","params":"REPO=example/personal-mesh ISSUE_NUMBER=1"}`),
		})
		ok, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource:  "seed",
			SignalEventID: "seed-" + taskID,
			Task: &contracts.Task{
				ID:             taskID,
				Title:          "Implement " + taskID,
				Status:         contracts.TaskWaitingWorker,
				ConversationID: convID,
				Revision:       2,
				CreatedAt:      now,
				UpdatedAt:      now,
			},
			IsNewTask: true,
			Events: []contracts.TaskEvent{
				{ID: "ev-start-" + taskID, TaskID: taskID, SignalSource: "seed", SignalEventID: "seed-" + taskID, FromStatus: contracts.TaskNew, ToStatus: contracts.TaskActive, Rationale: "start", CreatedAt: now},
				{ID: "ev-wait-" + taskID, TaskID: taskID, SignalSource: "seed", SignalEventID: "seed-" + taskID, FromStatus: contracts.TaskActive, ToStatus: contracts.TaskWaitingWorker, Rationale: "deferred", CreatedAt: now},
			},
			OutboxActions: []contracts.OutboxAction{{
				ActionID:  actionID,
				TaskID:    taskID,
				Consumer:  dagu.ConsumerName,
				Operation: "enqueue_dag",
				Payload:   rawIntent,
				Status:    contracts.OutboxDelivered,
				CreatedAt: now,
			}},
			CommittedAt: now,
		})
		if err != nil || !ok {
			t.Fatalf("seed %s failed: ok=%v err=%v", taskID, ok, err)
		}
	}

	seedWaitingTask("task-1", "act-1", "github:example/personal-mesh#49")
	seedWaitingTask("task-2", "act-2", "github:example/personal-mesh#50")
	seedWaitingTask("task-3", "act-3", "github:example/personal-mesh#55")

	lookup := dagu.NewHandoffReconciler(dagu.HandoffReconcilerConfig{BaseURL: daguSrv.URL, Token: "dagu-tok"})
	reconciled := reconcileWaitingWorkerDaguTasks(ctx, store, lookup, now.Add(time.Minute), logging.NewJSONLogger(io.Discard, 0))
	if reconciled != 2 {
		t.Fatalf("reconciled = %d, want 2 (succeeded + failed; running stays waiting_worker)", reconciled)
	}

	// Process the reconciled consumer_result signals through the real TwoLaneOrchestrator deterministic handler.
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0), backendPoolOptions{})
	orch, err := assistant.NewTwoLaneOrchestrator(
		store,
		assistant.TwoLaneConfig{},
		func(context.Context, assistant.StoredSignal) (assistant.TriageOutcome, error) {
			return assistant.TriageOutcome{}, nil
		},
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{contracts.PoolDeterministic: detHandler},
		logging.NewJSONLogger(io.Discard, 0),
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		claimed, err := orch.StepLane(ctx, contracts.LaneBackend, "b1")
		if err != nil {
			t.Fatalf("StepLane[%d] error: %v", i, err)
		}
		if !claimed {
			break
		}
	}

	t1, _ := store.GetTask(ctx, "task-1")
	t2, _ := store.GetTask(ctx, "task-2")
	t3, _ := store.GetTask(ctx, "task-3")
	if t1.Status != contracts.TaskCompleted {
		t.Fatalf("task-1 status = %s, want completed", t1.Status)
	}
	if t2.Status != contracts.TaskFailed {
		t.Fatalf("task-2 status = %s, want failed", t2.Status)
	}
	if !strings.Contains(t2.Summary, "step=run-tests") || strings.Contains(t2.Summary, "raw secret") {
		t.Fatalf("task-2 summary should include sanitized step name without raw error: %q", t2.Summary)
	}
	if t3.Status != contracts.TaskWaitingWorker {
		t.Fatalf("task-3 status = %s, want waiting_worker", t3.Status)
	}

	// Second sweep must be an idempotent no-op.
	if again := reconcileWaitingWorkerDaguTasks(ctx, store, lookup, now.Add(2*time.Minute), logging.NewJSONLogger(io.Discard, 0)); again != 0 {
		t.Fatalf("second sweep reconciled = %d, want 0", again)
	}
}

type hookTriageModel struct {
	fn func(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error)
}

func (m hookTriageModel) Triage(ctx context.Context, req assistant.TriageRequest) (assistant.TriageDecision, error) {
	return m.fn(ctx, req)
}

func TestWaitingWorkerParentRaceAndDeliveredWaitingConsumerReconcile(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()
	logger := logging.NewJSONLogger(io.Discard, 0)

	// 1. Storage invariant: an event-less commit must never silently regress waiting_worker -> waiting_consumer.
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-inv", Kind: "test", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "seed-inv", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{ID: "task-inv", Title: "Running Dagu", Status: contracts.TaskWaitingWorker, Revision: 1, CreatedAt: now, UpdatedAt: now},
	}); err != nil || !ok {
		t.Fatalf("seed task-inv: ok=%v err=%v", ok, err)
	}
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-regress", Kind: "test", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "seed-regress", IsNewTask: false, CommittedAt: now,
		Task: &contracts.Task{ID: "task-inv", Title: "Running Dagu", Status: contracts.TaskWaitingConsumer, Revision: 2, CreatedAt: now, UpdatedAt: now},
	}); !errors.Is(err, assistant.ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition on silent waiting_worker->waiting_consumer regression, got %v", err)
	}

	// 2. Concurrent webhook race A: parent transitions waiting_consumer -> waiting_worker mid-triage.
	// Follow-up webhook must NOT regress status back to waiting_consumer or prematurely mark it completed.
	convA := "github:example/personal-mesh#121"
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-race-a", Kind: "github.webhook", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "seed-race-a", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{ID: "task-race-a", Title: "PR #121", Status: contracts.TaskWaitingConsumer, ConversationID: convA, Revision: 1, CreatedAt: now, UpdatedAt: now},
	}); err != nil || !ok {
		t.Fatalf("seed task-race-a: ok=%v err=%v", ok, err)
	}
	handlerA := buildBackendPoolHandlerWithOptions(store, hookTriageModel{
		fn: func(ctx context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
			// Simulate concurrent Dagu :deferred transition to waiting_worker during model.Triage.
			_, _ = store.IngestSignal(ctx, contracts.Signal{Source: dagu.ConsumerName, EventID: "race-a:deferred", Kind: "consumer_result", EmittedAt: now})
			if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
				SignalSource: dagu.ConsumerName, SignalEventID: "race-a:deferred", IsNewTask: false, CommittedAt: now,
				Task: &contracts.Task{ID: "task-race-a", Title: "PR #121", Status: contracts.TaskWaitingWorker, ConversationID: convA, Revision: 2, CreatedAt: now, UpdatedAt: now},
				Events: []contracts.TaskEvent{{
					ID: "ev-race-a-def", TaskID: "task-race-a", SignalSource: dagu.ConsumerName, SignalEventID: "race-a:deferred",
					FromStatus: contracts.TaskWaitingConsumer, ToStatus: contracts.TaskWaitingWorker, Rationale: "deferred", CreatedAt: now,
				}},
			}); err != nil {
				return assistant.TriageDecision{}, err
			}
			return assistant.TriageDecision{Decision: assistant.DecisionFastReply, TaskSummary: "Follow-up webhook"}, nil
		},
	}, nil, nil, logger, backendPoolOptions{})
	outA, err := handlerA(ctx, assistant.StoredSignal{
		Seq: 901,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "github:example/personal-mesh", EventID: "gh-race-a",
			Provider: "github", ConversationID: convA, Kind: "github.webhook", Lane: contracts.LaneBackend,
			Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"synchronize","repo":"example/personal-mesh","number":121}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("race A handler failed: %v", err)
	}
	if outA.Task != nil || len(outA.Outbox) != 0 {
		t.Fatalf("expected no-op outcome for follow-up webhook on waiting_worker task, got %+v", outA)
	}
	gotA, _ := store.GetTask(ctx, "task-race-a")
	if gotA.Status != contracts.TaskWaitingWorker {
		t.Fatalf("task-race-a status = %s, want waiting_worker", gotA.Status)
	}

	// 3. Concurrent webhook race B: parent completes mid-triage (e.g., Dagu reconciler finishes while LLM runs).
	// Handler must detach from the completed parent instead of failing with ErrInvalidTransition.
	convB := "github:example/personal-mesh#130"
	if _, err := store.IngestSignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-race-b", Kind: "github.webhook", EmittedAt: now}); err != nil {
		t.Fatal(err)
	}
	if ok, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource: "seed", SignalEventID: "seed-race-b", IsNewTask: true, CommittedAt: now,
		Task: &contracts.Task{ID: "task-race-b", Title: "PR #130", Status: contracts.TaskWaitingWorker, ConversationID: convB, Revision: 1, CreatedAt: now, UpdatedAt: now},
	}); err != nil || !ok {
		t.Fatalf("seed task-race-b: ok=%v err=%v", ok, err)
	}
	handlerB := buildBackendPoolHandlerWithOptions(store, hookTriageModel{
		fn: func(ctx context.Context, _ assistant.TriageRequest) (assistant.TriageDecision, error) {
			_, _ = store.IngestSignal(ctx, contracts.Signal{Source: dagu.ConsumerName, EventID: "race-b:succeeded", Kind: "consumer_result", EmittedAt: now})
			if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
				SignalSource: dagu.ConsumerName, SignalEventID: "race-b:succeeded", IsNewTask: false, CommittedAt: now,
				Task: &contracts.Task{ID: "task-race-b", Title: "PR #130", Status: contracts.TaskCompleted, ConversationID: convB, Revision: 2, CreatedAt: now, UpdatedAt: now},
				Events: []contracts.TaskEvent{
					{ID: "ev-race-b-act", TaskID: "task-race-b", SignalSource: dagu.ConsumerName, SignalEventID: "race-b:succeeded", FromStatus: contracts.TaskWaitingWorker, ToStatus: contracts.TaskActive, Rationale: "done", CreatedAt: now},
					{ID: "ev-race-b-done", TaskID: "task-race-b", SignalSource: dagu.ConsumerName, SignalEventID: "race-b:succeeded", FromStatus: contracts.TaskActive, ToStatus: contracts.TaskCompleted, Rationale: "done", CreatedAt: now},
				},
			}); err != nil {
				return assistant.TriageDecision{}, err
			}
			return assistant.TriageDecision{Decision: assistant.DecisionIgnore}, nil
		},
	}, nil, nil, logger, backendPoolOptions{})
	outB, err := handlerB(ctx, assistant.StoredSignal{
		Seq: 902,
		Signal: contracts.Signal{
			SchemaVersion: "1", Source: "github:example/personal-mesh", EventID: "gh-race-b",
			Provider: "github", ConversationID: convB, Kind: "github.webhook", Lane: contracts.LaneBackend,
			Payload: json.RawMessage(`{"metadata":{"github_event":"pull_request","action":"closed","repo":"example/personal-mesh","number":130}}`),
		},
	}, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("race B handler failed: %v", err)
	}
	if outB.Task != nil {
		t.Fatalf("expected detached ignore outcome when parent completed mid-triage, got %+v", outB.Task)
	}

	// 4. Reconciler scans stranded waiting_consumer tasks whose Dagu outbox is already delivered
	// (while ignoring waiting_consumer tasks whose outbox is still pending).
	daguSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/dag-runs/github-pr-review/act-stranded-delivered":
			_, _ = w.Write([]byte(`{"dagRunDetails":{"name":"github-pr-review","dagRunId":"act-stranded-delivered","statusLabel":"succeeded","workerId":"xps-9520"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer daguSrv.Close()

	seedWC := func(taskID, actionID string, outboxStatus contracts.OutboxStatus) {
		rawIntent, _ := json.Marshal(contracts.WorkIntent{
			SchemaVersion: "1", ActionID: actionID, TaskID: taskID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag",
			Input: json.RawMessage(`{"dag":"github-pr-review","params":"REPO=example/personal-mesh PR_NUMBER=121"}`),
		})
		_, _ = store.IngestSignal(ctx, contracts.Signal{Source: "seed", EventID: "seed-" + taskID, Kind: "test", EmittedAt: now})
		if ok, err := store.CommitDecision(ctx, assistant.DecisionCommit{
			SignalSource: "seed", SignalEventID: "seed-" + taskID, IsNewTask: true, CommittedAt: now,
			Task: &contracts.Task{ID: taskID, Title: "Stranded " + taskID, Status: contracts.TaskWaitingConsumer, Revision: 1, CreatedAt: now, UpdatedAt: now},
			OutboxActions: []contracts.OutboxAction{{
				ActionID: actionID, TaskID: taskID, Consumer: dagu.ConsumerName, Operation: "enqueue_dag",
				Payload: rawIntent, Status: outboxStatus, CreatedAt: now,
			}},
		}); err != nil || !ok {
			t.Fatalf("seed %s: ok=%v err=%v", taskID, ok, err)
		}
	}
	seedWC("task-stranded-delivered", "act-stranded-delivered", contracts.OutboxDelivered)
	seedWC("task-pending-outbox", "act-pending-outbox", contracts.OutboxPending)

	lookup := dagu.NewHandoffReconciler(dagu.HandoffReconcilerConfig{BaseURL: daguSrv.URL, Token: "dagu-tok"})
	if n := reconcileWaitingWorkerDaguTasks(ctx, store, lookup, now.Add(time.Minute), logger); n != 1 {
		t.Fatalf("reconciled = %d, want 1 (only delivered waiting_consumer)", n)
	}
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, nil, nil, logger, backendPoolOptions{})
	orch, err := assistant.NewTwoLaneOrchestrator(
		store, assistant.TwoLaneConfig{},
		func(context.Context, assistant.StoredSignal) (assistant.TriageOutcome, error) { return assistant.TriageOutcome{}, nil },
		assistant.RuleFirstClassifier{},
		map[string]assistant.PoolHandler{contracts.PoolDeterministic: detHandler},
		logger,
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		claimed, err := orch.StepLane(ctx, contracts.LaneBackend, "b1")
		if err != nil {
			t.Fatalf("StepLane[%d]: %v", i, err)
		}
		if !claimed {
			break
		}
	}
	gotStranded, _ := store.GetTask(ctx, "task-stranded-delivered")
	if gotStranded.Status != contracts.TaskCompleted {
		t.Fatalf("stranded waiting_consumer status = %s, want completed", gotStranded.Status)
	}
	gotPending, _ := store.GetTask(ctx, "task-pending-outbox")
	if gotPending.Status != contracts.TaskWaitingConsumer {
		t.Fatalf("pending waiting_consumer status = %s, want waiting_consumer", gotPending.Status)
	}
}

func TestRepoMatchesAllowlistOwnerWildcard(t *testing.T) {
	allow := []string{"example/*", "other/exact-repo"}
	if !repoMatchesAllowlist(allow, "example/personal-mesh") {
		t.Fatal("expected example/* to allow example/personal-mesh")
	}
	if !repoMatchesAllowlist(allow, "Example/Ebook-Reader") {
		t.Fatal("expected case-insensitive owner/* match")
	}
	if !repoMatchesAllowlist(allow, "other/exact-repo") {
		t.Fatal("expected exact match for other/exact-repo")
	}
	if repoMatchesAllowlist(allow, "other/different-repo") {
		t.Fatal("must reject other/different-repo")
	}
	if repoMatchesAllowlist([]string{"*"}, "example/personal-mesh") {
		t.Fatal("bare * must not match")
	}
	if repoMatchesAllowlist(allow, "example/*") {
		t.Fatal("wildcard literal must not match as concrete repo")
	}
}

func TestWorkingMemoryDreamCycleBackend(t *testing.T) {
	store := assistant.NewMemoryStore()
	var called bool
	handler := buildBackendPoolHandlerWithOptions(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0), backendPoolOptions{
		Dream: func(_ context.Context, sig contracts.Signal) (*assistant.DreamOutcome, error) {
			called = sig.Kind == "cron.dream_cycle"
			return &assistant.DreamOutcome{
				RunID: "run", TierCProposals: []contracts.ImprovementProposal{{ID: "proposal", Target: "policy"}},
			}, nil
		},
	})
	signal := assistant.StoredSignal{Signal: contracts.Signal{Source: "cron", Kind: "cron.dream_cycle", EventID: "cycle"}}
	outcome, err := handler(context.Background(), signal, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil || !called || outcome.Task == nil || outcome.Task.Status != contracts.TaskWaitingApproval || len(outcome.Events) != 2 {
		t.Fatalf("scheduled backend dreaming outcome = %+v (%v), called = %v", outcome, err, called)
	}

	// Unprefixed "dream_cycle" from trusted source="cron" must also run dreaming.
	unprefixedCalled := false
	handler2 := buildBackendPoolHandlerWithOptions(store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0), backendPoolOptions{
		Dream: func(_ context.Context, sig contracts.Signal) (*assistant.DreamOutcome, error) {
			unprefixedCalled = assistant.MatchCronJobKind(sig, "dream_cycle")
			return &assistant.DreamOutcome{
				RunID: "run-2", TierCProposals: []contracts.ImprovementProposal{{ID: "proposal-2", Target: "policy"}},
			}, nil
		},
	})
	signal2 := assistant.StoredSignal{Signal: contracts.Signal{Source: "cron", Kind: "dream_cycle", EventID: "cycle-2"}}
	outcome2, err := handler2(context.Background(), signal2, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil || !unprefixedCalled || outcome2.Task == nil || outcome2.Task.Status != contracts.TaskWaitingApproval {
		t.Fatalf("unprefixed trusted dream_cycle outcome = %+v (%v), called = %v", outcome2, err, unprefixedCalled)
	}
}

func TestDreamCycleRunsSelfEvolveWithoutDigest(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	db, _, err := assistant.OpenDatabase(ctx, filepath.Join(t.TempDir(), "assistant.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ledger, err := assistant.NewSQLLedger(db)
	if err != nil {
		t.Fatal(err)
	}
	store, err := assistant.NewSelfEvolveStore(db, ledger)
	if err != nil {
		t.Fatal(err)
	}
	store.SetClock(func() time.Time { return now.Add(-24 * time.Hour) })
	if _, err := store.SaveSettings(ctx, assistant.SelfEvolveSettings{
		OwnerID: "owner-1", DiaryEnabled: true, SleepEnabled: true, Timezone: "UTC",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendDiary(ctx, "owner-1", "", "Prefers concise engineering summaries.", "", "signal-1"); err != nil {
		t.Fatal(err)
	}
	engine := assistant.NewSelfEvolveEngine(store, nil, func(context.Context, time.Duration) (bool, error) {
		return true, nil
	})
	engine.SetClock(func() time.Time { return now })
	handler := buildBackendPoolHandlerWithOptions(assistant.NewMemoryStore(), nil, nil, nil,
		logging.NewJSONLogger(io.Discard, 0), backendPoolOptions{
			SelfEvolve:        engine,
			SelfEvolveOwnerID: "owner-1",
		})
	_, err = handler(ctx, assistant.StoredSignal{Signal: contracts.Signal{
		Source: "cron", Kind: "cron.dream_cycle", EventID: "cycle",
	}}, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := store.SearchDiary(ctx, "owner-1", "", "", "2026-12-07", 10, 0)
	if err != nil || len(entries) != 1 || entries[0].SleepProcessedAt == nil {
		t.Fatalf("dream_cycle did not process the prior-day diary entry: %+v (%v)", entries, err)
	}
}

func TestDreamApprovalRecoversAfterLostLease(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	dir := t.TempDir()
	queue := assistant.NewMemoryStore()
	source := dreaming.NewStaticEpisodicSource(
		dreaming.EpisodicEvent{
			ID: "public-policy", Kind: dreaming.SignalPolicyRequest,
			Scope: "general", Text: "Require approval for external writes.", EmittedAt: now.Add(-time.Minute),
		},
		dreaming.EpisodicEvent{
			ID: "private-policy", Kind: dreaming.SignalPolicyRequest,
			Scope: dreaming.WorkingMemoryScopePrefix + "-conversation", Text: "Private policy wording.", EmittedAt: now.Add(-time.Minute),
		},
	)
	newHandler := func() assistant.PoolHandler {
		t.Helper()
		curated, err := memory.NewHybridStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		dream, err := dreaming.NewEngine(curated, source, dreaming.NewRuleConsolidator(), dreaming.EngineConfig{MinSignals: 1})
		if err != nil {
			t.Fatal(err)
		}
		return buildBackendPoolHandlerWithOptions(queue, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0), backendPoolOptions{Dream: makeDreamHandler(dream)})
	}
	sig := contracts.Signal{Source: "cron", Kind: "cron.dream_cycle", EventID: "cycle", Lane: contracts.LaneBackend}
	if _, _, err := queue.IngestPrioritySignal(ctx, sig); err != nil {
		t.Fatal(err)
	}
	claim := func(owner string, at time.Time) assistant.StoredSignal {
		t.Helper()
		row, err := queue.ClaimNextSignal(ctx, contracts.LaneBackend, owner, time.Second, at)
		if err != nil || row == nil {
			t.Fatalf("claim %s: %+v (%v)", owner, row, err)
		}
		return *row
	}
	prepare := func(row assistant.StoredSignal) assistant.DecisionCommit {
		t.Helper()
		out, err := newHandler()(ctx, row, assistant.ClassificationResult{Pool: contracts.PoolMechanical})
		if err != nil || out.Task == nil || out.Task.Status != contracts.TaskWaitingApproval ||
			!strings.Contains(out.Task.Summary, "Require approval for external writes.") ||
			strings.Contains(out.Task.Summary, "Private policy wording.") {
			t.Fatalf("approval outcome = %+v (%v)", out, err)
		}
		return assistant.DecisionCommit{
			SignalSource: sig.Source, SignalEventID: sig.EventID, Task: out.Task,
			IsNewTask: out.IsNewTask, Events: out.Events, CommittedAt: now,
		}
	}
	firstClaimAt := time.Now().UTC()
	first := claim("first", firstClaimAt)
	firstCommit := prepare(first)
	retry := claim("retry", firstClaimAt.Add(2*time.Second))
	if committed, err := queue.CompleteLeasedSignal(ctx, first.Seq, "first", firstCommit, nil); committed || !errors.Is(err, assistant.ErrLeaseLost) {
		t.Fatalf("expired worker commit = %v (%v)", committed, err)
	}

	retryCommit := prepare(retry)
	if retryCommit.Task.ID != firstCommit.Task.ID || retryCommit.Task.Summary != firstCommit.Task.Summary {
		t.Fatalf("retried approval differs: %+v vs %+v", firstCommit.Task, retryCommit.Task)
	}
	if committed, err := queue.CompleteLeasedSignal(ctx, retry.Seq, "retry", retryCommit, nil); !committed || err != nil {
		t.Fatalf("retry commit = %v (%v)", committed, err)
	}
	task, err := queue.GetTask(ctx, firstCommit.Task.ID)
	if err != nil || task.Status != contracts.TaskWaitingApproval {
		t.Fatalf("approval task = %+v (%v)", task, err)
	}
}

func TestGitHubReleaseWebhookDispatchesConfiguredReleaseDAG(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	handler := buildBackendPoolHandlerWithOptions(
		store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{
			ReleaseDAGs: map[string]assistant.GitHubReleaseDAGConfig{
				"example/reader": {
					DAG:         "xps-release-reader",
					ExtraParams: map[string]string{"ABIS": "arm64"},
				},
			},
		},
	)

	makeReleaseSig := func(repo, sender, tag string, draft bool) assistant.StoredSignal {
		raw, _ := json.Marshal(map[string]any{
			"text": "[github release/published] " + repo + " " + tag,
			"metadata": map[string]any{
				"github_event": "release",
				"action":       "published",
				"repo":         repo,
				"sender":       sender,
				"author":       sender,
				"tag_name":     tag,
				"draft":        draft,
			},
		})
		return assistant.StoredSignal{
			Seq: 401,
			Signal: contracts.Signal{
				Source:         "github:" + repo,
				EventID:        "gh-rel-" + tag,
				Provider:       "github",
				Kind:           "github.webhook",
				ConversationID: "github:" + repo + "@" + tag,
				Payload:        raw,
			},
		}
	}

	cls := assistant.ClassificationResult{Pool: contracts.PoolDeterministic}

	// 1. Trusted owner published release dispatches configured Dagu DAG with safe params.
	out, err := handler(ctx, makeReleaseSig("example/reader", "example", "v0.2.0", false), cls)
	if err != nil {
		t.Fatalf("release dispatch failed: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskWaitingWorker || len(out.Outbox) != 1 {
		t.Fatalf("expected 1 waiting_worker task and 1 Dagu outbox action, got %+v", out)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(out.Outbox[0].Payload, &intent); err != nil {
		t.Fatalf("unmarshal WorkIntent: %v", err)
	}
	var daguIn struct {
		DAG    string `json:"dag"`
		Params string `json:"params"`
	}
	if err := json.Unmarshal(intent.Input, &daguIn); err != nil {
		t.Fatalf("unmarshal dagu input: %v", err)
	}
	if daguIn.DAG != "xps-release-reader" || daguIn.Params != "GIT_REF=v0.2.0 PUBLISH_GITHUB=1 RELEASE_TAG=v0.2.0 ABIS=arm64" {
		t.Fatalf("unexpected dagu dispatch payload: %+v", daguIn)
	}

	// 2. Untrusted sender is rejected fail-closed.
	outUntrusted, err := handler(ctx, makeReleaseSig("example/reader", "stranger", "v0.2.0", false), cls)
	if err != nil || outUntrusted.Task != nil || len(outUntrusted.Outbox) != 0 {
		t.Fatalf("untrusted release actor must not dispatch DAG: %+v (%v)", outUntrusted, err)
	}

	// 3. Unsafe tag name is rejected fail-closed.
	outUnsafeTag, err := handler(ctx, makeReleaseSig("example/reader", "example", "v0.2.0;rm", false), cls)
	if err != nil || outUnsafeTag.Task != nil || len(outUnsafeTag.Outbox) != 0 {
		t.Fatalf("unsafe release tag must not dispatch DAG: %+v (%v)", outUnsafeTag, err)
	}

	// 4. Draft release or unmapped repo is ignored.
	outDraft, err := handler(ctx, makeReleaseSig("example/reader", "example", "v0.2.0", true), cls)
	if err != nil || outDraft.Task != nil || len(outDraft.Outbox) != 0 {
		t.Fatalf("draft release must not dispatch DAG: %+v (%v)", outDraft, err)
	}
	outUnmapped, err := handler(ctx, makeReleaseSig("example/other", "example", "v0.2.0", false), cls)
	if err != nil || outUnmapped.Task != nil || len(outUnmapped.Outbox) != 0 {
		t.Fatalf("unmapped repo must not dispatch DAG: %+v (%v)", outUnmapped, err)
	}

	// 5. github-actions[bot] is rejected fail-closed when TrustedActors is omitted.
	outBotNoTrust, err := handler(ctx, makeReleaseSig("example/reader", "github-actions[bot]", "v0.2.0", false), cls)
	if err != nil || outBotNoTrust.Task != nil || len(outBotNoTrust.Outbox) != 0 {
		t.Fatalf("github-actions[bot] must not dispatch DAG without trusted_actors: %+v (%v)", outBotNoTrust, err)
	}

	// 6. Per-repo TrustedActors explicitly allows configured bot actor while preserving fail-closed guards.
	trustedHandler := buildBackendPoolHandlerWithOptions(
		store, nil, nil, nil, logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{
			ReleaseDAGs: map[string]assistant.GitHubReleaseDAGConfig{
				"example/reader": {
					DAG:           "xps-release-reader",
					ExtraParams:   map[string]string{"ABIS": "arm64"},
					TrustedActors: []string{"github-actions[bot]"},
				},
			},
		},
	)

	outBotTrusted, err := trustedHandler(ctx, makeReleaseSig("example/reader", "github-actions[bot]", "v0.2.0", false), cls)
	if err != nil {
		t.Fatalf("trusted bot release dispatch failed: %v", err)
	}
	if outBotTrusted.Task == nil || outBotTrusted.Task.Status != contracts.TaskWaitingWorker || len(outBotTrusted.Outbox) != 1 {
		t.Fatalf("expected 1 waiting_worker task and 1 Dagu outbox action for trusted bot, got %+v", outBotTrusted)
	}

	// Repo owner still dispatches when TrustedActors is set.
	outOwnerWithTrusted, err := trustedHandler(ctx, makeReleaseSig("example/reader", "example", "v0.2.0", false), cls)
	if err != nil {
		t.Fatalf("owner release dispatch with trusted_actors failed: %v", err)
	}
	if outOwnerWithTrusted.Task == nil || outOwnerWithTrusted.Task.Status != contracts.TaskWaitingWorker || len(outOwnerWithTrusted.Outbox) != 1 {
		t.Fatalf("expected repo owner to still dispatch when trusted_actors is set, got %+v", outOwnerWithTrusted)
	}

	// Unconfigured stranger is still rejected even when TrustedActors is set.
	outStrangerWithTrusted, err := trustedHandler(ctx, makeReleaseSig("example/reader", "stranger", "v0.2.0", false), cls)
	if err != nil || outStrangerWithTrusted.Task != nil || len(outStrangerWithTrusted.Outbox) != 0 {
		t.Fatalf("unconfigured stranger must still be rejected: %+v (%v)", outStrangerWithTrusted, err)
	}

	// Draft release from trusted bot is still ignored.
	outBotDraft, err := trustedHandler(ctx, makeReleaseSig("example/reader", "github-actions[bot]", "v0.2.0", true), cls)
	if err != nil || outBotDraft.Task != nil || len(outBotDraft.Outbox) != 0 {
		t.Fatalf("draft release from trusted bot must still be ignored: %+v (%v)", outBotDraft, err)
	}
}

func TestScreenReviewNotificationAlertAndHoldAllNonOwner(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)

	var holdMu sync.RWMutex
	holdAll := false
	notifyCfg := assistant.NotificationsConfig{
		Enabled: true,
		Targets: []assistant.NotificationTarget{
			{Channel: "telegram", Address: "100001"},
		},
	}

	codingHandler := buildBackendPoolHandlerWithOptions(
		store,
		stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{
			NotificationsFn: func() assistant.NotificationsConfig { return notifyCfg },
			HoldAllNonOwnerIssuesFn: func() bool {
				holdMu.RLock()
				defer holdMu.RUnlock()
				return holdAll
			},
		},
	)

	// 1. Non-owner detailed issue -> TaskWaitingApproval + telegram approval_requested outbox with Approve/Reject buttons.
	extSig := assistant.StoredSignal{
		Seq: 901,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "gh-ext-notify-1",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh#201",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			EmittedAt:      now,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","action":"opened","repo":"example/personal-mesh","number":201,"author":"stranger\nspoof","sender":"stranger\nspoof","title":"Add webhook\nmetrics","body":"Please add Prometheus metrics for webhook latency","html_url":"https://github.com/example/personal-mesh/issues/201"}}`),
		},
	}
	out, err := codingHandler(ctx, extSig, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("codingHandler failed: %v", err)
	}
	if out.Task == nil || out.Task.Status != contracts.TaskWaitingApproval {
		t.Fatalf("expected TaskWaitingApproval, got %+v", out.Task)
	}
	if len(out.Outbox) != 1 || out.Outbox[0].Consumer != "reply.telegram" {
		t.Fatalf("expected 1 reply.telegram outbox action, got %+v", out.Outbox)
	}
	var intent contracts.WorkIntent
	if err := json.Unmarshal(out.Outbox[0].Payload, &intent); err != nil {
		t.Fatalf("unmarshal WorkIntent: %v", err)
	}
	var rp assistant.ReplyPayload
	if err := json.Unmarshal(intent.Input, &rp); err != nil {
		t.Fatalf("unmarshal ReplyPayload: %v", err)
	}
	if rp.Urgency != "urgent" || rp.Channel != "telegram" || rp.Address != "100001" {
		t.Fatalf("unexpected notification target/urgency: %+v", rp)
	}
	for _, want := range []string{
		"example/personal-mesh#201",
		"Add webhook metrics",
		"@stranger spoof",
		"https://github.com/example/personal-mesh/issues/201",
		"/approve " + out.Task.ID,
		"/reject " + out.Task.ID,
	} {
		if !strings.Contains(rp.Text, want) {
			t.Fatalf("expected %q in notification text %q", want, rp.Text)
		}
	}
	if len(rp.Buttons) != 1 || len(rp.Buttons[0]) != 2 ||
		rp.Buttons[0][0].Label != "Approve" || rp.Buttons[0][0].Data != "/approve "+out.Task.ID ||
		rp.Buttons[0][1].Label != "Reject" || rp.Buttons[0][1].Data != "/reject "+out.Task.ID {
		t.Fatalf("unexpected inline buttons: %+v", rp.Buttons)
	}

	// 2. Short/spam-like non-owner issue: rejected when HoldAllNonOwner=false, held when HoldAllNonOwner=true.
	shortSig := assistant.StoredSignal{
		Seq: 902,
		Signal: contracts.Signal{
			SchemaVersion:  "1",
			Source:         "github:example/personal-mesh",
			EventID:        "gh-ext-short-1",
			Provider:       "github",
			ConversationID: "github:example/personal-mesh#202",
			Kind:           "github.webhook",
			Lane:           contracts.LaneBackend,
			EmittedAt:      now,
			Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","action":"opened","repo":"example/personal-mesh","number":202,"author":"stranger","sender":"stranger","title":"asdf","body":"hi"}}`),
		},
	}
	rejOut, err := codingHandler(ctx, shortSig, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("short issue (hold=false) error: %v", err)
	}
	if rejOut.Task != nil || len(rejOut.Outbox) != 0 {
		t.Fatalf("expected silent reject when HoldAllNonOwner=false, got task=%+v outbox=%d", rejOut.Task, len(rejOut.Outbox))
	}

	holdMu.Lock()
	holdAll = true
	holdMu.Unlock()

	holdOut, err := codingHandler(ctx, shortSig, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("short issue (hold=true) error: %v", err)
	}
	if holdOut.Task == nil || holdOut.Task.Status != contracts.TaskWaitingApproval || len(holdOut.Outbox) != 1 {
		t.Fatalf("expected TaskWaitingApproval + 1 notification outbox when HoldAllNonOwner=true, got task=%+v outbox=%d", holdOut.Task, len(holdOut.Outbox))
	}
}

func TestNonOwnerIssueHeldThenTelegramCallbackApprovedEndToEnd(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Now().UTC()

	var statusCalls []string
	ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		statusCalls = append(statusCalls, fmt.Sprintf("%s %s status=%v", r.Method, r.URL.Path, body["status"]))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ghAPI.Close()

	pub, err := ghpub.NewPublisher(ghpub.PublisherConfig{
		APIBase:      ghAPI.URL,
		Token:        "ghp-test",
		AllowedRepos: []string{"example/personal-mesh"},
		HTTPClient:   ghAPI.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}

	opts := backendPoolOptions{
		Notifications: assistant.NotificationsConfig{
			Enabled: true,
			Targets: []assistant.NotificationTarget{{Channel: "telegram", Address: "100001"}},
		},
		HoldAllNonOwnerIssuesFn: func() bool { return true },
	}
	codingHandler := buildBackendPoolHandlerWithOptions(store, stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}}, pub, nil, logging.NewJSONLogger(io.Discard, 0), opts)
	detHandler := buildBackendPoolHandlerWithOptions(store, nil, pub, nil, logging.NewJSONLogger(io.Discard, 0), opts)

	// 1. Ingest and process non-owner issue -> held in TaskWaitingApproval with Telegram notification + buttons.
	issueSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "github:example/personal-mesh",
		EventID:        "gh-e2e-ext-203",
		Provider:       "github",
		ConversationID: "github:example/personal-mesh#203",
		Kind:           "github.webhook",
		Lane:           contracts.LaneBackend,
		EmittedAt:      now,
		Payload:        json.RawMessage(`{"metadata":{"github_event":"issues","action":"opened","repo":"example/personal-mesh","number":203,"author":"external-user","sender":"external-user","title":"Fix panic in router","body":"Stack trace attached","html_url":"https://github.com/example/personal-mesh/issues/203"}}`),
	}
	if _, _, err := store.IngestPrioritySignal(ctx, issueSig); err != nil {
		t.Fatal(err)
	}
	leased, err := store.ClaimNextSignal(ctx, contracts.LaneBackend, "w-code", time.Minute, now.Add(time.Minute))
	if err != nil || leased == nil {
		t.Fatalf("claim issue signal: %v %v", leased, err)
	}
	screenOut, err := codingHandler(ctx, *leased, assistant.ClassificationResult{Pool: contracts.PoolCodingStandard})
	if err != nil {
		t.Fatalf("codingHandler failed: %v", err)
	}
	if screenOut.Task == nil || screenOut.Task.Status != contracts.TaskWaitingApproval || len(screenOut.Outbox) != 1 {
		t.Fatalf("expected held task + 1 notification, got task=%+v outbox=%d", screenOut.Task, len(screenOut.Outbox))
	}
	if _, err := store.CompleteLeasedSignal(ctx, leased.Seq, "w-code", assistant.DecisionCommit{
		SignalSource:  leased.Signal.Source,
		SignalEventID: leased.Signal.EventID,
		Task:          screenOut.Task,
		IsNewTask:     true,
		Events:        screenOut.Events,
		OutboxActions: screenOut.Outbox,
		CommittedAt:   now,
	}, nil); err != nil {
		t.Fatal(err)
	}

	// 2. Owner taps Telegram inline Approve button -> Receptionist receives /approve <taskID> from private Telegram DM.
	rec := assistant.DefaultReceptionistWithOptions(store, nil, nil, func() time.Time { return now }, assistant.ReceptionistOptions{
		AllowedTelegramActors: []string{"100001"},
	})
	cbPayload, _ := json.Marshal(map[string]any{"text": "/approve " + screenOut.Task.ID})
	isDirect := true
	cbSig := contracts.Signal{
		SchemaVersion:  "1",
		Source:         "telegram:main",
		EventID:        "tg-cb-approve-203",
		EmittedAt:      now,
		Actor:          "100001",
		IsDirect:       &isDirect,
		ReplyTarget:    &contracts.ReplyTarget{Channel: "telegram", Address: "100001"},
		Kind:           "message",
		Payload:        cbPayload,
		Lane:           contracts.LaneInteractive,
		Provider:       "telegram",
		AccountID:      "main",
		ConversationID: "telegram:main:100001",
		EventKind:      contracts.EventApproval,
	}
	if _, err := store.IngestSignal(ctx, cbSig); err != nil {
		t.Fatal(err)
	}
	appOut, err := rec(ctx, assistant.StoredSignal{Seq: 2, Signal: cbSig})
	if err != nil || appOut.Offload == nil || appOut.Task == nil || appOut.Task.Status != contracts.TaskActive {
		t.Fatalf("expected /approve to transition active and emit offload, got out=%+v err=%v", appOut, err)
	}
	if _, err := store.CommitDecision(ctx, assistant.DecisionCommit{
		SignalSource:  cbSig.Source,
		SignalEventID: cbSig.EventID,
		Task:          appOut.Task,
		Events:        appOut.Events,
		CommittedAt:   now,
	}); err != nil {
		t.Fatal(err)
	}
	offSeq, _, err := store.IngestPrioritySignal(ctx, *appOut.Offload)
	if err != nil {
		t.Fatal(err)
	}

	// 3. PoolDeterministic executes approved dispatch_github_issue -> Dagu github-issue-fix + issue status In progress.
	detOut, err := detHandler(ctx, assistant.StoredSignal{Seq: offSeq, Signal: *appOut.Offload}, assistant.ClassificationResult{Pool: contracts.PoolDeterministic})
	if err != nil {
		t.Fatalf("detHandler failed: %v", err)
	}
	if detOut.Task == nil || detOut.Task.Status != contracts.TaskWaitingConsumer || len(detOut.Outbox) != 1 || detOut.Outbox[0].Consumer != dagu.ConsumerName {
		t.Fatalf("expected waiting_consumer + consumer.dagu outbox, got task=%+v outbox=%+v", detOut.Task, detOut.Outbox)
	}
	var daguIntent contracts.WorkIntent
	if err := json.Unmarshal(detOut.Outbox[0].Payload, &daguIntent); err != nil {
		t.Fatal(err)
	}
	var daguInput struct {
		DAG    string `json:"dag"`
		Params string `json:"params"`
	}
	if err := json.Unmarshal(daguIntent.Input, &daguInput); err != nil {
		t.Fatal(err)
	}
	if daguInput.DAG != "github-issue-fix" || !strings.Contains(daguInput.Params, "ISSUE_NUMBER=203") || !strings.Contains(daguInput.Params, "ISSUE_CONTENT_SHA256=") {
		t.Fatalf("unexpected Dagu input: %+v", daguInput)
	}
	if len(statusCalls) != 1 || !strings.Contains(statusCalls[0], "/repos/example/personal-mesh/issues/203 status=In progress") {
		t.Fatalf("expected issue status update to In progress, got %+v", statusCalls)
	}
}

func TestReconcilerHoldSignalFeedsIntoApprovalScreening(t *testing.T) {
	ctx := context.Background()
	store := assistant.NewMemoryStore()
	now := time.Date(2026, 12, 10, 14, 30, 0, 0, time.UTC)

	snaps := []assistant.GitHubIssueSnapshot{
		{Repo: "example/personal-mesh", Number: 301, Title: "Owner Todo", Author: "example", Body: "Owner task", Status: "Todo", UpdatedAt: now},
		{Repo: "example/personal-mesh", Number: 302, Title: "External Todo", Author: "contributor", Body: "short", HTMLURL: "https://github.com/example/personal-mesh/issues/302", Status: "Todo", UpdatedAt: now},
		{Repo: "example/personal-mesh", Number: 303, Title: "Missing Author Todo", Author: "", Body: "No login", HTMLURL: "https://github.com/example/personal-mesh/issues/303", Status: "Todo", UpdatedAt: now},
	}
	plan := assistant.ReconcileGitHubIssues(snaps, nil, assistant.IssueReconcileConfig{MaxDispatchPerSweep: 5}, now)
	if len(plan.ToDispatch) != 1 || plan.ToDispatch[0].Number != 301 {
		t.Fatalf("expected only owner issue #301 in ToDispatch, got %+v", plan.ToDispatch)
	}
	if len(plan.ToHoldApproval) != 2 || plan.ToHoldApproval[0].Number != 302 || plan.ToHoldApproval[1].Number != 303 {
		t.Fatalf("expected #302 and #303 in ToHoldApproval, got %+v", plan.ToHoldApproval)
	}

	codingHandler := buildBackendPoolHandlerWithOptions(
		store,
		stubTriageModel{decision: assistant.TriageDecision{Decision: assistant.DecisionIgnore}},
		nil,
		nil,
		logging.NewJSONLogger(io.Discard, 0),
		backendPoolOptions{
			Notifications: assistant.NotificationsConfig{
				Enabled: true,
				Targets: []assistant.NotificationTarget{{Channel: "telegram", Address: "100001"}},
			},
			HoldAllNonOwnerIssuesFn: func() bool { return true },
		},
	)

	for i, iss := range plan.ToHoldApproval {
		sig, err := buildReconcilerHoldSignal(iss, now)
		if err != nil {
			t.Fatalf("buildReconcilerHoldSignal(%d): %v", iss.Number, err)
		}
		if sig.Source != "github:reconciler" || sig.Kind != "github.webhook" || sig.Provider != "github" {
			t.Fatalf("unexpected reconciler hold signal metadata: %+v", sig)
		}
		if !strings.HasPrefix(sig.EventID, fmt.Sprintf("reconcile-hold-example/personal-mesh-%d-", iss.Number)) {
			t.Fatalf("unexpected EventID %q", sig.EventID)
		}
		cls, err := (assistant.RuleFirstClassifier{}).Classify(ctx, assistant.StoredSignal{Seq: int64(950 + i), Signal: sig})
		if err != nil || cls.Pool != contracts.PoolCodingStandard {
			t.Fatalf("expected reconciler hold signal to classify as coding_standard, got %+v err=%v", cls, err)
		}
		out, err := codingHandler(ctx, assistant.StoredSignal{Seq: int64(950 + i), Signal: sig}, cls)
		if err != nil {
			t.Fatalf("codingHandler for held reconciler issue #%d failed: %v", iss.Number, err)
		}
		if out.Task == nil || out.Task.Status != contracts.TaskWaitingApproval || out.Task.ApprovalBinding == nil || out.Task.ApprovalBinding.Action != "dispatch_github_issue" {
			t.Fatalf("expected TaskWaitingApproval with dispatch_github_issue binding for #%d, got %+v", iss.Number, out.Task)
		}
		if len(out.Outbox) != 1 || out.Outbox[0].Consumer != "reply.telegram" {
			t.Fatalf("expected 1 telegram approval alert for #%d, got %+v", iss.Number, out.Outbox)
		}
	}
}

func TestRuntimeHotReloadRefs_NotificationsAndHoldAllNonOwner(t *testing.T) {
	ctx := context.Background()
	var notificationsMu sync.RWMutex
	var notificationsCfg assistant.NotificationsConfig
	var holdMu sync.RWMutex
	var holdAllNonOwner bool

	refs := &runtimeHotReloadRefs{
		notificationsMu:       &notificationsMu,
		notificationsCfg:      &notificationsCfg,
		holdAllNonOwnerMu:     &holdMu,
		holdAllNonOwnerIssues: &holdAllNonOwner,
	}
	poolOpts := backendPoolOptions{
		NotificationsFn: func() assistant.NotificationsConfig {
			notificationsMu.RLock()
			defer notificationsMu.RUnlock()
			return cloneNotificationsConfig(notificationsCfg)
		},
		HoldAllNonOwnerIssuesFn: func() bool {
			holdMu.RLock()
			defer holdMu.RUnlock()
			return holdAllNonOwner
		},
	}

	eff1 := assistant.Config{
		Notifications: assistant.NotificationsConfig{
			Enabled: true,
			Targets: []assistant.NotificationTarget{{Channel: "telegram", Address: "100001"}},
			Events:  []string{assistant.NotifyEventApprovalRequested},
		},
	}
	hot, restart := refs.apply(ctx, eff1, []string{"notifications"})
	if len(hot) != 1 || hot[0] != "notifications" {
		t.Fatalf("expected notifications in hotReloaded, got %+v", hot)
	}
	if len(restart) != 0 {
		t.Fatalf("expected notifications NOT to require restart, got %+v", restart)
	}
	gotNotif := effectiveNotifications(poolOpts)
	if !gotNotif.Enabled || len(gotNotif.Targets) != 1 || gotNotif.Targets[0].Address != "100001" {
		t.Fatalf("expected hot-reloaded notifications config, got %+v", gotNotif)
	}

	eff2 := eff1
	eff2.GitHubWebhook.HoldAllNonOwnerIssues = true
	hot2, restart2 := refs.apply(ctx, eff2, []string{"github_webhook"})
	if len(hot2) != 0 || len(restart2) != 1 || restart2[0] != "github_webhook" {
		t.Fatalf("expected github_webhook in restartRequired, got hot=%+v restart=%+v", hot2, restart2)
	}
	if !effectiveHoldAllNonOwner(poolOpts) {
		t.Fatal("expected effectiveHoldAllNonOwner to hot-reload to true")
	}

	eff2.GitHubWebhook.HoldAllNonOwnerIssues = false
	_, _ = refs.apply(ctx, eff2, []string{"github_webhook"})
	if effectiveHoldAllNonOwner(poolOpts) {
		t.Fatal("expected effectiveHoldAllNonOwner to hot-reload back to false")
	}
}

func TestRuntimeHotReloadRefs_IssueGuardModels(t *testing.T) {
	ctx := context.Background()
	var guardMu sync.RWMutex
	guardModels := []string{"opencode-go/claude-haiku-5-5", "kimi-code/k3.1-pro"}

	refs := &runtimeHotReloadRefs{
		issueGuardMu:     &guardMu,
		issueGuardModels: &guardModels,
	}
	poolOpts := backendPoolOptions{
		IssueGuardModels: guardModels,
		IssueGuardModelsFn: func() []string {
			guardMu.RLock()
			defer guardMu.RUnlock()
			return append([]string(nil), guardModels...)
		},
	}

	eff := assistant.Config{
		IssueGuardModels: []string{"zcode/GLM-5.3-Flash", "codex/gpt-6-luna", "deepseek/deepseek-flash"},
	}
	hot, restart := refs.apply(ctx, eff, []string{"issue_guard_models"})
	if len(hot) != 1 || hot[0] != "issue_guard_models" {
		t.Fatalf("expected issue_guard_models in hotReloaded, got %+v", hot)
	}
	if len(restart) != 0 {
		t.Fatalf("expected issue_guard_models NOT to require restart, got %+v", restart)
	}
	got := effectiveIssueGuardModels(poolOpts)
	if len(got) != 3 || got[0] != "zcode/GLM-5.3-Flash" || got[1] != "codex/gpt-6-luna" || got[2] != "deepseek/deepseek-flash" {
		t.Fatalf("expected hot-reloaded issue_guard_models, got %+v", got)
	}
	// Mutating the returned slice must not affect internal state.
	got[0] = "mutated/model"
	got2 := effectiveIssueGuardModels(poolOpts)
	if got2[0] != "zcode/GLM-5.3-Flash" {
		t.Fatalf("expected cloned slice from effectiveIssueGuardModels, got %+v", got2)
	}

	// Clearing issue_guard_models hot-reloads to empty.
	eff.IssueGuardModels = nil
	hotEmpty, restartEmpty := refs.apply(ctx, eff, []string{"issue_guard_models"})
	if len(hotEmpty) != 1 || hotEmpty[0] != "issue_guard_models" || len(restartEmpty) != 0 {
		t.Fatalf("expected empty issue_guard_models to hot-reload cleanly, got hot=%+v restart=%+v", hotEmpty, restartEmpty)
	}
	if gotEmpty := effectiveIssueGuardModels(poolOpts); len(gotEmpty) != 0 {
		t.Fatalf("expected empty effectiveIssueGuardModels, got %+v", gotEmpty)
	}
}

func TestRuntimeHotReloadRefs_FallbackModelAndContextFreeze(t *testing.T) {
	ctx := context.Background()
	modelClient := assistant.NewOpenAIModelClient("http://127.0.0.1:14000", "", "pool/local-fast")
	triageClient := assistant.NewOpenAIModelClient("http://127.0.0.1:14000", "", "pool/local-fast")
	deepClient := assistant.NewOpenAIModelClient("http://127.0.0.1:14000", "", "pool/local-strong")
	mechClient := assistant.NewOpenAIModelClient("http://127.0.0.1:14000", "", "pool/local-fast")

	var freezeMu sync.RWMutex
	var memoryDisabled, personaDisabled, diaryDisabled bool

	refs := &runtimeHotReloadRefs{
		modelClient:     modelClient,
		triageClient:    triageClient,
		deepClient:      deepClient,
		mechClient:      mechClient,
		contextFreezeMu: &freezeMu,
		memoryDisabled:  &memoryDisabled,
		personaDisabled: &personaDisabled,
		diaryDisabled:   &diaryDisabled,
	}

	eff := assistant.Config{
		FallbackModel:   "group/workhorse",
		MemoryDisabled:  true,
		PersonaDisabled: true,
		DiaryDisabled:   true,
	}
	hot, restart := refs.apply(ctx, eff, []string{"fallback_model", "memory_disabled", "persona_disabled", "diary_disabled"})
	if len(restart) != 0 {
		t.Fatalf("expected zero restartRequired keys, got %+v", restart)
	}
	if len(hot) != 4 {
		t.Fatalf("expected 4 hotReloaded keys, got %+v", hot)
	}
	for label, cl := range map[string]*assistant.OpenAIModelClient{
		"model":  modelClient,
		"triage": triageClient,
		"deep":   deepClient,
		"mech":   mechClient,
	} {
		if got := cl.CurrentFallbackModel(); got != "group/workhorse" {
			t.Fatalf("%s fallback_model = %q, want group/workhorse", label, got)
		}
	}
	if !triageClient.PersonaDisabled() || !modelClient.PersonaDisabled() {
		t.Fatal("expected PersonaDisabled=true on triageClient and modelClient")
	}
	freezeMu.RLock()
	if !memoryDisabled || !personaDisabled || !diaryDisabled {
		t.Fatalf("expected all freeze booleans true, got mem=%v persona=%v diary=%v", memoryDisabled, personaDisabled, diaryDisabled)
	}
	freezeMu.RUnlock()

	// Unfreeze and clear fallback_model.
	effClear := assistant.Config{}
	hot2, _ := refs.apply(ctx, effClear, []string{"*"})
	if len(hot2) < 4 {
		t.Fatalf("expected wildcard reset to hot-reload keys, got %+v", hot2)
	}
	if triageClient.CurrentFallbackModel() != "" || triageClient.PersonaDisabled() {
		t.Fatalf("expected cleared fallback and unfrozen persona, got fb=%q disabled=%v", triageClient.CurrentFallbackModel(), triageClient.PersonaDisabled())
	}
	freezeMu.RLock()
	if memoryDisabled || personaDisabled || diaryDisabled {
		t.Fatalf("expected all freeze booleans false after reset, got mem=%v persona=%v diary=%v", memoryDisabled, personaDisabled, diaryDisabled)
	}
	freezeMu.RUnlock()
}

func TestIssueApprovalCallbackSize(t *testing.T) {
	for _, editable := range []bool{true, false} {
		revision, size := 0, 55
		if editable {
			revision, size = 12, 51
		}
		id := strings.Repeat("a", size)
		rows := assistant.ApprovalButtonsForTask(id, revision)
		if len(rows) != 1 || len(rows[0]) != map[bool]int{true: 3, false: 2}[editable] {
			t.Fatalf("unexpected buttons: %+v", rows)
		}
		if rows := assistant.ApprovalButtonsForTask(id+"a", revision); len(rows) != 0 {
			t.Fatalf("oversized callback: %+v", rows)
		}
	}
}
