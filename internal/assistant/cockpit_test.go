package assistant_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/open-personal-ai/framework/internal/assistant"
)

func TestCockpitOverviewAndSafeLogViewer(t *testing.T) {
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer probeSrv.Close()

	logDir := t.TempDir()
	logContent := "line1 normal\nline2 secret-tok-999999 leaked\nline3 done\n"
	if err := os.WriteFile(filepath.Join(logDir, "assistant-core.log"), []byte(logContent), 0o600); err != nil {
		t.Fatal(err)
	}

	srv := assistant.NewServerWithOptions(
		assistant.NewMemoryStore(),
		assistant.NewMemoryLedger(),
		"admin-tok",
		map[string]assistant.DeviceIdentity{
			"user-tok":   {OwnerID: "phil", DeviceID: "win-pc", Role: "user"},
			"other-tok":  {OwnerID: "other", DeviceID: "other-pc", Role: "user"},
			"worker-tok": {OwnerID: "phil", DeviceID: "xps-worker", Role: "worker"},
		},
		nil,
	)
	srv.SetCockpit(assistant.CockpitConfig{
		Enabled:       true,
		LogDir:        logDir,
		ServiceProbes: map[string]string{"beszel": probeSrv.URL},
	}, "phil", []string{"secret-tok-999999"})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Worker and foreign-owner tokens must be rejected (403).
	for _, tok := range []string{"worker-tok", "other-tok"} {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/overview", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s GET /v1/cockpit/overview = %d, want 403", tok, resp.StatusCode)
		}
	}

	// 2. Owner token gets live service probe status.
	ovReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/overview", nil)
	ovReq.Header.Set("Authorization", "Bearer user-tok")
	ovResp, err := http.DefaultClient.Do(ovReq)
	if err != nil {
		t.Fatal(err)
	}
	var ov assistant.CockpitOverview
	if err := json.NewDecoder(ovResp.Body).Decode(&ov); err != nil {
		t.Fatal(err)
	}
	ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusOK || !ov.Enabled || len(ov.Services) < 2 {
		t.Fatalf("GET /v1/cockpit/overview = (%d, %+v)", ovResp.StatusCode, ov)
	}

	// 3. Disallowed log path traversal attempt must return 400.
	badReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/logs?service=../../etc/passwd", nil)
	badReq.Header.Set("Authorization", "Bearer user-tok")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("traversal log service = %d, want 400", badResp.StatusCode)
	}

	// 4. Valid log service returns tail with secrets scrubbed.
	okReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/cockpit/logs?service=assistant-core&lines=20", nil)
	okReq.Header.Set("Authorization", "Bearer user-tok")
	okResp, err := http.DefaultClient.Do(okReq)
	if err != nil {
		t.Fatal(err)
	}
	var tail assistant.CockpitLogTail
	if err := json.NewDecoder(okResp.Body).Decode(&tail); err != nil {
		t.Fatal(err)
	}
	okResp.Body.Close()
	joined := strings.Join(tail.Lines, "\n")
	if okResp.StatusCode != http.StatusOK || strings.Contains(joined, "secret-tok-999999") || !strings.Contains(joined, "[redacted]") {
		t.Fatalf("log tail redaction failed: (%d, %+v)", okResp.StatusCode, tail)
	}

	// 5. Non-loopback service probe URL, unsafe log_files traversal, and javascript: monitor_url must fail validation.
	if err := assistant.ValidateCockpitConfig(assistant.CockpitConfig{
		Enabled:       true,
		ServiceProbes: map[string]string{"external": "https://example.com"},
	}); err == nil {
		t.Fatal("expected non-loopback cockpit probe URL to fail validation")
	}
	if err := assistant.ValidateCockpitConfig(assistant.CockpitConfig{
		Enabled:  true,
		LogFiles: map[string]string{"evil": "../passwd"},
	}); err == nil {
		t.Fatal("expected traversal cockpit log_files entry to fail validation")
	}
	if err := assistant.ValidateCockpitConfig(assistant.CockpitConfig{
		Enabled:    true,
		MonitorURL: "javascript:alert(1)",
	}); err == nil {
		t.Fatal("expected javascript: monitor_url to fail validation")
	}
}
