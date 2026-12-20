package tests

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/phillui-37/personal-mesh/internal/assistant"
	"github.com/phillui-37/personal-mesh/internal/companion"
	"github.com/phillui-37/personal-mesh/internal/edge"
	"github.com/phillui-37/personal-mesh/internal/hub"
	"github.com/phillui-37/personal-mesh/internal/logagent"
	"github.com/phillui-37/personal-mesh/pkg/contracts"
)

func TestPublishBundleInventory(t *testing.T) {
	for _, inventory := range []struct {
		glob, psVariable, bashVariable string
	}{
		{"spec/*.schema.json", "requiredSchemas", "required_schemas"},
		{"deploy/config/*.example.json", "requiredConfigs", "required_configs"},
	} {
		t.Run(inventory.bashVariable, func(t *testing.T) {
			paths, err := filepath.Glob(filepath.Join("..", inventory.glob))
			if err != nil || len(paths) == 0 {
				t.Fatalf("glob %s: %v, %v", inventory.glob, paths, err)
			}
			want := make([]string, 0, len(paths))
			for _, path := range paths {
				want = append(want, filepath.Base(path))
			}
			slices.Sort(want)
			for _, script := range []struct {
				name, declaration, entry string
			}{
				{"check-publish.ps1", `\$` + inventory.psVariable + ` = @\(`, `^'([a-z0-9.-]+)',?$`},
				{"check-publish.sh", inventory.bashVariable + `=\(`, `^([a-z0-9.-]+)$`},
			} {
				raw, err := os.ReadFile(filepath.Join("..", "scripts", script.name))
				if err != nil {
					t.Fatal(err)
				}
				source := strings.ReplaceAll(string(raw), "\r\n", "\n")
				blocks := regexp.MustCompile(`(?ms)^`+script.declaration+`\n(.*?)^\)$`).FindAllStringSubmatch(source, -1)
				if len(blocks) != 1 {
					t.Fatalf("%s: expected one inventory declaration, got %d", script.name, len(blocks))
				}
				entry := regexp.MustCompile(script.entry)
				var got []string
				for _, line := range strings.Split(strings.TrimSpace(blocks[0][1]), "\n") {
					match := entry.FindStringSubmatch(strings.TrimSpace(line))
					if match == nil {
						t.Fatalf("%s: invalid inventory entry %q", script.name, line)
					}
					got = append(got, match[1])
				}
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Errorf("%s inventory = %v, shipped files = %v", script.name, got, want)
				}
			}
		})
	}
}

func TestPublishGateRejectsMissingBundleFiles(t *testing.T) {
	const bundleName = "bundle[1]"
	source := os.DirFS("..")
	var requiredPaths []string
	for _, pattern := range []string{"spec/*.schema.json", "deploy/config/*.example.json"} {
		paths, err := fs.Glob(source, pattern)
		if err != nil || len(paths) == 0 {
			t.Fatalf("glob %s: %v, %v", pattern, paths, err)
		}
		requiredPaths = append(requiredPaths, paths...)
	}

	for _, gate := range []struct {
		shell string
		args  []string
	}{
		{"pwsh", []string{"-NoLogo", "-NoProfile", "-File", "scripts/check-publish.ps1", "-FrameworkDir"}},
		{"bash", []string{"--noprofile", "--norc", "scripts/check-publish.sh"}},
	} {
		t.Run(gate.shell, func(t *testing.T) {
			var shell string
			switch gate.shell {
			case "pwsh":
				path, err := exec.LookPath(gate.shell)
				if err != nil {
					t.Skipf("PowerShell unavailable: %v", err)
				}
				shell = path
				if out, err := exec.Command(shell, "-NoLogo", "-NoProfile", "-Command", "exit 0").CombinedOutput(); err != nil {
					t.Skipf("PowerShell unavailable: %v %s", err, out)
				}
			case "bash":
				// Probe inside Bash so the test uses the same PATH as the gate.
				probe := "command -v python3 || command -v jq || command -v node"
				path, failure, ok := findPOSIXBash(t.Context(), nil, probe)
				if !ok {
					t.Skipf("Bash with python3, jq, or node unavailable: %s", failure)
				}
				shell = path
			}
			bundle := filepath.Join(t.TempDir(), bundleName)
			if err := os.CopyFS(bundle, source); err != nil {
				t.Fatal(err)
			}
			gitDir := filepath.Join(bundle, ".git")
			if err := os.RemoveAll(gitDir); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(gitDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte("-----BEGIN "+"PRIVATE KEY-----\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			runGate := func() ([]byte, error) {
				cmd := exec.Command(shell, append(gate.args, "../"+bundleName)...)
				cmd.Dir = bundle
				return cmd.CombinedOutput()
			}
			if out, err := runGate(); err != nil || !strings.Contains(string(out), "0 violations") {
				t.Fatalf("clean bundle: %v\n%s", err, out)
			}
			for _, path := range requiredPaths {
				t.Run(path, func(t *testing.T) {
					original := filepath.Join(bundle, path)
					saved := filepath.Join(t.TempDir(), filepath.Base(path))
					if err := os.Rename(original, saved); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if err := os.Rename(saved, original); err != nil {
							t.Fatal(err)
						}
					})
					out, err := runGate()
					normalizedOut := regexp.MustCompile(`\r?\n\s*\|\s*`).ReplaceAllString(string(out), " ")
					var exitErr *exec.ExitError
					if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || !strings.Contains(normalizedOut, ": "+path) {
						t.Fatalf("gate should reject missing %s: %v\n%s", path, err, out)
					}
				})
			}
		})
	}
}

func TestDeployExampleConfigsMatchCanonicalStrictSchemas(t *testing.T) {
	for _, example := range []struct {
		kind     string
		validate func(string) error
	}{
		{"assistant", validateWith(assistant.LoadConfig)},
		{"hub", validateWith(hub.LoadConfig)},
		{"edge", validateWith(edge.LoadConfig)},
		{"companion", validateWith(companion.LoadConfig)},
		{"log-worker", validateWith(logagent.LoadConfig)},
	} {
		t.Run(example.kind, func(t *testing.T) {
			path := filepath.Join("..", "deploy", "config", example.kind+".example.json")
			if err := example.validate(path); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func validateWith[T any](load func(string) (T, error)) func(string) error {
	return func(path string) error {
		_, err := load(path)
		return err
	}
}

func TestDeployConfigLoadersRejectInvalidSettings(t *testing.T) {
	for _, test := range []struct {
		name, config, wantError string
		validate                func(string) error
	}{
		{"assistant", `{}`, "model_hub_url is required", validateWith(assistant.LoadConfig)},
		{"hub", `{"listen_addr":"0.0.0.0:14100"}`, "non-loopback", validateWith(hub.LoadConfig)},
		{"edge unknown guard field", `{"node_id":"example","guard":{"type":"file","file_path":"guard.json","max_age_mss":60000}}`, "unknown guard field", validateWith(edge.LoadConfig)},
		{"edge invalid freshness", `{"node_id":"example","guard":{"type":"file","file_path":"guard.json","max_future_skew_ms":5000}}`, "requires positive max_age_ms", validateWith(edge.LoadConfig)},
		{"companion", `{"server_url":"http://127.0.0.1:18080","owner_id":"example","device_id":"example","state_dir":"state","log_level":"invalid"}`, "unsupported log_level", validateWith(companion.LoadConfig)},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(test.config), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := test.validate(path); err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("wanted error containing %q, got %v", test.wantError, err)
			}
		})
	}
}

func TestEdgeExampleFileGuardFreshness(t *testing.T) {
	cfg, err := edge.LoadConfig(filepath.Join("..", "deploy", "config", "edge.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Guard.MaxAgeMs == nil || *cfg.Guard.MaxAgeMs != 60000 ||
		cfg.Guard.MaxFutureSkewMs == nil || *cfg.Guard.MaxFutureSkewMs != 5000 {
		t.Fatalf("expected the documented freshness limits, got %+v", cfg.Guard)
	}
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	cfg.Guard.FilePath = filepath.Join(t.TempDir(), "guard.json")
	guard, err := cfg.Guard.BuildGuardWithClock(func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name      string
		updatedAt time.Time
		state     contracts.GuardState
		reason    string
	}{
		{"missing", time.Time{}, contracts.GuardOffline, "guard_file_missing"},
		{"fresh", now.Add(-time.Second), contracts.GuardReady, ""},
		{"stale", now.Add(-61 * time.Second), contracts.GuardOffline, "guard_file_stale"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !test.updatedAt.IsZero() {
				payload, err := json.Marshal(struct {
					State     contracts.GuardState `json:"state"`
					UpdatedAt time.Time            `json:"updated_at"`
				}{contracts.GuardReady, test.updatedAt})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(cfg.Guard.FilePath, payload, 0o600); err != nil {
					t.Fatal(err)
				}
				// A fresh mtime makes the stale case depend on the JSON timestamp.
				if err := os.Chtimes(cfg.Guard.FilePath, now, now); err != nil {
					t.Fatal(err)
				}
			}
			status := guard.Status(t.Context())
			if status.State != test.state || status.Reason != test.reason {
				t.Fatalf("guard status = %+v, want %s with reason %q", status, test.state, test.reason)
			}
		})
	}
}
