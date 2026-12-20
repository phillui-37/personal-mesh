package assistant

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRoutineConfigStrict(t *testing.T) {
	for _, tc := range []struct {
		consumers string
		valid     bool
	}{
		{`{}`, true},
		{`{"routine_dagu_token_env":"DAGU_ROUTINE_TOKEN","routine_allowed_dags":["health-check"]}`, true},
		{`{"routine_allowed_dags":[]}`, true},
		{`{"routine_allowed_dags":null}`, false},
		{`{"routine_allowed_dags":[""]}`, false},
		{`{"routine_allowed_dags":["*"]}`, false},
		{`{"routine_allowed_dags":"health-check"}`, false},
		{`{"routine_allowed_dag":["health-check"]}`, false},
	} {
		t.Run(tc.consumers, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			body := `{"model_hub_url":"http://127.0.0.1:14000","consumers":` + tc.consumers + "}"
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if (err == nil) != tc.valid {
				t.Fatalf("LoadConfig error = %v, want valid = %v", err, tc.valid)
			}
			if tc.valid && (cfg.Consumers.RoutineAllowedDAGs == nil) != (tc.consumers == "{}") {
				t.Fatal("must distinguish omitted allowlist from explicit deny-all")
			}
		})
	}
}
