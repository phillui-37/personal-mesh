package assistant

import (
	"testing"
	"time"
)

func TestWorkerAffinityStorePersistsAndNormalizesNode(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	st := NewWorkerAffinityStore(dir)
	if err := st.Set("github:example/repo#42", "macbook-pro", "github:example/repo#42", now); err != nil {
		t.Fatal(err)
	}
	aff, ok := st.Get("github:example/repo#42")
	if !ok {
		t.Fatal("expected affinity record")
	}
	if aff.NodeName != "mac" || aff.WorkerID != "macbook-pro" || aff.WorkspaceKey != "github-example-repo-42" {
		t.Fatalf("unexpected affinity: %+v", aff)
	}

	// Reload from disk.
	reloaded := NewWorkerAffinityStore(dir)
	aff2, ok := reloaded.Get("GITHUB:EXAMPLE/REPO#42")
	if !ok || aff2.NodeName != "mac" || aff2.WorkerID != "macbook-pro" {
		t.Fatalf("expected persisted affinity on reload, got ok=%v aff=%+v", ok, aff2)
	}

	cases := map[string]string{
		"xps-worker-1":    "xps",
		"macbook-pro":     "mac",
		"windows-desktop": "windows",
		"edge-node-2":     "edge",
	}
	for in, want := range cases {
		if got := NormalizeWorkerNode(in); got != want {
			t.Fatalf("NormalizeWorkerNode(%q) = %q, want %q", in, got, want)
		}
	}
}
