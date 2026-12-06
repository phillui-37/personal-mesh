//go:build !windows

package assistant

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWorkingMemoryRejectsSharedSnapshotMode(t *testing.T) {
	dir := t.TempDir()
	w := newTestWorkingMemory(t, dir)
	sig := workingSignal("thread")
	setWorking(t, w, sig, WorkingMemoryOp{Key: "pending_followup", Value: "Review the draft"})
	path := filepath.Join(dir, "working-memory.json")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("snapshot permissions = %o", info.Mode().Perm())
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	w, err = NewWorkingMemory(dir, nil)
	if err == nil || w.notes(sig) != "" {
		t.Fatalf("shared snapshot mode accepted: %v", err)
	}
}
