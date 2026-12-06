package assistant

import (
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

func TestWorkingMemoryWindowsRejectsSharedSnapshotACL(t *testing.T) {
	dir := t.TempDir()
	w := newTestWorkingMemory(t, dir)
	sig := workingSignal("thread")
	setWorking(t, w, sig, WorkingMemoryOp{Key: "pending_followup", Value: "Review the draft"})

	w = newTestWorkingMemory(t, dir)
	if !strings.Contains(w.notes(sig), "Review the draft") {
		t.Fatal("owner-only snapshot failed to reopen")
	}

	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;" + user.User.Sid.String() + ")(A;;FR;;;WD)")
	if err != nil {
		t.Fatal(err)
	}
	acl, _, err := sd.DACL()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "working-memory.json")
	if err := windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil); err != nil {
		t.Fatal(err)
	}
	w, err = NewWorkingMemory(dir, nil)
	if err == nil || w.notes(sig) != "" {
		t.Fatalf("shared snapshot ACL accepted: %v", err)
	}
}
