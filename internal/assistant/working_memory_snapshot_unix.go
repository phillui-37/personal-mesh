//go:build !windows

package assistant

import "os"

func privateWorkingSnapshot(_ *os.File, info os.FileInfo) bool {
	return info.Mode().Perm() == 0600
}

func createWorkingSnapshot(dir string) (*os.File, error) {
	return os.CreateTemp(dir, ".working-memory-*")
}
