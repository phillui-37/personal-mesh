//go:build linux

package assistant

import (
	"fmt"
	"os"
	"syscall"
)

// openLogFileNoFollow atomically opens fileName relative to a verified non-symlink directory
// descriptor using openat(O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC), preventing in-directory symlink
// swaps from exposing sibling files.
func openLogFileNoFollow(resolvedDir, fileName string) (*os.File, error) {
	dirFD, err := syscall.Open(resolvedDir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open log directory: %w", err)
	}
	defer syscall.Close(dirFD)

	fd, err := syscall.Openat(dirFD, fileName, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), fileName), nil
}
