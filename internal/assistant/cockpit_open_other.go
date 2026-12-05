//go:build !linux

package assistant

import (
	"errors"
	"os"
)

func openLogFileNoFollow(resolvedDir, fileName string) (*os.File, error) {
	root, err := os.OpenRoot(resolvedDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if info, err := root.Lstat(fileName); err != nil {
		return nil, err
	} else if !info.Mode().IsRegular() {
		return nil, errors.New("log target must be a regular file")
	}
	return root.Open(fileName)
}
