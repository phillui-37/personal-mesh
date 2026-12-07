//go:build !windows

package assistant

import (
	"errors"
	"io"
	"os"
)

func createOwnerOnlyRuntimeSecretFile(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, ".runtime-secrets-*")
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o600); err != nil {
		name := f.Name()
		f.Close()
		os.Remove(name)
		return nil, err
	}
	return f, nil
}

func verifyOwnerOnlyRuntimeSecretFile(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return errors.New("unsafe runtime secret file permissions")
	}
	return nil
}

func readOwnerOnlyRuntimeSecretFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if err := verifyOwnerOnlyRuntimeSecretFile(f); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(f, 128<<10))
}
