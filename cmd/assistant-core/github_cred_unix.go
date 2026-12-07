//go:build !windows

package main

import (
	"errors"
	"io"
	"os"
)

func createOwnerOnlyCredentialFile(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, ".github-credential-*")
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

func verifyOwnerOnlyCredentialFile(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return errors.New("unsafe github credential permissions")
	}
	return nil
}

func readOwnerOnlyCredentialFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if err := verifyOwnerOnlyCredentialFile(f); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(f, 8192))
}
