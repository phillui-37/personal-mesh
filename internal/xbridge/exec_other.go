//go:build !windows

package xbridge

import "os/exec"

func configureCommand(_ *exec.Cmd) {}
