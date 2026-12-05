package tests

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

func pathFromEnv(env []string) string {
	if env == nil {
		return os.Getenv("PATH")
	}
	for _, entry := range env {
		name, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if (runtime.GOOS == "windows" && strings.EqualFold(name, "PATH")) || name == "PATH" {
			return value
		}
	}
	return os.Getenv("PATH")
}

func isWindowsWSLLauncher(normalizedPath string) bool {
	if runtime.GOOS != "windows" {
		return false
	}
	return strings.HasSuffix(normalizedPath, `\system32\bash.exe`) ||
		strings.HasSuffix(normalizedPath, `\windowsapps\bash.exe`)
}

func findPOSIXBash(ctx context.Context, env []string, probe string) (string, string, bool) {
	names := []string{"bash"}
	if runtime.GOOS == "windows" {
		names = []string{"bash.exe", "bash"}
	}
	var candidates []string
	for _, dir := range filepath.SplitList(pathFromEnv(env)) {
		if dir == "" {
			continue
		}
		for _, name := range names {
			candidates = append(candidates, filepath.Join(dir, name))
		}
	}
	lastFailure := "bash not found on PATH"
	if runtime.GOOS == "windows" {
		// On Windows, PATH often hits the WSL launcher or a shim that alters quotes;
		// derive Git for Windows' real usr/bin/bash.exe directly from `git --exec-path`.
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		out, err := exec.CommandContext(probeCtx, "git", "--exec-path").Output()
		cancel()
		if err == nil {
			execPath := strings.TrimSpace(string(out))
			for dir := execPath; dir != "" && dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
				for _, rel := range []string{
					filepath.Join("usr", "bin", "bash.exe"),
					filepath.Join("bin", "bash.exe"),
				} {
					candidates = append(candidates, filepath.Join(dir, rel))
				}
			}
		}
	}
	if path, err := exec.LookPath("bash"); err == nil {
		candidates = append(candidates, path)
	}

	probeScript := `test x$1 = xa && test x$2 = xb`
	if strings.TrimSpace(probe) != "" {
		probeScript += ` && (` + probe + `)`
	}

	seen := make(map[string]bool)
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return "", fmt.Sprintf("context cancelled while locating bash: %v", err), false
		}
		path, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		key := path
		if resolved, err := filepath.EvalSymlinks(path); err == nil {
			key = resolved
		}
		if runtime.GOOS == "windows" {
			key = strings.ToLower(key)
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		if runtime.GOOS == "windows" && (isWindowsWSLLauncher(strings.ToLower(path)) || isWindowsWSLLauncher(key)) {
			lastFailure = fmt.Sprintf("skipped WSL bash launcher %s", path)
			continue
		}

		probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		cmd := exec.CommandContext(probeCtx, path, "--noprofile", "--norc",
			"-c", probeScript, "_", "a", "b")
		if cmd.Err != nil {
			cancel()
			continue
		}
		cmd.Env = env
		cmd.WaitDelay = time.Second
		out, err := cmd.CombinedOutput()
		cancel()
		if err == nil {
			return path, "", true
		}
		lastFailure = fmt.Sprintf("%s: %v\n%s", path, err, out)
	}
	return "", lastFailure, false
}
