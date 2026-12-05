package tests

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestPublishSync(t *testing.T) {
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "bundle [1]")
	if err := os.MkdirAll(repo, 0o700); err != nil {
		t.Fatal(err)
	}
	// Ignore inherited Git state, identity, hooks, templates, and shell startup files.
	var env []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		name = strings.ToUpper(name)
		if strings.HasPrefix(name, "GIT_") || strings.HasPrefix(name, "BASH_FUNC_") {
			continue
		}
		switch name {
		case "BASH_ENV", "ENV", "CDPATH", "HOME", "XDG_CONFIG_HOME":
			continue
		}
		env = append(env, entry)
	}
	for _, dir := range []string{"home", "xdg"} {
		if err := os.Mkdir(filepath.Join(tmp, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	globalConfig := filepath.Join(tmp, "empty-config")
	if err := os.WriteFile(globalConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	env = append(env,
		"HOME="+filepath.Join(tmp, "home"),
		"XDG_CONFIG_HOME="+filepath.Join(tmp, "xdg"),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+globalConfig,
		"LC_ALL=C",
	)
	probe := "command -v git && command -v tar && (command -v python3 || command -v jq || command -v node)"
	bash, failure, ok := findPOSIXBash(t.Context(), env, probe)
	if !ok {
		t.Skipf("need Bash with Git, tar, and a JSON parser: %s", failure)
	}
	if runtime.GOOS == "windows" {
		// Ensure nested `bash` invocations (e.g. inside race-test scripts) resolve the
		// selected POSIX Bash rather than C:\Windows\System32\bash.exe.
		bashDir := filepath.Dir(bash)
		updated := false
		for i, entry := range env {
			name, val, hasEq := strings.Cut(entry, "=")
			if hasEq && strings.EqualFold(name, "PATH") {
				env[i] = name + "=" + bashDir + string(os.PathListSeparator) + val
				updated = true
				break
			}
		}
		if !updated {
			env = append(env, "PATH="+bashDir+string(os.PathListSeparator)+os.Getenv("PATH"))
		}
	}
	gitBin := ""
	if runtime.GOOS == "windows" {
		if p, err := exec.LookPath("git"); err == nil {
			gitBin = p
		}
	}
	run := func(args ...string) (string, error) {
		cmd := exec.CommandContext(t.Context(), bash, append([]string{"--noprofile", "--norc"}, args...)...)
		cmdEnv := env
		if runtime.GOOS == "windows" && len(args) > 0 && args[0] != "-c" {
			// Prevent MSYS2 from brace-expanding script arguments like "@{-1}" while
			// keeping default quote parsing for "-c" snippets containing escaped quotes.
			cmdEnv = append(slices.Clone(env), "MSYS=noglob")
		}
		cmd.Dir, cmd.Env = repo, cmdEnv
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	frameworkRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	out, indexErr := run("-c", `exec git -C "$1" ls-files -z -- .`, "git", frameworkRoot)
	if indexErr == nil {
		for _, path := range strings.Split(out, "\x00") {
			if path != "" {
				files = append(files, path)
			}
		}
		const testFile = "tests/publish_sync_test.go"
		if !slices.Contains(files, testFile) {
			files = append(files, testFile)
		}
	} else {
		// A standalone mount has no index. Keep source files and the committed attributes.
		err := filepath.WalkDir(frameworkRoot, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if path == frameworkRoot {
				return nil
			}
			name := entry.Name()
			if path == filepath.Join(frameworkRoot, "bin") ||
				(strings.HasPrefix(name, ".") && name != ".gitattributes") ||
				strings.HasSuffix(name, ".bak") || strings.HasSuffix(name, ".tmp") ||
				strings.HasSuffix(name, ".test") || strings.HasSuffix(name, ".exe") ||
				strings.HasSuffix(name, "~") {
				if entry.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			if entry.Type().IsRegular() {
				relative, err := filepath.Rel(frameworkRoot, path)
				if err != nil {
					return err
				}
				files = append(files, relative)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range files {
		src, dest := filepath.Join(frameworkRoot, path), filepath.Join(repo, "framework", path)
		info, err := os.Stat(src)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dest, data, info.Mode().Perm()); err != nil {
			t.Fatal(err)
		}
	}
	git := func(args ...string) string {
		t.Helper()
		// Pass all arguments verbatim, including empty values, braces (e.g. ^{tree}), and bracketed paths.
		if gitBin != "" {
			cmd := exec.CommandContext(t.Context(), gitBin, args...)
			cmd.Dir, cmd.Env = repo, env
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("git %q: %v\n%s", args, err, out)
			}
			return string(out)
		}
		out, err := run(append([]string{"-c", `exec git "$@"`, "git"}, args...)...)
		if err != nil {
			t.Fatalf("git %q: %v\n%s", args, err, out)
		}
		return out
	}
	assertSync := func(want string, fail bool, args ...string) {
		t.Helper()
		out, err := run(args...)
		if (err != nil) != fail || !strings.Contains(out, want) {
			t.Fatalf("publish-sync %q: wanted failure=%v and %q, got %v\n%s", args, fail, want, err, out)
		}
		if !fail && !strings.Contains(out, "0 violations") {
			t.Fatalf("missing successful publish gate result:\n%s", out)
		}
	}
	sync := func(want string, fail bool, args ...string) {
		t.Helper()
		assertSync(want, fail, append([]string{"framework/scripts/publish-sync.sh"}, args...)...)
	}
	assertNoPatches := func(dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if !os.IsNotExist(err) && (err != nil || len(entries) != 0) {
			t.Fatalf("expected no patches in %s, got %v: %v", dir, entries, err)
		}
	}
	write := func(path, content string) {
		t.Helper()
		path = filepath.Join(repo, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	commit := func(message string) {
		t.Helper()
		git("add", "--all")
		git("commit", "-m", message)
	}
	refs := func() string { return git("for-each-ref", "--format=%(refname) %(objectname)", "refs/heads/") }
	publish := func() string { return strings.TrimSpace(git("rev-parse", "--verify", "refs/heads/publish")) }
	assertRefs := func(want string) {
		t.Helper()
		if got := refs(); got != want {
			t.Fatalf("branch refs changed\nwant: %s\ngot: %s", want, got)
		}
	}

	const name, email = "Publish Fixture", "fixture@example.org"
	const leak = "framework/leak.txt"
	const marker = "-----BEGIN " + "PRIVATE KEY-----\n"
	git("init", "--initial-branch=main", "--template=")
	git("config", "user.name", name)
	git("config", "user.email", email)
	git("config", "core.autocrlf", "false")
	git("config", "commit.gpgsign", "false")
	for _, path := range []string{"docs/private-notes.md", "ops/deploy-private.sh", "secrets/token.txt"} {
		write(path, marker)
	}
	commit("Initial fixture")
	initialRefs := refs()
	sync("DRY-RUN ONLY", false)
	assertRefs(initialRefs)
	for _, branch := range []string{"", "../escape", "-bad", "bad..name", "@{-1}", "refs/heads/example", "HEAD", "bad branch"} {
		sync("invalid publish branch", true, "--apply", "--branch", branch)
		assertRefs(initialRefs)
	}

	const rejectedPatches = "../rejected patches"
	git("branch", "private")
	git("worktree", "add", "-b", "checked-out", "../other-worktree")
	git("symbolic-ref", "refs/heads/symbolic", "refs/heads/private")
	tree := strings.TrimSpace(git("rev-parse", "HEAD:framework"))
	unmarked := strings.TrimSpace(git("commit-tree", tree, "-m", "Unmarked orphan"))
	const markedMessage = "Marked fixture\n\nPublish-Subtree: framework"
	marked := strings.TrimSpace(git("commit-tree", tree, "-p", unmarked, "-m", markedMessage))
	git("branch", "unmarked-ancestor", marked)
	shallowTip := strings.TrimSpace(git("commit-tree", tree, "-p", "HEAD", "-m", markedMessage))
	git("branch", "shallow-target", shallowTip)
	left := strings.TrimSpace(git("commit-tree", tree, "-m", "Left\n\nPublish-Subtree: framework"))
	right := strings.TrimSpace(git("commit-tree", tree, "-m", "Right\n\nPublish-Subtree: framework"))
	merge := strings.TrimSpace(git("commit-tree", tree, "-p", left, "-p", right, "-m", markedMessage))
	git("branch", "merged-history", merge)
	privateRefs := refs()
	for _, tc := range []struct{ branch, want string }{
		{"main", "checked out in a worktree"},
		{"checked-out", "checked out in a worktree"},
		{"symbolic", "is a symbolic ref"},
		{"private", "disjoint from HEAD"},
		{"unmarked-ancestor", "does not have linear framework export lineage"},
		{"merged-history", "does not have linear framework export lineage"},
	} {
		sync(tc.want, true, "--apply", "--branch", tc.branch, "--patch-dir", rejectedPatches)
		assertRefs(privateRefs)
		assertNoPatches(filepath.Join(repo, rejectedPatches))
	}
	assertSync("lineage in a shallow repository", true, "-c", `
set -e
source_path="$(pwd -W 2>/dev/null || pwd -P)"
git clone --depth=1 --no-single-branch "file://${source_path}" ../shallow
cd ../shallow
git branch shallow-target origin/shallow-target
test "$(git rev-parse --is-shallow-repository)" = true
test "$(git rev-list --count shallow-target)" = 1
git config user.name "$1"
git config user.email "$2"
exec bash framework/scripts/publish-sync.sh --apply --branch shallow-target
`, "shallow-fixture", name, email)
	if got := strings.TrimSpace(git("symbolic-ref", "refs/heads/symbolic")); got != "refs/heads/private" {
		t.Fatalf("symbolic target changed: %q", got)
	}

	const gate = "framework/scripts/check-publish.sh"
	trustedGate, err := os.ReadFile(filepath.Join(repo, gate))
	if err != nil {
		t.Fatal(err)
	}
	write(gate, "#!/usr/bin/env bash\nexit 0\n")
	write(leak, marker)
	commit("Commit synthetic fixture marker and weakened checker")
	if err := os.Remove(filepath.Join(repo, leak)); err != nil {
		t.Fatal(err)
	}
	write(gate, string(trustedGate))
	secretRefs := refs()
	sync("leak.txt:1: potential secret", true)
	assertRefs(secretRefs)
	git("restore", "--", leak)
	const attributes = "framework/.gitattributes"
	originalAttributes, err := os.ReadFile(filepath.Join(repo, attributes))
	if err != nil {
		t.Fatal(err)
	}
	write(attributes, string(originalAttributes)+"\nleak.txt export-ignore\n")
	commit("Hide synthetic marker from archive")
	sync("committed path cannot be scanned as an archived regular file: leak.txt", true)
	git("restore", "--source=HEAD~2", "--staged", "--worktree", "--", attributes, leak)
	commit("Remove synthetic marker")

	for _, tc := range []struct{ path, content, want string }{
		{"leak.bin", marker, "leak.bin (extension)"},
		{"data.txt", "prefix\x00suffix", "data.txt (NUL bytes)"},
	} {
		path := "framework/" + tc.path
		write(path, tc.content)
		commit("Add disallowed file")
		if err := os.Remove(filepath.Join(repo, path)); err != nil {
			t.Fatal(err)
		}
		sync(tc.want, true)
		commit("Remove disallowed file")
	}

	cleanRefs := refs()
	write("framework/publish-fixture.txt", "Public fixture\n")
	sync("NOTE: framework/ has uncommitted local changes", false)
	sync("has uncommitted changes", true, "--apply")
	git("add", "--", "framework/publish-fixture.txt")
	sync("has uncommitted changes", true, "--apply")
	write("framework/publish-fixture.txt", "Updated public fixture\n")
	sync("has uncommitted changes", true, "--apply")
	assertRefs(cleanRefs)
	commit("Add public fixture")

	checkMissingIdentity := func() {
		t.Helper()
		before := refs()
		for _, config := range []struct{ key, value string }{
			{"user.name", name},
			{"user.email", email},
		} {
			git("config", "--unset", config.key)
			sync("configure non-empty git user.name and user.email", true, "--apply")
			assertRefs(before)
			git("config", config.key, config.value)
		}
	}
	checkMissingIdentity()

	const patchDir = "../patches [1]"
	const patchMessage = "Export fixture"
	const otherRepo = "../other.git"
	git("init", "--bare", "--template=", otherRepo)
	otherRefs := func() string { return git("-C", otherRepo, "for-each-ref") }
	otherBefore := otherRefs()
	otherURL := "file://" + filepath.ToSlash(filepath.Join(tmp, "other.git"))
	dotRewrite := "url." + otherURL + ".insteadOf"
	git("config", dotRewrite, ".")
	sync("Generated patch", false, "--apply", "--branch", "publish", "--patch-dir", patchDir, "--message", patchMessage)
	git("config", "--unset", dotRewrite)
	if got := otherRefs(); got != otherBefore {
		t.Fatalf("dot rewrite redirected the local publish: %q", got)
	}
	root := publish()
	if got := strings.TrimSpace(git("rev-list", "--parents", "-1", root)); got != root {
		t.Fatalf("wanted orphan publish commit, got %q", got)
	}
	if got := git("show", "-s", "--format=%(trailers:key=Signed-off-by)", root); strings.TrimSpace(got) != "Signed-off-by: "+name+" <"+email+">" {
		t.Fatalf("unexpected DCO trailer: %q", got)
	}
	if got, want := git("rev-parse", root+"^{tree}"), git("rev-parse", "HEAD:framework"); got != want {
		t.Fatalf("publish must contain exactly the framework tree: got %q, want %q", got, want)
	}
	patches, err := os.ReadDir(filepath.Join(repo, patchDir))
	if err != nil || len(patches) != 1 || !strings.HasSuffix(patches[0].Name(), ".patch") {
		t.Fatalf("expected a single patch, got %v: %v", patches, err)
	}
	splitNUL := func(s string) []string {
		return strings.Split(strings.TrimSuffix(s, "\x00"), "\x00")
	}
	wantPaths := splitNUL(git("ls-tree", "-rz", "--name-only", "HEAD:framework"))
	var patchPaths []string
	for _, stat := range splitNUL(git("apply", "--numstat", "-z", "--", patchDir+"/"+patches[0].Name())) {
		fields := strings.SplitN(stat, "\t", 3)
		if len(fields) != 3 {
			t.Fatalf("invalid patch numstat: %q", stat)
		}
		patchPaths = append(patchPaths, fields[2])
	}
	slices.Sort(wantPaths)
	slices.Sort(patchPaths)
	if !slices.Equal(patchPaths, wantPaths) {
		t.Fatalf("patch must contain exactly the framework paths\nwant: %q\ngot: %q", wantPaths, patchPaths)
	}

	if got := strings.TrimSpace(git("show", "-s", "--format=%(trailers:key=Publish-Subtree)", root)); got != "Publish-Subtree: framework" {
		t.Fatalf("unexpected publish lineage trailer: %q", got)
	}

	publishedRefs := refs()
	checkMissingIdentity()
	sync("No changes to publish", false, "--apply")
	assertRefs(publishedRefs)
	const recoveryDir = "../recovered patches"
	if err := os.Mkdir(filepath.Join(repo, recoveryDir), 0o700); err != nil {
		t.Fatal(err)
	}
	sync("Generated patch", false, "--apply", "--patch-dir", recoveryDir)
	sync("Patch already exists", false, "--apply", "--patch-dir", recoveryDir)
	assertRefs(publishedRefs)
	recovered, err := os.ReadDir(filepath.Join(repo, recoveryDir))
	if err != nil || len(recovered) != 1 || recovered[0].Name() != patches[0].Name() {
		t.Fatalf("expected exactly the recovered patch, got %v: %v", recovered, err)
	}
	wantPatch, err := os.ReadFile(filepath.Join(repo, patchDir, patches[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	gotPatch, err := os.ReadFile(filepath.Join(repo, recoveryDir, recovered[0].Name()))
	if err != nil || string(gotPatch) != string(wantPatch) {
		t.Fatalf("recovered patch differs from original: %v", err)
	}
	patchPath := filepath.Join(repo, patchDir, patches[0].Name())
	const conflictDir = "../patch conflicts"
	if err := os.Mkdir(filepath.Join(repo, conflictDir), 0o700); err != nil {
		t.Fatal(err)
	}
	conflict := filepath.Join(repo, conflictDir, patches[0].Name())
	assertRecoveryConflict := func() {
		t.Helper()
		sync("patch recovery conflict", true, "--apply", "--patch-dir", conflictDir)
		assertRefs(publishedRefs)
	}
	for _, content := range []string{"", "wrong patch bytes\n"} {
		if err := os.WriteFile(conflict, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		assertRecoveryConflict()
		info, err := os.Lstat(conflict)
		if err != nil || !info.Mode().IsRegular() {
			t.Fatalf("conflicting patch is no longer a regular file: %v", err)
		}
		if got, err := os.ReadFile(conflict); err != nil || string(got) != content {
			t.Fatalf("conflicting file changed: got %q, %v", got, err)
		}
	}
	if err := os.Remove(conflict); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(conflict, 0o700); err != nil {
		t.Fatal(err)
	}
	assertRecoveryConflict()
	info, err := os.Lstat(conflict)
	if err != nil || !info.IsDir() {
		t.Fatalf("conflicting patch is no longer a directory: %v", err)
	}
	if entries, err := os.ReadDir(conflict); err != nil || len(entries) != 0 {
		t.Fatalf("conflicting directory changed: %v, %v", entries, err)
	}
	if err := os.Remove(conflict); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(patchPath, conflict); err == nil {
		assertRecoveryConflict()
		if got, err := os.Readlink(conflict); err != nil || got != patchPath {
			t.Fatalf("conflicting symlink changed: got %q, %v", got, err)
		}
		if got, err := os.ReadFile(patchPath); err != nil || string(got) != string(wantPatch) {
			t.Fatalf("conflicting symlink's target changed: %v", err)
		}
	} else if runtime.GOOS == "windows" {
		t.Logf("Skipping symlink conflict check: %v", err)
	} else {
		t.Fatal(err)
	}

	write("framework/publish-fixture.txt", "Next public revision\n")
	sync("has uncommitted changes", true, "--apply")
	assertRefs(publishedRefs)
	commit("Update public fixture")
	originalPatch, err := os.ReadFile(patchPath)
	if err != nil {
		t.Fatal(err)
	}
	before := refs()
	sync("patch already exists", true, "--apply", "--patch-dir", patchDir, "--message", patchMessage)
	assertRefs(before)
	if current, err := os.ReadFile(patchPath); err != nil || string(current) != string(originalPatch) {
		t.Fatalf("existing patch changed: %v", err)
	}
	commonDir := strings.TrimRight(git("rev-parse", "--path-format=absolute", "--git-common-dir"), "\r\n")
	for _, kind := range []string{"insteadOf", "pushInsteadOf"} {
		rewrite := "url." + otherURL + "." + kind
		git("config", rewrite, commonDir)
		sync("cannot verify local push destination", true, "--apply", "--patch-dir", rejectedPatches)
		assertRefs(before)
		assertNoPatches(filepath.Join(repo, rejectedPatches))
		if got := otherRefs(); got != otherBefore {
			t.Fatalf("%s redirected the local publish: %q", kind, got)
		}
		git("config", "--unset", rewrite)
	}

	// Interleave a second publisher at source resolution, after the first read the absent target.
	const racePatches = "../race patches"
	assertSync("stale info", true, "-c", `
git() {
  if [[ "${3-}" == rev-parse && "${4-}" == --verify && "${5-}" == HEAD ]]; then
    command git -C "$2" update-ref refs/heads/race "$WINNER" || return
  fi
  command git "$@"
}
export -f git
export WINNER="$1"
exec bash framework/scripts/publish-sync.sh --apply --branch race --patch-dir "$2"
`, "publish-race", root, racePatches)
	if got := strings.TrimSpace(git("rev-parse", "--verify", "refs/heads/race")); got != root {
		t.Fatalf("competing publisher's ref changed: got %s, want %s", got, root)
	}
	assertNoPatches(filepath.Join(repo, racePatches))

	// Check out the existing target during the gate, after the initial worktree check.
	assertSync("checked out", true, "-c", `
git() {
  if [[ "${3-}" == archive ]]; then
    command git -C "$2" config receive.denyCurrentBranch ignore || return
    command git -C "$2" worktree add ../race-worktree race >&2 || return
  fi
  command git "$@"
}
export -f git
exec bash framework/scripts/publish-sync.sh --apply --branch race --patch-dir "$1"
`, "checkout-race", racePatches)
	if got := strings.TrimSpace(git("-C", "../race-worktree", "symbolic-ref", "HEAD")); got != "refs/heads/race" {
		t.Fatalf("worktree HEAD changed: %q", got)
	}
	if got := strings.TrimSpace(git("-C", "../race-worktree", "rev-parse", "HEAD")); got != root {
		t.Fatalf("checked-out target advanced: got %s, want %s", got, root)
	}
	assertNoPatches(filepath.Join(repo, racePatches))

	sync("Updated refs/heads/publish", false, "--apply")
	if next := publish(); next == root || strings.TrimSpace(git("rev-list", "--parents", "-1", next)) != next+" "+root {
		t.Fatalf("updated commit %s must have sole parent %s", next, root)
	}

	out, err = run("-c", `git init --object-format=sha256 --initial-branch=main --template= ../sha256`)
	if err != nil {
		if strings.Contains(out, "unknown option") && strings.Contains(out, "object-format") ||
			strings.Contains(out, "unsupported") && strings.Contains(out, "sha256") {
			t.Logf("Skipping SHA-256 first-publish check: %s", out)
			return
		}
		t.Fatalf("initializing SHA-256 repository: %v\n%s", err, out)
	}
	assertSync("Updated refs/heads/publish", false, "-c", `
set -e
cp -R framework ../sha256/
cd ../sha256
git config user.name "$1"
git config user.email "$2"
git config core.autocrlf false
git add framework
git commit -m "SHA-256 fixture"
bash framework/scripts/publish-sync.sh --apply
test "$(git rev-parse publish^{tree})" = "$(git rev-parse HEAD:framework)"
`, "sha256-fixture", name, email)
}
