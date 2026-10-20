package testkit

import (
	"context"
	"go/version"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Bug b.an2: an install starting with Go 1.26.1 must select a toolchain
// that stamps linked worktrees. The install fixture's independent go.mod
// and GOTOOLCHAIN=local cannot exercise the repository's recommendation.
func TestInstallToolchainUpgradesLegacyDefault(t *testing.T) {
	t.Parallel()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	goMod, err := os.ReadFile(filepath.Join(moduleRoot(t), "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), goMod, 0o644); err != nil {
		t.Fatal(err)
	}
	binDir := filepath.Join(dir, "bin")
	tmpDir := filepath.Join(dir, "tmp")
	for _, path := range []string{binDir, tmpDir} {
		if err := os.Mkdir(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// The real Go launcher reads go.mod and chooses a toolchain. Only its
	// env query is replaced: no alternate SDK, build or network is needed.
	// Supplying an explicit legacy default also exercises an upgrade when
	// the test itself runs under a newer toolchain.
	for _, toolchain := range []string{"go1.26.1", "go1.27.1"} {
		script := "#!/bin/sh\nset -eu\ntest \"$#\" -eq 2\ntest \"$1\" = env\ntest \"$2\" = GOVERSION\nprintf '%s\\n' " + toolchain + "\n"
		if err := WriteExecutable(filepath.Join(binDir, toolchain), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, goBin, "env", "GOVERSION")
	cmd.Dir = dir
	cmd.Env = []string{
		"PATH=" + binDir,
		"HOME=" + dir,
		"TMPDIR=" + tmpDir,
		"GOENV=off",
		"GOFLAGS=",
		"GOWORK=off",
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOTELEMETRY=off",
		"GOTOOLCHAIN=go1.26.1+path",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("select install toolchain: %v\n%s", err, out)
	}
	selected := strings.TrimSpace(string(out))
	if !version.IsValid(selected) || version.Compare(selected, "go1.27.1") < 0 {
		t.Fatalf("install selected %q from a Go 1.26.1 default; need Go 1.27.1 or later for worktree VCS stamps (b.an2)", selected)
	}
}
