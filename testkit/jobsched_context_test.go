package testkit

// Integration job-context regression: submission defaults, checkout isolation,
// repeat runs at one revision and explicit context ownership. No jobs are sent.

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobschedIntegrationContext(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	repo := &hostNeutralRepo{t: t, dir: filepath.Join(parent, "checkout with spaces")}
	if err := os.Mkdir(repo.dir, 0o755); err != nil {
		t.Fatal(err)
	}
	repo.git("init", "-q")
	repo.stage("fixture.txt", []byte("committed fixture\n"))
	revision := repo.commit("Job context fixture\n\nCo-authored-by: Codex <noreply@openai.com>")
	scheduler := filepath.Join(parent, "scheduler stand-in")
	if err := WriteExecutable(scheduler, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "deploy/jobsched/integration/make-context.sh")
	childEnv := HermeticGitEnv(os.Environ())
	run := func(args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "bash", args...)
		cmd.Env = childEnv
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Logf("bash failed: %v; stderr: %s", err, &stderr)
			return string(out) + stderr.String(), err
		}
		return string(out), err
	}
	// Reject missing bot before creating either a default or explicit context.
	explicit := filepath.Join(parent, "explicit context")
	for _, extra := range [][]string{nil, {"--context-dir", explicit}} {
		out, err := run(append([]string{script, repo.dir, scheduler, "C0EXAMPLE01"}, extra...)...)
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
			t.Errorf("missing bot: exit = %v, want exit 2", err)
		}
		if !strings.Contains(out, "usage:") || !strings.Contains(out, "scheduler needs a bot") {
			t.Errorf("missing bot must explain usage and scheduler requirement: %q", out)
		}
		for _, path := range []string{filepath.Join(parent, ".scratch"), filepath.Join(repo.dir, ".scratch"), explicit} {
			if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("missing bot created %s (stat error %v)", path, err)
			}
		}
	}
	previous := ""
	for range 2 {
		printed, err := run(script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot")
		if err != nil {
			t.Errorf("creating another context at the same revision: %v", err)
			continue
		}
		argv, err := run("-c", printed)
		if err != nil {
			t.Fatalf("printed command is not runnable: %v", err)
		}
		args := strings.Split(strings.TrimSuffix(argv, "\n"), "\n")
		if args[0] != "submit" {
			t.Fatalf("command = %q, want submit", args)
		}
		flags := map[string]string{}
		for i := 1; i+1 < len(args); i += 2 {
			flags[args[i]] = args[i+1]
		}
		for key, want := range map[string]string{
			"--cpus": "4", "--bot": "example-bot", "--notify": "all",
			"--channel": "C0EXAMPLE01", "--dockerfile": "deploy/jobsched/integration/Dockerfile",
			"--network": "off", "--memory": "16g", "--timeout": "2h",
		} {
			if flags[key] != want {
				t.Errorf("%s = %q, want %q", key, flags[key], want)
			}
		}
		context := flags["--context"]
		if context == "" {
			t.Fatal("printed command has no context")
		}
		rel, err := filepath.Rel(repo.dir, context)
		if err != nil || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			t.Errorf("context %q must be outside checkout %q (rel %q, error %v)", context, repo.dir, rel, err)
		}
		if context == previous {
			t.Errorf("second run reused context %q", context)
		}
		previous = context
		for _, check := range []struct {
			args []string
			want string
		}{
			{[]string{"rev-parse", "HEAD"}, revision},
			{[]string{"remote"}, ""},
		} {
			out, err := RunGit(context, check.args...)
			if err != nil || strings.TrimSpace(string(out)) != check.want {
				t.Errorf("context git %v = %q, %v; want %q", check.args, out, err, check.want)
			}
		}
		if status := repo.git("status", "--porcelain"); status != "" {
			t.Errorf("context creation dirtied checkout: %s", status)
		}
	}
	// An explicitly named context stays available, but cannot be overwritten.
	if _, err := run(script, repo.dir, scheduler, "C0EXAMPLE01", "--context-dir", explicit, "--bot", "example-bot"); err != nil {
		t.Fatalf("explicit context: %v", err)
	}
	if _, err := run(script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot", "--context-dir", explicit); err == nil {
		t.Error("existing explicit context was accepted")
	}
	if out, err := RunGit(explicit, "rev-parse", "HEAD"); err != nil || strings.TrimSpace(string(out)) != revision {
		t.Errorf("existing explicit context changed: %q, %v", out, err)
	}
	// Creating a missing parent can make a previously unresolved path exist.
	existing := filepath.Join(parent, "existing")
	if err := os.Mkdir(existing, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(existing, "marker")
	wantMarker := []byte("pre-existing data\x00\xff\n")
	if err := os.WriteFile(marker, wantMarker, 0o644); err != nil {
		t.Fatal(err)
	}
	// Do not filepath.Join this path: it would remove the missing component.
	unresolved := parent + "/missing/../existing"
	if _, err := run(script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot", "--context-dir", unresolved); err == nil {
		t.Error("pre-existing context through missing parent was accepted")
	}
	if got, err := os.ReadFile(marker); err != nil || !bytes.Equal(got, wantMarker) {
		t.Errorf("pre-existing marker changed: got %q, error %v; want %q", got, err, wantMarker)
	}

	// A failed preparation still removes the context that this run owns.
	git, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(parent, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := WriteExecutable(filepath.Join(bin, "git"), []byte("#!/bin/sh\nif [ \"$1\" = clone ]; then exit 23; fi\nexec \"$TEST_REAL_GIT\" \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	childEnv = append(childEnv, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "TEST_REAL_GIT="+git)
	contextParent := filepath.Join(parent, ".scratch", "jobctx")
	before, err := os.ReadDir(contextParent)
	if err != nil {
		t.Fatal(err)
	}
	failed := filepath.Join(parent, "failed context")
	for _, extra := range [][]string{nil, {"--context-dir", failed}} {
		_, err := run(append([]string{script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot"}, extra...)...)
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 23 {
			t.Errorf("failed preparation: exit = %v, want exit 23", err)
		}
		if _, err := os.Lstat(failed); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("failed preparation retained explicit context (stat error %v)", err)
		}
		after, err := os.ReadDir(contextParent)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != len(before) {
			t.Errorf("failed preparation changed retained context count: got %d, want %d", len(after), len(before))
		}
	}
}
