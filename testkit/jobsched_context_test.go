package testkit

// Integration job-context regression: submission defaults, checkout isolation,
// repeat runs at one revision and explicit context ownership. No jobs are sent.

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	runnerPath := "deploy/jobsched/integration/run-integration.sh"
	repo.stage(runnerPath, []byte("#!/bin/sh\n# Old recipe ignores selection arguments.\nexit 0\n"))
	revision := repo.commit("Job context fixture\n\nCo-authored-by: Codex <noreply@openai.com>")
	scheduler := filepath.Join(parent, "scheduler stand-in")
	if err := WriteExecutable(scheduler, []byte("#!/bin/sh\nprintf '%s\\0' \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "deploy/jobsched/integration/make-context.sh")
	childEnv := HermeticGitEnv(os.Environ())
	run := func(args ...string) (string, error) {
		t.Helper()
		var stderr bytes.Buffer
		out, err := runJobschedIntegration(t.Context(), childEnv, &stderr, args...)
		if err != nil {
			t.Logf("bash failed: %v; stderr: %s", err, &stderr)
			return string(out) + stderr.String(), err
		}
		return string(out), err
	}
	// A newer helper can be invoked against an older checkout. Refuse a
	// selection based on the committed clone and remove the context it owns.
	oldContext := filepath.Join(parent, "old recipe context")
	for _, selection := range [][]string{
		{"--run", "TestSelected"}, {"--package", "./internal/llm"},
		{"--run", "TestSelected", "--package", "./internal/llm"},
	} {
		out, err := run(append([]string{script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot", "--context-dir", oldContext}, selection...)...)
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || !strings.Contains(out, "does not support test selection") {
			t.Errorf("old recipe selection %q: output %q, error %v; want refusal", selection, out, err)
		}
		if _, err := os.Lstat(oldContext); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("old recipe refusal retained context (stat error %v)", err)
		}
	}
	if _, err := run(script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot", "--context-dir", oldContext); err != nil {
		t.Fatalf("full integration on an old recipe must remain available: %v", err)
	}
	runner, err := os.ReadFile(filepath.Join(root, runnerPath))
	if err != nil {
		t.Fatal(err)
	}
	repo.stage(runnerPath, runner)
	revision = repo.commit("Selection-capable context fixture\n\nCo-authored-by: Codex <noreply@openai.com>")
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
		args := strings.Split(strings.TrimSuffix(argv, "\x00"), "\x00")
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
			"--name": "recall-integration-" + revision[:7],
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
	// Execute printed commands only against the argument-recording stand-in.
	// Shell syntax and newlines in a pattern must survive as one literal argv.
	pattern := "^Test(A|B)$/case with spaces;$(exit 91)\n'quoted'"
	for _, selection := range [][]string{
		{"--run", pattern},
		{"--package", "./internal/llm", "--package", "./test/acceptance"},
		{"--run", pattern, "--package", "./internal/llm", "--count", "3"},
	} {
		printed, err := run(append([]string{script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot"}, selection...)...)
		if err != nil {
			t.Fatalf("selection %q: %v", selection, err)
		}
		argv, err := run("-c", printed)
		if err != nil {
			t.Fatalf("selected printed command: %v", err)
		}
		args := strings.Split(strings.TrimSuffix(argv, "\x00"), "\x00")
		boundary := -1
		for i, arg := range args {
			if arg == "--" {
				boundary = i
				break
			}
		}
		want := append([]string{"bash", "/opt/gate/run-integration.sh"}, selection...)
		if boundary < 0 || !slices.Equal(args[boundary+1:], want) {
			t.Fatalf("selected runner argv = %q, want suffix %q", args, want)
		}
		if !strings.Contains(argv, "recall-integration-targeted-"+revision[:7]+"\x00") {
			t.Errorf("selected job has wrong name: %q", args)
		}
	}
	for _, selection := range invalidIntegrationSelections() {
		out, err := run(append([]string{script, repo.dir, scheduler, "C0EXAMPLE01", "--bot", "example-bot"}, selection...)...)
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 || !strings.Contains(out, "usage:") {
			t.Errorf("invalid selection %q: output %q, error %v; want usage exit 2", selection, out, err)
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

	for _, mode := range []string{"main", "linked", "explicit", "explicit-pattern", "symlink-scratch", "symlink-jobctx", "file-scratch", "file-jobctx"} {
		t.Run("cleanup-"+mode, func(t *testing.T) {
			explicitContext := strings.HasPrefix(mode, "explicit")
			base := t.TempDir()
			checkout := filepath.Join(base, "checkout with spaces")
			if mode == "linked" {
				repo.git("worktree", "add", "--quiet", "--detach", checkout, revision)
			} else if out, err := RunGit(base, "clone", "--quiet", "--", repo.dir, checkout); err != nil {
				t.Fatalf("clone: %s: %v", out, err)
			}
			if strings.HasPrefix(mode, "symlink-") || strings.HasPrefix(mode, "file-") {
				blocked := filepath.Join(base, ".scratch")
				if strings.HasSuffix(mode, "jobctx") {
					if err := os.Mkdir(blocked, 0o755); err != nil {
						t.Fatal(err)
					}
					blocked = filepath.Join(blocked, "jobctx")
				}
				protected := blocked
				if strings.HasPrefix(mode, "symlink-") {
					target := filepath.Join(base, "storage")
					if err := os.Mkdir(target, 0o755); err != nil {
						t.Fatal(err)
					}
					protected = filepath.Join(target, "keep")
					if err := os.Symlink(target, blocked); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(protected, wantMarker, 0o644); err != nil {
					t.Fatal(err)
				}
				before, err := os.ReadDir(base)
				if err != nil {
					t.Fatal(err)
				}
				var stderr bytes.Buffer
				out, err := runJobschedIntegration(t.Context(), childEnv, &stderr, script, checkout, scheduler, "C0EXAMPLE01", "--bot", "example-bot")
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || len(out) != 0 ||
					!strings.Contains(stderr.String(), "default context parent") || !strings.Contains(stderr.String(), "--context-dir") {
					t.Errorf("unsafe parent: stdout %q, stderr %q, error %v; want actionable refusal before creation", out, &stderr, err)
				}
				if got, err := os.ReadFile(protected); err != nil || !bytes.Equal(got, wantMarker) {
					t.Errorf("preparation changed protected data: %v", err)
				}
				after, err := os.ReadDir(base)
				if err != nil || len(after) != len(before) {
					t.Errorf("refused preparation created entries beside checkout: %v", err)
				}
				if strings.HasPrefix(mode, "symlink-") {
					target := filepath.Dir(protected)
					if got, err := os.Readlink(blocked); err != nil || got != target {
						t.Errorf("preparation changed parent symlink: %q, %v", got, err)
					}
					entries, err := os.ReadDir(target)
					if err != nil || len(entries) != 1 || entries[0].Name() != "keep" {
						t.Errorf("preparation created entries in symlink target: %v", err)
					}
				}
				return
			}
			prepare := func() (string, string) {
				t.Helper()
				args := []string{script, checkout, scheduler, "C0EXAMPLE01", "--bot", "example-bot"}
				if explicitContext {
					name := "chosen context"
					if mode == "explicit-pattern" {
						name = "recall-jobctx-integration-abcdef0-ABC123"
					}
					args = append(args, "--context-dir", filepath.Join(base, ".scratch", "jobctx", name))
				}
				var stderr bytes.Buffer
				printed, err := runJobschedIntegration(t.Context(), childEnv, &stderr, args...)
				if err != nil {
					t.Fatalf("prepare: %s: %v", &stderr, err)
				}
				argv, err := run("-c", string(printed))
				if err != nil {
					t.Fatal(err)
				}
				context := strings.Split(argv, "\x00")[2]
				const prefix = "make-context.sh: cleanup once the job has started: "
				_, cleanup, found := strings.Cut(stderr.String(), prefix)
				if !found || !strings.Contains(cleanup, "--cleanup") {
					t.Fatalf("missing single-command cleanup instruction: %s", &stderr)
				}
				if _, err := os.Stat(filepath.Join(context, "fixture.txt")); err != nil {
					t.Fatalf("context must survive preparation until the job starts: %v", err)
				}
				return context, strings.TrimSpace(cleanup)
			}
			context, cleanup := prepare()
			// A familiar name alone, or a symlink to a real context, grants no ownership.
			fake := filepath.Join(base, "recall-jobctx-integration-abcdef0-ABC123")
			if err := os.Mkdir(fake, 0o755); err != nil {
				t.Fatal(err)
			}
			link := filepath.Join(base, "context link")
			if err := os.Symlink(context, link); err != nil {
				t.Fatal(err)
			}
			for _, rejected := range []string{checkout, fake, link, link + "/", context + "/.."} {
				if _, err := run(script, "--cleanup", rejected); err == nil {
					t.Errorf("cleanup accepted unowned path %q", rejected)
				}
				if _, err := os.Lstat(rejected); err != nil {
					t.Errorf("cleanup changed refused path %q: %v", rejected, err)
				}
			}
			var otherContext, otherCleanup string
			if !explicitContext {
				moved := filepath.Join(base, filepath.Base(context))
				if err := os.Rename(context, moved); err != nil {
					t.Fatal(err)
				}
				if _, err := run(script, "--cleanup", moved); err == nil {
					t.Fatal("cleanup accepted a default context outside scratch/jobctx")
				}
				if err := os.Rename(moved, context); err != nil {
					t.Fatalf("refused cleanup changed context: %v", err)
				}
				otherContext, otherCleanup = prepare()
			}
			if _, err := run("-c", cleanup); err != nil {
				t.Fatalf("printed cleanup: %v", err)
			}
			if _, err := os.Lstat(context); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("cleanup left context: %v", err)
			}
			if !explicitContext {
				if _, err := os.Stat(filepath.Join(otherContext, "fixture.txt")); err != nil {
					t.Fatalf("cleanup removed retained context: %v", err)
				}
				// Unrelated scratch content must survive removal of the last context.
				keep := filepath.Join(base, ".scratch", "keep")
				if err := os.WriteFile(keep, wantMarker, 0o644); err != nil {
					t.Fatal(err)
				}
				if _, err := run("-c", otherCleanup); err != nil {
					t.Fatal(err)
				}
				if got, err := os.ReadFile(keep); err != nil || !bytes.Equal(got, wantMarker) {
					t.Fatalf("cleanup changed unrelated scratch data: %v", err)
				}
				if err := os.Remove(keep); err != nil {
					t.Fatal(err)
				}
				_, cleanup = prepare()
				if _, err := run("-c", cleanup); err != nil {
					t.Fatal(err)
				}
			}
			for _, path := range []string{filepath.Join(base, ".scratch", "jobctx"), filepath.Join(base, ".scratch")} {
				_, err := os.Stat(path)
				if explicitContext && err != nil {
					t.Errorf("explicit cleanup pruned caller's parent %q: %v", path, err)
				} else if !explicitContext && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("default cleanup left empty parent %q: %v", path, err)
				}
			}
			if _, err := os.Stat(checkout); err != nil {
				t.Fatalf("cleanup climbed past scratch parents: %v", err)
			}
		})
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
	for _, existingScratch := range []bool{false, true} {
		base := t.TempDir()
		checkout := filepath.Join(base, "linked checkout")
		repo.git("worktree", "add", "--quiet", "--detach", checkout, revision)
		scratch := filepath.Join(base, ".scratch")
		if existingScratch {
			if err := os.Mkdir(scratch, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		_, err := run(script, checkout, scheduler, "C0EXAMPLE01", "--bot", "example-bot")
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 23 {
			t.Fatalf("fresh preparation failure: %v, want exit 23", err)
		}
		if _, err := os.Stat(filepath.Join(scratch, "jobctx")); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("failed preparation left newly created jobctx: %v", err)
		}
		_, err = os.Stat(scratch)
		if existingScratch && err != nil {
			t.Errorf("failed preparation removed pre-existing scratch: %v", err)
		} else if !existingScratch && !errors.Is(err, os.ErrNotExist) {
			t.Errorf("failed preparation left newly created scratch: %v", err)
		}
	}
	// Allocation can fail after creating parents but before claiming a context.
	if err := WriteExecutable(filepath.Join(bin, "mktemp"), []byte("#!/bin/sh\nexit 24\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	checkout := filepath.Join(base, "checkout")
	repo.git("worktree", "add", "--quiet", "--detach", checkout, revision)
	_, err = run(script, checkout, scheduler, "C0EXAMPLE01", "--bot", "example-bot")
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 24 {
		t.Fatalf("allocation failure: %v, want exit 24", err)
	}
	if _, err := os.Stat(filepath.Join(base, ".scratch")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("failed allocation left newly created parents: %v", err)
	}
}
