package main

// CLI wiring of `recall supervise run | stop | restart <child>`, driven in-process through Execute.
//
// Covers the command tree and argument handling: `supervise` in root help
// with exactly its three actions; the restart child-name and argument
// refusals; an unknown action; the --state-dir refusal on every action;
// `restart <child>` with no supervisor for each supervised child; `stop` with no supervisor; and every
// `run` refusal that returns before a child could be launched (config
// refusal, lock held, stop marker set). Each refusal asserts its exact
// operator line, exit code, that nothing was started (no control record,
// no state directory) and which rejections reach the invocation log.
//
// Not here:
//   - supervision itself (launch, adoption, backoff, stop of live
//     children, restart of a live serve): process tests in
//     internal/supervise, against the fake child;
//   - the per-class wording of supervisor config refusals: the config
//     loader's tests iterate testkit.SupervisorConfigRefusalCases. Here
//     two representative variants check only that `run` prints the
//     loader's line verbatim and alone;
//   - MCP absence: internal/mcp/toolset_test.go pins the exact tool list.
//
// Safety: no test here lets `supervise run` reach a launch. The lock-held
// and stop-marker cases also make serve.state_dir a regular file, so if
// Run ever stopped refusing at the lock or marker it would fail resolving
// the state directory instead of launching a child. As a backstop,
// isolateSupervise shadows nvidia-smi on PATH with a tripwire that fails
// the test if called (guardNvidiaSMI), so the real binary is never run.

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// superviseEnv is one test's isolated environment: the control directory
// isolate's XDG_STATE_HOME resolves to, and a RECALL_STATE_DIR that does
// not exist yet (the default state directory, where the invocation log
// would land).
type superviseEnv struct {
	controlDir string
	stateDir   string
}

// isolateSupervise runs isolate and points RECALL_STATE_DIR at a
// test-owned path that is not created, so a test can tell whether any
// state directory was created.
func isolateSupervise(t *testing.T) superviseEnv {
	t.Helper()
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "recall-state")
	t.Setenv(config.StateDirEnvVar, stateDir)
	controlDir, err := config.SupervisorControlDir()
	if err != nil {
		t.Fatalf("resolve control dir: %v", err)
	}
	if want := config.SupervisorControlDirIn(os.Getenv(config.StateHomeEnvVar)); controlDir != want {
		t.Fatalf("control dir %q is not under isolate's XDG_STATE_HOME (%q)", controlDir, want)
	}
	t.Setenv("PATH", testkit.UnavailableSystemdPath(t, os.Getenv("PATH")))
	guardNvidiaSMI(t)
	return superviseEnv{controlDir: controlDir, stateDir: stateDir}
}

// guardNvidiaSMI puts a test-owned tripwire named nvidia-smi first on
// PATH. This test binary is not a hook build (no NvidiaSMILinkSymbol), so
// `supervise run` wires supervise.NvidiaSMIDeviceResolver(), which finds
// nvidia-smi through PATH at each embedder launch. Should any in-process
// run ever get that far, it runs the tripwire, never the real binary: the
// tripwire records the call and exits non-zero (refusing the launch), and
// the test fails at cleanup.
func guardNvidiaSMI(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	marker := filepath.Join(dir, "called")
	script := "#!/bin/sh\necho \"$@\" >> '" + marker + "'\nexit 97\n"
	if err := testkit.WriteExecutable(filepath.Join(dir, supervise.NvidiaSMIName), []byte(script), 0o755); err != nil {
		t.Fatalf("write nvidia-smi tripwire: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Cleanup(func() {
		if data, err := os.ReadFile(marker); err == nil {
			t.Errorf("in-process supervise run reached nvidia-smi (tripwire called with %q); this test binary has no stand-in and must never launch the embedder", data)
		}
	})
}

// TestSupervise_NvidiaSMIGuardShadowsRealBinary pins the guard: this test
// binary resolves nvidia-smi by name, and under isolateSupervise that name
// resolves to the tripwire.
func TestSupervise_NvidiaSMIGuardShadowsRealBinary(t *testing.T) {
	isolateSupervise(t)
	if got := supervise.NvidiaSMIProgram(); got != supervise.NvidiaSMIName {
		t.Fatalf("NvidiaSMIProgram() = %q, want %q (cmd/recall tests are not a hook build)", got, supervise.NvidiaSMIName)
	}
	path, err := exec.LookPath(supervise.NvidiaSMIName)
	if err != nil {
		t.Fatalf("LookPath(%s): %v", supervise.NvidiaSMIName, err)
	}
	pathDirs := filepath.SplitList(os.Getenv("PATH"))
	if want := filepath.Join(pathDirs[0], supervise.NvidiaSMIName); path != want {
		t.Fatalf("nvidia-smi resolves to %q, want the tripwire %q", path, want)
	}
}

// assertAbsent fails unless path does not exist.
func assertAbsent(t *testing.T, what, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s %s exists (Lstat err=%v), want absent", what, path, err)
	}
}

// assertNothingStarted fails if the command created the control directory
// or the default state directory.
func (e superviseEnv) assertNothingStarted(t *testing.T) {
	t.Helper()
	assertAbsent(t, "control directory", e.controlDir)
	assertAbsent(t, "state directory", e.stateDir)
}

// invocationRows reads the invocation log in the default state directory.
func (e superviseEnv) invocationRows(t *testing.T) []testkit.InvocationLogEntry {
	t.Helper()
	rows, err := testkit.ReadInvocationLogStateDir(context.Background(), e.stateDir)
	if err != nil {
		t.Fatalf("read invocation log: %v", err)
	}
	return rows
}

// superviseUsageLines opens the supervise group's usage block.
const superviseUsageLines = "Usage:\n  recall supervise [flags]\n  recall supervise [command]\n"

// availableCommands returns the command names in a help text's
// "Available Commands:" block.
func availableCommands(t *testing.T, help string) []string {
	t.Helper()
	_, block, ok := strings.Cut(help, "Available Commands:\n")
	if !ok {
		t.Fatalf("no Available Commands block in:\n%s", help)
	}
	var names []string
	for _, line := range strings.Split(block, "\n") {
		if strings.TrimSpace(line) == "" {
			break
		}
		names = append(names, strings.Fields(line)[0])
	}
	return names
}

func TestSupervise_RootHelpListsSupervise(t *testing.T) {
	isolateSupervise(t)

	code, stdout, stderr := run(t, "--help")
	if code != 0 || stderr != "" {
		t.Fatalf("recall --help: exit %d, stderr %q", code, stderr)
	}
	names := availableCommands(t, stdout)
	found := false
	for _, n := range names {
		if n == "supervise" {
			found = true
		}
	}
	if !found {
		t.Fatalf("root help commands %v: missing supervise", names)
	}
}

func TestSupervise_GroupHelpListsExactlyItsThreeActions(t *testing.T) {
	want := []string{"restart", "run", "stop"}
	for _, args := range [][]string{
		{"supervise"},
		{"supervise", "--help"},
		{"help", "supervise"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			env := isolateSupervise(t)

			code, stdout, stderr := run(t, args...)
			if code != 0 || stderr != "" {
				t.Fatalf("exit %d, stderr %q", code, stderr)
			}
			got := availableCommands(t, stdout)
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Fatalf("supervise actions: got %v, want %v", got, want)
			}
			if !strings.Contains(stdout, superviseUsageLines) {
				t.Fatalf("group help lacks the supervise usage lines:\n%s", stdout)
			}
			env.assertNothingStarted(t)
		})
	}
}

// TestSuperviseRestart_RefusesUnsupervisedChild: a name that is not one
// of the supervised children (serve, embedder, chunker; matched exactly)
// is a cli_validation refusal listing them, before any supervisor lookup.
func TestSuperviseRestart_RefusesUnsupervisedChild(t *testing.T) {
	for _, name := range []string{"no-such-child", "Embedder", "chunker "} {
		t.Run(name, func(t *testing.T) {
			env := isolateSupervise(t)

			code, stdout, stderr := run(t, "supervise", "restart", name)
			if code != 1 {
				t.Fatalf("exit: got %d, want 1", code)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			wantErr := `supervise restart: "` + name + `" is not a supervised child; restartable: serve, embedder, chunker`
			if stderr != "recall: "+wantErr+"\n" {
				t.Fatalf("stderr:\n got %q\nwant %q", stderr, "recall: "+wantErr+"\n")
			}
			assertAbsent(t, "control directory", env.controlDir)

			rows := env.invocationRows(t)
			if len(rows) != 1 {
				t.Fatalf("invocation rows: got %d, want 1: %+v", len(rows), rows)
			}
			if rows[0].RejectionClass != core.RejectionCLIValidation || rows[0].ErrorText != wantErr {
				t.Fatalf("invocation row: got class %q text %q, want %q %q",
					rows[0].RejectionClass, rows[0].ErrorText, core.RejectionCLIValidation, wantErr)
			}
		})
	}
}

// TestSupervise_ArgumentRejections covers the positional-argument
// refusals: restart's missing or extra child, an extra argument to run or
// stop, and an unknown action. Each is a cli_parse rejection recorded in
// the invocation log, and starts nothing. An unknown action (and an extra
// argument to a leaf, which cobra reports as an unknown command) is
// followed by that command's usage.
func TestSupervise_ArgumentRejections(t *testing.T) {
	tests := []struct {
		name string
		args []string
		// wantLine is the complete first stderr line.
		wantLine string
		// wantUsage opens the usage block expected after the line; ""
		// means nothing follows the line.
		wantUsage string
	}{
		{"restart missing child", []string{"supervise", "restart"}, "recall: accepts 1 arg(s), received 0", ""},
		{"restart two children", []string{"supervise", "restart", "serve", "serve"}, "recall: accepts 1 arg(s), received 2", ""},
		{"run extra argument", []string{"supervise", "run", "extra"}, `recall: unknown command "extra" for "recall supervise run"`, "Usage:\n  recall supervise run [flags]\n"},
		{"stop extra argument", []string{"supervise", "stop", "extra"}, `recall: unknown command "extra" for "recall supervise stop"`, "Usage:\n  recall supervise stop [flags]\n"},
		{"unknown action", []string{"supervise", "bogus"}, `recall: unknown command "bogus" for "recall supervise"`, superviseUsageLines},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := isolateSupervise(t)

			code, stdout, stderr := run(t, tc.args...)
			if code != 1 {
				t.Fatalf("exit: got %d, want 1 (stderr %q)", code, stderr)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			first, rest, _ := strings.Cut(stderr, "\n")
			if first != tc.wantLine {
				t.Fatalf("stderr first line:\n got %q\nwant %q", first, tc.wantLine)
			}
			if tc.wantUsage == "" && rest != "" {
				t.Fatalf("stderr after the line: got %q, want nothing", rest)
			}
			if tc.wantUsage != "" && !strings.HasPrefix(rest, tc.wantUsage) {
				t.Fatalf("stderr after the line: got %q, want usage starting %q", rest, tc.wantUsage)
			}
			if tc.wantUsage == superviseUsageLines {
				if got := availableCommands(t, rest); strings.Join(got, ",") != "restart,run,stop" {
					t.Fatalf("usage block actions: got %v, want [restart run stop]", got)
				}
			}
			assertAbsent(t, "control directory", env.controlDir)

			rows := env.invocationRows(t)
			if len(rows) != 1 || rows[0].RejectionClass != core.RejectionCLIParse {
				t.Fatalf("invocation rows: got %+v, want one %q row", rows, core.RejectionCLIParse)
			}
		})
	}
}

// TestSupervise_StateDirFlagRefused: the global --state-dir does not move
// the supervised state directory, so every action refuses it, before
// doing anything: no state directory (the flag's or the default), no
// control directory (so stop sets no marker), no invocation-log row.
func TestSupervise_StateDirFlagRefused(t *testing.T) {
	const wantStderr = "recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml\n"
	tests := []struct {
		name string
		// args builds the argv given the --state-dir value.
		args func(dir string) []string
	}{
		{"run, flag after", func(d string) []string { return []string{"supervise", "run", "--state-dir", d} }},
		{"run, flag before", func(d string) []string { return []string{"--state-dir", d, "supervise", "run"} }},
		{"stop", func(d string) []string { return []string{"supervise", "stop", "--state-dir", d} }},
		{"restart serve", func(d string) []string { return []string{"supervise", "restart", "serve", "--state-dir", d} }},
		{"restart embedder", func(d string) []string { return []string{"supervise", "restart", "embedder", "--state-dir", d} }},
		{"run, empty value", func(string) []string { return []string{"supervise", "run", "--state-dir="} }},
		// An empty or whitespace-only value gets this refusal too, not the
		// empty-value refusal every other command gives (statedirflag.go).
		{"run, empty value before", func(string) []string { return []string{"--state-dir", "", "supervise", "run"} }},
		{"stop, spaces", func(string) []string { return []string{"supervise", "stop", "--state-dir", "   "} }},
		{"restart serve, tab before", func(string) []string { return []string{"--state-dir", "\t", "supervise", "restart", "serve"} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := isolateSupervise(t)
			// A missing config: were the flag check skipped, run would
			// refuse the config instead (and the stderr check fails).
			testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMissing).Setenv(t)
			flagDir := filepath.Join(t.TempDir(), "flag-state")
			// A whitespace-only value would resolve below the working
			// directory, which must stay empty.
			cwd := t.TempDir()
			t.Chdir(cwd)

			code, stdout, stderr := run(t, tc.args(flagDir)...)
			if code != 1 {
				t.Fatalf("exit: got %d, want 1", code)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			if stderr != wantStderr {
				t.Fatalf("stderr:\n got %q\nwant %q", stderr, wantStderr)
			}
			assertAbsent(t, "--state-dir directory", flagDir)
			if entries := testkit.SnapshotDir(t, cwd).Entries; len(entries) != 0 {
				t.Fatalf("the refusal wrote in the working directory: %v", entries)
			}
			env.assertNothingStarted(t)
		})
	}
}

// TestSuperviseRestart_ChildWithNoSupervisorRunning: every supervised
// child name is accepted and, with no supervisor, refused for that reason
// alone.
func TestSuperviseRestart_ChildWithNoSupervisorRunning(t *testing.T) {
	for _, name := range []string{supervise.ChildServe, supervise.ChildEmbedder, supervise.ChildChunker} {
		t.Run(name, func(t *testing.T) {
			env := isolateSupervise(t)

			code, stdout, stderr := run(t, "supervise", "restart", name)
			if code != 1 {
				t.Fatalf("exit: got %d, want 1", code)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			const want = "recall: supervise restart: no recall supervisor is running\n"
			if stderr != want {
				t.Fatalf("stderr:\n got %q\nwant %q", stderr, want)
			}
			// No restart request left behind, and (unstamped) no invocation row.
			env.assertNothingStarted(t)
		})
	}
}

// TestSuperviseStop_NoSupervisorRunning: stop works with no supervisor and
// an invalid config, and sets the explicit-stop marker in the control
// directory under isolate's XDG_STATE_HOME, never the real one.
func TestSuperviseStop_NoSupervisorRunning(t *testing.T) {
	env := isolateSupervise(t)
	testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantUnknownKey).Setenv(t)

	code, stdout, stderr := run(t, "supervise", "stop")
	if code != 0 {
		t.Fatalf("exit: got %d, want 0 (stderr %q)", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr: got %q, want empty", stderr)
	}
	const want = "no supervisor was running\nstop marker set; nothing is relaunched until the next start\n"
	if stdout != want {
		t.Fatalf("stdout:\n got %q\nwant %q", stdout, want)
	}
	if set, err := supervise.StopMarkerSet(env.controlDir); err != nil || !set {
		t.Fatalf("stop marker in %s: set=%v err=%v, want set", env.controlDir, set, err)
	}
	assertAbsent(t, "state directory", env.stateDir)
}

// TestSuperviseRun_ConfigRefusal: a missing or invalid supervisor.yaml
// makes run print the loader's refusal verbatim as its only output (no
// "recall:" prefix, no usage), start nothing and create no state
// directory. Two representative variants; the per-class wording is the
// loader's tests'.
func TestSuperviseRun_ConfigRefusal(t *testing.T) {
	for _, v := range []testkit.SupervisorConfigVariant{
		testkit.SupervisorVariantMissing,
		testkit.SupervisorVariantUnknownKey,
	} {
		t.Run(v.String(), func(t *testing.T) {
			env := isolateSupervise(t)
			f := testkit.WriteSupervisorConfig(t, v)
			f.Setenv(t)
			_, loadErr := config.LoadSupervisorConfig(f.Path)
			if loadErr == nil {
				t.Fatalf("variant %s: loader accepted it", v)
			}

			code, stdout, stderr := run(t, "supervise", "run")
			if code != 1 {
				t.Fatalf("exit: got %d, want 1", code)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			if want := loadErr.Error() + "\n"; stderr != want {
				t.Fatalf("stderr:\n got %q\nwant %q", stderr, want)
			}
			if strings.Count(stderr, "\n") != 1 {
				t.Fatalf("stderr is not one line: %q", stderr)
			}
			env.assertNothingStarted(t)
		})
	}
}

// TestSuperviseRun_RefusesWithoutStarting covers run's refusals after the
// config loads: another supervisor holds the lock, or the explicit-stop
// marker is set. Neither writes a control record, creates serve's state
// directory or clears the marker.
func TestSuperviseRun_RefusesWithoutStarting(t *testing.T) {
	tests := []struct {
		name string
		// wantMarker: the stop marker must still be set afterwards.
		wantMarker bool
		// setup prepares the control directory and returns the expected
		// stderr.
		setup func(t *testing.T, controlDir string) string
	}{
		{"lock held", false, func(t *testing.T, controlDir string) string {
			lock, err := supervise.AcquireInstanceLock(controlDir)
			if err != nil {
				t.Fatalf("take the instance lock: %v", err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			return "recall: supervise run: another recall supervisor is already running; nothing started\n"
		}},
		{"stop marker set", true, func(t *testing.T, controlDir string) string {
			if err := supervise.SetStopMarker(controlDir, time.Now()); err != nil {
				t.Fatalf("set the stop marker: %v", err)
			}
			return "recall: supervise run: recall supervisor explicitly stopped by `recall supervise stop`; " +
				"nothing started until the start command clears the stop marker " +
				supervise.StopMarkerPath(controlDir) + "\n"
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := isolateSupervise(t)
			port, err := testkit.PickFreePort()
			if err != nil {
				t.Fatalf("pick port: %v", err)
			}
			f := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMinimal, testkit.WithSupervisorMCPPort(port))
			f.Setenv(t)
			// Tripwire (see the file header): serve.state_dir is a
			// regular file, so Run cannot get past state-dir resolution.
			if err := os.WriteFile(f.StateDir, []byte("tripwire\n"), 0o600); err != nil {
				t.Fatalf("plant state-dir tripwire: %v", err)
			}
			wantStderr := tc.setup(t, env.controlDir)

			code, stdout, stderr := run(t, "supervise", "run")
			if code != 1 {
				t.Fatalf("exit: got %d, want 1 (stderr %q)", code, stderr)
			}
			if stdout != "" {
				t.Fatalf("stdout: got %q, want empty", stdout)
			}
			if stderr != wantStderr {
				t.Fatalf("stderr:\n got %q\nwant %q", stderr, wantStderr)
			}
			assertAbsent(t, "control record", filepath.Join(env.controlDir, supervise.ControlRecordFileName))
			if info, err := os.Stat(f.StateDir); err != nil || info.IsDir() {
				t.Fatalf("serve.state_dir tripwire %s changed: info=%v err=%v", f.StateDir, info, err)
			}
			assertAbsent(t, "default state directory", env.stateDir)
			if tc.wantMarker {
				if set, err := supervise.StopMarkerSet(env.controlDir); err != nil || !set {
					t.Fatalf("stop marker after refused run: set=%v err=%v, want still set", set, err)
				}
			}
		})
	}
}

// Serial: isolateSupervise pins process environment and this test catches
// SIGUSR1 so a regression cannot terminate the test process it records.
func TestSuperviseRestart_SemanticOffRefusal(t *testing.T) {
	for _, child := range []string{supervise.ChildEmbedder, supervise.ChildChunker} {
		t.Run(child, func(t *testing.T) {
			e := isolateSupervise(t)
			lock, err := supervise.AcquireInstanceLock(e.controlDir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			identity, err := supervise.ProcessIdentity(os.Getpid())
			if err != nil {
				t.Fatal(err)
			}
			signals := make(chan os.Signal, 1)
			signal.Notify(signals, syscall.SIGUSR1)
			t.Cleanup(func() { signal.Stop(signals) })
			now := time.Now()
			if err := supervise.WriteControlRecord(e.controlDir, supervise.ControlRecord{
				SupervisorPID: os.Getpid(), StartIdentity: identity, StateDir: e.stateDir, StartedAt: now,
			}); err != nil {
				t.Fatal(err)
			}
			if err := supervise.WriteState(e.stateDir, supervise.State{
				Heartbeat: supervise.Heartbeat{BeatAt: now, StartedAt: now, SupervisorPID: os.Getpid()},
				Children:  map[string]supervise.ChildState{child: {State: supervise.ChildOff, Reason: "semantic search is off", UpdatedAt: now}},
			}); err != nil {
				t.Fatal(err)
			}
			paths := []string{config.SupervisorStatePath(e.stateDir), filepath.Join(e.controlDir, supervise.ControlRecordFileName)}
			before := make([][]byte, len(paths))
			for i, path := range paths {
				before[i], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			code, stdout, stderr := run(t, "supervise", "restart", child)
			want := child + " is off: semantic search is off in model_config.yaml\n"
			if code != 1 || stdout != "" || stderr != want {
				t.Fatalf("restart: exit=%d stdout=%q stderr=%q; want 1, empty stdout, %q", code, stdout, stderr, want)
			}
			for i, path := range paths {
				after, err := os.ReadFile(path)
				if err != nil || string(after) != string(before[i]) {
					t.Errorf("refusal changed %s: %v", path, err)
				}
			}
			assertAbsent(t, "restart request", filepath.Join(e.controlDir, supervise.RestartRequestPrefix+child))
			assertAbsent(t, "stop marker", supervise.StopMarkerPath(e.controlDir))
			select {
			case sig := <-signals:
				t.Errorf("refused restart signalled supervisor: %s", sig)
			default:
			}
		})
	}
}
