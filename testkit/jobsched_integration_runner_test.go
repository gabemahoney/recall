package testkit

// Exercises integration selection and verdicts with stand-ins for Go and the
// scratch server. No backend, scheduler, recall process or network is used.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

const jobschedRunnerGuardianArg = "--recall-test-jobsched-runner-guardian"

func init() {
	if len(os.Args) >= 3 && os.Args[1] == jobschedRunnerGuardianArg {
		os.Exit(jobschedRunnerGuardian())
	}
}

// The sole lifetime-pipe writer stays in the test process (close-on-exec).
// Unlike the runner, the guardian must survive that process long enough to
// kill and reap the tree, including after SIGKILL or a go test timeout.
func runJobschedIntegration(ctx context.Context, env []string, stderr io.Writer, args ...string) ([]byte, error) {
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	shell, err := exec.LookPath("bash")
	if err != nil {
		return nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	defer writer.Close()
	cmd := exec.CommandContext(ctx, binary, append([]string{jobschedRunnerGuardianArg, shell}, args...)...)
	cmd.Env = env
	cmd.ExtraFiles = []*os.File{reader}
	cmd.Cancel = writer.Close
	if stderr != nil {
		cmd.Stderr = stderr
		return cmd.Output()
	}
	return cmd.CombinedOutput()
}

func jobschedRunnerGuardian() int {
	fail := func(err error) int {
		fmt.Fprintln(os.Stderr, "integration runner guardian:", err)
		return 125
	}
	control := os.NewFile(3, "runner-lifetime")
	defer control.Close()
	syscall.CloseOnExec(3)
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return fail(err)
	}
	cmd := exec.Command(os.Args[2], os.Args[3:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	// Noninteractive Bash and these stand-ins keep every descendant in this
	// group. Pdeathsig also binds Bash to the guardian if the guardian dies.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		return fail(err)
	}
	var mu sync.Mutex
	reaped := false
	var killErr error
	killGroup := func() {
		mu.Lock()
		defer mu.Unlock()
		if !reaped {
			if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				killErr = err
			}
		}
	}
	go func() {
		_, _ = io.Copy(io.Discard, control) // EOF also covers abrupt test death.
		killGroup()
	}()
	// Retain the group leader's unreaped PID until the last group signal, so
	// neither normal exit nor cancellation can signal a reused process group.
	var waitErr error
	for {
		waitErr = unix.Waitid(unix.P_PID, cmd.Process.Pid, &unix.Siginfo{}, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(waitErr, syscall.EINTR) {
			break
		}
	}
	killGroup()
	mu.Lock()
	reaped = true
	mu.Unlock()
	err := cmd.Wait()
	for {
		_, reapErr := syscall.Wait4(-1, nil, 0, nil)
		if errors.Is(reapErr, syscall.ECHILD) {
			break
		}
		if reapErr != nil && !errors.Is(reapErr, syscall.EINTR) {
			return fail(reapErr)
		}
	}
	if err := errors.Join(waitErr, killErr); err != nil {
		return fail(err)
	}
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			return fail(err)
		}
		if status := cmd.ProcessState.Sys().(syscall.WaitStatus); status.Signaled() {
			return 128 + int(status.Signal())
		}
	}
	return cmd.ProcessState.ExitCode()
}

func invalidIntegrationSelections() [][]string {
	return [][]string{
		{"--run"}, {"--run", ""}, {"--run", " \t"},
		{"--run", "A", "--run", "B"}, {"--package", "-v"},
		{"--package", "./one ./two"}, {"--package", ""},
		{"--count", "2"}, {"--run", "A", "--count", "0"},
		{"--run", "A", "--count", "1", "--count", "2"}, {"--unknown", "x"},
	}
}

func TestJobschedIntegrationRunner(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(filepath.Join(root, "deploy/jobsched/integration/run-integration.sh"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// Relocate only the image's fixed filesystem paths; execute its real logic.
	runner := filepath.Join(dir, "runner.sh")
	text := strings.NewReplacer("cd /src", "cd \"$RUNNER_TEST_ROOT\"",
		"/opt/llama/llama-server", "\"$RUNNER_TEST_SERVER\"").Replace(string(source))
	if err := WriteExecutable(runner, []byte(text), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"go": `#!/bin/bash
if [ "$1" = version ]; then echo 'go test stand-in'; exit 0; fi
printf '%s\0' "$@" >>"$RUNNER_TEST_ARGS"
printf '%s' "$RECALL_LLM_INTEGRATION_URL" >"$RUNNER_TEST_URL"
echo '=== RUN   TestSelected'
exit "$RUNNER_TEST_STATUS"
`,
		"server": "#!/bin/sh\n[ \"$1\" != --version ] || exit 0\nexec cat \"$RUNNER_TEST_FIFO\"\n",
		"curl":   "#!/bin/sh\nexit 0\n",
	} {
		if err := WriteExecutable(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fifo := filepath.Join(dir, "server.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	argsFile, urlFile := filepath.Join(dir, "args"), filepath.Join(dir, "url")
	childEnv := append(HermeticRecallEnv(os.Environ()),
		"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"RUNNER_TEST_ROOT="+dir, "RUNNER_TEST_SERVER="+filepath.Join(dir, "server"),
		"RUNNER_TEST_FIFO="+fifo, "RUNNER_TEST_ARGS="+argsFile, "RUNNER_TEST_URL="+urlFile,
		"RECALL_SUITE_TIMEOUT=7m", "RECALL_GATE_PROBES_ONLY=1")
	pattern := "^Test(A|B)$/with spaces;$(exit 91)\n'quoted'"
	for _, tc := range []struct {
		name, status, verdict string
		selection, want       []string
	}{
		{"pattern", "0", "RECALL-INTEGRATION-TARGETED: PASS", []string{"--run", pattern},
			[]string{"-run", pattern, "./..."}},
		{"packages", "0", "RECALL-INTEGRATION-TARGETED: PASS", []string{"--package", "./internal/llm", "--package", "./test/acceptance"},
			[]string{"./internal/llm", "./test/acceptance"}},
		{"both fail", "23", "RECALL-INTEGRATION-TARGETED: FAIL; go test exit 23", []string{"--run", pattern, "--package", "./internal/llm", "--count", "3"},
			[]string{"-run", pattern, "./internal/llm"}},
		{"full probes only", "0", "RECALL-INTEGRATION-PROBES: exit 0", nil,
			[]string{"test", "-count=1", "-tags", "integration", "-v", "-run", "^(TestIntegration_LiveLlama|TestAcceptanceIntegration_TopicRecall_LiveLLMSummaryProbe)$", "./internal/llm", "./test/acceptance"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(argsFile, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			out, err := runJobschedIntegration(t.Context(), append(childEnv, "RUNNER_TEST_STATUS="+tc.status), nil, append([]string{runner}, tc.selection...)...)
			gotStatus := "0"
			if err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatal(err)
				}
				gotStatus = strconv.Itoa(exitErr.ExitCode())
			}
			if gotStatus != tc.status || !strings.HasSuffix(string(out), tc.verdict+"\n") {
				t.Fatalf("status %s, output %s; want status %s and final %q", gotStatus, out, tc.status, tc.verdict)
			}
			data, err := os.ReadFile(argsFile)
			if err != nil {
				t.Fatal(err)
			}
			want := tc.want
			if len(tc.selection) > 0 {
				count := "1"
				if tc.status == "23" {
					count = "3"
				}
				want = append([]string{"test", "-v", "-count=" + count, "-timeout", "7m", "-tags", "integration"}, want...)
			}
			if got := strings.Split(strings.TrimSuffix(string(data), "\x00"), "\x00"); !slices.Equal(got, want) {
				t.Errorf("go argv = %q, want %q", got, want)
			}
			if url, err := os.ReadFile(urlFile); err != nil || string(url) != "http://127.0.0.1:18081" {
				t.Errorf("scratch endpoint = %q, %v", url, err)
			}
		})
	}
	for _, selection := range invalidIntegrationSelections() {
		// No stand-ins: validation must finish before any container setup.
		out, err := runJobschedIntegration(t.Context(), nil, nil, append([]string{runner}, selection...)...)
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 || !strings.HasPrefix(string(out), "usage:") {
			t.Errorf("invalid selection %q: output %q, error %v; want usage exit 2", selection, out, err)
		}
	}
}
