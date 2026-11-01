package main

// CLI flag validation and successful single/repeated report selection. Tests
// drive run() with real fixtures and a local fake planner, never a live LLM.

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/harness"
	"github.com/gabemahoney/recall/testkit"
)

// withArgs installs args as os.Args and a fresh flag.CommandLine for the
// duration of fn, restoring both afterward. run() registers flags on the
// process-global flag.CommandLine, so each invocation needs a clean set to
// avoid "flag redefined" panics across tests.
func withArgs(t *testing.T, args []string, fn func()) {
	t.Helper()
	origArgs := os.Args
	origFlags := flag.CommandLine
	t.Cleanup(func() {
		os.Args = origArgs
		flag.CommandLine = origFlags
	})
	os.Args = append([]string{"eval"}, args...)
	flag.CommandLine = flag.NewFlagSet("eval", flag.ContinueOnError)
	fn()
}

// TestForceMaxTotalFlag_NegativeRejected: a negative -force-max-total is
// rejected at the flag boundary with the "must be >= 1" contract message,
// BEFORE run() touches the corpus. The bogus -root proves the rejection
// happens first: were validation absent (or ordered after the manifest
// load), run() would instead fail trying to read the missing corpus, so
// this asserts the specific validation message, not merely "some error".
func TestForceMaxTotalFlag_NegativeRejected(t *testing.T) {
	var err error
	withArgs(t, []string{"-force-max-total", "-5", "-root", "/nonexistent-eval-root"}, func() {
		err = run()
	})
	if err == nil {
		t.Fatal("run() accepted -force-max-total -5; want a validation error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "force-max-total") || !strings.Contains(msg, ">= 1") {
		t.Errorf("error %q does not name the -force-max-total >= 1 contract", msg)
	}
	// Prove the rejection preceded corpus loading: a manifest/read error
	// would mention the corpus path, not the flag contract.
	if strings.Contains(msg, "nonexistent-eval-root") {
		t.Errorf("validation ran AFTER corpus load (error is about the root, not the flag): %q", msg)
	}
}

// Repeats are validated before loading the corpus or starting the planner.
func TestRepeatsFlag(t *testing.T) {
	for _, tc := range []struct {
		name, value string
	}{
		{name: "zero", value: "0"},
		{name: "negative", value: "-2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "missing-corpus")
			args := []string{"-root", root, "-force-max-total", "101"}
			if tc.value != "" {
				args = append(args, "-repeats", tc.value)
			}
			withArgs(t, args, func() {
				err := run()
				f := flag.CommandLine.Lookup("repeats")
				if f == nil {
					t.Fatalf("-repeats flag is not registered (run error: %v)", err)
				}
				if f.DefValue != "1" {
					t.Errorf("-repeats default = %q, want 1", f.DefValue)
				}
				if err == nil {
					t.Fatal("run succeeded with an absent corpus")
				}
				if !strings.Contains(err.Error(), "repeats") || !strings.Contains(err.Error(), ">= 1") || strings.Contains(err.Error(), root) {
					t.Errorf("want repeats >= 1 validation before corpus load, got %v", err)
				}
			})
		})
	}
}

// Re-exec this test binary as claude so the real CLI path can plan offline.
// The helper reads the actual batch input and records each invocation on disk.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "claude" && os.Getenv("EVAL_TEST_PLANNER_CALLS") != "" {
		if err := fakeEvalPlanner(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func fakeEvalPlanner() error {
	if len(os.Args) < 3 || os.Args[1] != "-p" {
		return fmt.Errorf("fake planner: missing prompt")
	}
	var input, output string
	for _, field := range strings.Fields(os.Args[2]) {
		if value, ok := strings.CutPrefix(field, "input="); ok {
			input = value
		}
		if value, ok := strings.CutPrefix(field, "output="); ok {
			output = value
		}
	}
	data, err := os.ReadFile(input)
	if err != nil {
		return err
	}
	var batch harness.BatchInput
	if err := json.Unmarshal(data, &batch); err != nil {
		return err
	}
	countPath := os.Getenv("EVAL_TEST_PLANNER_CALLS")
	calls, err := os.ReadFile(countPath)
	if err != nil {
		return err
	}
	calls = append(calls, []byte(input+"\n")...)
	if err := os.WriteFile(countPath, calls, 0o600); err != nil {
		return err
	}
	n := strings.Count(string(calls), "\n")
	if os.Getenv("EVAL_TEST_PLANNER_FAIL_AT") == fmt.Sprint(n) {
		return fmt.Errorf("injected planner failure on call %d", n)
	}
	var entries []harness.BatchOutputEntry
	for _, q := range batch.Questions {
		entries = append(entries, harness.BatchOutputEntry{ID: q.ID,
			Invocation: fmt.Sprintf("recall query ECONNREFUSED --mode lexical --k %d", n)})
	}
	data, err = json.Marshal(harness.BatchOutput{Results: entries})
	if err != nil {
		return err
	}
	if err := os.WriteFile(output, data, 0o600); err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(map[string]any{"type": "system", "subtype": "init", "model": harness.PlannerModel}); err != nil {
		return err
	}
	return enc.Encode(map[string]any{"type": "result", "subtype": "success", "is_error": false, "result": "planned"})
}

func TestRepeatsCLIReports(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		calls       int
		failAt      string
	}{
		{name: "default", calls: 1},
		{name: "one", value: "1", calls: 1},
		{name: "three", value: "3", calls: 3},
		{name: "second-planner-fails", value: "3", calls: 2, failAt: "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, countPath := cliPlannerFixture(t)
			t.Setenv("EVAL_TEST_PLANNER_FAIL_AT", tc.failAt)
			outPath := filepath.Join(root, "results", "saved.json")
			args := []string{"-root", root, "-query", "econnrefused", "-out", outPath, "-force-max-total", "101"}
			if tc.value != "" {
				args = append(args, "-repeats", tc.value)
			}
			stdout, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
			if err != nil {
				t.Fatal(err)
			}
			oldStdout := os.Stdout
			t.Cleanup(func() { os.Stdout = oldStdout; stdout.Close() })
			os.Stdout = stdout
			withArgs(t, args, func() { err = run() })
			os.Stdout = oldStdout
			printed, readErr := os.ReadFile(stdout.Name())
			if readErr != nil {
				t.Fatal(readErr)
			}
			calls, readErr := os.ReadFile(countPath)
			if readErr != nil || strings.Count(string(calls), "\n") != tc.calls {
				t.Fatalf("planning calls = %q, read error=%v; want %d", calls, readErr, tc.calls)
			}
			if tc.failAt != "" {
				if !errors.Is(err, harness.ErrBatchInvokerFailed) {
					t.Errorf("run error=%v; want ErrBatchInvokerFailed", err)
				}
				if _, statErr := os.Stat(outPath); !errors.Is(statErr, os.ErrNotExist) {
					t.Errorf("failed run wrote a partial report: stat=%v", statErr)
				}
				if strings.Contains(string(printed), "=== recall eval") || strings.Contains(string(printed), "report written to") {
					t.Errorf("failed run printed success: %s", printed)
				}
				return
			}
			if err != nil {
				t.Fatalf("run: %v\n%s", err, printed)
			}
			data, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatal(err)
			}
			var reports []*harness.Report
			if tc.calls == 1 {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(data, &fields); err != nil {
					t.Fatal(err)
				}
				if fields["repeats"] != nil || fields["reports"] != nil || fields["results"] == nil {
					t.Fatalf("single run changed report format: %s", data)
				}
				var rep harness.Report
				if err := json.Unmarshal(data, &rep); err != nil {
					t.Fatal(err)
				}
				reports = []*harness.Report{&rep}
				if !strings.Contains(string(printed), "=== recall eval — 1 queries, planner=eval-planner, transport=cli ===") || strings.Contains(string(printed), "grade counts across runs") {
					t.Errorf("single-run output changed: %s", printed)
				}
			} else {
				var rep harness.RepeatedReport
				if err := json.Unmarshal(data, &rep); err != nil {
					t.Fatal(err)
				}
				if rep.Repeats != 3 || len(rep.Reports) != 3 || rep.ForcedMaxTotal != 101 || rep.GradedHead != 100 {
					t.Fatalf("aggregate report lost runs/conditions: %+v", rep)
				}
				if got := rep.GradeCounts["A"]; got != (harness.GradeCountStats{Mean: 1, Min: 1, Max: 1}) {
					t.Errorf("aggregate A counts=%+v; want mean/min/max 1 and zero spread", got)
				}
				reports = rep.Reports
				if !strings.Contains(string(printed), "=== recall eval — 3 repeats ===") || !strings.Contains(string(printed), "  A: mean=1.00 min=1 max=1 sample_stddev=0.00\n") {
					t.Errorf("aggregate output missing: %s", printed)
				}
			}
			for i, rep := range reports {
				if rep == nil || len(rep.Results) != 1 || rep.ForcedMaxTotal != 101 || rep.GradedHead != 100 {
					t.Fatalf("report %d lost query/conditions: %+v", i+1, rep)
				}
				res := rep.Results[0]
				if res.QueryID != "econnrefused" || res.Grade != "A" || res.Error != "" || res.Plan.K != i+1 || res.Plan.MaxTotal != 101 {
					t.Errorf("report %d did not retain its executed fresh plan: %+v", i+1, res)
				}
			}
			if !strings.HasSuffix(string(printed), "report written to "+outPath+"\n") {
				t.Errorf("missing saved-report confirmation: %s", printed)
			}
		})
	}
}

func cliPlannerFixture(t *testing.T) (root, countPath string) {
	t.Helper()
	testkit.SetClosedSidecarEnv(t)
	root = t.TempDir()
	// Reuse the checked-in corpus without placing batch or report files in it.
	fixtures, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"corpus", "queries", "concepts"} {
		if err := os.Symlink(filepath.Join(fixtures, name), filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module eval-fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(bin, filepath.Join(root, "claude")); err != nil {
		t.Fatal(err)
	}
	countPath = filepath.Join(root, "planner-calls")
	if err := os.WriteFile(countPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EVAL_TEST_PLANNER_CALLS", countPath)
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
	return root, countPath
}
