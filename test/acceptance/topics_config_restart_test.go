package acceptance

// The topics.yaml restart rule through the real `recall serve`: serve reads
// topics.yaml once, at start, so an
// edit reaches serve only at its next start. Each serve is started
// through testkit.StartServe: the first start writes a valid file through
// ServeOptions.TopicsConfig, and every later start passes a nil option
// over the edited file, which proves a nil option leaves it untouched.
// Every file comes from the testkit topics.yaml fixture family; every
// launcher keeps the closed-sidecar pin.
//
// Covered here, in one test with a parallel subtest per edit:
//
//   - the file replaced by an invalid one while serve runs: serve keeps
//     its port and answers status on both surfaces as before the edit;
//     the next start (nil option) is refused with `recall: <line>` for
//     that fixture and exits 1; with the file then deleted, the next
//     start succeeds with every default;
//   - the file deleted while serve runs: serve is unaffected.
//
// Not covered here: the refusal text of each problem class, the pass of a
// valid or absent file, and that a refused start writes nothing
// (cmd/recall/serve_startup_failure_test.go); that no other command but the
// Topic commands reads the file (cmd/recall/topicsconfig_other_commands_test.go,
// cmd/recall/topic_order_test.go).

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// topicsRefusalLine is the line serve prints when it refuses to start on
// the invalid fixture f in stateDir: the loader's own formatter, with the
// CLI's prefix.
func topicsRefusalLine(stateDir string, f testkit.TopicsConfigFixture) string {
	return testkit.CLIRefusalPrefix + config.FormatTopicsConfigError(&config.TopicsConfigError{
		Path:    config.TopicsConfigPath(stateDir),
		Problem: f.Problem,
		Key:     f.Key,
		Line:    f.Line,
	})
}

// hasLine reports whether out holds line as a whole line.
func hasLine(out, line string) bool {
	for _, l := range strings.Split(out, "\n") {
		if l == line {
			return true
		}
	}
	return false
}

// assertServeUnaffected fails unless srv still holds its MCP port and
// answers status on both surfaces exactly as it did before (want).
func assertServeUnaffected(t *testing.T, ctx context.Context, srv *testkit.ServeHarness, want map[string]availability.Status) {
	t.Helper()
	holder, err := testkit.LoopbackPortHolder(srv.Cmd.Process.Pid, srv.MCPPort)
	if err != nil || holder != testkit.PortHeldByProcess {
		t.Fatalf("serve's MCP port %d held by %s (err %v); want serve still holding it\n--- output ---\n%s",
			srv.MCPPort, holder, err, srv.Output.String())
	}
	got, err := readStatusForAssertion(t, ctx, func() (map[string]availability.Status, error) {
		return testkit.Status(ctx, srv)
	}, false)
	if err != nil {
		t.Fatalf("cross-surface status after the edit: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("status after the edit: %+v; want the start-time %+v", got, want)
	}
}

// TestTopicsConfig_EditReachesServeOnlyAtNextStart: an edit to
// topics.yaml while serve runs changes nothing serve does; the next start
// applies it, refusing an invalid file and starting on every default
// once the file is deleted.
func TestTopicsConfig_EditReachesServeOnlyAtNextStart(t *testing.T) {
	t.Parallel()
	if _, err := testkit.EnsureRecallBinary(); err != nil {
		t.Fatalf("testkit.EnsureRecallBinary: %v", err)
	}
	cases := []struct {
		name string
		edit testkit.TopicsConfigFixture
	}{
		{"replaced by an invalid file", testkit.TopicsConfigCE15NonPositive()},
		{"deleted", testkit.TopicsConfigAbsent()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()

			stateDir := t.TempDir()
			valid := testkit.TopicsConfigAllPlanted()
			srv, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, TopicsConfig: &valid})
			if err != nil {
				t.Fatalf("testkit.StartServe with a valid topics.yaml: %v", err)
			}
			before, err := readStatusForAssertion(t, ctx, func() (map[string]availability.Status, error) {
				return testkit.Status(ctx, srv)
			}, false)
			if err != nil {
				t.Fatalf("cross-surface status at start: %v", err)
			}

			c.edit.Write(t, stateDir)
			assertServeUnaffected(t, ctx, srv, before)
			if c.edit.Valid() {
				return
			}

			if err := srv.Close(); err != nil {
				t.Fatalf("stop serve: %v", err)
			}
			want := topicsRefusalLine(stateDir, c.edit)
			// The next start, through the harness with a nil option over
			// the edited file, is refused for that file.
			if refused, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: srv.Env}); err == nil {
				t.Fatalf("serve started over the invalid file; want it refused\n--- output ---\n%s", refused.Output.String())
			} else if !errors.Is(err, testkit.ErrProcessExited) || !strings.Contains(err.Error(), want) {
				t.Fatalf("restart over the invalid file: %v\nwant serve exited with the line %q", err, want)
			}
			// Its exit status and line, read off the process directly.
			code, out := runServeExpectingExit(t, stateDir, srv.Env)
			if code != 1 || !hasLine(string(out), want) {
				t.Fatalf("restart over the invalid file: exit %d; want 1 with the line %q\n--- output ---\n%s", code, want, out)
			}

			testkit.TopicsConfigAbsent().Write(t, stateDir)
			srv, err = testkit.StartServe(t, testkit.ServeOptions{StateDir: stateDir, Env: srv.Env})
			if err != nil {
				t.Fatalf("restart with topics.yaml deleted: %v", err)
			}
			if _, err := readStatusForAssertion(t, ctx, func() (map[string]availability.Status, error) {
				return testkit.Status(ctx, srv)
			}, false); err != nil {
				t.Fatalf("cross-surface status after the restart: %v", err)
			}
		})
	}
}
