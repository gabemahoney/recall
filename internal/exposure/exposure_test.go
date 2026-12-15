package exposure_test

// Tests: exposure.Check, the search behind `recall secrets
// check-exposure`, at the unit level. Every location is set up by hand
// in test-owned directories: log files, a scratch database written
// through internal/store, the control record and supervisor state
// written through internal/supervise, and processes this test starts
// itself. The status producer is the injectable Options.Status.
//
// Every secret is a run-time testkit.NewAdminSecret written with
// testkit.WriteSecretsFile; the matcher comes from the real loader
// (config.LoadSecretsFile). A secret reaches a test process only through
// its environment, never its arguments. No result, failure message or
// subtest name shows a value.
//
// Covered here, one location group per test:
//   - logs: the live file and every rotated generation (<writer>.log,
//     <writer>.log.<n>) are summed; other names and links named like a
//     log are not read; the three log directories are all searched and a
//     directory reached twice is counted once; the respawn loop's log is
//     read from the control directory only; no directory, an unreadable
//     directory and an unreadable file are "not searched";
//   - tables: per-table counts over every cell, including secrets pasted
//     as a Topic key and alias in topic_query_log; a missing table, no
//     database and an unreadable database are "not searched"; the
//     database file is left byte-identical and none is created;
//   - status: each of the four runs is asked for with its surface and
//     admin flag, its output counted and its reason passed through; no
//     producer means every status location is "not searched";
//   - processes: the respawn loop (the supervisor's parent holding the
//     loop lock), the supervisor (control record) and each child
//     (supervisor state, the control record's state directory first) are
//     read, a secret in one child's environment counts there only; each
//     way a process cannot be identified or read is "not searched".
//
// Not here: the secrets file states, the status producers, the report's
// rendering and exit code, and a real supervised deployment
// (cmd/recall/secrets_test.go); the matcher's forms and streaming count
// (internal/config/secretsmatch_test.go); the /proc identity primitives
// (internal/supervise).

import (
	"context"
	"database/sql"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/exposure"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// harmless is log, table and status content that holds no secret.
const harmless = "recall exposure test: nothing secret here\n"

// processWait bounds the wait for a started process to appear.
const processWait = 10 * time.Second

// newMatcher writes a secrets file holding a fresh admin secret and
// returns the secret and the loader's matcher over the file.
func newMatcher(t *testing.T) (testkit.TestSecret, *config.SecretMatcher) {
	t.Helper()
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	f, err := config.LoadSecretsFile(w.Path, config.SecretsLoadOptions{})
	if err != nil || f == nil {
		t.Fatalf("load the test's secrets file: file loaded %v, err %v", f != nil, err)
	}
	m := f.Matcher()
	if m.Values() != 1 {
		t.Fatalf("matcher holds %d values, want 1", m.Values())
	}
	return w.AdminSecret, m
}

// withSecret returns harmless text holding s n times.
func withSecret(s testkit.TestSecret, n int) []byte {
	var b strings.Builder
	b.WriteString(harmless)
	for i := 0; i < n; i++ {
		b.WriteString("line " + strconv.Itoa(i) + ": " + s.Reveal() + "\n")
	}
	return []byte(b.String())
}

// writeFile writes data at path, creating its directory.
func writeFile(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// resultsByLocation indexes results, failing on a missing or repeated
// location or a wrong order.
func resultsByLocation(t *testing.T, results []exposure.Result) map[exposure.Location]exposure.Result {
	t.Helper()
	locs := exposure.Locations()
	if len(results) != len(locs) {
		t.Fatalf("Check returned %d results, want one per location (%d)", len(results), len(locs))
	}
	out := map[exposure.Location]exposure.Result{}
	for i, r := range results {
		if r.Location != locs[i] {
			t.Fatalf("result %d is %q, want %q (Locations order)", i, r.Location, locs[i])
		}
		out[r.Location] = r
	}
	return out
}

// searched and notSearched are the expected results.
func searched(n int) exposure.Result { return exposure.Result{Searched: true, Count: n} }
func notSearched(reason string) exposure.Result {
	return exposure.Result{Reason: reason}
}

// assertResults compares the wanted locations' results (Location is
// filled in from the key).
func assertResults(t *testing.T, got map[exposure.Location]exposure.Result, want map[exposure.Location]exposure.Result) {
	t.Helper()
	for loc, w := range want {
		w.Location = loc
		if g := got[loc]; g != w {
			t.Errorf("%s: got %q, want %q", loc, g.Line(), w.Line())
		}
	}
}

// requireNotRoot skips a permission case root would read through.
func requireNotRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission bits do not stop reads")
	}
}

// chmodRestore sets path's mode and restores it at cleanup, so the temp
// dir can be removed.
func chmodRestore(t *testing.T, path string, mode, restore os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, restore) })
}

// logPath is a writer's live log in dir, or rotated generation gen.
func logPath(dir, writer string, gen int) string {
	p := filepath.Join(dir, supervise.LogFileName(writer))
	if gen > 0 {
		p = supervise.RotatedLogPath(p, gen)
	}
	return p
}

// logLocations are the five log locations.
var logLocations = []exposure.Location{
	exposure.LocationSupervisorLog, exposure.LocationServeLog, exposure.LocationEmbedderLog,
	exposure.LocationChunkerLog, exposure.LocationLoopLog,
}

// logDirs are one log case's directories: the supervisor config's
// log_dir, the default log directory in the state directory, and the
// control directory. None exists until a case creates it.
type logDirs struct {
	config, stateDir, control string
}

func (d logDirs) defaultLogDir() string {
	return filepath.Join(d.stateDir, config.DefaultSupervisorLogDirName)
}

// TestCheck_Logs: the log locations (see the file comment).
func TestCheck_Logs(t *testing.T) {
	s, m := newMatcher(t)
	allZero := map[exposure.Location]exposure.Result{}
	for _, loc := range logLocations {
		allZero[loc] = searched(0)
	}
	with := func(over map[exposure.Location]exposure.Result) map[exposure.Location]exposure.Result {
		out := map[exposure.Location]exposure.Result{}
		for k, v := range allZero {
			out[k] = v
		}
		for k, v := range over {
			out[k] = v
		}
		return out
	}
	// cleanDirs gives every writer a harmless live log in log_dir and the
	// loop a harmless log in the control directory.
	cleanDirs := func(t *testing.T, d logDirs) {
		for _, w := range []string{supervise.LogWriterSupervisor, supervise.LogWriterServe, supervise.LogWriterEmbedder, supervise.LogWriterChunker} {
			writeFile(t, logPath(d.config, w, 0), []byte(harmless), 0o644)
		}
		writeFile(t, logPath(d.control, supervise.LogWriterLoop, 0), []byte(harmless), 0o644)
	}

	cases := []struct {
		name  string
		setup func(t *testing.T, d logDirs)
		want  map[exposure.Location]exposure.Result
	}{
		{
			name:  "harmless logs count 0",
			setup: cleanDirs,
			want:  allZero,
		},
		{
			name: "live file and rotated generations are summed",
			setup: func(t *testing.T, d logDirs) {
				cleanDirs(t, d)
				writeFile(t, logPath(d.config, supervise.LogWriterServe, 0), withSecret(s, 1), 0o644)
				writeFile(t, logPath(d.config, supervise.LogWriterServe, 1), withSecret(s, 2), 0o644)
				writeFile(t, logPath(d.config, supervise.LogWriterServe, 12), withSecret(s, 1), 0o644)
				writeFile(t, logPath(d.control, supervise.LogWriterLoop, 3), withSecret(s, 1), 0o644)
			},
			want: with(map[exposure.Location]exposure.Result{
				exposure.LocationServeLog: searched(4),
				exposure.LocationLoopLog:  searched(1),
			}),
		},
		{
			name: "files not named as a writer's log are not read",
			setup: func(t *testing.T, d logDirs) {
				cleanDirs(t, d)
				live := logPath(d.config, supervise.LogWriterServe, 0)
				for _, name := range []string{
					live + ".old", live + "x", live + ".1.gz", live + ".", live + ".-1",
					filepath.Join(d.config, "x"+filepath.Base(live)),
					filepath.Join(d.config, "notes.txt"),
				} {
					writeFile(t, name, withSecret(s, 1), 0o644)
				}
				// A directory named like a rotated file is not read either.
				if err := os.Mkdir(logPath(d.config, supervise.LogWriterChunker, 4), 0o755); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
			},
			want: allZero,
		},
		{
			name: "a link named like a log is not followed",
			setup: func(t *testing.T, d logDirs) {
				cleanDirs(t, d)
				target := filepath.Join(t.TempDir(), "elsewhere.log")
				writeFile(t, target, withSecret(s, 1), 0o644)
				if err := os.Symlink(target, logPath(d.config, supervise.LogWriterEmbedder, 2)); err != nil {
					t.Fatalf("symlink: %v", err)
				}
			},
			want: allZero,
		},
		{
			name: "the respawn loop's log is read from the control directory only",
			setup: func(t *testing.T, d logDirs) {
				cleanDirs(t, d)
				writeFile(t, logPath(d.config, supervise.LogWriterLoop, 0), withSecret(s, 1), 0o644)
			},
			want: allZero,
		},
		{
			name: "every log directory is searched and each file counted once",
			setup: func(t *testing.T, d logDirs) {
				cleanDirs(t, d)
				writeFile(t, logPath(d.config, supervise.LogWriterSupervisor, 1), withSecret(s, 1), 0o644)
				writeFile(t, logPath(d.defaultLogDir(), supervise.LogWriterSupervisor, 2), withSecret(s, 2), 0o644)
				// The control record names log_dir through a link: the same
				// directory, so its files are not counted twice.
				link := filepath.Join(t.TempDir(), "log-dir-link")
				if err := os.Symlink(d.config, link); err != nil {
					t.Fatalf("symlink: %v", err)
				}
				if err := supervise.WriteControlRecord(d.control, supervise.ControlRecord{LogDir: link}); err != nil {
					t.Fatalf("write control record: %v", err)
				}
				// A hard link to a counted file under another name in the
				// default log directory is the same file.
				if err := os.Link(logPath(d.config, supervise.LogWriterSupervisor, 1), logPath(d.defaultLogDir(), supervise.LogWriterSupervisor, 0)); err != nil {
					t.Fatalf("hard link: %v", err)
				}
			},
			want: with(map[exposure.Location]exposure.Result{exposure.LocationSupervisorLog: searched(3)}),
		},
		{
			name: "the control record's log directory is searched",
			setup: func(t *testing.T, d logDirs) {
				recordDir := t.TempDir()
				writeFile(t, logPath(recordDir, supervise.LogWriterChunker, 0), withSecret(s, 1), 0o644)
				if err := supervise.WriteControlRecord(d.control, supervise.ControlRecord{LogDir: recordDir}); err != nil {
					t.Fatalf("write control record: %v", err)
				}
			},
			want: map[exposure.Location]exposure.Result{
				exposure.LocationChunkerLog:    searched(1),
				exposure.LocationSupervisorLog: searched(0),
				exposure.LocationLoopLog:       searched(0),
			},
		},
		{
			name:  "no log directory exists",
			setup: func(t *testing.T, d logDirs) {},
			want: func() map[exposure.Location]exposure.Result {
				out := map[exposure.Location]exposure.Result{}
				for _, loc := range logLocations {
					out[loc] = notSearched(exposure.ReasonNoLogDir)
				}
				return out
			}(),
		},
		{
			name: "an existing directory without the writer's files counts 0",
			setup: func(t *testing.T, d logDirs) {
				for _, dir := range []string{d.defaultLogDir(), d.control} {
					if err := os.MkdirAll(dir, 0o755); err != nil {
						t.Fatalf("mkdir: %v", err)
					}
				}
			},
			want: allZero,
		},
		{
			name: "an unreadable log directory",
			setup: func(t *testing.T, d logDirs) {
				requireNotRoot(t)
				cleanDirs(t, d)
				chmodRestore(t, d.config, 0o000, 0o755)
			},
			want: with(map[exposure.Location]exposure.Result{
				exposure.LocationSupervisorLog: notSearched(exposure.ReasonLogUnreadable),
				exposure.LocationServeLog:      notSearched(exposure.ReasonLogUnreadable),
				exposure.LocationEmbedderLog:   notSearched(exposure.ReasonLogUnreadable),
				exposure.LocationChunkerLog:    notSearched(exposure.ReasonLogUnreadable),
			}),
		},
		{
			name: "an unreadable log file",
			setup: func(t *testing.T, d logDirs) {
				requireNotRoot(t)
				cleanDirs(t, d)
				p := logPath(d.config, supervise.LogWriterEmbedder, 1)
				writeFile(t, p, withSecret(s, 1), 0o644)
				chmodRestore(t, p, 0o000, 0o644)
			},
			want: with(map[exposure.Location]exposure.Result{exposure.LocationEmbedderLog: notSearched(exposure.ReasonLogUnreadable)}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			d := logDirs{
				config:   filepath.Join(root, "log-dir"),
				stateDir: filepath.Join(root, "state"),
				control:  filepath.Join(root, "control"),
			}
			tc.setup(t, d)
			got := resultsByLocation(t, exposure.Check(context.Background(), exposure.Options{
				Matcher: m, StateDir: d.stateDir, ConfigLogDir: d.config, ControlDir: d.control,
			}))
			assertResults(t, got, tc.want)
		})
	}
}

// tableLocations are the four table locations.
var tableLocations = []exposure.Location{exposure.LocationQueryLog, exposure.LocationQueryResults, exposure.LocationTopicQueryLog, exposure.LocationInvocationLog}

// seedTables creates the database in stateDir and writes one harmless
// query_log row with two query_results rows, one query_log row whose
// text holds s, and one invocation_log row holding s in its raw input
// and its error text. Two Topic rows have a companion: one holding s as
// both key and alias, and one harmless. missingTable optionally removes a
// table through the reversible failure fixture. The store is closed
// before it returns.
func seedTables(t *testing.T, stateDir string, s testkit.TestSecret, missingTable string) {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("mkdir state dir: %v", err)
	}
	st, err := store.Open(stateDir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			t.Fatalf("close store: %v", err)
		}
	}()
	rows := []struct {
		id, text string
		results  []store.QueryResultRow
	}{
		{"00000000-0000-4000-8000-000000000001", strings.TrimSpace(harmless), []store.QueryResultRow{{Rank: 1, ItemID: 7, Score: 0.5}, {Rank: 2, ItemID: 9, Score: 0.25}}},
		{"00000000-0000-4000-8000-000000000002", "planted " + s.Reveal(), nil},
	}
	for _, r := range rows {
		rec := store.QueryLogRecord{RequestID: r.id, Timestamp: 1, Surface: "mcp", Text: r.text, Mode: "browse", FiltersJSON: "{}", K: 10}
		if err := st.InsertQueryLog(ctx, rec, r.results); err != nil {
			t.Fatalf("insert query_log row: %v", err)
		}
	}
	inv := store.InvocationLogRecord{
		Timestamp: 1, Surface: "cli", RejectionClass: "cli_validation",
		ToolName:  sql.NullString{},
		RawInput:  `["query","` + s.Reveal() + `"]`,
		ErrorText: "planted " + s.Reveal(),
	}
	if err := st.InsertInvocationLog(ctx, inv, 100); err != nil {
		t.Fatalf("insert invocation_log row: %v", err)
	}
	for i, key := range []string{s.Reveal(), testkit.TopicKeyPlaceholder} {
		aliases := []string{key}
		rec := store.TopicQueryLogRecord{
			RequestID: "exposure-topic-" + strconv.Itoa(i), Timestamp: 1, Surface: "cli",
			Operation: core.TopicOperationAliasAdd,
			TopicParamsJSON: testkit.EncodeTopicLogParams(t, testkit.TopicLogParams{
				Key: testkit.TopicKeyArg(key), Aliases: &aliases,
			}),
		}
		if err := st.InsertTopicQueryLog(ctx, rec); err != nil {
			t.Fatalf("insert Topic query-log pair: %v", err)
		}
	}
	switch missingTable {
	case store.TableQueryLog:
		if err := testkit.BreakQueryLog(ctx, st); err != nil {
			t.Fatalf("break query_log: %v", err)
		}
	case store.TableTopicQueryLog:
		if err := testkit.BreakTopicQueryLog(ctx, st); err != nil {
			t.Fatalf("break topic_query_log: %v", err)
		}
	}
}

// TestCheck_Tables: the table locations (see the file comment).
func TestCheck_Tables(t *testing.T) {
	s, m := newMatcher(t)
	all := func(r exposure.Result) map[exposure.Location]exposure.Result {
		out := map[exposure.Location]exposure.Result{}
		for _, loc := range tableLocations {
			out[loc] = r
		}
		return out
	}
	cases := []struct {
		name  string
		setup func(t *testing.T, stateDir string)
		want  map[exposure.Location]exposure.Result
	}{
		{
			name:  "every cell is counted per table",
			setup: func(t *testing.T, stateDir string) { seedTables(t, stateDir, s, "") },
			want: map[exposure.Location]exposure.Result{
				exposure.LocationQueryLog:      searched(1),
				exposure.LocationQueryResults:  searched(0),
				exposure.LocationTopicQueryLog: searched(2),
				exposure.LocationInvocationLog: searched(2),
			},
		},
		{
			name:  "a missing table is not searched",
			setup: func(t *testing.T, stateDir string) { seedTables(t, stateDir, s, store.TableQueryLog) },
			want: map[exposure.Location]exposure.Result{
				exposure.LocationQueryLog:      notSearched(exposure.ReasonTableMissing),
				exposure.LocationQueryResults:  searched(0),
				exposure.LocationTopicQueryLog: searched(2),
				exposure.LocationInvocationLog: searched(2),
			},
		},
		{
			name:  "a missing companion table leaves the other tables searchable",
			setup: func(t *testing.T, stateDir string) { seedTables(t, stateDir, s, store.TableTopicQueryLog) },
			want: map[exposure.Location]exposure.Result{
				exposure.LocationQueryLog:      searched(1),
				exposure.LocationQueryResults:  searched(0),
				exposure.LocationTopicQueryLog: notSearched(exposure.ReasonTableMissing),
				exposure.LocationInvocationLog: searched(2),
			},
		},
		{
			name: "no database",
			setup: func(t *testing.T, stateDir string) {
				if err := os.MkdirAll(stateDir, 0o755); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
			},
			want: all(notSearched(exposure.ReasonNoDatabase)),
		},
		{
			name:  "no state directory",
			setup: func(t *testing.T, stateDir string) {},
			want:  all(notSearched(exposure.ReasonNoDatabase)),
		},
		{
			name: "a database that cannot be read",
			setup: func(t *testing.T, stateDir string) {
				writeFile(t, config.DBPath(stateDir), withSecret(s, 1), 0o644)
			},
			want: all(notSearched(exposure.ReasonDatabaseUnreadable)),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			tc.setup(t, stateDir)
			dbPath := config.DBPath(stateDir)
			before, beforeErr := os.ReadFile(dbPath)

			got := resultsByLocation(t, exposure.Check(context.Background(), exposure.Options{Matcher: m, StateDir: stateDir}))
			assertResults(t, got, tc.want)

			after, afterErr := os.ReadFile(dbPath)
			switch {
			case os.IsNotExist(beforeErr):
				if !os.IsNotExist(afterErr) {
					t.Errorf("Check created %s (err %v)", dbPath, afterErr)
				}
			case beforeErr != nil || afterErr != nil:
				t.Fatalf("read %s: before %v, after %v", dbPath, beforeErr, afterErr)
			case string(before) != string(after):
				t.Errorf("Check changed %s", dbPath)
			}
		})
	}
}

// statusCall is one Options.Status call.
type statusCall struct {
	surface exposure.StatusSurface
	admin   bool
}

// TestCheck_Status: the status locations (see the file comment).
func TestCheck_Status(t *testing.T) {
	s, m := newMatcher(t)
	const reason = "a fixed reason from the producer"
	t.Run("each run's output is counted and its reason passed through", func(t *testing.T) {
		var calls []statusCall
		outputs := map[statusCall]exposure.StatusOutput{
			{exposure.StatusCLI, false}: {Output: withSecret(s, 1)},
			{exposure.StatusCLI, true}:  {Reason: reason},
			{exposure.StatusMCP, false}: {Output: []byte(harmless)},
			{exposure.StatusMCP, true}:  {Output: withSecret(s, 2)},
		}
		got := resultsByLocation(t, exposure.Check(context.Background(), exposure.Options{
			Matcher: m,
			Status: func(_ context.Context, surface exposure.StatusSurface, admin bool) exposure.StatusOutput {
				c := statusCall{surface, admin}
				calls = append(calls, c)
				return outputs[c]
			},
		}))
		assertResults(t, got, map[exposure.Location]exposure.Result{
			exposure.LocationCLIStatus:      searched(1),
			exposure.LocationCLIStatusAdmin: notSearched(reason),
			exposure.LocationMCPStatus:      searched(0),
			exposure.LocationMCPStatusAdmin: searched(2),
		})
		want := []statusCall{{exposure.StatusCLI, false}, {exposure.StatusCLI, true}, {exposure.StatusMCP, false}, {exposure.StatusMCP, true}}
		if len(calls) != len(want) {
			t.Fatalf("Status called %d times, want %d", len(calls), len(want))
		}
		for i := range want {
			if calls[i] != want[i] {
				t.Errorf("Status call %d: got %+v, want %+v", i, calls[i], want[i])
			}
		}
	})
	t.Run("no producer", func(t *testing.T) {
		got := resultsByLocation(t, exposure.Check(context.Background(), exposure.Options{Matcher: m}))
		assertResults(t, got, map[exposure.Location]exposure.Result{
			exposure.LocationCLIStatus:      notSearched(exposure.ReasonStatusFailed),
			exposure.LocationCLIStatusAdmin: notSearched(exposure.ReasonStatusFailed),
			exposure.LocationMCPStatus:      notSearched(exposure.ReasonStatusFailed),
			exposure.LocationMCPStatusAdmin: notSearched(exposure.ReasonStatusFailed),
		})
	})
}

// processLocations are the ten process locations.
var processLocations = []exposure.Location{
	exposure.LocationLoopArgs, exposure.LocationLoopEnv,
	exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv,
	exposure.LocationServeArgs, exposure.LocationServeEnv,
	exposure.LocationEmbedderArgs, exposure.LocationEmbedderEnv,
	exposure.LocationChunkerArgs, exposure.LocationChunkerEnv,
}

// testProcess is a process this test started. Each reads its standard
// input from a pipe the test holds, so it ends when the test closes the
// pipe or the test process dies; cleanup also kills its group.
type testProcess struct {
	ref supervise.ProcessRef
}

// startProcess starts `cat` with env as its whole environment (no
// argument carries anything).
func startProcess(t *testing.T, env []string) testProcess {
	t.Helper()
	cmd := exec.Command("cat")
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start cat: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})
	return testProcess{ref: identify(t, cmd.Process.Pid)}
}

// identify returns pid with its start identity.
func identify(t *testing.T, pid int) supervise.ProcessRef {
	t.Helper()
	id, err := supervise.ProcessIdentity(pid)
	if err != nil {
		t.Fatalf("identity of pid %d: %v", pid, err)
	}
	return supervise.ProcessRef{PID: pid, Identity: id}
}

// loopScript is the respawn-loop stand-in: it opens the loop lock (its
// first argument) on descriptor 9, starts the supervisor stand-in (cat
// on the script's standard input, without descriptor 9), prints its
// PID and waits for it.
const loopScript = `exec 9>>"$1"; exec 3<&0; cat <&3 3<&- 9>&- & echo $!; wait`

// startLoop starts the loop stand-in holding controlDir's loop lock and
// returns it and the supervisor stand-in it started.
func startLoop(t *testing.T, controlDir string, env []string) (loop, sup supervise.ProcessRef) {
	t.Helper()
	if err := os.MkdirAll(controlDir, 0o700); err != nil {
		t.Fatalf("mkdir control dir: %v", err)
	}
	cmd := exec.Command("bash", "-c", loopScript, "loop", filepath.Join(controlDir, supervise.LoopLockFileName))
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start loop stand-in: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})
	line := make(chan string, 1)
	go func() {
		buf := make([]byte, 64)
		n, _ := io.ReadAtLeast(stdout, buf, 1)
		line <- strings.TrimSpace(string(buf[:n]))
	}()
	var pid int
	select {
	case l := <-line:
		pid, err = strconv.Atoi(l)
		if err != nil {
			t.Fatalf("loop stand-in printed %q, want a PID", l)
		}
	case <-time.After(processWait):
		t.Fatalf("loop stand-in printed no PID within %s", processWait)
	}
	return identify(t, cmd.Process.Pid), identify(t, pid)
}

// exitedProcess returns the ref of a process that has exited and been
// reaped.
func exitedProcess(t *testing.T) supervise.ProcessRef {
	t.Helper()
	cmd := exec.Command("cat")
	cmd.Env = []string{}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start cat: %v", err)
	}
	ref := identify(t, cmd.Process.Pid)
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("wait cat: %v", err)
	}
	return ref
}

// processDeployment is one process case's recall-owned state: the
// control directory (record and loop lock), the supervised state
// directory (supervisor state) and the searched state directory.
type processDeployment struct {
	controlDir, supervisedDir, searchedDir string
	record                                 *supervise.ControlRecord
	children                               map[string]supervise.ProcessRef
}

func (d processDeployment) write(t *testing.T) {
	t.Helper()
	if d.record != nil {
		if err := supervise.WriteControlRecord(d.controlDir, *d.record); err != nil {
			t.Fatalf("write control record: %v", err)
		}
	}
	if d.children != nil {
		st := supervise.State{Children: map[string]supervise.ChildState{}}
		for name, ref := range d.children {
			st.Children[name] = supervise.ChildState{State: supervise.ChildRunning, PID: ref.PID, StartIdentity: ref.Identity}
		}
		if err := supervise.WriteState(d.supervisedDir, st); err != nil {
			t.Fatalf("write supervisor state: %v", err)
		}
	}
}

// TestCheck_Processes: the process locations (see the file comment).
// The processes are shared by every case; each case writes its own
// control record and supervisor state pointing at them.
func TestCheck_Processes(t *testing.T) {
	s, m := newMatcher(t)
	cleanEnv := []string{"PATH=" + os.Getenv("PATH"), "LANG=C"}
	plantedEnv := append(append([]string(nil), cleanEnv...), "RECALL_EXPOSURE_TEST_PLANTED="+s.Reveal())

	sharedControl := filepath.Join(t.TempDir(), "control")
	_, sup := startLoop(t, sharedControl, cleanEnv)
	serveRef := startProcess(t, cleanEnv).ref
	embedderRef := startProcess(t, plantedEnv).ref
	chunkerRef := startProcess(t, cleanEnv).ref
	unlooped := startProcess(t, cleanEnv).ref
	gone := exitedProcess(t)

	children := func() map[string]supervise.ProcessRef {
		return map[string]supervise.ProcessRef{
			supervise.ChildServe: serveRef, supervise.ChildEmbedder: embedderRef, supervise.ChildChunker: chunkerRef,
		}
	}
	allRead := map[exposure.Location]exposure.Result{}
	for _, loc := range processLocations {
		allRead[loc] = searched(0)
	}
	allRead[exposure.LocationEmbedderEnv] = searched(1)
	with := func(over map[exposure.Location]exposure.Result) map[exposure.Location]exposure.Result {
		out := map[exposure.Location]exposure.Result{}
		for k, v := range allRead {
			out[k] = v
		}
		for k, v := range over {
			out[k] = v
		}
		return out
	}
	pair := func(args, env exposure.Location, r exposure.Result) map[exposure.Location]exposure.Result {
		return map[exposure.Location]exposure.Result{args: r, env: r}
	}
	merge := func(ms ...map[exposure.Location]exposure.Result) map[exposure.Location]exposure.Result {
		out := map[exposure.Location]exposure.Result{}
		for _, m := range ms {
			for k, v := range m {
				out[k] = v
			}
		}
		return out
	}
	childrenAll := func(r exposure.Result) map[exposure.Location]exposure.Result {
		return merge(
			pair(exposure.LocationServeArgs, exposure.LocationServeEnv, r),
			pair(exposure.LocationEmbedderArgs, exposure.LocationEmbedderEnv, r),
			pair(exposure.LocationChunkerArgs, exposure.LocationChunkerEnv, r),
		)
	}

	cases := []struct {
		name string
		// mutate adjusts the default deployment: the shared control
		// directory, a record naming the looped supervisor and the
		// supervised directory, and all three children recorded there.
		mutate func(t *testing.T, d *processDeployment)
		want   map[exposure.Location]exposure.Result
	}{
		{
			name:   "every recorded process is read",
			mutate: func(t *testing.T, d *processDeployment) {},
			want:   allRead,
		},
		{
			name: "no control record: the children come from the searched state directory",
			mutate: func(t *testing.T, d *processDeployment) {
				d.controlDir = filepath.Join(t.TempDir(), "control")
				d.record = nil
				d.supervisedDir = d.searchedDir
			},
			want: with(merge(
				pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNoSupervisorForLoop)),
				pair(exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv, notSearched(exposure.ReasonNoControlRecord)),
			)),
		},
		{
			name: "no control directory",
			mutate: func(t *testing.T, d *processDeployment) {
				d.controlDir = ""
				d.record = nil
				d.supervisedDir = d.searchedDir
			},
			want: with(merge(
				pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNoSupervisorForLoop)),
				pair(exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv, notSearched(exposure.ReasonNoControlRecord)),
			)),
		},
		{
			name: "a control record that cannot be read",
			mutate: func(t *testing.T, d *processDeployment) {
				d.controlDir = filepath.Join(t.TempDir(), "control")
				d.record = nil
				writeFile(t, filepath.Join(d.controlDir, supervise.ControlRecordFileName), []byte("{"), 0o600)
				d.supervisedDir = d.searchedDir
			},
			want: with(merge(
				pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNoSupervisorForLoop)),
				pair(exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv, notSearched(exposure.ReasonControlRecordUnreadable)),
			)),
		},
		{
			name: "the recorded supervisor has exited",
			mutate: func(t *testing.T, d *processDeployment) {
				d.record.SupervisorPID, d.record.StartIdentity = gone.PID, gone.Identity
			},
			want: with(merge(
				pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNoSupervisorForLoop)),
				pair(exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv, notSearched(exposure.ReasonNotRunning)),
			)),
		},
		{
			name: "the recorded supervisor's identity does not match",
			mutate: func(t *testing.T, d *processDeployment) {
				// Appending a digit changes the recorded start tick; another
				// process can have the same tick as this live supervisor.
				d.record.StartIdentity = sup.Identity + "0"
			},
			want: with(merge(
				pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNoSupervisorForLoop)),
				pair(exposure.LocationSupervisorArgs, exposure.LocationSupervisorEnv, notSearched(exposure.ReasonNotRunning)),
			)),
		},
		{
			name: "a supervisor whose parent does not hold the loop lock",
			mutate: func(t *testing.T, d *processDeployment) {
				d.record.SupervisorPID, d.record.StartIdentity = unlooped.PID, unlooped.Identity
			},
			want: with(pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNotUnderLoop))),
		},
		{
			name: "a parent holding another directory's loop lock",
			mutate: func(t *testing.T, d *processDeployment) {
				// The same supervisor, but this control directory has a
				// loop lock of its own that the parent does not hold.
				d.controlDir = filepath.Join(t.TempDir(), "control")
				writeFile(t, filepath.Join(d.controlDir, supervise.LoopLockFileName), nil, 0o600)
			},
			want: with(pair(exposure.LocationLoopArgs, exposure.LocationLoopEnv, notSearched(exposure.ReasonNotUnderLoop))),
		},
		{
			name: "no supervisor state",
			mutate: func(t *testing.T, d *processDeployment) {
				d.children = nil
			},
			want: with(childrenAll(notSearched(exposure.ReasonNoSupervisorState))),
		},
		{
			name: "a supervisor state that cannot be read",
			mutate: func(t *testing.T, d *processDeployment) {
				d.children = nil
				writeFile(t, config.SupervisorStatePath(d.supervisedDir), []byte("{"), 0o600)
			},
			want: with(childrenAll(notSearched(exposure.ReasonSupervisorStateUnreadable))),
		},
		{
			name: "a child with no recorded process",
			mutate: func(t *testing.T, d *processDeployment) {
				delete(d.children, supervise.ChildChunker)
			},
			want: with(pair(exposure.LocationChunkerArgs, exposure.LocationChunkerEnv, notSearched(exposure.ReasonChildNotRecorded))),
		},
		{
			name: "a recorded child that has exited",
			mutate: func(t *testing.T, d *processDeployment) {
				d.children[supervise.ChildServe] = gone
			},
			want: with(pair(exposure.LocationServeArgs, exposure.LocationServeEnv, notSearched(exposure.ReasonNotRunning))),
		},
		{
			name: "the control record's state directory wins over the searched one",
			mutate: func(t *testing.T, d *processDeployment) {
				// The searched directory records other children; they are
				// not the supervised ones.
				other := supervise.State{Children: map[string]supervise.ChildState{
					supervise.ChildEmbedder: {State: supervise.ChildRunning, PID: serveRef.PID, StartIdentity: serveRef.Identity},
				}}
				if err := supervise.WriteState(d.searchedDir, other); err != nil {
					t.Fatalf("write supervisor state: %v", err)
				}
			},
			want: allRead,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			d := processDeployment{
				controlDir:    sharedControl,
				supervisedDir: filepath.Join(root, "supervised"),
				searchedDir:   filepath.Join(root, "searched"),
				children:      children(),
			}
			d.record = &supervise.ControlRecord{SupervisorPID: sup.PID, StartIdentity: sup.Identity, StateDir: d.supervisedDir}
			tc.mutate(t, &d)
			if d.controlDir == sharedControl {
				// The shared directory's record is rewritten per case.
				t.Cleanup(func() { _ = os.Remove(filepath.Join(sharedControl, supervise.ControlRecordFileName)) })
			}
			d.write(t)
			got := resultsByLocation(t, exposure.Check(context.Background(), exposure.Options{
				Matcher: m, StateDir: d.searchedDir, ControlDir: d.controlDir,
			}))
			assertResults(t, got, tc.want)
		})
	}
}
