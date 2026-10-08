package drainrun_test

// Unit tests for the drain-run driver's pre-flight, refusals and exit
// codes (SR-20 tooling). No test here gets as far as generating the
// backlog or starting a test serve: every Run stops at a refusal, at
// the disk pre-flight, or at the sidecar check, and the recall binary
// it is handed is a non-executable stand-in that would fail if it were
// ever launched. The whole drain, end to end, is test/acceptance's
// drain-tooling smoke test.
//
// Covers:
//   - the block-based test-database projection (TestDBBytes): pinned
//     byte counts, monotonic in messages, the block term following the
//     generator's split, and never below a measured small drain;
//   - the disk pre-flight arithmetic (CheckDisk) at the boundary, the
//     fixed "pending: disk" line, and the 70% watchdog report (a
//     warning, never a refusal);
//   - Run with an injected free-space reading: just below the
//     requirement gives "pending: disk", exit 3, nothing created, with
//     the projection sized for the run's messages and conversations
//     (or their defaults); exactly at it passes on to the sidecar check;
//   - every refusal, each with nothing created: missing or invalid
//     inputs (including fewer messages than conversations, refused
//     before the state directory exists), the production MCP port
//     (config.DefaultMCPPort and serve.mcp_port from a test-owned
//     supervisor config), an MCP port
//     already listened on, an existing state directory, a missing
//     parent, a state directory overlapping a production state
//     directory (default, RECALL_STATE_DIR, serve.state_dir), an
//     unloadable supervisor config, an embedder serving another model,
//     an embedder that does not answer, and an unhealthy chunker;
//   - ExitCode's mapping and FormatSummary for refused and pending
//     runs, and its single-prefix watchdog line (ok and warning).
//
// Every production path is pinned to a test-owned directory
// (testkit.PinProductionPaths); no test reads the real ~/.config or
// ~/.local/share. The fixture's MCP port comes from the serve band
// (testkit.PickServePort), since Run's port-in-use check binds it; other
// ports are held :0 listeners. The production MCP port is only ever
// passed as a value to be refused.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/test/perf/backlog"
	"github.com/gabemahoney/recall/test/perf/drainrun"
	"github.com/gabemahoney/recall/testkit"
)

// smallMessages and smallConversations size the backlog in Run tests.
// It is never generated; it only sizes the pre-flight's test-database
// term.
const (
	smallMessages      = 300
	smallConversations = 4
)

// required is the pre-flight requirement for a backlog of the given
// size, summed from the documented terms.
func required(messages, conversations int) uint64 {
	return drainrun.FloorBytes + drainrun.ProjectedDBBytes + drainrun.LogCapBytes + drainrun.TestDBBytes(messages, conversations)
}

// diskProbe is an injected Config.DiskUsage that records the paths it
// was asked about.
type diskProbe struct {
	stats drainrun.DiskStats
	err   error
	mu    sync.Mutex
	paths []string
}

func (d *diskProbe) usage(path string) (drainrun.DiskStats, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.paths = append(d.paths, path)
	return d.stats, d.err
}

func (d *diskProbe) calls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.paths...)
}

// fixture is one Run's inputs plus what the test inspects afterwards.
type fixture struct {
	cfg    drainrun.Config
	pp     testkit.ProductionPaths
	parent string
	disk   *diskProbe
	log    *bytes.Buffer
	tei    *testkit.FakeTEIServer
	llama  *testkit.FakeLlamaServer
}

// newFixture pins every production path to a test-owned directory and
// returns a Config that would pass every check: a new state directory
// in an empty test-owned parent, a free serve-band MCP port, both fake
// sidecars healthy, and ample free space. Run tests break one input.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		pp:     testkit.PinProductionPaths(t),
		parent: t.TempDir(),
		disk:   &diskProbe{stats: drainrun.DiskStats{Free: 4 * required(smallMessages, smallConversations)}},
		log:    &bytes.Buffer{},
		tei:    testkit.StartFakeTEIServer(t),
		llama:  testkit.StartFakeLlamaServer(t),
	}
	// No subprocess binds it (every Run here stops before serve), but
	// Run's port-in-use check binds it, so it must not be in the
	// ephemeral range another process can be handed meanwhile.
	port, err := testkit.PickServePort()
	if err != nil {
		t.Fatalf("pick a serve port: %v", err)
	}
	f.cfg = drainrun.Config{
		RecallBin:        standInBinary(t),
		StateDir:         filepath.Join(f.parent, "drain-state"),
		MCPPort:          port,
		TEIEndpoint:      f.tei.URL,
		LLMEndpoint:      f.llama.URL,
		EmbeddingModelID: f.tei.ModelID(),
		Seed:             backlog.DefaultSeed,
		Messages:         smallMessages,
		Conversations:    smallConversations,
		DiskUsage:        f.disk.usage,
		Log:              f.log,
	}
	return f
}

// standInBinary is an executable file that is not a program: Run's
// input check accepts it, and launching it would fail with an exec
// format error rather than run anything.
func standInBinary(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "recall-stand-in")
	if err := os.WriteFile(p, []byte("not a program\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// run calls Run with the fixture's Config.
func (f *fixture) run(t *testing.T) (drainrun.Result, error) {
	t.Helper()
	return drainrun.Run(context.Background(), f.cfg)
}

// assertNothingCreated fails when the run left its state directory, or
// anything else, behind in the test-owned parent.
func (f *fixture) assertNothingCreated(t *testing.T) {
	t.Helper()
	if _, err := os.Lstat(f.cfg.StateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state directory %s exists after the run (stat err %v)", f.cfg.StateDir, err)
	}
	entries, err := os.ReadDir(f.parent)
	if err != nil {
		t.Fatalf("read the parent: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("the parent holds %d entries after the run; want none", len(entries))
	}
}

func TestTestDBBytes_BlockProjection(t *testing.T) {
	t.Parallel()
	// test database = 48 MiB + 8 KiB x messages
	//                 + 2 (WAL) x 4 MiB (block) x 2 (item, chunk) x
	//                   sum over conversations of ceil(n / 1,024),
	// n split evenly, the first messages % conversations taking one
	// extra. Literal byte counts, so a change to the formula or its
	// constants shows here.
	consts := []struct {
		name      string
		got, want uint64
	}{
		{"TestDBBaseBytes (48 MiB)", drainrun.TestDBBaseBytes, 50_331_648},
		{"TestDBPerMessageBytes (8 KiB)", drainrun.TestDBPerMessageBytes, 8_192},
		{"TestDBBlockBytes (4 MiB)", drainrun.TestDBBlockBytes, 4_194_304},
		{"TestDBBlockRows", drainrun.TestDBBlockRows, 1_024},
		{"TestDBWALFactor", drainrun.TestDBWALFactor, 2},
	}
	for _, c := range consts {
		if c.got != c.want {
			t.Errorf("%s = %d; want %d", c.name, c.got, c.want)
		}
	}
	cases := []struct {
		name                    string
		messages, conversations int
		want                    uint64
		wantGB                  string
	}{
		{"default size, 50 blocks", backlog.DefaultMessages, backlog.DefaultConversations, 1_298_792_448, "1.21"},
		{"half size", 25_000, 50, 1_093_992_448, "1.02"},
		{"double size, two blocks each", 100_000, 50, 2_547_253_248, "2.37"},
		{"double conversations", 50_000, 100, 2_137_653_248, "1.99"},
		{"smoke size", 300, 4, 119_898_112, "0.11"},
		{"one message", 1, 1, 67_117_056, "0.06"},
		{"one conversation, three blocks", 2_400, 1, 120_324_096, "0.11"},
		{"exactly one block each", 2_048, 2, 100_663_296, "0.09"},
		{"the extra message opens a block", 2_049, 2, 117_448_704, "0.11"},
		{"no conversations: no block term", 300, 0, 52_789_248, "0.05"},
		{"zero messages is the base alone", 0, 50, 50_331_648, "0.05"},
		{"negative messages is the base alone", -5, 50, 50_331_648, "0.05"},
	}
	for _, tc := range cases {
		got := drainrun.TestDBBytes(tc.messages, tc.conversations)
		if got != tc.want {
			t.Errorf("%s: TestDBBytes(%d, %d) = %d; want %d", tc.name, tc.messages, tc.conversations, got, tc.want)
		}
		if gb := fmt.Sprintf("%.2f", float64(got)/float64(drainrun.GB)); gb != tc.wantGB {
			t.Errorf("%s: TestDBBytes(%d, %d) renders %s GB; want %s GB", tc.name, tc.messages, tc.conversations, gb, tc.wantGB)
		}
	}
}

// measuredTestDB are test-database sizes (file plus WAL and shm, as
// Result.TestDBBytes reports them) at the end of completed small drains
// against the fake sidecars: the drain-tooling smoke runs and a sweep
// over the sizes the projection was calibrated on. The ~90 MB noted for
// 300 messages is taken as 90 MiB.
var measuredTestDB = []struct {
	messages, conversations int
	bytes                   uint64
}{
	{300, 1, 26_075_264},
	{300, 2, 51_503_736},
	{300, 4, 85_213_384},
	{300, 4, 87_174_480},
	{300, 4, 90_276_816},
	{300, 4, 91_504_600},
	{300, 4, 90 << 20},
	{300, 8, 165_301_296},
	{300, 16, 285_505_312},
	{1_200, 4, 115_272_840},
	{2_400, 4, 112_135_224},
	{2_400, 1, 71_775_152},
}

func TestTestDBBytes_MonotonicAndNeverBelowAMeasuredRun(t *testing.T) {
	t.Parallel()
	for _, m := range measuredTestDB {
		if got := drainrun.TestDBBytes(m.messages, m.conversations); got < m.bytes {
			t.Errorf("TestDBBytes(%d, %d) = %d; below the measured %d", m.messages, m.conversations, got, m.bytes)
		}
	}

	// Monotonic in messages for every conversation count: each message
	// adds at least the per-message term, and never takes a block away.
	for _, convs := range []int{1, 2, 3, 4, 7, 16, 50, 100} {
		prev := drainrun.TestDBBytes(convs-1, convs)
		for m := convs; m <= 3*drainrun.TestDBBlockRows*convs+7; m++ {
			got := drainrun.TestDBBytes(m, convs)
			if got < prev+drainrun.TestDBPerMessageBytes {
				t.Fatalf("TestDBBytes(%d, %d) = %d; want at least TestDBBytes(%d, %d) + 8 KiB = %d",
					m, convs, got, m-1, convs, prev+drainrun.TestDBPerMessageBytes)
			}
			prev = got
		}
	}

	// The block term follows the generator's own split: the closed form
	// equals the sum over backlog.NewPlan's conversations.
	for _, sz := range []struct{ messages, conversations int }{
		{1, 1}, {300, 4}, {1_023, 1}, {1_024, 1}, {1_025, 1}, {2_049, 2}, {3_075, 3},
		{5_000, 7}, {2_400, 1}, {backlog.DefaultMessages, backlog.DefaultConversations}, {51_250, 50}, {51_251, 50},
	} {
		plan, err := backlog.NewPlan(backlog.Params{Seed: 1, Messages: sz.messages, Conversations: sz.conversations})
		if err != nil {
			t.Fatalf("NewPlan(%d, %d): %v", sz.messages, sz.conversations, err)
		}
		var blocks uint64
		for _, c := range plan.Conversations {
			blocks += (uint64(c.Messages) + drainrun.TestDBBlockRows - 1) / drainrun.TestDBBlockRows
		}
		want := drainrun.TestDBBaseBytes + drainrun.TestDBPerMessageBytes*uint64(sz.messages) +
			drainrun.TestDBWALFactor*drainrun.TestDBBlockBytes*2*blocks
		if got := drainrun.TestDBBytes(sz.messages, sz.conversations); got != want {
			t.Errorf("TestDBBytes(%d, %d) = %d; want %d from the plan's split (%d blocks per kind)",
				sz.messages, sz.conversations, got, want, blocks)
		}
	}
}

func TestCheckDisk_Boundary(t *testing.T) {
	t.Parallel()
	req := required(backlog.DefaultMessages, backlog.DefaultConversations)
	// 8 GB + 0.5 GB + 0.1 GB + 1,298,792,448 bytes (1.21 GB): 9.81 GB.
	if req != 10_532_972_134 {
		t.Fatalf("requirement at the default size = %d; want 10532972134 (9.81 GB)", req)
	}
	cases := []struct {
		name   string
		free   uint64
		wantOK bool
	}{
		{"well above", 2 * req, true},
		{"just above", req + 1, true},
		{"exactly at", req, true},
		{"just below", req - 1, false},
		{"nothing free", 0, false},
	}
	for _, tc := range cases {
		p := drainrun.CheckDisk("/test-owned/parent", drainrun.DiskStats{Free: tc.free}, backlog.DefaultMessages, backlog.DefaultConversations)
		if p.OK != tc.wantOK {
			t.Errorf("%s: free %d, required %d: OK = %t; want %t", tc.name, tc.free, req, p.OK, tc.wantOK)
		}
		if p.Required != req || p.Floor != drainrun.FloorBytes || p.ProjectedDB != drainrun.ProjectedDBBytes ||
			p.LogCap != drainrun.LogCapBytes || p.TestDB != 1_298_792_448 {
			t.Errorf("%s: terms %+v do not add up to the documented requirement", tc.name, p)
		}
		wantPrefix := "pre-flight: ok: "
		if !tc.wantOK {
			wantPrefix = "pending: disk: "
		}
		if !strings.HasPrefix(p.Line(), wantPrefix) {
			t.Errorf("%s: Line() = %q; want prefix %q", tc.name, p.Line(), wantPrefix)
		}
	}
}

func TestPreFlight_PendingLineFormat(t *testing.T) {
	t.Parallel()
	req := required(backlog.DefaultMessages, backlog.DefaultConversations)
	free := req - 1
	p := drainrun.CheckDisk("/test-owned/parent", drainrun.DiskStats{Free: free}, backlog.DefaultMessages, backlog.DefaultConversations)
	want := fmt.Sprintf("pending: disk: free 9.81 GB (%d bytes) on /test-owned/parent; required 9.81 GB (%d bytes) = "+
		"floor 8.00 GB + projected database 0.50 GB + log cap 0.10 GB + test database 1.21 GB", free, req)
	if got := p.PendingLine(); got != want {
		t.Fatalf("PendingLine:\n got %q\nwant %q", got, want)
	}
}

func TestPreFlight_WatchdogWarnsAbove70PercentWithoutRefusing(t *testing.T) {
	t.Parallel()
	total := 100 * drainrun.GB
	testDB := drainrun.TestDBBytes(backlog.DefaultMessages, backlog.DefaultConversations)
	cases := []struct {
		name       string
		total      uint64
		free       uint64
		wantPass   bool
		wantPrefix string // "" means no watchdog line
	}{
		{"total unknown", 0, 50 * drainrun.GB, true, ""},
		{"well below", total, 60 * drainrun.GB, true, "pre-flight: projected disk use"},
		// used = 70 GB - testDB, plus the test database: exactly 70%.
		{"exactly at", total, 30*drainrun.GB + testDB, true, "pre-flight: projected disk use"},
		{"just above", total, 30*drainrun.GB + testDB - drainrun.GB/100, false, "warning: watchdog: "},
		{"far above", total, 10 * drainrun.GB, false, "warning: watchdog: "},
	}
	for _, tc := range cases {
		p := drainrun.CheckDisk("/test-owned/parent", drainrun.DiskStats{Free: tc.free, Total: tc.total}, backlog.DefaultMessages, backlog.DefaultConversations)
		if !p.OK {
			t.Errorf("%s: free %d fails the pre-flight; the watchdog cases need it to pass", tc.name, tc.free)
		}
		if p.PassesWatchdog() != tc.wantPass {
			t.Errorf("%s: projected %.2f%%: PassesWatchdog = %t; want %t", tc.name, p.ProjectedUsedPercent, p.PassesWatchdog(), tc.wantPass)
		}
		line := p.WatchdogLine()
		switch {
		case tc.wantPrefix == "" && line != "":
			t.Errorf("%s: WatchdogLine = %q; want none", tc.name, line)
		case tc.wantPrefix != "" && !strings.HasPrefix(line, tc.wantPrefix):
			t.Errorf("%s: WatchdogLine = %q; want prefix %q", tc.name, line, tc.wantPrefix)
		}
	}
}

func TestRun_JustBelowRequirementIsPendingDisk(t *testing.T) {
	cases := []struct {
		name                    string
		messages, conversations int
		// sizedM, sizedC are the sizes the pre-flight must project for.
		sizedM, sizedC int
	}{
		{"small backlog", smallMessages, smallConversations, smallMessages, smallConversations},
		// Conversations 0 takes the default 50: the projection's block
		// term is sized for 50 conversations, not 4.
		{"small backlog, default conversations", smallMessages, 0, smallMessages, backlog.DefaultConversations},
		// Messages and conversations 0 take the 50,000 / 50 default: the
		// pre-flight sizes the test database for it, and nothing is
		// generated.
		{"default size", 0, 0, backlog.DefaultMessages, backlog.DefaultConversations},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.cfg.Messages, f.cfg.Conversations = tc.messages, tc.conversations
			f.disk.stats = drainrun.DiskStats{Free: required(tc.sizedM, tc.sizedC) - 1}

			res, err := f.run(t)
			if err != nil {
				t.Fatalf("Run: %v; want no error for pending: disk", err)
			}
			if res.Verdict != drainrun.VerdictPendingDisk || res.PreFlight.OK {
				t.Fatalf("verdict %q, pre-flight OK %t; want %q, false", res.Verdict, res.PreFlight.OK, drainrun.VerdictPendingDisk)
			}
			if want := drainrun.TestDBBytes(tc.sizedM, tc.sizedC); res.PreFlight.TestDB != want {
				t.Fatalf("pre-flight test database %d; want %d for %d messages over %d conversations",
					res.PreFlight.TestDB, want, tc.sizedM, tc.sizedC)
			}
			if got := drainrun.ExitCode(res, err); got != 3 {
				t.Fatalf("exit code %d; want 3", got)
			}
			if calls := f.disk.calls(); len(calls) != 1 || calls[0] != f.parent {
				t.Fatalf("free space read for %v; want once, for the parent %s", calls, f.parent)
			}
			f.assertNothingCreated(t)

			pending := res.PreFlight.PendingLine()
			if !strings.HasPrefix(pending, "pending: disk: free ") || !strings.Contains(pending, " on "+f.parent+";") {
				t.Fatalf("pending line %q does not name the free space on the parent", pending)
			}
			if !strings.Contains(f.log.String(), "drainrun: "+pending+"\n") {
				t.Fatalf("log does not carry the pending line:\n%s", f.log)
			}
			if got, want := drainrun.FormatSummary(res), "verdict: pending: disk\n"+pending+"\n"; got != want {
				t.Fatalf("summary:\n%q\nwant\n%q", got, want)
			}
		})
	}
}

func TestRun_ExactlyAtRequirementPassesToTheSidecarCheck(t *testing.T) {
	// Each case passes the pre-flight with exactly the required free
	// space (and a watchdog warning, which must not refuse), then fails
	// the sidecar check, so the run stops before it creates anything.
	cases := []struct {
		name   string
		mutate func(f *fixture)
		want   string
	}{
		{"embedder serves another model", func(f *fixture) { f.cfg.EmbeddingModelID = "example-org/another-model" }, "not the given embedding model ID"},
		{"embedder does not answer", func(f *fixture) { f.tei.SetHealthy(false) }, "does not answer"},
		{"chunker not healthy", func(f *fixture) { f.llama.SetHealthy(false) }, "is not healthy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			req := required(smallMessages, smallConversations)
			// A quarter of the filesystem free: projected use is above 75%.
			f.disk.stats = drainrun.DiskStats{Free: req, Total: 4 * req}
			tc.mutate(f)

			res, err := f.run(t)
			if !errors.Is(err, drainrun.ErrRefused) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Run = %v; want ErrRefused naming %q", err, tc.want)
			}
			if !res.PreFlight.OK || res.PreFlight.Free != res.PreFlight.Required {
				t.Fatalf("pre-flight %+v; want OK at exactly the requirement", res.PreFlight)
			}
			if res.Verdict != drainrun.VerdictFailed || drainrun.ExitCode(res, err) != drainrun.ExitFailed {
				t.Fatalf("verdict %q, exit %d; want failed, 1", res.Verdict, drainrun.ExitCode(res, err))
			}
			log := f.log.String()
			if !strings.Contains(log, "drainrun: pre-flight: ok: ") || !strings.Contains(log, "drainrun: warning: watchdog: ") {
				t.Fatalf("log lacks the pre-flight ok line or the watchdog warning:\n%s", log)
			}
			if f.llama.Completions() != 0 {
				t.Fatalf("the chunker answered %d completions; the run must stop before serve", f.llama.Completions())
			}
			f.assertNothingCreated(t)
			if summary := drainrun.FormatSummary(res); !strings.Contains(summary, "\nwatchdog: warning: projected disk use ") ||
				!strings.Contains(summary, "state_dir_removed: false\n") {
				t.Fatalf("summary of a run stopped after the pre-flight:\n%s", summary)
			}
		})
	}
}

func TestFormatSummary_WatchdogLineCarriesOnePrefix(t *testing.T) {
	t.Parallel()
	req := required(smallMessages, smallConversations)
	cases := []struct {
		name  string
		disk  drainrun.DiskStats
		want  string // "" means no watchdog line
		above bool
	}{
		{"ok", drainrun.DiskStats{Free: 4 * req, Total: 8 * req}, "watchdog: ok: projected disk use ", false},
		{"warning", drainrun.DiskStats{Free: req, Total: 4 * req}, "watchdog: warning: projected disk use ", true},
		{"total unknown", drainrun.DiskStats{Free: req}, "", false},
	}
	for _, tc := range cases {
		res := drainrun.Result{
			Verdict:   drainrun.VerdictFailed,
			StateDir:  "/test-owned/parent/drain-state",
			MCPPort:   1,
			PreFlight: drainrun.CheckDisk("/test-owned/parent", tc.disk, smallMessages, smallConversations),
		}
		summary := drainrun.FormatSummary(res)
		var lines []string
		for _, l := range strings.Split(summary, "\n") {
			if strings.HasPrefix(l, "watchdog:") {
				lines = append(lines, l)
			}
		}
		if tc.want == "" {
			if len(lines) != 0 {
				t.Errorf("%s: watchdog lines %q; want none", tc.name, lines)
			}
			continue
		}
		if len(lines) != 1 || !strings.HasPrefix(lines[0], tc.want) {
			t.Errorf("%s: watchdog lines %q; want one starting %q", tc.name, lines, tc.want)
			continue
		}
		// The key appears once: no "watchdog:" or "pre-flight:" left
		// over from the log line's own prefix after the status.
		rest := strings.TrimPrefix(lines[0], "watchdog: ")
		if strings.Contains(rest, "watchdog:") || strings.Contains(rest, "pre-flight:") {
			t.Errorf("%s: watchdog line %q repeats a prefix", tc.name, lines[0])
		}
		if got := strings.Contains(rest, "is above 70%"); got != tc.above {
			t.Errorf("%s: watchdog line %q: says above 70%% = %t; want %t", tc.name, lines[0], got, tc.above)
		}
		if n := strings.Count(summary, "\npre-flight: ok: "); n != 1 {
			t.Errorf("%s: summary has %d pre-flight lines; want one:\n%s", tc.name, n, summary)
		}
	}
}

func TestRun_RefusesFewerMessagesThanConversationsBeforeCreatingAnything(t *testing.T) {
	f := newFixture(t)
	f.cfg.Messages, f.cfg.Conversations = 3, 5
	res, err := f.run(t)
	// assertRefused also checks that no free space was read and the
	// state directory was never created.
	assertRefused(t, f, res, err, "must be at least Conversations")
}

func TestRun_FreeSpaceReadErrorCreatesNothing(t *testing.T) {
	f := newFixture(t)
	f.disk.err = errors.New("statfs stand-in failure")
	res, err := f.run(t)
	if err == nil || !strings.Contains(err.Error(), "statfs stand-in failure") {
		t.Fatalf("Run = %v; want the free-space read error", err)
	}
	if drainrun.ExitCode(res, err) != drainrun.ExitFailed {
		t.Fatalf("exit %d; want 1", drainrun.ExitCode(res, err))
	}
	f.assertNothingCreated(t)
}

func TestRun_RefusesInvalidInputs(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, f *fixture)
		want   string
	}{
		{"no recall binary", func(t *testing.T, f *fixture) { f.cfg.RecallBin = "" }, "recall binary"},
		{"no state directory", func(t *testing.T, f *fixture) { f.cfg.StateDir = "" }, "state directory"},
		{"no MCP port", func(t *testing.T, f *fixture) { f.cfg.MCPPort = 0 }, "MCP port"},
		{"no embedder endpoint", func(t *testing.T, f *fixture) { f.cfg.TEIEndpoint = "" }, "embedding sidecar endpoint"},
		{"no chunker endpoint", func(t *testing.T, f *fixture) { f.cfg.LLMEndpoint = "" }, "chunking sidecar endpoint"},
		{"blank embedding model ID", func(t *testing.T, f *fixture) { f.cfg.EmbeddingModelID = "  " }, "embedding model ID"},
		{"MCP port above range", func(t *testing.T, f *fixture) { f.cfg.MCPPort = 65536 }, "out of range"},
		{"negative MCP port", func(t *testing.T, f *fixture) { f.cfg.MCPPort = -1 }, "out of range"},
		{"negative messages", func(t *testing.T, f *fixture) { f.cfg.Messages = -1 }, "negative"},
		{"negative conversations", func(t *testing.T, f *fixture) { f.cfg.Conversations = -1 }, "negative"},
		{"non-loopback embedder", func(t *testing.T, f *fixture) { f.cfg.TEIEndpoint = "http://example.com:1" }, "not a loopback"},
		{"non-http chunker", func(t *testing.T, f *fixture) { f.cfg.LLMEndpoint = "ftp://127.0.0.1:1" }, "not a loopback"},
		{"recall binary not executable", func(t *testing.T, f *fixture) {
			p := filepath.Join(t.TempDir(), "plain")
			if err := os.WriteFile(p, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			f.cfg.RecallBin = p
		}, "not an executable file"},
		{"recall binary is a directory", func(t *testing.T, f *fixture) { f.cfg.RecallBin = t.TempDir() }, "not an executable file"},
		{"recall binary missing", func(t *testing.T, f *fixture) {
			f.cfg.RecallBin = filepath.Join(t.TempDir(), "absent")
		}, "not an executable file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			tc.mutate(t, f)
			res, err := f.run(t)
			assertRefused(t, f, res, err, tc.want)
		})
	}
}

func TestRun_RefusesProductionAndOccupiedTargets(t *testing.T) {
	cases := []struct {
		name string
		// mutate runs after the production paths are pinned. existing
		// reports that the state directory it leaves exists, so the
		// refusal must leave it as it was rather than absent.
		mutate func(t *testing.T, f *fixture, pp testkit.ProductionPaths) (existing bool)
		want   string
	}{
		{"default production MCP port", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			f.cfg.MCPPort = config.DefaultMCPPort
			return false
		}, "production serve's MCP port"},
		{"serve.mcp_port from the supervisor config", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			fx := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantFull)
			fx.Setenv(t)
			if fx.MCPPort == 0 || fx.MCPPort == config.DefaultMCPPort {
				t.Fatalf("the full supervisor config variant writes serve.mcp_port %d; want a non-default port", fx.MCPPort)
			}
			f.cfg.MCPPort = fx.MCPPort
			return false
		}, "production serve's MCP port"},
		{"MCP port already listened on", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			t.Cleanup(func() { _ = l.Close() })
			f.cfg.MCPPort = l.Addr().(*net.TCPAddr).Port
			return false
		}, "already in use"},
		{"state directory already exists", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			if err := os.Mkdir(f.cfg.StateDir, 0o755); err != nil {
				t.Fatal(err)
			}
			return true
		}, "already exists"},
		{"state directory's parent missing", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			f.cfg.StateDir = filepath.Join(f.parent, "absent", "drain-state")
			return false
		}, "parent"},
		{"the default production state directory", func(t *testing.T, f *fixture, pp testkit.ProductionPaths) bool {
			f.cfg.StateDir = pp.DefaultStateDir
			return false
		}, "production state directory"},
		{"inside the default production state directory", func(t *testing.T, f *fixture, pp testkit.ProductionPaths) bool {
			if err := os.MkdirAll(pp.DefaultStateDir, 0o755); err != nil {
				t.Fatal(err)
			}
			f.cfg.StateDir = filepath.Join(pp.DefaultStateDir, "drain-state")
			return false
		}, "production state directory"},
		{"containing RECALL_STATE_DIR", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			t.Setenv(config.StateDirEnvVar, filepath.Join(f.cfg.StateDir, "env-state"))
			return false
		}, "production state directory"},
		{"inside serve.state_dir from the supervisor config", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			fx := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMinimal)
			fx.Setenv(t)
			if fx.StateDir == "" {
				t.Fatal("the minimal supervisor config variant writes no serve.state_dir")
			}
			f.cfg.StateDir = filepath.Join(fx.StateDir, "drain-state")
			return false
		}, "production state directory"},
		{"supervisor config does not load", func(t *testing.T, f *fixture, _ testkit.ProductionPaths) bool {
			fx := testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantUnparsable)
			fx.Setenv(t)
			return false
		}, "does not load"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			existing := tc.mutate(t, f, f.pp)
			res, err := f.run(t)
			if existing {
				assertRefusedKeeping(t, f, res, err, tc.want)
				return
			}
			assertRefused(t, f, res, err, tc.want)
		})
	}
}

// assertRefused checks a refusal: ErrRefused naming want, verdict
// failed, exit 1, no pre-flight, no free-space read, a verdict-only
// summary, and nothing created.
func assertRefused(t *testing.T, f *fixture, res drainrun.Result, err error, want string) {
	t.Helper()
	assertRefusedKeeping(t, f, res, err, want)
	if _, serr := os.Lstat(f.cfg.StateDir); f.cfg.StateDir != "" && !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("refused run left %s behind (stat err %v)", f.cfg.StateDir, serr)
	}
	if entries, rerr := os.ReadDir(f.parent); rerr != nil || len(entries) != 0 {
		t.Fatalf("refused run left %d entries in the parent (read err %v)", len(entries), rerr)
	}
}

// assertRefusedKeeping is assertRefused for a state directory that
// existed before the run: it must still exist, empty.
func assertRefusedKeeping(t *testing.T, f *fixture, res drainrun.Result, err error, want string) {
	t.Helper()
	if !errors.Is(err, drainrun.ErrRefused) || !strings.Contains(err.Error(), want) {
		t.Fatalf("Run = %v; want ErrRefused naming %q", err, want)
	}
	if res.Verdict != drainrun.VerdictFailed || drainrun.ExitCode(res, err) != drainrun.ExitFailed {
		t.Fatalf("verdict %q, exit %d; want failed, 1", res.Verdict, drainrun.ExitCode(res, err))
	}
	if calls := f.disk.calls(); len(calls) != 0 {
		t.Fatalf("free space read for %v; a refusal comes before the pre-flight", calls)
	}
	if got := drainrun.FormatSummary(res); got != "verdict: failed\n" {
		t.Fatalf("summary of a refused run = %q; want only the verdict", got)
	}
	if f.cfg.StateDir == "" {
		return
	}
	if info, serr := os.Lstat(f.cfg.StateDir); serr == nil {
		if !info.IsDir() {
			t.Fatalf("%s is no longer a directory", f.cfg.StateDir)
		}
		if entries, _ := os.ReadDir(f.cfg.StateDir); len(entries) != 0 {
			t.Fatalf("refused run wrote %d entries into %s", len(entries), f.cfg.StateDir)
		}
	}
}

func TestExitCode(t *testing.T) {
	t.Parallel()
	failure := errors.New("stand-in failure")
	cases := []struct {
		verdict drainrun.Verdict
		err     error
		want    int
	}{
		{drainrun.VerdictCompleted, nil, 0},
		{drainrun.VerdictFailed, nil, 1},
		{drainrun.VerdictPendingDisk, nil, 3},
		{drainrun.VerdictTimeout, nil, 4},
		{drainrun.VerdictInterrupted, nil, 5},
		{"", nil, 1},
		// Any error, including a failed teardown after a completed
		// drain, exits 1.
		{drainrun.VerdictCompleted, failure, 1},
		{drainrun.VerdictPendingDisk, failure, 1},
		{drainrun.VerdictTimeout, failure, 1},
		{drainrun.VerdictInterrupted, failure, 1},
	}
	for _, tc := range cases {
		if got := drainrun.ExitCode(drainrun.Result{Verdict: tc.verdict}, tc.err); got != tc.want {
			t.Errorf("ExitCode(%q, %v) = %d; want %d", tc.verdict, tc.err, got, tc.want)
		}
	}
}
