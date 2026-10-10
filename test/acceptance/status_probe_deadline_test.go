package acceptance

// Serve's probe deadline in tests of a real process (b.aws).
//
// A real `recall serve` and the built `recall` CLI run every availability
// probe under serve's own deadline (availability.DefaultProbeTimeout,
// 500ms), which is product behaviour these tests do not change. On a
// loaded host a probe of a healthy or quickly failing dependency can miss
// it and report its timeout result: the reason's
// availability.FormatTimeoutReason form or, for the supervisor read, the
// unreadable verdict. Status names one reason per path by precedence
// (availability.Aggregate: upgrade, then database, embedder and chunker),
// so a database or embedder timeout can show in place of the reason under
// test, and a timeout on one surface makes two surfaces' statuses differ.
//
// The helpers here apply docs/guides/test-writing-guide.md's rule for a
// real process: read status again, under a wall-clock deadline, while any
// surface shows a probe's timeout result, then judge the last read, in
// which the reason under test may be bare or in its timeout form
// (reasonOrItsTimeout). They read again on every timeout result, the
// reason under test's own included, so that a comparison of two surfaces
// or with a golden does not fail on one surface's timeout; each fake
// these tests fail answers at once, so its own timeout form comes from
// load alone. A read that still shows a timeout at the deadline is judged
// as it is, so a probe that never answers in time still fails the test.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// probeAnswerWait bounds the rereads: a backstop far beyond what a
	// loaded host needs to answer every probe in time once.
	probeAnswerWait = time.Minute

	// probeAnswerPoll is the pause between two reads.
	probeAnswerPoll = 100 * time.Millisecond

	// probeAnswerTimeout bounds the context of a test whose status reads
	// go through these helpers: room for the rereads' wait and the test's
	// other steps.
	probeAnswerTimeout = 3 * time.Minute
)

// probeTimeoutReasons are the reasons a database, embedder or chunker
// probe reports when it misses serve's deadline.
var probeTimeoutReasons = []string{
	availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, availability.DefaultProbeTimeout),
	availability.FormatTimeoutReason(availability.ReasonEmbedderDown, availability.DefaultProbeTimeout),
	availability.FormatTimeoutReason(availability.ReasonChunkerDown, availability.DefaultProbeTimeout),
}

// reasonOrItsTimeout reports whether got is want, bare or in the timeout
// form a probe past serve's deadline reports.
func reasonOrItsTimeout(got, want string) bool {
	return got == want || got == availability.FormatTimeoutReason(want, availability.DefaultProbeTimeout)
}

// statusSign names what in st shows a probe that missed serve's
// deadline, or returns "" when nothing does.
type statusSign func(st availability.Status) string

// probeTimeoutSign is the statusSign every read through these helpers
// checks: a path's reason in a probe's timeout form, or the supervisor
// block's unreadable verdict, which a supervisor read past the deadline
// reports. No scenario read through these helpers writes an unreadable
// supervisor state.
func probeTimeoutSign(st availability.Status) string {
	for _, p := range []struct{ path, reason string }{
		{testkit.StatusFieldQuery, st.Query.Reason},
		{testkit.StatusFieldIngest, st.Ingest.Reason},
	} {
		if slices.Contains(probeTimeoutReasons, p.reason) {
			return fmt.Sprintf("%s reason %q", p.path, p.reason)
		}
	}
	if st.Supervisor != nil && st.Supervisor.Heartbeat == availability.SupervisorUnreadable {
		return "supervisor block unreadable"
	}
	return ""
}

// connectorBlockMissing is the statusSign of a connector health read
// past the deadline: the connector block is left out. Only a test of a
// deployment whose block its callers always see uses it.
func connectorBlockMissing(st availability.Status) string {
	if len(st.Connectors) == 0 {
		return "no connector block"
	}
	return ""
}

// statusesSign returns the first sign, by surface name, that any status
// in sts shows: probeTimeoutSign's or one of also's.
func statusesSign(sts map[string]availability.Status, also ...statusSign) string {
	signs := append([]statusSign{probeTimeoutSign}, also...)
	for _, surface := range slices.Sorted(maps.Keys(sts)) {
		for _, sign := range signs {
			if s := sign(sts[surface]); s != "" {
				return surface + ": " + s
			}
		}
	}
	return ""
}

// rawStatusSign is probeTimeoutSign for one surface's raw status output:
// status JSON (CLI --json, MCP text) is decoded and checked; any other
// output (the CLI table) is searched for a timeout reason and the
// supervisor table's unreadable line. JSON that does not decode shows no
// sign, so the caller's own checks report it.
func rawStatusSign(raw []byte) string {
	var st availability.Status
	if json.Valid(raw) {
		if json.Unmarshal(raw, &st) != nil {
			return ""
		}
		return probeTimeoutSign(st)
	}
	for _, r := range probeTimeoutReasons {
		if bytes.Contains(raw, []byte(r)) {
			return fmt.Sprintf("reason %q", r)
		}
	}
	if bytes.Contains(raw, []byte(testkit.SupervisorTableLinePrefix+testkit.SupervisorHeartbeatUnreadable)) {
		return "supervisor block unreadable"
	}
	return ""
}

// untilProbesAnswer calls read, and again while sign names a probe
// timeout in its result, for up to probeAnswerWait or until ctx ends,
// pausing probeAnswerPoll between reads. It returns the last read: one
// that shows no probe timeout, or the one at the deadline, which the
// caller judges as it is. sign gets the read's error too: a read that
// failed outright shows no sign, so it is returned at once.
func untilProbesAnswer[T any](t testing.TB, ctx context.Context, read func() (T, error), sign func(T, error) string) (T, error) {
	t.Helper()
	return untilProbesAnswerWithin(t, ctx, probeAnswerWait, read, sign)
}

// untilProbesAnswerWithin is untilProbesAnswer with wait in place of
// probeAnswerWait.
func untilProbesAnswerWithin[T any](t testing.TB, ctx context.Context, wait time.Duration, read func() (T, error), sign func(T, error) string) (T, error) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		v, err := read()
		s := sign(v, err)
		if s == "" {
			return v, err
		}
		if !time.Now().Before(deadline) {
			t.Logf("a probe still misses serve's %s deadline after %s of reads (%s); judging this read", availability.DefaultProbeTimeout, wait, s)
			return v, err
		}
		t.Logf("a probe missed serve's %s deadline (%s); reading status again", availability.DefaultProbeTimeout, s)
		select {
		case <-ctx.Done():
			t.Logf("the test's context ended (%v) before a read without a probe timeout; judging the last read", context.Cause(ctx))
			return v, err
		case <-time.After(probeAnswerPoll):
		}
	}
}

// statusUntilProbesAnswer reads status declaring c on both surfaces of h
// (testkit.StatusCaller, which also compares them), and again while
// either shows a probe timeout (probeTimeoutSign or one of also's).
func statusUntilProbesAnswer(t testing.TB, ctx context.Context, h *testkit.ServeHarness, c testkit.SurfaceCaller, also ...statusSign) (map[string]availability.Status, error) {
	t.Helper()
	return untilProbesAnswer(t, ctx, func() (map[string]availability.Status, error) {
		return testkit.StatusCaller(ctx, h, c)
	}, func(sts map[string]availability.Status, _ error) string {
		return statusesSign(sts, also...)
	})
}

// cliStatusUntilProbesAnswer reads the CLI's status (testkit.RunCLIStatus)
// of h, and again while it shows a probe timeout (probeTimeoutSign).
func cliStatusUntilProbesAnswer(t testing.TB, ctx context.Context, h *testkit.ServeHarness) (availability.Status, error) {
	t.Helper()
	return untilProbesAnswer(t, ctx, func() (availability.Status, error) {
		return testkit.RunCLIStatus(ctx, h)
	}, func(st availability.Status, err error) string {
		if err != nil {
			return ""
		}
		return probeTimeoutSign(st)
	})
}

// cliStatusOutputUntilProbesAnswer runs `recall status` declaring c
// against h (testkit.RunCLIStatusOutputCaller, with --json when asJSON),
// and again while its output shows a probe timeout (rawStatusSign or
// one of also's).
func cliStatusOutputUntilProbesAnswer(t testing.TB, ctx context.Context, h *testkit.ServeHarness, asJSON bool, c testkit.SurfaceCaller, also ...func(out []byte) string) ([]byte, error) {
	t.Helper()
	return untilProbesAnswer(t, ctx, func() ([]byte, error) {
		return testkit.RunCLIStatusOutputCaller(ctx, h, asJSON, c)
	}, func(out []byte, err error) string {
		if err != nil {
			return ""
		}
		for _, sign := range append([]func([]byte) string{rawStatusSign}, also...) {
			if s := sign(out); s != "" {
				return s
			}
		}
		return ""
	})
}

// ---------------------------------------------------------------------
// The helpers' own tests: no serve, scripted reads.
// ---------------------------------------------------------------------

// TestReasonOrItsTimeout: the reason under test passes bare or in its
// timeout form at serve's deadline, and nothing else does.
func TestReasonOrItsTimeout(t *testing.T) {
	t.Parallel()
	want := availability.ReasonEmbedderDown
	for _, c := range []struct {
		name string
		got  string
		ok   bool
	}{
		{"bare reason", want, true},
		{"its timeout form", availability.FormatTimeoutReason(want, availability.DefaultProbeTimeout), true},
		{"a higher-precedence probe's timeout form", availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, availability.DefaultProbeTimeout), false},
		{"another reason bare", availability.ReasonChunkerDown, false},
		{"its timeout form at another deadline", availability.FormatTimeoutReason(want, time.Second), false},
		{"the reason with other text after it", want + ": something else", false},
		{"no reason", "", false},
	} {
		if got := reasonOrItsTimeout(c.got, want); got != c.ok {
			t.Errorf("%s: reasonOrItsTimeout(%q, %q) = %v; want %v", c.name, c.got, want, got, c.ok)
		}
	}
}

// TestUntilProbesAnswer: status is read again while a surface shows a
// probe's timeout result, and the read that shows none, or the last one
// at the deadline, is returned; a failed read is returned at once.
func TestUntilProbesAnswer(t *testing.T) {
	t.Parallel()
	timeoutOf := func(reason string) string {
		return availability.FormatTimeoutReason(reason, availability.DefaultProbeTimeout)
	}
	down := func(reason string) availability.Status {
		return availability.Status{
			Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
			Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: reason},
		}
	}
	chunkerDown := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
	}
	unreadable := chunkerDown
	unreadable.Supervisor = &availability.SupervisorStatus{Heartbeat: availability.SupervisorUnreadable}
	withBlock := chunkerDown
	withBlock.Connectors = []availability.ConnectorStatus{{Name: testkit.JSONLInstance}}
	pair := func(cli, mcp availability.Status) map[string]availability.Status {
		return map[string]availability.Status{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}
	}
	errDiverge := errors.New("surfaces diverge")
	errTransport := errors.New("transport failed")
	type read struct {
		sts map[string]availability.Status
		err error
	}

	for _, c := range []struct {
		name  string
		reads []read
		// pastDeadline reads with no wait left; cancelled with the
		// context already ended. Otherwise the wait is probeAnswerWait.
		pastDeadline, cancelled bool
		also                    []statusSign
		wantReads               int
	}{
		{
			name:      "no probe timeout: one read",
			reads:     []read{{sts: pair(chunkerDown, chunkerDown)}},
			wantReads: 1,
		},
		{
			name: "a higher-precedence timeout form, then the reason under test",
			reads: []read{
				{sts: pair(down(timeoutOf(availability.ReasonDatabaseUnavailable)), chunkerDown), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			wantReads: 2,
		},
		{
			name: "the reason under test's own timeout form on one surface",
			reads: []read{
				{sts: pair(down(availability.ReasonEmbedderDown), down(timeoutOf(availability.ReasonEmbedderDown))), err: errDiverge},
				{sts: pair(down(availability.ReasonEmbedderDown), down(availability.ReasonEmbedderDown))},
			},
			wantReads: 2,
		},
		{
			name: "an embedder timeout on both surfaces, then a chunker timeout, then none",
			reads: []read{
				{sts: pair(down(timeoutOf(availability.ReasonEmbedderDown)), down(timeoutOf(availability.ReasonEmbedderDown)))},
				{sts: pair(chunkerDown, availability.Status{Query: chunkerDown.Query, Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: timeoutOf(availability.ReasonChunkerDown)}}), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			wantReads: 3,
		},
		{
			name: "a supervisor read past the deadline",
			reads: []read{
				{sts: pair(unreadable, chunkerDown), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			wantReads: 2,
		},
		{
			name: "a connector block left out, with its sign",
			reads: []read{
				{sts: pair(chunkerDown, withBlock), err: errDiverge},
				{sts: pair(withBlock, withBlock)},
			},
			also:      []statusSign{connectorBlockMissing},
			wantReads: 2,
		},
		{
			name: "a connector block left out, without its sign: judged as read",
			reads: []read{
				{sts: pair(chunkerDown, withBlock), err: errDiverge},
				{sts: pair(withBlock, withBlock)},
			},
			wantReads: 1,
		},
		{
			name: "a divergence that is no probe timeout: judged as read",
			reads: []read{
				{sts: pair(chunkerDown, down(availability.ReasonEmbedderDown)), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			wantReads: 1,
		},
		{
			name: "a failed read: returned at once",
			reads: []read{
				{err: errTransport},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			wantReads: 1,
		},
		{
			name: "the deadline passed: the last read is judged",
			reads: []read{
				{sts: pair(down(timeoutOf(availability.ReasonDatabaseUnavailable)), chunkerDown), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			pastDeadline: true,
			wantReads:    1,
		},
		{
			name: "the context ended: the last read is judged",
			reads: []read{
				{sts: pair(down(timeoutOf(availability.ReasonDatabaseUnavailable)), chunkerDown), err: errDiverge},
				{sts: pair(chunkerDown, chunkerDown)},
			},
			cancelled: true,
			wantReads: 1,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if c.cancelled {
				cancel()
			}
			wait := probeAnswerWait
			if c.pastDeadline {
				wait = 0
			}
			n := 0
			sts, err := untilProbesAnswerWithin(t, ctx, wait, func() (map[string]availability.Status, error) {
				r := c.reads[n]
				n++
				return r.sts, r.err
			}, func(sts map[string]availability.Status, _ error) string {
				return statusesSign(sts, c.also...)
			})
			if n != c.wantReads {
				t.Fatalf("%d reads; want %d", n, c.wantReads)
			}
			last := c.reads[n-1]
			if !reflect.DeepEqual(sts, last.sts) || !errors.Is(err, last.err) {
				t.Errorf("returned %v, %v; want the last read, %v, %v", sts, err, last.sts, last.err)
			}
		})
	}
}

// TestRawStatusSign: a timeout result in raw status output, on each kind
// of output, is found, and the goldens show none.
func TestRawStatusSign(t *testing.T) {
	t.Parallel()
	dbTimeout := availability.FormatTimeoutReason(availability.ReasonDatabaseUnavailable, availability.DefaultProbeTimeout)
	for _, scenario := range []string{testkit.StatusScenarioHealthy, testkit.StatusScenarioEmbedderDown} {
		for _, surface := range []string{testkit.StatusGoldenCLIJSON, testkit.StatusGoldenCLITable, testkit.StatusGoldenMCPText} {
			golden, err := testkit.StatusGolden(scenario, surface)
			if err != nil {
				t.Fatalf("%v", err)
			}
			if s := rawStatusSign(golden); s != "" {
				t.Errorf("%s/%s golden: sign %q; want none", scenario, surface, s)
			}
		}
	}
	embedderDown, err := testkit.StatusGolden(testkit.StatusScenarioEmbedderDown, testkit.StatusGoldenCLITable)
	if err != nil {
		t.Fatalf("%v", err)
	}
	timedOutJSON, err := json.Marshal(availability.Status{
		Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: dbTimeout},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: dbTimeout},
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	unreadableJSON, err := json.Marshal(availability.Status{Supervisor: &availability.SupervisorStatus{Heartbeat: availability.SupervisorUnreadable}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, c := range []struct {
		name string
		raw  []byte
	}{
		{"table with a database timeout", bytes.ReplaceAll(embedderDown, []byte(availability.ReasonEmbedderDown), []byte(dbTimeout))},
		{"table with the supervisor unreadable", append(append([]byte(nil), embedderDown...), testkit.SupervisorTableLinePrefix+testkit.SupervisorHeartbeatUnreadable+"\n"...)},
		{"JSON with a database timeout", timedOutJSON},
		{"JSON with the supervisor unreadable", unreadableJSON},
	} {
		if s := rawStatusSign(c.raw); s == "" {
			t.Errorf("%s: no sign; want one\n%s", c.name, c.raw)
		}
	}
}
