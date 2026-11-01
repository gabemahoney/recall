package acceptance

// Serve's probe deadline in tests of a real process.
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
	"os"
	"path/filepath"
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

// readStatusForAssertion reads a stable fixture until its probes answer.
// expectUpgrade is only for a seeded row or an engine held at a pause gate;
// a missing block during a real transition must not cause a reread.
func readStatusForAssertion(t testing.TB, ctx context.Context, read func() (map[string]availability.Status, error), expectUpgrade bool) (map[string]availability.Status, error) {
	t.Helper()
	var also []statusSign
	if expectUpgrade {
		also = append(also, upgradeBlockMissing)
	}
	return untilProbesAnswer(t, ctx, read, func(sts map[string]availability.Status, _ error) string {
		// StatusCaller returns a map on a comparison error, but nil on
		// transport/decode errors. Only the former can show a timeout.
		return statusesSign(sts, also...)
	})
}

// upgradeBlockMissing detects the upgrade probe's silent timeout fallback.
// Present but incorrect progress is left to the caller's exact assertions.
func upgradeBlockMissing(st availability.Status) string {
	if st.Upgrade == nil {
		return "no expected upgrade block"
	}
	return ""
}

// rawUpgradeBlockMissing checks the same expectation on JSON or CLI table
// output. Malformed JSON still goes directly to the caller's decode checks.
func rawUpgradeBlockMissing(raw []byte) string {
	if json.Valid(raw) || bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		var st availability.Status
		if json.Unmarshal(raw, &st) != nil {
			return ""
		}
		return upgradeBlockMissing(st)
	}
	prefix, _, _ := bytes.Cut([]byte(testkit.StatusTableUpgradeInProgress), []byte(":"))
	if !bytes.Contains(raw, append(prefix, ':')) {
		return "no expected upgrade table line"
	}
	return ""
}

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
		t.Logf("a probe missed serve's %s deadline (%s); reading again", availability.DefaultProbeTimeout, s)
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
	return rawStatusUntilProbesAnswer(t, ctx, asJSON, func() ([]byte, error) {
		return testkit.RunCLIStatusOutputCaller(ctx, h, asJSON, c)
	}, also...)
}

// rawStatusUntilProbesAnswer knows the wire format from the caller, never
// from the sample's contents. Decode JSON before any retry predicate so a
// malformed response cannot be discarded even if it contains timeout text.
// Keep the original bytes for redaction, key and rendering assertions.
func rawStatusUntilProbesAnswer(t testing.TB, ctx context.Context, asJSON bool, read func() ([]byte, error), also ...func([]byte) string) ([]byte, error) {
	t.Helper()
	return untilProbesAnswer(t, ctx, func() ([]byte, error) {
		out, err := read()
		if err == nil && asJSON {
			var st *availability.Status
			if err = json.Unmarshal(out, &st); err != nil {
				return out, fmt.Errorf("decode status JSON: %w", err)
			}
			if st == nil {
				return out, errors.New("decode status JSON: expected an object")
			}
		}
		return out, err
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

func TestProbeDeadline_RawUpgradeStatus(t *testing.T) {
	t.Parallel()
	withUpgrade, err := json.Marshal(availability.Status{Upgrade: &availability.UpgradeProgress{InProgress: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, raw string
		missing   bool
	}{
		{"JSON missing upgrade", "{}", true},
		{"JSON upgrade present", string(withUpgrade), false},
		{"table missing upgrade", "query: operational\n", true},
		{"table redacted upgrade", testkit.StatusTableUpgradeInProgress, false},
		{"table counted upgrade", fmt.Sprintf(testkit.StatusTableUpgradeCountsFormat, upgradeSeedDone1, upgradeSeedTotal1), false},
		{"malformed JSON left to decoder", "{", false},
		{"wrong JSON upgrade type left to decoder", `{"upgrade":"invalid"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if sign := rawUpgradeBlockMissing([]byte(tc.raw)); (sign != "") != tc.missing {
				t.Errorf("missing upgrade sign = %q; want missing %v", sign, tc.missing)
			}
		})
	}
}

// Drive the actual raw CLI wrapper: malformed JSON must stop before the
// later good sample, even when its bytes contain a recognized timeout sign.
func TestProbeDeadline_RawStatusOutput(t *testing.T) {
	t.Parallel()
	good, err := json.Marshal(availability.Status{Upgrade: &availability.UpgradeProgress{InProgress: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, first string
		wantReads   int
		invalid     bool
	}{
		{"upgrade present", string(good), 1, false},
		{"missing upgrade then recovery", "{}", 2, false},
		{"non JSON", "not JSON", 1, true},
		{"empty JSON output", "", 1, true},
		{"truncated JSON with timeout", fmt.Sprintf(`{"reason":%q`, probeTimeoutReasons[0]), 1, true},
		{"truncated JSON with unreadable supervisor", fmt.Sprintf(`{"reason":%q`, testkit.SupervisorTableLinePrefix+testkit.SupervisorHeartbeatUnreadable), 1, true},
		{"wrong JSON field type", `{"upgrade":"invalid"}`, 1, true},
		{"JSON null", "null", 1, true},
		{"JSON array", "[]", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			for name, data := range map[string][]byte{"first": []byte(tc.first), "second": good} {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			bin := filepath.Join(dir, "status-script")
			if err := testkit.WriteExecutable(bin, []byte(`#!/bin/sh
set -eu
sample=first
if test -f "$PROBE_STATUS_DIR/calls"; then sample=second; fi
printf x >> "$PROBE_STATUS_DIR/calls"
cat "$PROBE_STATUS_DIR/$sample"
`), 0o700); err != nil {
				t.Fatal(err)
			}
			h := &testkit.ServeHarness{StateDir: dir, BinPath: bin, Env: []string{"PROBE_STATUS_DIR=" + dir}}
			ctx, cancel := context.WithTimeout(t.Context(), probeAnswerTimeout)
			defer cancel()
			out, readErr := cliStatusOutputUntilProbesAnswer(t, ctx, h, true, testkit.SurfaceCaller{}, rawUpgradeBlockMissing)
			calls, err := os.ReadFile(filepath.Join(dir, "calls"))
			if err != nil {
				t.Fatal(err)
			}
			if len(calls) != tc.wantReads {
				t.Errorf("raw CLI reads = %d; want %d (malformed output must not consume recovery)", len(calls), tc.wantReads)
			}
			if tc.invalid {
				if readErr == nil || !bytes.Equal(out, []byte(tc.first)) {
					t.Error("invalid status must return a decode error and its original bytes")
				}
			} else if readErr != nil || !bytes.Equal(out, good) {
				t.Errorf("raw status = %q, error %v; want unchanged successful sample %q", out, readErr, good)
			}
		})
	}
}

// CLI JSON and MCP status text share this reader. Scan every raw sample,
// including a discarded timeout and invalid/read-error output, before decoding.
func TestProbeDeadline_RawStatusSamples(t *testing.T) {
	t.Parallel()
	good := `{"upgrade":{"in_progress":true}}`
	timedOut := fmt.Sprintf(`{"query":{"reason":%q}}`, probeTimeoutReasons[0])
	readErr := errors.New("status text transport failed")
	for _, tc := range []struct {
		name    string
		samples []string
		err     error
		invalid bool
	}{
		{"missing and timeout then recovery", []string{"{}", timedOut, good}, nil, false},
		{"timeout then null", []string{timedOut, "null", good}, nil, true},
		{"non-object with timeout text", []string{fmt.Sprintf(`[%q]`, probeTimeoutReasons[0]), good}, nil, true},
		{"truncated timeout JSON", []string{timedOut[:len(timedOut)-1], good}, nil, true},
		{"read error retains raw text", []string{timedOut, good}, readErr, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			secret := testkit.NewAdminSecret(t)
			var scanned []string
			out, err := rawStatusUntilProbesAnswer(t, t.Context(), true, func() ([]byte, error) {
				if len(scanned) == len(tc.samples) {
					t.Fatal("read beyond raw status script")
				}
				raw := []byte(tc.samples[len(scanned)])
				assertNoRedactedLeak(t, tc.name, raw, false, []testkit.TestSecret{secret})
				scanned = append(scanned, string(raw))
				return raw, tc.err
			}, rawUpgradeBlockMissing)
			want := tc.samples
			if tc.invalid {
				want = want[:len(want)-1]
			}
			if !slices.Equal(scanned, want) || string(out) != want[len(want)-1] {
				t.Errorf("scanned/returned samples = %q/%q; want %q/%q", scanned, out, want, want[len(want)-1])
			}
			if (err != nil) != tc.invalid || (tc.err != nil && !errors.Is(err, tc.err)) {
				t.Errorf("read error = %v; invalid=%v, original error=%v", err, tc.invalid, tc.err)
			}
		})
	}
}

// As in recallArgvReporter, intercept only assertion reports, keeping the
// real test's context and cleanup. This lets negative controls prove that
// persistent faults still fail the same assertions used by real processes.
type probeAssertionReporter struct {
	testing.TB
	failures []string
}

type probeAssertionFatal struct{}

func (r *probeAssertionReporter) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *probeAssertionReporter) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	panic(probeAssertionFatal{})
}

func captureProbeAssertions(t *testing.T, check func(testing.TB)) (failures []string) {
	t.Helper()
	r := &probeAssertionReporter{TB: t}
	defer func() {
		if p := recover(); p != nil {
			if _, ok := p.(probeAssertionFatal); !ok {
				panic(p)
			}
		}
		failures = r.failures
	}()
	check(r)
	return r.failures
}

// TestProbeDeadline_StatusAssertions reaches the read used by the seeded
// upgrade and topics-config comparisons, then their unchanged exact oracles.
// Scripted responses force the permitted fallback without a scheduler race.
func TestProbeDeadline_StatusAssertions(t *testing.T) {
	t.Parallel()
	stable := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
	}
	timedOut := stable
	timedOut.Query = availability.PathStatus{State: availability.StateNotOperational, Reason: probeTimeoutReasons[0]}
	timedOut.Ingest = timedOut.Query
	down := timedOut
	down.Query.Reason = availability.ReasonDatabaseUnavailable
	down.Ingest.Reason = availability.ReasonDatabaseUnavailable
	progress := availability.UpgradeProgress{InProgress: true, Done: upgradeSeedDone1, Total: upgradeSeedTotal1}
	wantReason := availability.FormatUpgradeReason(progress)
	upgrade := stable
	upgrade.Upgrade = &progress
	upgrade.Query = availability.PathStatus{State: availability.StateNotOperational, Reason: wantReason}
	upgrade.Ingest = upgrade.Query
	wrong := upgrade
	wrongProgress := progress
	wrongProgress.Done++
	wrong.Upgrade = &wrongProgress
	wrong.Query.Reason = availability.FormatUpgradeReason(wrongProgress)
	wrong.Ingest = wrong.Query
	pair := func(cli, mcp availability.Status) map[string]availability.Status {
		return map[string]availability.Status{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}
	}
	errTransport := errors.New("status transport failed")
	for _, tc := range []struct {
		name        string
		upgrade     bool
		reads       []map[string]availability.Status
		readErr     error
		cancelled   bool
		wantReads   int
		wantFailure bool
	}{
		{"upgrade transient missing block", true, []map[string]availability.Status{pair(stable, upgrade), pair(upgrade, upgrade)}, nil, false, 2, false},
		{"upgrade both blocks transiently missing", true, []map[string]availability.Status{pair(stable, stable), pair(upgrade, upgrade)}, nil, false, 2, false},
		{"upgrade persistent missing block at bound", true, []map[string]availability.Status{pair(stable, stable)}, nil, true, 1, true},
		{"upgrade wrong counters must not be retried", true, []map[string]availability.Status{pair(wrong, wrong), pair(upgrade, upgrade)}, nil, false, 1, true},
		{"comparison transient timeout", false, []map[string]availability.Status{pair(timedOut, stable), pair(stable, stable)}, nil, false, 2, false},
		{"comparison both transient timeouts", false, []map[string]availability.Status{pair(timedOut, timedOut), pair(stable, stable)}, nil, false, 2, false},
		{"comparison persistent timeout at bound", false, []map[string]availability.Status{pair(timedOut, stable)}, nil, true, 1, true},
		{"comparison genuine divergence must not be retried", false, []map[string]availability.Status{pair(down, stable), pair(stable, stable)}, nil, false, 1, true},
		{"comparison matching genuine failure differs from original", false, []map[string]availability.Status{pair(down, down), pair(stable, stable)}, nil, false, 1, true},
		{"comparison absent upgrade is ordinary", false, []map[string]availability.Status{pair(stable, stable)}, nil, false, 1, false},
		{"transport failure must not be retried", false, []map[string]availability.Status{nil, pair(stable, stable)}, errTransport, false, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelled {
				cancel()
			}
			reads := 0
			got, err := readStatusForAssertion(t, ctx, func() (map[string]availability.Status, error) {
				if reads == len(tc.reads) {
					t.Fatal("read beyond script: a persistent/genuine failure was retried")
				}
				st := tc.reads[reads]
				reads++
				if tc.readErr != nil {
					return st, tc.readErr
				}
				return st, testkit.CheckStatusEquivalence(st)
			}, tc.upgrade)
			if reads != tc.wantReads {
				t.Errorf("status reads = %d; want %d", reads, tc.wantReads)
			}
			if tc.readErr != nil && !errors.Is(err, tc.readErr) {
				t.Errorf("read error = %v; want original %v", err, tc.readErr)
			}
			failures := captureProbeAssertions(t, func(tb testing.TB) {
				if err != nil {
					tb.Errorf("status: %v", err)
				}
				if tc.upgrade {
					for surface, st := range got {
						assertUpgradeStatus(tb, surface, st, wantReason, progress.Done, progress.Total)
					}
				} else if !reflect.DeepEqual(got, pair(stable, stable)) {
					tb.Errorf("status differs from original stable snapshot: %+v", got)
				}
			})
			if (len(failures) != 0) != tc.wantFailure {
				t.Errorf("assertion failures = %v; want failure %v", failures, tc.wantFailure)
			}
		})
	}
}
