package supervise_test

// Scope: the durable supervisor state (SR-16.2, SR-16.4) — every child
// state value round-trips through WriteState/ReadState with its last exit
// and restart accounting; writes are atomic for a concurrent reader;
// missing, corrupt and unreadable state are distinguished; the heartbeat
// beats on interval boundaries only (RunHeartbeat on the FakeClock) and
// Heartbeat.Running honours staleness and a clean stop; a backoff decision
// persists with its next attempt and emits the backoff log line.
//
// Not here: the restart policy's delay arithmetic and the one-hour window
// (backoff_test.go), and the running supervisor's writes
// (supervisor_test.go).

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
)

// stateEpoch is the base time for every test in this file.
var stateEpoch = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

// stateFullChild returns a child record with every field set, in status s.
func stateFullChild(s supervise.ChildStatus, signalled bool) supervise.ChildState {
	started := stateEpoch.Add(-time.Hour)
	ready := started.Add(3 * time.Second)
	exit := supervise.ExitStatus{At: stateEpoch.Add(-2 * time.Hour), Description: "killed by signal SIGKILL", Signal: "SIGKILL"}
	if !signalled {
		code := 3
		exit = supervise.ExitStatus{At: stateEpoch.Add(-2 * time.Hour), Code: &code, Description: "exit status 3"}
	}
	return supervise.ChildState{
		State:               s,
		Reason:              "reason for " + string(s),
		PID:                 31337,
		StartIdentity:       "boot-id/123456",
		Adopted:             true,
		StartedAt:           &started,
		ReadyAt:             &ready,
		RestartsLastHour:    2,
		RestartTimes:        []time.Time{stateEpoch.Add(-50 * time.Minute), stateEpoch.Add(-time.Minute)},
		ConsecutiveFailures: 4,
		LastExit:            &exit,
		Backoff:             &supervise.BackoffState{Delay: supervise.Duration(16 * time.Second), NextAttempt: stateEpoch.Add(16 * time.Second)},
		UpdatedAt:           stateEpoch,
	}
}

// stateWithChild returns a whole state holding child c as serve.
func stateWithChild(c supervise.ChildState) supervise.State {
	stopped := stateEpoch.Add(time.Minute)
	return supervise.State{
		Heartbeat: supervise.Heartbeat{
			BeatAt:        stateEpoch,
			Interval:      supervise.Duration(10 * time.Second),
			Staleness:     supervise.Duration(30 * time.Second),
			SupervisorPID: 4242,
			StartedAt:     stateEpoch.Add(-3 * time.Hour),
			StoppedAt:     &stopped,
		},
		Children: map[string]supervise.ChildState{supervise.ChildServe: c},
	}
}

// stateFile is the state file path for state directory dir.
func stateFile(dir string) string {
	return config.SupervisorStatePath(dir)
}

func TestChildStatusesAreTheDefinedSet(t *testing.T) {
	want := []supervise.ChildStatus{"running", "waiting", "backoff", "port_conflict", "not_started", "stopped"}
	if got := supervise.ChildStatuses(); !reflect.DeepEqual(got, want) {
		t.Fatalf("ChildStatuses() = %v, want %v", got, want)
	}
	for _, s := range want {
		if !s.Valid() {
			t.Errorf("%q.Valid() = false", s)
		}
	}
	for _, s := range []supervise.ChildStatus{"", "crashed", "Running"} {
		if s.Valid() {
			t.Errorf("%q.Valid() = true, want false", s)
		}
	}
}

func TestWriteReadStateRoundTripsEveryChildStatus(t *testing.T) {
	for _, s := range supervise.ChildStatuses() {
		for _, signalled := range []bool{false, true} {
			name := string(s) + "/exit code"
			if signalled {
				name = string(s) + "/signal"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				in := stateWithChild(stateFullChild(s, signalled))
				if err := supervise.WriteState(dir, in); err != nil {
					t.Fatalf("WriteState: %v", err)
				}
				got, err := supervise.ReadState(dir)
				if err != nil {
					t.Fatalf("ReadState: %v", err)
				}
				in.Version = supervise.StateSchemaVersion
				if !reflect.DeepEqual(got, in) {
					t.Fatalf("round trip mismatch\n got: %+v\nwant: %+v", got, in)
				}
				raw, err := os.ReadFile(stateFile(dir))
				if err != nil {
					t.Fatal(err)
				}
				for _, sub := range []string{`"version": 1`, `"state": "` + string(s) + `"`, `"interval": "10s"`, `"delay": "16s"`, `"restarts_last_hour": 2`} {
					if !bytes.Contains(raw, []byte(sub)) {
						t.Errorf("state file lacks %s:\n%s", sub, raw)
					}
				}
			})
		}
	}
}

func TestWriteStateRefusesUndefinedChildStateAndKeepsPrevious(t *testing.T) {
	dir := t.TempDir()
	good := stateWithChild(stateFullChild(supervise.ChildRunning, false))
	if err := supervise.WriteState(dir, good); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	if err := supervise.WriteState(dir, stateWithChild(stateFullChild("crashed", false))); err == nil {
		t.Fatal("WriteState accepted an undefined child state")
	}
	got, err := supervise.ReadState(dir)
	if err != nil {
		t.Fatalf("ReadState after refused write: %v", err)
	}
	if got.Children[supervise.ChildServe].State != supervise.ChildRunning {
		t.Fatalf("previous state replaced: %+v", got.Children)
	}
	stateAssertOnlyStateFile(t, dir)
}

// stateAssertOnlyStateFile fails when anything besides state.json (such
// as a leftover temporary file) is in the state subdirectory.
func stateAssertOnlyStateFile(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(stateFile(dir)))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(stateFile(dir)) {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("state directory holds %v, want only %s", names, filepath.Base(stateFile(dir)))
	}
}

func TestReadStateDistinguishesMissingCorruptUnreadable(t *testing.T) {
	valid := func() []byte {
		dir := t.TempDir()
		if err := supervise.WriteState(dir, stateWithChild(stateFullChild(supervise.ChildRunning, false))); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(stateFile(dir))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}()
	writeRaw := func(b []byte) func(t *testing.T, path string) {
		return func(t *testing.T, path string) {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	replace := func(old, new string) []byte {
		if !bytes.Contains(valid, []byte(old)) {
			t.Fatalf("valid state lacks %s", old)
		}
		return bytes.Replace(valid, []byte(old), []byte(new), 1)
	}
	oversize := append(append([]byte{}, valid...), bytes.Repeat([]byte(" "), supervise.MaxStateFileBytes)...)

	cases := []struct {
		name  string
		setup func(t *testing.T, path string)
		want  error
	}{
		{"no state directory", func(*testing.T, string) {}, supervise.ErrStateMissing},
		{"state directory without file", func(t *testing.T, path string) {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
		}, supervise.ErrStateMissing},
		{"empty file", writeRaw(nil), supervise.ErrStateCorrupt},
		{"not JSON", writeRaw([]byte("not json {")), supervise.ErrStateCorrupt},
		{"truncated JSON", writeRaw(valid[:len(valid)/2]), supervise.ErrStateCorrupt},
		{"wrong schema version", writeRaw(replace(`"version": 1`, `"version": 2`)), supervise.ErrStateCorrupt},
		{"undefined child state", writeRaw(replace(`"state": "running"`, `"state": "crashed"`)), supervise.ErrStateCorrupt},
		{"bad duration", writeRaw(replace(`"interval": "10s"`, `"interval": "ten seconds"`)), supervise.ErrStateCorrupt},
		{"over the size cap", writeRaw(oversize), supervise.ErrStateCorrupt},
		{"path is a directory", func(t *testing.T, path string) {
			if err := os.MkdirAll(path, 0o755); err != nil {
				t.Fatal(err)
			}
		}, supervise.ErrStateUnreadable},
	}
	all := []error{supervise.ErrStateMissing, supervise.ErrStateCorrupt, supervise.ErrStateUnreadable}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.setup(t, stateFile(dir))
			_, err := supervise.ReadState(dir)
			for _, e := range all {
				if got, want := errors.Is(err, e), e == tc.want; got != want {
					t.Fatalf("ReadState error %v: errors.Is(%v) = %v, want %v", err, e, got, want)
				}
			}
		})
	}
}

func TestWriteStateIsAtomicForConcurrentReader(t *testing.T) {
	dir := t.TempDir()
	small := stateWithChild(stateFullChild(supervise.ChildWaiting, false))
	big := stateWithChild(stateFullChild(supervise.ChildBackoff, true))
	bigChild := big.Children[supervise.ChildServe]
	for i := range 3000 { // a file of a few hundred KB, many pages long
		bigChild.RestartTimes = append(bigChild.RestartTimes, stateEpoch.Add(time.Duration(i)*time.Millisecond))
	}
	big.Children[supervise.ChildServe] = bigChild
	for _, s := range []*supervise.State{&small, &big} {
		s.Version = supervise.StateSchemaVersion
	}
	if err := supervise.WriteState(dir, small); err != nil {
		t.Fatal(err)
	}

	const writes = 200
	done := make(chan struct{})
	var wg sync.WaitGroup
	var writeErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for i := range writes {
			s := small
			if i%2 == 0 {
				s = big
			}
			if err := supervise.WriteState(dir, s); err != nil {
				writeErr = err
				return
			}
		}
	}()
	reads, sawBig, sawSmall := 0, false, false
	var readFailure string
	for stop := false; !stop && readFailure == ""; reads++ {
		select {
		case <-done:
			stop = true
		default:
		}
		got, err := supervise.ReadState(dir)
		switch {
		case err != nil:
			readFailure = "saw a partial or missing record: " + err.Error()
		case reflect.DeepEqual(got, big):
			sawBig = true
		case reflect.DeepEqual(got, small):
			sawSmall = true
		default:
			readFailure = "returned a record that was never written"
		}
	}
	wg.Wait() // the writer finishes before the temp dir is removed
	if readFailure != "" {
		t.Fatalf("read %d %s", reads, readFailure)
	}
	if writeErr != nil {
		t.Fatalf("WriteState: %v", writeErr)
	}
	t.Logf("%d reads across %d writes (saw big=%v small=%v)", reads, writes, sawBig, sawSmall)
	stateAssertOnlyStateFile(t, dir)
}

func TestRunHeartbeatBeatsOnIntervalBoundariesOnly(t *testing.T) {
	const interval = 10 * time.Second
	dir := t.TempDir()
	clk := supervise.NewFakeClock(stateEpoch)
	beats := make(chan time.Time, 16)
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		supervise.RunHeartbeat(ctx, clk, interval, func(now time.Time) {
			s := stateWithChild(stateFullChild(supervise.ChildRunning, false))
			s.Heartbeat.BeatAt = now
			s.Heartbeat.StoppedAt = nil
			if err := supervise.WriteState(dir, s); err != nil {
				t.Errorf("beat WriteState: %v", err)
			}
			beats <- now
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-returned
	})

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer waitCancel()
	// expectBeat waits for one beat at want, then for the next timer to
	// be armed at nextBoundary, and checks no further beat happened.
	expectBeat := func(want, nextBoundary time.Time) {
		t.Helper()
		select {
		case got := <-beats:
			if !got.Equal(want) {
				t.Fatalf("beat at %s, want %s", got, want)
			}
		case <-waitCtx.Done():
			t.Fatalf("no beat at %s", want)
		}
		if err := clk.BlockUntilWaiters(waitCtx, 1); err != nil {
			t.Fatalf("heartbeat never re-armed after the beat at %s", want)
		}
		if next, ok := clk.NextDeadline(); !ok || !next.Equal(nextBoundary) {
			t.Fatalf("next beat armed for %s, want %s", next, nextBoundary)
		}
		select {
		case extra := <-beats:
			t.Fatalf("extra beat at %s after the beat at %s", extra, want)
		default:
		}
		st, err := supervise.ReadState(dir)
		if err != nil {
			t.Fatalf("ReadState after beat: %v", err)
		}
		if !st.Heartbeat.BeatAt.Equal(want) {
			t.Fatalf("persisted BeatAt = %s, want %s", st.Heartbeat.BeatAt, want)
		}
	}
	boundary := func(k int) time.Time { return stateEpoch.Add(time.Duration(k) * interval) }

	expectBeat(boundary(0), boundary(1))
	for k := 1; k <= 3; k++ {
		// Three steps inside the interval fire nothing.
		for range 3 {
			if fired := clk.Advance(interval / 4); fired != 0 {
				t.Fatalf("interval %d: %d timers fired between boundaries", k, fired)
			}
		}
		if fired := clk.Advance(interval/4 - time.Nanosecond); fired != 0 {
			t.Fatalf("interval %d: a timer fired 1ns before the boundary", k)
		}
		select {
		case b := <-beats:
			t.Fatalf("interval %d: beat at %s between boundaries", k, b)
		default:
		}
		if fired := clk.Advance(time.Nanosecond); fired != 1 {
			t.Fatalf("interval %d: %d timers fired at the boundary, want 1", k, fired)
		}
		expectBeat(boundary(k), boundary(k+1))
	}

	// A jump past several boundaries beats once, then resumes on the
	// first boundary after the jump.
	jumped := boundary(6).Add(-time.Second) // skips boundaries 4 and 5
	clk.Set(jumped)
	expectBeat(jumped, boundary(6))

	cancel()
	select {
	case <-returned:
	case <-waitCtx.Done():
		t.Fatal("RunHeartbeat did not return after ctx was cancelled")
	}
	if n := clk.Waiters(); n != 0 {
		t.Fatalf("RunHeartbeat left %d timers armed after returning", n)
	}
}

func TestRunHeartbeatNonPositiveIntervalBeatsOnce(t *testing.T) {
	clk := supervise.NewFakeClock(stateEpoch)
	var mu sync.Mutex
	var got []time.Time
	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		supervise.RunHeartbeat(ctx, clk, 0, func(now time.Time) {
			mu.Lock()
			got = append(got, now)
			mu.Unlock()
		})
	}()
	clk.Advance(time.Hour)
	cancel()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Fatal("RunHeartbeat did not return after ctx was cancelled")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 || !got[0].Equal(stateEpoch) && !got[0].Equal(stateEpoch.Add(time.Hour)) {
		t.Fatalf("beats = %v, want exactly one", got)
	}
}

func TestHeartbeatRunning(t *testing.T) {
	stopped := stateEpoch
	staleness := supervise.Duration(30 * time.Second)
	cases := []struct {
		name string
		hb   supervise.Heartbeat
		now  time.Time
		want bool
	}{
		{"fresh beat", supervise.Heartbeat{BeatAt: stateEpoch, Staleness: staleness}, stateEpoch.Add(time.Second), true},
		{"beat exactly staleness old", supervise.Heartbeat{BeatAt: stateEpoch, Staleness: staleness}, stateEpoch.Add(30 * time.Second), true},
		{"beat older than staleness", supervise.Heartbeat{BeatAt: stateEpoch, Staleness: staleness}, stateEpoch.Add(30*time.Second + time.Nanosecond), false},
		{"clean stop recorded", supervise.Heartbeat{BeatAt: stateEpoch, Staleness: staleness, StoppedAt: &stopped}, stateEpoch, false},
		{"never beat", supervise.Heartbeat{Staleness: staleness}, stateEpoch, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.hb.Running(tc.now); got != tc.want {
				t.Fatalf("Running(%s) = %v, want %v", tc.now, got, tc.want)
			}
		})
	}
}

func TestBackoffRecordPersistsNextAttemptAndLogsLine(t *testing.T) {
	dir := t.TempDir()
	clk := supervise.NewFakeClock(stateEpoch)
	var c supervise.ChildState
	// Two relaunches inside the hour, then a quick exit on a signal.
	for range 2 {
		c.RecordRelaunch(clk.Now())
		clk.Advance(time.Minute)
	}
	started := clk.Now()
	c.State, c.PID, c.StartedAt = supervise.ChildRunning, 777, &started
	clk.Advance(time.Second)
	now := clk.Now()
	var log bytes.Buffer
	exit := supervise.ExitStatus{Signal: "SIGSEGV", Description: "killed by signal SIGSEGV"}
	delay := supervise.DefaultRestartPolicy.EnterBackoff(supervise.ChildServe, &c, exit, now, &log)

	s := stateWithChild(c)
	if err := supervise.WriteState(dir, s); err != nil {
		t.Fatalf("WriteState: %v", err)
	}
	got, err := supervise.ReadState(dir)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	rec := got.Children[supervise.ChildServe]
	if rec.State != supervise.ChildBackoff {
		t.Fatalf("persisted state %q, want %q", rec.State, supervise.ChildBackoff)
	}
	if rec.Backoff == nil || time.Duration(rec.Backoff.Delay) != delay || !rec.Backoff.NextAttempt.Equal(now.Add(delay)) {
		t.Fatalf("persisted backoff %+v, want delay %s next attempt %s", rec.Backoff, delay, now.Add(delay))
	}
	if rec.LastExit == nil || rec.LastExit.Signal != "SIGSEGV" || rec.LastExit.Code != nil || !rec.LastExit.At.Equal(now) {
		t.Fatalf("persisted last exit %+v, want SIGSEGV at %s", rec.LastExit, now)
	}
	if rec.RestartsLastHour != 2 || rec.PID != 0 {
		t.Fatalf("persisted RestartsLastHour %d PID %d, want 2 and 0", rec.RestartsLastHour, rec.PID)
	}

	line := log.String()
	if strings.Count(line, "\n") != 1 || !strings.HasSuffix(line, "\n") {
		t.Fatalf("backoff log is not exactly one line: %q", line)
	}
	for _, sub := range []string{
		"; backoff ",
		supervise.ChildServe + " exited (" + exit.Description + ")",
		"; backoff " + delay.String() + ", next attempt at " + now.Add(delay).UTC().Format(time.RFC3339),
	} {
		if !strings.Contains(line, sub) {
			t.Errorf("backoff log line %q lacks %q", line, sub)
		}
	}
	// A nil log writer is allowed.
	supervise.DefaultRestartPolicy.EnterBackoff(supervise.ChildServe, &c, exit, now, nil)
}
