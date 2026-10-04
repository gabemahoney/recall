package supervise_test

// Scope: the restart policy (SR-16.2) as pure logic driven by the
// package's FakeClock — the relaunch delay after successive quick exits
// (first relaunch bound, exponential growth, the 2 min cap), the reset
// after a long healthy run, and the restarts-in-the-last-hour window as
// the clock advances. No test sleeps for real time.
//
// Not here: how a backoff decision is persisted and logged
// (state_test.go), and process-level relaunch by the running supervisor
// (supervisor_test.go).

import (
	"strconv"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// backoffEpoch is the fake clock's start for every test in this file.
var backoffEpoch = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// backoffQuickRun is how long a "quick" (unhealthy) run lasts before it exits.
const backoffQuickRun = time.Second

func backoffExit(code int) supervise.ExitStatus {
	return supervise.ExitStatus{Code: &code, Description: "exit status " + strconv.Itoa(code)}
}

// backoffRunAndExit starts c at clk's time, advances the clock by ran, then
// enters backoff as the child's process exits. It returns the delay.
func backoffRunAndExit(p supervise.RestartPolicy, clk *supervise.FakeClock, c *supervise.ChildState, ran time.Duration) time.Duration {
	started := clk.Now()
	c.State = supervise.ChildRunning
	c.PID = 4242
	c.StartedAt = &started
	clk.Advance(ran)
	return p.EnterBackoff(supervise.ChildServe, c, backoffExit(1), clk.Now(), nil)
}

func TestRestartPolicyDelay(t *testing.T) {
	if supervise.FirstRestartDelay > 10*time.Second {
		t.Fatalf("FirstRestartDelay = %s, want at most 10s", supervise.FirstRestartDelay)
	}
	if supervise.MaxRestartDelay != 2*time.Minute {
		t.Fatalf("MaxRestartDelay = %s, want 2m", supervise.MaxRestartDelay)
	}
	cases := []struct {
		name string
		n    int
		want time.Duration
	}{
		{"zero failures treated as first", 0, 2 * time.Second},
		{"negative failures treated as first", -3, 2 * time.Second},
		{"first relaunch", 1, 2 * time.Second},
		{"second doubles", 2, 4 * time.Second},
		{"third doubles", 3, 8 * time.Second},
		{"sixth doubles", 6, 64 * time.Second},
		{"seventh capped at 2m", 7, 2 * time.Minute},
		{"eighth stays capped", 8, 2 * time.Minute},
		{"far past cap stays capped", 1000, 2 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := supervise.DefaultRestartPolicy.Delay(tc.n); got != tc.want {
				t.Fatalf("Delay(%d) = %s, want %s", tc.n, got, tc.want)
			}
		})
	}
}

func TestRestartPolicyDelayCustomAndIncomplete(t *testing.T) {
	custom := supervise.RestartPolicy{First: 3 * time.Second, Max: 10 * time.Second, HealthyAfter: time.Minute}
	for n, want := range map[int]time.Duration{1: 3 * time.Second, 2: 6 * time.Second, 3: 10 * time.Second, 9: 10 * time.Second} {
		if got := custom.Delay(n); got != want {
			t.Errorf("custom Delay(%d) = %s, want %s", n, got, want)
		}
	}
	incomplete := supervise.RestartPolicy{First: time.Hour}
	for _, n := range []int{1, 3, 20} {
		if got, want := incomplete.Delay(n), supervise.DefaultRestartPolicy.Delay(n); got != want {
			t.Errorf("incomplete policy Delay(%d) = %s, want the default %s", n, got, want)
		}
	}
}

func TestEnterBackoffGrowsOverQuickExitsAndCaps(t *testing.T) {
	clk := supervise.NewFakeClock(backoffEpoch)
	p := supervise.DefaultRestartPolicy
	var c supervise.ChildState
	want := []time.Duration{2, 4, 8, 16, 32, 64, 120, 120, 120}
	for i, w := range want {
		w *= time.Second
		delay := backoffRunAndExit(p, clk, &c, backoffQuickRun)
		if delay != w {
			t.Fatalf("quick exit %d: delay %s, want %s", i+1, delay, w)
		}
		if delay > supervise.MaxRestartDelay {
			t.Fatalf("quick exit %d: delay %s above the %s cap", i+1, delay, supervise.MaxRestartDelay)
		}
		if c.ConsecutiveFailures != i+1 {
			t.Fatalf("quick exit %d: ConsecutiveFailures = %d", i+1, c.ConsecutiveFailures)
		}
		if c.Backoff == nil || time.Duration(c.Backoff.Delay) != w || !c.Backoff.NextAttempt.Equal(clk.Now().Add(w)) {
			t.Fatalf("quick exit %d: Backoff = %+v, want delay %s next attempt %s", i+1, c.Backoff, w, clk.Now().Add(w))
		}
		clk.Advance(delay)
		c.RecordRelaunch(clk.Now())
		if c.Backoff != nil {
			t.Fatalf("quick exit %d: Backoff still set after relaunch: %+v", i+1, c.Backoff)
		}
	}
}

func TestEnterBackoffResetsAfterHealthyRun(t *testing.T) {
	cases := []struct {
		name          string
		healthyRun    time.Duration
		wantDelay     time.Duration
		wantFailCount int
	}{
		{"run exactly HealthyRunReset resets", supervise.HealthyRunReset, supervise.FirstRestartDelay, 1},
		{"long healthy run resets", 3 * time.Hour, supervise.FirstRestartDelay, 1},
		{"run just under HealthyRunReset keeps growing", supervise.HealthyRunReset - time.Second, 16 * time.Second, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := supervise.NewFakeClock(backoffEpoch)
			p := supervise.DefaultRestartPolicy
			var c supervise.ChildState
			for range 3 { // 2s, 4s, 8s
				clk.Advance(backoffRunAndExit(p, clk, &c, backoffQuickRun))
				c.RecordRelaunch(clk.Now())
			}
			if got := backoffRunAndExit(p, clk, &c, tc.healthyRun); got != tc.wantDelay {
				t.Fatalf("delay after a %s run = %s, want %s", tc.healthyRun, got, tc.wantDelay)
			}
			if c.ConsecutiveFailures != tc.wantFailCount {
				t.Fatalf("ConsecutiveFailures = %d, want %d", c.ConsecutiveFailures, tc.wantFailCount)
			}
		})
	}
}

func TestEnterBackoffClearsProcessAndRecordsExit(t *testing.T) {
	clk := supervise.NewFakeClock(backoffEpoch)
	c := supervise.ChildState{StartIdentity: "boot/123", Adopted: true}
	ready := backoffEpoch
	c.ReadyAt = &ready
	backoffRunAndExit(supervise.DefaultRestartPolicy, clk, &c, backoffQuickRun)
	if c.State != supervise.ChildBackoff {
		t.Fatalf("State = %q, want %q", c.State, supervise.ChildBackoff)
	}
	if c.PID != 0 || c.StartIdentity != "" || c.Adopted || c.StartedAt != nil || c.ReadyAt != nil {
		t.Fatalf("process fields not cleared: %+v", c)
	}
	if c.LastExit == nil || c.LastExit.Code == nil || *c.LastExit.Code != 1 || !c.LastExit.At.Equal(clk.Now()) {
		t.Fatalf("LastExit = %+v, want code 1 at %s", c.LastExit, clk.Now())
	}
	if !c.UpdatedAt.Equal(clk.Now()) {
		t.Fatalf("UpdatedAt = %s, want %s", c.UpdatedAt, clk.Now())
	}
}

func TestRestartsLastHourWindow(t *testing.T) {
	clk := supervise.NewFakeClock(backoffEpoch)
	var c supervise.ChildState
	// Relaunches at +0, +10m and +30m.
	for _, step := range []time.Duration{0, 10 * time.Minute, 20 * time.Minute} {
		clk.Advance(step)
		c.RecordRelaunch(clk.Now())
	}
	steps := []struct {
		name string
		at   time.Duration // offset from backoffEpoch
		want int
	}{
		{"all three inside the hour", 59*time.Minute + 59*time.Second, 3},
		{"first drops at exactly one hour", time.Hour, 2},
		{"second drops after 1h10m", time.Hour + 10*time.Minute, 1},
		{"none left after 1h30m", time.Hour + 30*time.Minute, 0},
	}
	for _, s := range steps {
		clk.Set(backoffEpoch.Add(s.at))
		c.RefreshRestarts(clk.Now())
		if c.RestartsLastHour != s.want || len(c.RestartTimes) != s.want {
			t.Fatalf("%s: RestartsLastHour = %d, RestartTimes = %v, want %d", s.name, c.RestartsLastHour, c.RestartTimes, s.want)
		}
	}
	// A new relaunch after the window emptied counts from one, and a
	// backoff decision refreshes the window too.
	c.RecordRelaunch(clk.Now())
	if c.RestartsLastHour != 1 {
		t.Fatalf("after a fresh relaunch RestartsLastHour = %d, want 1", c.RestartsLastHour)
	}
	clk.Advance(supervise.RestartWindow)
	supervise.DefaultRestartPolicy.EnterBackoff(supervise.ChildServe, &c, backoffExit(2), clk.Now(), nil)
	if c.RestartsLastHour != 0 {
		t.Fatalf("EnterBackoff an hour later: RestartsLastHour = %d, want 0", c.RestartsLastHour)
	}
}
