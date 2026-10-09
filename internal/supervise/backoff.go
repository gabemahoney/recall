package supervise

// Restart backoff and restart accounting (SR-16.2).
//
// After a child exits that the supervisor did not stop on purpose, it is
// relaunched after a delay:
//
//	delay(n) = min(FirstRestartDelay x 2^(n-1), MaxRestartDelay)
//
// where n counts the child's consecutive quick exits, this one included.
// A child that ran for at least HealthyRunReset before exiting resets n,
// so its next delay is FirstRestartDelay again. With the production
// constants the delays are 2s, 4s, 8s, 16s, 32s, 64s, then 2m for every
// further quick exit.
//
// Every relaunch (after an exit, after adoption finds a recorded child
// gone, or on `recall supervise restart`) is counted;
// ChildState.RestartsLastHour is the number of relaunches in the trailing
// hour (now-RestartWindow, now], recomputed by the supervisor on every
// change and every heartbeat. All times come from the injectable Clock.
//
// A serve that exits because another process holds its port is handled
// like any other exit; the port's holder is never signalled. A sidecar
// launch held back (its port held by an unknown process, or no usable
// device for the embedder) is retried on the same schedule: each held-back
// attempt counts as a quick failure, but only an actual launch counts as
// a relaunch (FormatNotLaunchedLog is its log line).

import (
	"fmt"
	"io"
	"time"
)

// Restart policy constants.
const (
	// FirstRestartDelay is the delay before the first relaunch after a
	// healthy run.
	FirstRestartDelay = 2 * time.Second

	// MaxRestartDelay caps the delay.
	MaxRestartDelay = 2 * time.Minute

	// HealthyRunReset is how long a child must have run for its exit to
	// reset the backoff.
	HealthyRunReset = 5 * time.Minute

	// RestartWindow is the trailing window RestartsLastHour counts.
	RestartWindow = time.Hour
)

// RestartPolicy holds the backoff parameters.
type RestartPolicy struct {
	First        time.Duration
	Max          time.Duration
	HealthyAfter time.Duration
}

// DefaultRestartPolicy is the production policy.
var DefaultRestartPolicy = RestartPolicy{First: FirstRestartDelay, Max: MaxRestartDelay, HealthyAfter: HealthyRunReset}

// orDefault returns p, or DefaultRestartPolicy when p is incomplete.
func (p RestartPolicy) orDefault() RestartPolicy {
	if p.First <= 0 || p.Max <= 0 || p.HealthyAfter <= 0 {
		return DefaultRestartPolicy
	}
	return p
}

// Delay returns the relaunch delay after the n-th consecutive quick exit
// (n < 1 is treated as 1).
func (p RestartPolicy) Delay(n int) time.Duration {
	p = p.orDefault()
	d := p.First
	for i := 1; i < n && d < p.Max; i++ {
		d *= 2
	}
	if d > p.Max {
		d = p.Max
	}
	return d
}

// EnterBackoff records child name's exit in c at now and decides when to
// relaunch it: it updates the consecutive-failure count (reset first when
// the process had run at least HealthyAfter, judged from c.StartedAt),
// records exit as the last exit, clears the process fields, sets the
// state to ChildBackoff with the delay and next attempt, refreshes
// RestartsLastHour, and writes the decision to log as one line (see
// FormatBackoffLog). It returns the delay.
func (p RestartPolicy) EnterBackoff(name string, c *ChildState, exit ExitStatus, now time.Time, log io.Writer) time.Duration {
	p = p.orDefault()
	if c.StartedAt != nil && now.Sub(*c.StartedAt) >= p.HealthyAfter {
		c.ConsecutiveFailures = 0
	}
	c.ConsecutiveFailures++
	delay := p.Delay(c.ConsecutiveFailures)
	exit.At = now
	c.LastExit = &exit
	c.State = ChildBackoff
	c.Reason = ""
	c.clearProcess()
	c.Backoff = &BackoffState{Delay: Duration(delay), NextAttempt: now.Add(delay)}
	c.RefreshRestarts(now)
	c.UpdatedAt = now
	writeLogLine(log, now, FormatBackoffLog(name, exit, *c.Backoff))
	return delay
}

// FormatBackoffLog is the supervisor log line for a backoff decision:
//
//	<child> exited (<exit description>); backoff <delay>, next attempt at <RFC 3339 time>
//
// The substring "; backoff <delay>, next attempt at " is stable.
func FormatBackoffLog(name string, exit ExitStatus, b BackoffState) string {
	return fmt.Sprintf("%s exited (%s); backoff %s, next attempt at %s",
		name, exit.Description, time.Duration(b.Delay), b.NextAttempt.UTC().Format(time.RFC3339Nano))
}

// RecordRelaunch counts a relaunch of the child at now and clears its
// backoff.
func (c *ChildState) RecordRelaunch(now time.Time) {
	// The full slice expression makes append copy rather than write into
	// spare capacity another ChildState copy may share.
	n := len(c.RestartTimes)
	c.RestartTimes = append(c.RestartTimes[:n:n], now)
	c.Backoff = nil
	c.RefreshRestarts(now)
	c.UpdatedAt = now
}

// RefreshRestarts drops relaunch times outside the trailing
// RestartWindow and recomputes RestartsLastHour. It builds a new slice
// rather than filtering in place, so a ChildState copied by value (the
// state map's entries, a record read back from disk) never sees its
// RestartTimes rewritten through a shared backing array.
func (c *ChildState) RefreshRestarts(now time.Time) {
	var kept []time.Time
	for _, t := range c.RestartTimes {
		if now.Sub(t) < RestartWindow {
			kept = append(kept, t)
		}
	}
	c.RestartTimes = kept
	c.RestartsLastHour = len(kept)
}

// clearProcess forgets the recorded process, and with it serve's
// degraded-start record and the sidecars' device and device mode, which
// describe that process's launch.
func (c *ChildState) clearProcess() {
	c.PID = 0
	c.StartIdentity = ""
	c.Adopted = false
	c.StartedAt = nil
	c.ReadyAt = nil
	c.StartedDegraded = false
	c.MissingSidecars = nil
	c.DeviceMode = ""
	c.Device = nil
}

// writeLogLine writes "<RFC 3339 UTC time> <msg>\n" to w; a nil w
// discards it.
func writeLogLine(w io.Writer, now time.Time, msg string) {
	if w == nil {
		return
	}
	// The supervisor's log writer never fails (RotatingWriter reports
	// its own failures), so the write result carries nothing to act on.
	_, _ = fmt.Fprintf(w, "%s %s\n", now.UTC().Format(time.RFC3339Nano), msg)
}
