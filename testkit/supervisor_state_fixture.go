package testkit

// Supervisor state fixtures for status tests (SR-18.3). Status reads
// the supervisor's durable state from the state directory. These
// helpers write that state through the production writer
// (supervise.WriteState), so a test can show a heartbeat of any age and
// any child states without running a supervisor.
//
// # Choosing a heartbeat age
//
// Status surfaces take the heartbeat verdict on the real clock when
// they read, which can be several seconds after the write. A resident
// serve and a one-shot CLI also read at slightly different instants.
// So a fixture's heartbeat age must sit far from its staleness on
// either side, or the two surfaces can disagree. FreshSupervisorState
// and StaleSupervisorState do this for you: a fresh beat is an hour
// inside its staleness and a stale beat is a day past it. The
// verdict-at-the-boundary cases belong in the reader's unit tests,
// which use a fake clock.

import (
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
)

// Fixture defaults.
const (
	// SupervisorFixtureInterval is the heartbeat interval a fixture
	// records.
	SupervisorFixtureInterval = 10 * time.Second

	// SupervisorFixtureFreshStaleness is the staleness
	// FreshSupervisorState records. Its beat is written at age zero, so
	// the verdict stays running for this long after the write.
	SupervisorFixtureFreshStaleness = time.Hour

	// SupervisorFixtureStaleStaleness and SupervisorFixtureStaleAge are
	// the staleness and beat age StaleSupervisorState records: the beat
	// is already far past its staleness when it is written.
	SupervisorFixtureStaleStaleness = 30 * time.Second
	SupervisorFixtureStaleAge       = 24 * time.Hour

	// SupervisorFixturePID is the supervisor PID a fixture records. Status
	// never shows it.
	SupervisorFixturePID = 4242
)

// SupervisorStateFixture is the supervisor state to write.
type SupervisorStateFixture struct {
	// Now is the instant ages count back from. Zero means the current
	// time, in UTC, truncated to whole seconds.
	Now time.Time

	// HeartbeatAge is how long before Now the last beat was recorded.
	HeartbeatAge time.Duration

	// Staleness is the heartbeat staleness recorded with the beat. It
	// must be positive.
	Staleness time.Duration

	// Stopped records a clean stop at the beat time.
	Stopped bool

	// Children are the recorded children. Names must be unique.
	Children []SupervisorChildFixture
}

// SupervisorChildFixture is one recorded child. Status shows only these
// fields, so the fixture sets no others.
type SupervisorChildFixture struct {
	Name             string
	State            supervise.ChildStatus
	Reason           string
	RestartsLastHour int
	LastExit         *supervise.ExitStatus
	Backoff          *supervise.BackoffState

	// StartedDegraded and MissingSidecars are serve's degraded start:
	// its current process was launched before the named sidecars were
	// ready. The supervisor records them on serve only, and names
	// sidecars only with StartedDegraded set.
	StartedDegraded bool
	MissingSidecars []string

	// DeviceMode is the chunker's device mode: the chunker.device_mode
	// its current process was launched in. The supervisor records it on a
	// launched chunker only; "" means none (no chunker process recorded,
	// or one recorded before the supervisor recorded modes).
	DeviceMode config.ChunkerDeviceMode

	// Device is a sidecar's selected device: the device its current
	// process was launched on. The supervisor records it on a launched
	// embedder, and on a chunker launched in a GPU device mode; nil means
	// none. The written state holds a copy.
	Device *supervise.SelectedDevice
}

// SupervisorGPUDevice returns a whole-GPU selected device with the
// placeholder GPU UUID (SupervisorFixtureGPUDevice) at gpuIndex.
func SupervisorGPUDevice(gpuIndex int) *supervise.SelectedDevice {
	return &supervise.SelectedDevice{UUID: SupervisorFixtureGPUDevice, GPUIndex: gpuIndex}
}

// SupervisorMIGDevice returns a MIG selected device with the placeholder
// MIG UUID (SupervisorFixtureMIGDevice): MIG device migIndex on GPU
// gpuIndex.
func SupervisorMIGDevice(gpuIndex, migIndex int) *supervise.SelectedDevice {
	return &supervise.SelectedDevice{UUID: SupervisorFixtureMIGDevice, GPUIndex: gpuIndex, MIGDeviceIndex: &migIndex}
}

// SupervisorChunkerMIGDevice returns a MIG selected device with the
// placeholder chunker UUID (SupervisorFixtureChunkerDevice): MIG device
// migIndex on GPU gpuIndex.
func SupervisorChunkerMIGDevice(gpuIndex, migIndex int) *supervise.SelectedDevice {
	return &supervise.SelectedDevice{UUID: SupervisorFixtureChunkerDevice, GPUIndex: gpuIndex, MIGDeviceIndex: &migIndex}
}

// RunningEmbedderFixture returns a running embedder launched on device.
func RunningEmbedderFixture(device *supervise.SelectedDevice) SupervisorChildFixture {
	return SupervisorChildFixture{Name: supervise.ChildEmbedder, State: supervise.ChildRunning, Device: device}
}

// RunningChunkerFixture returns a running chunker launched in device
// mode mode: on the CPU (device nil) in the cpu mode, on device in a GPU
// mode.
func RunningChunkerFixture(mode config.ChunkerDeviceMode, device *supervise.SelectedDevice) SupervisorChildFixture {
	return SupervisorChildFixture{Name: supervise.ChildChunker, State: supervise.ChildRunning, DeviceMode: mode, Device: device}
}

// DeviceRefusedChunkerFixture returns the chunker the supervisor did not
// launch in a GPU device mode because no device could be used:
// not_started with reason (an internal/supervise ReasonChunkerDevice* or
// ReasonDevice* text), no device mode, no device, and the listing due
// to be taken again at backoff's next attempt.
func DeviceRefusedChunkerFixture(reason string, backoff *supervise.BackoffState) SupervisorChildFixture {
	return SupervisorChildFixture{
		Name:    supervise.ChildChunker,
		State:   supervise.ChildNotStarted,
		Reason:  reason,
		Backoff: backoff,
	}
}

// DeviceRefusedEmbedderFixture returns the embedder the supervisor did
// not launch because no device could be used: not_started with reason
// (one of the internal/supervise ReasonDevice* texts), no device, and
// the listing due to be taken again at backoff's next attempt.
func DeviceRefusedEmbedderFixture(reason string, backoff *supervise.BackoffState) SupervisorChildFixture {
	return SupervisorChildFixture{
		Name:    supervise.ChildEmbedder,
		State:   supervise.ChildNotStarted,
		Reason:  reason,
		Backoff: backoff,
	}
}

// DegradedServeFixture returns a running serve child that started
// degraded with the named sidecars not ready (in start order, as the
// supervisor records them): what status shows once readiness_bound
// expired before those sidecars answered their health checks.
func DegradedServeFixture(missing ...string) SupervisorChildFixture {
	return SupervisorChildFixture{
		Name:            supervise.ChildServe,
		State:           supervise.ChildRunning,
		StartedDegraded: true,
		MissingSidecars: append([]string(nil), missing...),
	}
}

// FreshSupervisorState returns a fixture whose heartbeat reads running
// for SupervisorFixtureFreshStaleness after it is written.
func FreshSupervisorState(children ...SupervisorChildFixture) SupervisorStateFixture {
	return SupervisorStateFixture{
		Staleness: SupervisorFixtureFreshStaleness,
		Children:  children,
	}
}

// StaleSupervisorState returns a fixture whose heartbeat reads not
// running: its beat is SupervisorFixtureStaleAge old against a
// SupervisorFixtureStaleStaleness staleness.
func StaleSupervisorState(children ...SupervisorChildFixture) SupervisorStateFixture {
	return SupervisorStateFixture{
		HeartbeatAge: SupervisorFixtureStaleAge,
		Staleness:    SupervisorFixtureStaleStaleness,
		Children:     children,
	}
}

// SupervisorExitCode returns a last exit with an exit code, worded the
// way the supervisor words it.
func SupervisorExitCode(at time.Time, code int) *supervise.ExitStatus {
	return &supervise.ExitStatus{At: at, Code: &code, Description: fmt.Sprintf("exit status %d", code)}
}

// SupervisorExitSignal returns a last exit by signal (for example
// "killed"), worded the way the supervisor words it.
func SupervisorExitSignal(at time.Time, signal string) *supervise.ExitStatus {
	return &supervise.ExitStatus{At: at, Signal: signal, Description: "signal: " + signal}
}

// SupervisorBackoff returns a pending relaunch after delay, due at next.
func SupervisorBackoff(delay time.Duration, next time.Time) *supervise.BackoffState {
	return &supervise.BackoffState{Delay: supervise.Duration(delay), NextAttempt: next}
}

// BuildSupervisorState returns the supervise.State the fixture
// describes, without writing it.
func BuildSupervisorState(f SupervisorStateFixture) (supervise.State, error) {
	if f.Staleness <= 0 {
		return supervise.State{}, fmt.Errorf("supervisor state fixture: staleness %v must be positive", f.Staleness)
	}
	now := f.Now
	if now.IsZero() {
		now = time.Now().UTC().Truncate(time.Second)
	}
	beat := now.Add(-f.HeartbeatAge)
	st := supervise.State{
		Heartbeat: supervise.Heartbeat{
			BeatAt:        beat,
			Interval:      supervise.Duration(SupervisorFixtureInterval),
			Staleness:     supervise.Duration(f.Staleness),
			SupervisorPID: SupervisorFixturePID,
			StartedAt:     beat.Add(-time.Minute),
		},
		Children: make(map[string]supervise.ChildState, len(f.Children)),
	}
	if f.Stopped {
		stopped := beat
		st.Heartbeat.StoppedAt = &stopped
	}
	for _, c := range f.Children {
		if c.Name == "" {
			return supervise.State{}, fmt.Errorf("supervisor state fixture: child with empty name")
		}
		if _, dup := st.Children[c.Name]; dup {
			return supervise.State{}, fmt.Errorf("supervisor state fixture: duplicate child %q", c.Name)
		}
		// Absent stays nil, so the built state equals what
		// supervise.ReadState returns for it.
		var missing []string
		if len(c.MissingSidecars) > 0 {
			missing = append(missing, c.MissingSidecars...)
		}
		st.Children[c.Name] = supervise.ChildState{
			State:            c.State,
			Reason:           c.Reason,
			RestartsLastHour: c.RestartsLastHour,
			LastExit:         c.LastExit,
			Backoff:          c.Backoff,
			StartedDegraded:  c.StartedDegraded,
			MissingSidecars:  missing,
			DeviceMode:       c.DeviceMode,
			Device:           copyDevice(c.Device),
			UpdatedAt:        beat,
		}
	}
	return st, nil
}

// copyDevice returns a copy of d (nil for nil) that shares nothing with
// it, so a caller reusing a device across fixtures cannot change a state
// already built.
func copyDevice(d *supervise.SelectedDevice) *supervise.SelectedDevice {
	if d == nil {
		return nil
	}
	out := *d
	if d.MIGDeviceIndex != nil {
		idx := *d.MIGDeviceIndex
		out.MIGDeviceIndex = &idx
	}
	return &out
}

// WriteSupervisorState writes the fixture's state into stateDir through
// supervise.WriteState and returns what it wrote. It fails tb on any
// error, including a child state supervise does not define.
func WriteSupervisorState(tb testing.TB, stateDir string, f SupervisorStateFixture) supervise.State {
	tb.Helper()
	st, err := BuildSupervisorState(f)
	if err != nil {
		tb.Fatalf("testkit.WriteSupervisorState: %v", err)
	}
	if err := supervise.WriteState(stateDir, st); err != nil {
		tb.Fatalf("testkit.WriteSupervisorState: %v", err)
	}
	st.Version = supervise.StateSchemaVersion
	return st
}
