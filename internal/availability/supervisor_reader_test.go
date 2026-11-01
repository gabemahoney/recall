package availability_test

// Tests: the supervisor block reader and its seam
// into Probes.Status.
//
// Coverage:
//
//   - Heartbeat verdict through SupervisorStateReader with a
//     supervise.FakeClock: fresh beat → running; a beat exactly
//     heartbeat_staleness old → running and 1 ns past it → not_running
//     (supervise.Heartbeat.Running's documented boundary); other state
//     present but no beat → not_running; a recorded clean stop →
//     not_running even with a fresh beat.
//   - Absent state → nil block: nil reader, empty state dir, a state dir
//     no supervisor wrote to, a supervisor subdir without state.json.
//   - Unusable state → the unreadable verdict carrying nothing else:
//     junk bytes, a directory at the state path, a wrong schema version,
//     an undefined child state, an oversized file, a file the caller
//     cannot open.
//   - Pass-through: every child state, reason, restarts_last_hour, last
//     exit (code, signal, unknown) and backoff are copied as recorded,
//     times keep their recorded offset, and children come back sorted by
//     name. serve's degraded start (started_degraded, missing_sidecars
//     in start order) is copied, not shared, and absent on a child that
//     did not start degraded. The embedder's selected device (UUID, GPU
//     index, MIG device index for a MIG device, indices kept at 0) is
//     copied, not shared, and absent on an embedder not launched. The
//     chunker's device mode is copied as recorded (cpu alone, a GPU mode
//     with its copied device), and absent on a chunker not launched or
//     recorded before modes.
//   - Probes.Status: the block is attached when the seam is wired and
//     state exists, absent otherwise; the query/ingest paths and the
//     QueryRefusalReason/IngestRefusalReason gates are identical with and
//     without supervisor state.
//
// Not here: JSON key spellings and omitempty shape
// (status_serialization_test.go), the CLI table and the MCP surface
// (cmd/recall, internal/mcp, acceptance). Verdicts compare against the
// typed availability.Supervisor* constants, never JSON literals.
//
// Probes.ProbeSupervisor's timeout path is driven with a FIFO at the
// state path (the read blocks in open past the per-probe timeout →
// unreadable, and the abandoned read goroutine is released in cleanup).
// Its panic-recovery path is not drivable: the seam is a concrete
// reader, not an interface.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// supBeatAt is the recorded beat in every heartbeat fixture. It carries a
// non-UTC offset and sub-second precision so pass-through assertions
// prove times are copied exactly as recorded.
var supBeatAt = time.Date(2026, 10, 3, 12, 0, 0, 123456789, time.FixedZone("", 2*60*60))

// supStaleness is the heartbeat_staleness recorded with every fixture.
const supStaleness = 30 * time.Second

// supHeartbeat is a heartbeat that beat at supBeatAt with supStaleness.
func supHeartbeat() supervise.Heartbeat {
	return supervise.Heartbeat{
		BeatAt:        supBeatAt,
		Interval:      supervise.Duration(10 * time.Second),
		Staleness:     supervise.Duration(supStaleness),
		SupervisorPID: 4242,
		StartedAt:     supBeatAt.Add(-time.Hour),
	}
}

// writeSupState writes st into a fresh test-owned state dir and returns
// the dir.
func writeSupState(t *testing.T, st supervise.State) string {
	t.Helper()
	dir := t.TempDir()
	if err := supervise.WriteState(dir, st); err != nil {
		t.Fatalf("supervise.WriteState: %v", err)
	}
	return dir
}

// writeSupStateFile writes raw bytes at config.SupervisorStatePath(dir)
// in a fresh test-owned state dir and returns the dir.
func writeSupStateFile(t *testing.T, data []byte, perm os.FileMode) string {
	t.Helper()
	dir := t.TempDir()
	path := config.SupervisorStatePath(dir)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir state subdir: %v", err)
	}
	if err := os.WriteFile(path, data, perm); err != nil {
		t.Fatalf("write state file: %v", err)
	}
	return dir
}

// readAt reads the block in dir with the verdict taken at now.
func readAt(dir string, now time.Time) *availability.SupervisorStatus {
	return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(now)).Read()
}

// fmtTime renders a time with its offset, so equality means same instant
// AND same recorded zone.
func fmtTime(tm time.Time) string { return tm.Format(time.RFC3339Nano) }

// fmtTimePtr is fmtTime for optional times; nil renders as "<nil>".
func fmtTimePtr(tm *time.Time) string {
	if tm == nil {
		return "<nil>"
	}
	return fmtTime(*tm)
}

// -----------------------------------------------------------------------
// Heartbeat verdict
// -----------------------------------------------------------------------

func TestSupervisorReader_HeartbeatVerdict(t *testing.T) {
	t.Parallel()
	stoppedAt := supBeatAt.Add(time.Second)
	childOnly := map[string]supervise.ChildState{
		supervise.ChildServe: {State: supervise.ChildStopped},
	}

	cases := []struct {
		name        string
		heartbeat   supervise.Heartbeat
		children    map[string]supervise.ChildState
		now         time.Time
		want        availability.SupervisorVerdict
		wantBeatAt  *time.Time
		wantStopped *time.Time
	}{
		{
			name:       "fresh beat reads running",
			heartbeat:  supHeartbeat(),
			now:        supBeatAt.Add(5 * time.Second),
			want:       availability.SupervisorRunning,
			wantBeatAt: &supBeatAt,
		},
		{
			name:       "beat at the very instant reads running",
			heartbeat:  supHeartbeat(),
			now:        supBeatAt,
			want:       availability.SupervisorRunning,
			wantBeatAt: &supBeatAt,
		},
		{
			name:       "beat exactly staleness old still reads running",
			heartbeat:  supHeartbeat(),
			now:        supBeatAt.Add(supStaleness),
			want:       availability.SupervisorRunning,
			wantBeatAt: &supBeatAt,
		},
		{
			name:       "beat 1ns past staleness reads not running",
			heartbeat:  supHeartbeat(),
			now:        supBeatAt.Add(supStaleness + time.Nanosecond),
			want:       availability.SupervisorNotRunning,
			wantBeatAt: &supBeatAt,
		},
		{
			name:      "children recorded but no beat reads not running",
			heartbeat: supervise.Heartbeat{Staleness: supervise.Duration(supStaleness)},
			children:  childOnly,
			now:       supBeatAt,
			want:      availability.SupervisorNotRunning,
		},
		{
			name: "clean stop reads not running despite a fresh beat",
			heartbeat: func() supervise.Heartbeat {
				h := supHeartbeat()
				h.StoppedAt = &stoppedAt
				return h
			}(),
			now:         supBeatAt.Add(time.Second),
			want:        availability.SupervisorNotRunning,
			wantBeatAt:  &supBeatAt,
			wantStopped: &stoppedAt,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := writeSupState(t, supervise.State{Heartbeat: tc.heartbeat, Children: tc.children})

			got := readAt(dir, tc.now)
			if got == nil {
				t.Fatal("Read() = nil, want a block: supervisor state exists")
			}
			if got.Heartbeat != tc.want {
				t.Errorf("Heartbeat = %q, want %q", got.Heartbeat, tc.want)
			}
			if g, w := fmtTimePtr(got.LastHeartbeatAt), fmtTimePtr(tc.wantBeatAt); g != w {
				t.Errorf("LastHeartbeatAt = %s, want %s", g, w)
			}
			if g, w := fmtTimePtr(got.StoppedAt), fmtTimePtr(tc.wantStopped); g != w {
				t.Errorf("StoppedAt = %s, want %s", g, w)
			}
		})
	}
}

// The verdict is taken at the reader's clock on every Read, not cached:
// advancing the same fake clock past staleness flips the same reader.
func TestSupervisorReader_VerdictFollowsClock(t *testing.T) {
	t.Parallel()
	dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
	clk := supervise.NewFakeClock(supBeatAt.Add(supStaleness))
	r := availability.NewSupervisorStateReader(dir, clk)

	if got := r.Read(); got == nil || got.Heartbeat != availability.SupervisorRunning {
		t.Fatalf("at staleness: Read() = %+v, want heartbeat %q", got, availability.SupervisorRunning)
	}
	clk.Advance(time.Nanosecond)
	if got := r.Read(); got == nil || got.Heartbeat != availability.SupervisorNotRunning {
		t.Fatalf("1ns past staleness: Read() = %+v, want heartbeat %q", got, availability.SupervisorNotRunning)
	}
}

// -----------------------------------------------------------------------
// Absent and unreadable state
// -----------------------------------------------------------------------

func TestSupervisorReader_AbsentStateYieldsNoBlock(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		reader func(t *testing.T) *availability.SupervisorStateReader
	}{
		{
			name: "nil reader",
			reader: func(*testing.T) *availability.SupervisorStateReader {
				return nil
			},
		},
		{
			name: "empty state dir",
			reader: func(*testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader("", supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "state dir no supervisor wrote to",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(t.TempDir(), supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "supervisor subdir without a state file",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				dir := t.TempDir()
				if err := os.MkdirAll(filepath.Dir(config.SupervisorStatePath(dir)), 0o755); err != nil {
					t.Fatalf("mkdir: %v", err)
				}
				return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "nonexistent state dir with real clock",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(filepath.Join(t.TempDir(), "missing"), nil)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.reader(t).Read(); got != nil {
				t.Errorf("Read() = %+v, want nil: no supervisor state means no block", got)
			}
		})
	}
}

func TestSupervisorReader_UnusableStateReadsUnreadable(t *testing.T) {
	t.Parallel()
	// Valid JSON of the current version, padded past the read cap.
	oversized := []byte(`{"version": 1` + strings.Repeat(" ", supervise.MaxStateFileBytes) + `}`)

	cases := []struct {
		name  string
		state func(t *testing.T) string // returns the state dir
	}{
		{
			name: "junk bytes",
			state: func(t *testing.T) string {
				return writeSupStateFile(t, []byte("{bad"), 0o644)
			},
		},
		{
			name: "empty file",
			state: func(t *testing.T) string {
				return writeSupStateFile(t, nil, 0o644)
			},
		},
		{
			name: "directory at the state path",
			state: func(t *testing.T) string {
				dir := t.TempDir()
				if err := os.MkdirAll(config.SupervisorStatePath(dir), 0o755); err != nil {
					t.Fatalf("mkdir at state path: %v", err)
				}
				return dir
			},
		},
		{
			name: "wrong schema version",
			state: func(t *testing.T) string {
				return writeSupStateFile(t, []byte(`{"version": 2, "heartbeat": {}, "children": {}}`), 0o644)
			},
		},
		{
			name: "undefined child state",
			state: func(t *testing.T) string {
				return writeSupStateFile(t, []byte(`{"version": 1, "heartbeat": {}, "children": {"serve": {"state": "zombie"}}}`), 0o644)
			},
		},
		{
			name: "file larger than the read cap",
			state: func(t *testing.T) string {
				return writeSupStateFile(t, oversized, 0o644)
			},
		},
		{
			name: "file the caller cannot open",
			state: func(t *testing.T) string {
				if os.Geteuid() == 0 {
					t.Skip("root ignores file modes")
				}
				return writeSupStateFile(t, []byte(`{"version": 1}`), 0o000)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := tc.state(t)

			got := readAt(dir, supBeatAt)
			if got == nil {
				t.Fatal("Read() = nil, want the unreadable verdict: a state file exists")
			}
			if got.Heartbeat != availability.SupervisorUnreadable {
				t.Errorf("Heartbeat = %q, want %q", got.Heartbeat, availability.SupervisorUnreadable)
			}
			if got.LastHeartbeatAt != nil || got.StoppedAt != nil || got.Children != nil {
				t.Errorf("unreadable block carries more than the verdict: %+v", got)
			}
		})
	}
}

// -----------------------------------------------------------------------
// Pass-through
// -----------------------------------------------------------------------

func TestSupervisorReader_ChildrenPassThroughSortedByName(t *testing.T) {
	t.Parallel()
	exitAt := supBeatAt.Add(-5 * time.Second)
	nextAttempt := supBeatAt.Add(3 * time.Second)
	code1 := 1
	code0 := 0

	// Insertion order is irrelevant (a map); names are chosen so the
	// sorted order differs from the declaration order below.
	recorded := map[string]supervise.ChildState{
		"serve": {
			State:            supervise.ChildBackoff,
			RestartsLastHour: 3,
			LastExit:         &supervise.ExitStatus{At: exitAt, Code: &code1, Description: "exit status 1"},
			Backoff:          &supervise.BackoffState{Delay: supervise.Duration(8 * time.Second), NextAttempt: nextAttempt},
		},
		"embedder": {
			State:  supervise.ChildNotStarted,
			Reason: supervise.ReasonDeviceOverrideNotListed,
		},
		"chunker": {
			State:            supervise.ChildRunning,
			RestartsLastHour: 7,
			LastExit:         &supervise.ExitStatus{At: exitAt, Signal: "killed", Description: "signal: killed"},
		},
		"adopted": {
			State:    supervise.ChildWaiting,
			LastExit: &supervise.ExitStatus{At: exitAt, Description: "exit status unknown"},
		},
		"port-holder": {State: supervise.ChildPortConflict},
		"zz-stopped": {
			State:    supervise.ChildStopped,
			LastExit: &supervise.ExitStatus{At: exitAt, Code: &code0, Description: "exit status 0"},
		},
	}

	type wantExit struct {
		at, code, signal, desc string
	}
	type wantChild struct {
		name, state, reason string
		restarts            int
		exit                *wantExit
		backoffDelay        string
		backoffNext         string
	}
	at := fmtTime(exitAt)
	want := []wantChild{
		{name: "adopted", state: string(supervise.ChildWaiting), exit: &wantExit{at: at, code: "<nil>", desc: "exit status unknown"}},
		{name: "chunker", state: string(supervise.ChildRunning), restarts: 7, exit: &wantExit{at: at, code: "<nil>", signal: "killed", desc: "signal: killed"}},
		{name: "embedder", state: string(supervise.ChildNotStarted), reason: supervise.ReasonDeviceOverrideNotListed},
		{name: "port-holder", state: string(supervise.ChildPortConflict)},
		{name: "serve", state: string(supervise.ChildBackoff), restarts: 3, exit: &wantExit{at: at, code: "1", desc: "exit status 1"}, backoffDelay: "8s", backoffNext: fmtTime(nextAttempt)},
		{name: "zz-stopped", state: string(supervise.ChildStopped), exit: &wantExit{at: at, code: "0", desc: "exit status 0"}},
	}

	dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat(), Children: recorded})
	got := readAt(dir, supBeatAt)
	if got == nil {
		t.Fatal("Read() = nil, want a block")
	}
	if len(got.Children) != len(want) {
		t.Fatalf("Children has %d entries, want %d: %+v", len(got.Children), len(want), got.Children)
	}

	for i, w := range want {
		c := got.Children[i]
		if c.Name != w.name {
			t.Errorf("Children[%d].Name = %q, want %q (children must be sorted by name)", i, c.Name, w.name)
			continue
		}
		if c.State != w.state || c.Reason != w.reason || c.RestartsLastHour != w.restarts {
			t.Errorf("%s: state/reason/restarts = %q/%q/%d, want %q/%q/%d",
				w.name, c.State, c.Reason, c.RestartsLastHour, w.state, w.reason, w.restarts)
		}

		switch {
		case w.exit == nil && c.LastExit != nil:
			t.Errorf("%s: LastExit = %+v, want nil", w.name, c.LastExit)
		case w.exit != nil && c.LastExit == nil:
			t.Errorf("%s: LastExit = nil, want %+v", w.name, *w.exit)
		case w.exit != nil:
			code := "<nil>"
			if c.LastExit.Code != nil {
				code = strconv.Itoa(*c.LastExit.Code)
			}
			g := wantExit{at: fmtTime(c.LastExit.At), code: code, signal: c.LastExit.Signal, desc: c.LastExit.Description}
			if g != *w.exit {
				t.Errorf("%s: LastExit = %+v, want %+v", w.name, g, *w.exit)
			}
		}

		switch {
		case w.backoffDelay == "" && c.Backoff != nil:
			t.Errorf("%s: Backoff = %+v, want nil", w.name, c.Backoff)
		case w.backoffDelay != "" && c.Backoff == nil:
			t.Errorf("%s: Backoff = nil, want delay %s next %s", w.name, w.backoffDelay, w.backoffNext)
		case w.backoffDelay != "":
			if c.Backoff.Delay != w.backoffDelay || fmtTime(c.Backoff.NextAttempt) != w.backoffNext {
				t.Errorf("%s: Backoff = delay %q next %s, want delay %q next %s",
					w.name, c.Backoff.Delay, fmtTime(c.Backoff.NextAttempt), w.backoffDelay, w.backoffNext)
			}
		}
	}
}

// TestSupervisorReader_DegradedStartPassThrough: serve started degraded
// with both sidecars missing comes back with the flag and the sidecars
// in the recorded (start) order; the sidecar entries, which never start
// degraded, carry neither field. The block owns its MissingSidecars: a
// later change to the recorded state does not reach it.
func TestSupervisorReader_DegradedStartPassThrough(t *testing.T) {
	t.Parallel()
	recorded := supervise.State{
		Heartbeat: supHeartbeat(),
		Children: map[string]supervise.ChildState{
			supervise.ChildServe: {
				State:           supervise.ChildRunning,
				StartedDegraded: true,
				MissingSidecars: []string{supervise.ChildEmbedder, supervise.ChildChunker},
			},
			supervise.ChildEmbedder: {State: supervise.ChildPortConflict, Reason: supervise.PortConflictReason(41001)},
			supervise.ChildChunker:  {State: supervise.ChildRunning},
		},
	}
	got := readAt(writeSupState(t, recorded), supBeatAt)
	if got == nil || len(got.Children) != 3 {
		t.Fatalf("Read() = %+v, want a block with three children", got)
	}
	for _, c := range got.Children {
		switch c.Name {
		case supervise.ChildServe:
			if !c.StartedDegraded || strings.Join(c.MissingSidecars, ",") != supervise.ChildEmbedder+","+supervise.ChildChunker {
				t.Errorf("serve: degraded start = %v %q, want true [embedder chunker]", c.StartedDegraded, c.MissingSidecars)
			}
		default:
			if c.StartedDegraded || c.MissingSidecars != nil {
				t.Errorf("%s: degraded start = %v %q, want false and absent", c.Name, c.StartedDegraded, c.MissingSidecars)
			}
		}
	}

	block := availability.NewSupervisorStatus(recorded, supBeatAt)
	recorded.Children[supervise.ChildServe].MissingSidecars[0] = "mutated"
	for _, c := range block.Children {
		if c.Name == supervise.ChildServe && c.MissingSidecars[0] != supervise.ChildEmbedder {
			t.Fatalf("block shares MissingSidecars with the recorded state: %q", c.MissingSidecars)
		}
	}
}

// TestSupervisorReader_DevicePassThrough: a sidecar's recorded device
// comes back as recorded (a whole GPU without a MIG index, a MIG device
// with its index, both at index 0), and one not launched for a device
// reason carries the reason and no device; the chunker's device mode
// comes back as recorded, with no device on the CPU. The block owns its
// device: a later change to the recorded state does not reach it.
func TestSupervisorReader_DevicePassThrough(t *testing.T) {
	t.Parallel()
	gpuUUID, migUUID := testkit.SupervisorFixtureGPUDevice, testkit.SupervisorFixtureMIGDevice
	chunkerUUID := testkit.SupervisorFixtureChunkerDevice
	// Each case gets its own index variables: the recorded state and the
	// expectation must not share one.
	idx := func(n int) *int { return &n }
	cases := []struct {
		name string
		// child is the recorded child (the embedder when "").
		child    string
		recorded supervise.ChildState
		want     *availability.SupervisorChildDevice
		wantMode string
	}{
		{
			name:     "gpu_index_0",
			recorded: supervise.ChildState{State: supervise.ChildRunning, Device: &supervise.SelectedDevice{UUID: gpuUUID}},
			want:     &availability.SupervisorChildDevice{UUID: gpuUUID},
		},
		{
			name:     "mig_device_0",
			recorded: supervise.ChildState{State: supervise.ChildRunning, Device: &supervise.SelectedDevice{UUID: migUUID, GPUIndex: 1, MIGDeviceIndex: idx(0)}},
			want:     &availability.SupervisorChildDevice{UUID: migUUID, GPUIndex: 1, MIGDeviceIndex: idx(0)},
		},
		{
			name:     "mig_device_2",
			recorded: supervise.ChildState{State: supervise.ChildRunning, Device: &supervise.SelectedDevice{UUID: migUUID, MIGDeviceIndex: idx(2)}},
			want:     &availability.SupervisorChildDevice{UUID: migUUID, MIGDeviceIndex: idx(2)},
		},
		{
			name:     "not_launched",
			recorded: supervise.ChildState{State: supervise.ChildNotStarted, Reason: supervise.ReasonDeviceNoneListed},
		},
		{
			name: "chunker_cpu", child: supervise.ChildChunker,
			recorded: supervise.ChildState{State: supervise.ChildRunning, DeviceMode: config.ChunkerDeviceModeCPU},
			wantMode: testkit.SupervisorDeviceModeCPU,
		},
		{
			name: "chunker_dedicated_mig_device_1", child: supervise.ChildChunker,
			recorded: supervise.ChildState{State: supervise.ChildRunning, DeviceMode: config.ChunkerDeviceModeDedicated,
				Device: &supervise.SelectedDevice{UUID: chunkerUUID, MIGDeviceIndex: idx(1)}},
			want:     &availability.SupervisorChildDevice{UUID: chunkerUUID, MIGDeviceIndex: idx(1)},
			wantMode: testkit.SupervisorDeviceModeDedicated,
		},
		{
			name: "chunker_shared_gpu_index_0", child: supervise.ChildChunker,
			recorded: supervise.ChildState{State: supervise.ChildRunning, DeviceMode: config.ChunkerDeviceModeShared,
				Device: &supervise.SelectedDevice{UUID: gpuUUID}},
			want:     &availability.SupervisorChildDevice{UUID: gpuUUID},
			wantMode: testkit.SupervisorDeviceModeShared,
		},
		{
			name: "chunker_not_launched", child: supervise.ChildChunker,
			recorded: supervise.ChildState{State: supervise.ChildNotStarted, Reason: supervise.ReasonChunkerDeviceNoneSpare},
		},
		{
			name: "chunker_recorded_before_modes", child: supervise.ChildChunker,
			recorded: supervise.ChildState{State: supervise.ChildRunning},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			child := tc.child
			if child == "" {
				child = supervise.ChildEmbedder
			}
			recorded := supervise.State{
				Heartbeat: supHeartbeat(),
				Children:  map[string]supervise.ChildState{child: tc.recorded},
			}
			got := readAt(writeSupState(t, recorded), supBeatAt)
			if got == nil || len(got.Children) != 1 || got.Children[0].Name != child {
				t.Fatalf("Read() = %+v, want a block with the %s", got, child)
			}
			c := got.Children[0]
			if c.State != string(tc.recorded.State) || c.Reason != tc.recorded.Reason {
				t.Errorf("state/reason = %q/%q, want %q/%q", c.State, c.Reason, tc.recorded.State, tc.recorded.Reason)
			}
			if c.DeviceMode != tc.wantMode {
				t.Errorf("DeviceMode = %q, want %q", c.DeviceMode, tc.wantMode)
			}
			if !reflect.DeepEqual(c.Device, tc.want) {
				t.Fatalf("Device = %s, want %s", fmtDevice(c.Device), fmtDevice(tc.want))
			}
			if tc.want == nil {
				return
			}

			block := availability.NewSupervisorStatus(recorded, supBeatAt)
			d := recorded.Children[child].Device
			d.UUID, d.GPUIndex = "mutated", 9
			if d.MIGDeviceIndex != nil {
				*d.MIGDeviceIndex = 9
			}
			if !reflect.DeepEqual(block.Children[0].Device, tc.want) {
				t.Fatalf("block shares its device with the recorded state: %s", fmtDevice(block.Children[0].Device))
			}
		})
	}
}

// fmtDevice renders a block device for a failure message.
func fmtDevice(d *availability.SupervisorChildDevice) string {
	if d == nil {
		return "<nil>"
	}
	mig := "<nil>"
	if d.MIGDeviceIndex != nil {
		mig = strconv.Itoa(*d.MIGDeviceIndex)
	}
	return fmt.Sprintf("{%s gpu %d mig %s}", d.UUID, d.GPUIndex, mig)
}

func TestSupervisorReader_HeartbeatOnlyStateHasNoChildren(t *testing.T) {
	t.Parallel()
	dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
	got := readAt(dir, supBeatAt)
	if got == nil {
		t.Fatal("Read() = nil, want a block")
	}
	if len(got.Children) != 0 {
		t.Errorf("Children = %+v, want none", got.Children)
	}
}

// -----------------------------------------------------------------------
// Probes.Status seam
// -----------------------------------------------------------------------

// supProbes returns Probes with a single-connection in-memory DB, a
// healthy chunker, an ingest source, and the given embedder. When
// upgrading is true an upgrade is recorded in progress. Supervisor is
// left nil.
func supProbes(t *testing.T, embedderErr error, upgrading bool) *availability.Probes {
	t.Helper()
	db := openMemDB(t)
	db.SetMaxOpenConns(1) // ":memory:" is per connection; keep one
	p := &availability.Probes{
		DB:                     db,
		Embedder:               hcFunc(func(context.Context) error { return embedderErr }),
		Chunker:                hcFunc(func(context.Context) error { return nil }),
		IngestSourceConfigured: true,
		Timeout:                testkit.ProbeBackstopTimeout,
	}
	if upgrading {
		installUpgradeSchema(t, db)
		setUpgradeRow(t, db, true, 1, 4)
		p.Upgrade = availability.NewUpgradeStateReader(db)
	}
	return p
}

func TestProbesStatus_SupervisorBlockAttachment(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		reader func(t *testing.T) *availability.SupervisorStateReader
		want   availability.SupervisorVerdict // "" means no block
	}{
		{name: "seam not wired", reader: func(*testing.T) *availability.SupervisorStateReader { return nil }},
		{
			name: "seam wired, no state",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(t.TempDir(), supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "fresh state",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
				return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt))
			},
			want: availability.SupervisorRunning,
		},
		{
			name: "stale state",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
				return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt.Add(time.Hour)))
			},
			want: availability.SupervisorNotRunning,
		},
		{
			name: "corrupt state",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(writeSupStateFile(t, []byte("{bad"), 0o644), supervise.NewFakeClock(supBeatAt))
			},
			want: availability.SupervisorUnreadable,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := supProbes(t, nil, false)
			p.Supervisor = tc.reader(t)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()

			got := p.Status(ctx)
			operational := availability.PathStatus{State: availability.StateOperational}
			if got.Query != operational || got.Ingest != operational {
				t.Errorf("paths = query %+v, ingest %+v; want both operational regardless of supervisor state", got.Query, got.Ingest)
			}
			switch {
			case tc.want == "" && got.Supervisor != nil:
				t.Errorf("Supervisor = %+v, want no block", got.Supervisor)
			case tc.want != "" && got.Supervisor == nil:
				t.Errorf("Supervisor = nil, want block with heartbeat %q", tc.want)
			case tc.want != "" && got.Supervisor.Heartbeat != tc.want:
				t.Errorf("Supervisor.Heartbeat = %q, want %q", got.Supervisor.Heartbeat, tc.want)
			}
		})
	}
}

// The refusal gates and the path states are a function of the five
// availability probes only: wiring any supervisor state changes neither.
func TestProbesRefusalGates_UnaffectedBySupervisor(t *testing.T) {
	t.Parallel()
	supervisors := []struct {
		name   string
		reader func(t *testing.T) *availability.SupervisorStateReader
	}{
		{
			name: "running",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
				return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "not running",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				dir := writeSupState(t, supervise.State{Heartbeat: supHeartbeat()})
				return availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt.Add(time.Hour)))
			},
		},
		{
			name: "unreadable",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(writeSupStateFile(t, []byte("{bad"), 0o644), supervise.NewFakeClock(supBeatAt))
			},
		},
		{
			name: "absent",
			reader: func(t *testing.T) *availability.SupervisorStateReader {
				return availability.NewSupervisorStateReader(t.TempDir(), supervise.NewFakeClock(supBeatAt))
			},
		},
	}
	paths := []struct {
		name        string
		embedderErr error
		upgrading   bool
		wantQuery   bool // query gate refuses
		wantIngest  bool // ingest gate refuses
	}{
		{name: "all healthy"},
		{name: "embedder down", embedderErr: errSentinel("embedder unreachable"), wantQuery: true},
		{name: "upgrade in progress", upgrading: true, wantQuery: true, wantIngest: true},
	}

	for _, pc := range paths {
		t.Run(pc.name, func(t *testing.T) {
			t.Parallel()
			// One DB per path config; the supervisor variants run serially
			// with fresh providers so the baseline and every
			// variant read identical availability dependencies.
			base := supProbes(t, pc.embedderErr, pc.upgrading)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
			defer cancel()

			baseStatus := base.Status(ctx)
			baseQR, baseQRefuse := base.QueryRefusalReason(ctx)
			baseIR, baseIRefuse := base.IngestRefusalReason(ctx)
			if baseQRefuse != pc.wantQuery || baseIRefuse != pc.wantIngest {
				t.Fatalf("baseline gates refuse query=%v (%q) ingest=%v (%q), want %v/%v: fixture is wrong",
					baseQRefuse, baseQR, baseIRefuse, baseIR, pc.wantQuery, pc.wantIngest)
			}

			for _, sc := range supervisors {
				t.Run("supervisor "+sc.name, func(t *testing.T) {
					withSup := &availability.Probes{
						DB: base.DB, Embedder: base.Embedder, Chunker: base.Chunker,
						IngestSourceConfigured: base.IngestSourceConfigured,
						Upgrade:                base.Upgrade, Timeout: base.Timeout,
					}
					withSup.Supervisor = sc.reader(t)
					ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
					defer cancel()

					got := withSup.Status(ctx)
					if got.Supervisor == nil && sc.name != "absent" {
						t.Fatalf("Status carries no supervisor block: the variant is not wired")
					}
					if got.Query != baseStatus.Query || got.Ingest != baseStatus.Ingest {
						t.Errorf("paths with supervisor = %+v/%+v, want %+v/%+v", got.Query, got.Ingest, baseStatus.Query, baseStatus.Ingest)
					}
					if qr, refuse := withSup.QueryRefusalReason(ctx); qr != baseQR || refuse != baseQRefuse {
						t.Errorf("QueryRefusalReason = (%q, %v), want (%q, %v)", qr, refuse, baseQR, baseQRefuse)
					}
					if ir, refuse := withSup.IngestRefusalReason(ctx); ir != baseIR || refuse != baseIRefuse {
						t.Errorf("IngestRefusalReason = (%q, %v), want (%q, %v)", ir, refuse, baseIR, baseIRefuse)
					}
				})
			}
		})
	}
}

// fifoWriterOpen opens the FIFO at path for writing without blocking,
// then closes it. It succeeds only while something holds the FIFO open
// for reading (and then wakes a reader blocked in open, whose read sees
// EOF once the writer is closed); with no reader it fails with ENXIO.
func fifoWriterOpen(path string) error {
	fd, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	return syscall.Close(fd)
}

// attachFIFOWriter opens (and closes) a writer on the FIFO at path once a
// reader is blocked in open on it, retrying while no reader is there yet
// (ENXIO) until deadline. Attaching releases that reader.
func attachFIFOWriter(path string, deadline time.Time) error {
	for {
		err := fifoWriterOpen(path)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.ENXIO) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFIFOReaderGone waits until nothing holds the FIFO at path open for
// reading, i.e. the read that opened it has returned and closed it.
func waitFIFOReaderGone(path string, deadline time.Time) error {
	for {
		err := fifoWriterOpen(path)
		if errors.Is(err, syscall.ENXIO) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("open FIFO for writing: %w", err)
		}
		if time.Now().After(deadline) {
			return errors.New("the supervisor read still holds the FIFO open")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A state read that blocks past the per-probe timeout yields the
// unreadable verdict, carrying nothing else, within a bound instead of
// stalling status. A FIFO at the state path makes the reader's open
// block until a writer appears. After the probe returns, a writer must
// be able to attach at once (proving the read was still blocked, so the
// verdict came from the timeout); attaching it releases the abandoned
// read goroutine, and the test waits until the FIFO has no reader left,
// proving that goroutine finished (no leak). Cleanup does the same
// release if the test fails before it. The panic-recovery path stays
// untested: the seam is a concrete reader.
func TestProbeSupervisor_BlockedReadTimesOutUnreadable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := config.SupervisorStatePath(dir)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir state subdir: %v", err)
	}
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	released := false
	t.Cleanup(func() {
		if released {
			return
		}
		deadline := time.Now().Add(5 * time.Second)
		if err := attachFIFOWriter(path, deadline); err != nil {
			t.Errorf("release blocked supervisor read: %v", err)
			return
		}
		if err := waitFIFOReaderGone(path, deadline); err != nil {
			t.Errorf("release blocked supervisor read: %v", err)
		}
	})

	const timeout = 50 * time.Millisecond
	p := &availability.Probes{
		Supervisor: availability.NewSupervisorStateReader(dir, supervise.NewFakeClock(supBeatAt)),
		Timeout:    timeout,
	}
	start := time.Now()
	got := p.ProbeSupervisor(context.Background())
	elapsed := time.Since(start)

	if got == nil || got.Heartbeat != availability.SupervisorUnreadable {
		t.Fatalf("ProbeSupervisor = %+v, want heartbeat %q", got, availability.SupervisorUnreadable)
	}
	if got.LastHeartbeatAt != nil || got.StoppedAt != nil || got.Children != nil {
		t.Errorf("ProbeSupervisor = %+v, want the unreadable verdict alone", got)
	}
	if elapsed < timeout || elapsed > 2*time.Second {
		t.Errorf("ProbeSupervisor took %v, want between the %v timeout and 2s", elapsed, timeout)
	}

	// The probe returns at its deadline whether or not the abandoned read
	// goroutine has been scheduled into open yet, so under load the
	// reader may appear a little after the probe returns. A read that
	// failed fast never opens the FIFO, so it still fails here.
	if err := attachFIFOWriter(path, time.Now().Add(5*time.Second)); err != nil {
		t.Fatalf("no reader blocked on the FIFO after ProbeSupervisor returned (%v); the verdict did not come from the timeout", err)
	}
	released = true
	if err := waitFIFOReaderGone(path, time.Now().Add(5*time.Second)); err != nil {
		t.Errorf("abandoned read goroutine did not finish: %v", err)
	}
}
