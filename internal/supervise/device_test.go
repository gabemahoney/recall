package supervise_test

// Scope: the embedder's device rule
// at the child-state level, never with the real nvidia-smi:
//
//   - ParseDeviceListing and SelectDevice as pure tables over the
//     nvidia-smi stand-in's constant listings (testkit/supervisorfake,
//     placeholder UUIDs only) and a few malformed inline listings;
//   - NvidiaSMILister running the stand-in program by its absolute path:
//     each listing's device or fixed reason, a failing run never parsed,
//     standard error never parsed, the driver's "No devices were found",
//     an empty listing outranking a set override, a missing program and a
//     hung run cut off by the timeout and a ready process killed on
//     deadline expiry; and the cause each failure gives
//     the supervisor log (exit status and first output line from stdout,
//     else stderr, else "no output"; an unreadable line by number), while
//     the error text stays the fixed reason;
//   - the cause's quoting of an output line: one line, control characters
//     and invalid UTF-8 replaced, cut at 200 bytes on a character boundary;
//   - supervise.Run in process with injected resolvers: a resolver that
//     returns no device, no resolver at all and a resolver error never
//     launch the embedder, record the fixed reason (the cause only in the
//     supervisor log) and are asked again at each backoff attempt;
//   - the test-build supervisor (testkit hook binary, whose device listing
//     is the stand-in: guarded here) for each stand-in listing: the
//     selected device reaches the configured embedder binary as
//     CUDA_VISIBLE_DEVICES and the child state; no usable device leaves
//     the embedder not started with a reason telling the cases apart,
//     the cause in the supervisor log and never in state.json, serve
//     degraded naming it and the chunker (in the default cpu device mode)
//     untouched, its device variable set empty; an unlisted
//     override is rechecked under backoff and never replaced by another
//     device until the listing names it; a relaunch takes the listing
//     again (a new first device is used, an empty listing launches
//     nothing rather than reusing the old device).
//
// Not here: how the status surfaces render the device and the reasons
// (status tests), the embedder's other environment entries (env_test.go),
// the chunker's device modes and its device rule (chunker_device_test.go).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	sf "github.com/gabemahoney/recall/testkit/supervisorfake"
)

const (
	// devShortBound is the readiness_bound of the unlisted-override case,
	// where serve starts degraded because the embedder never launches.
	devShortBound = 2 * time.Second

	// devHungTimeout is the listing timeout of the hung-stand-in case.
	devHungTimeout = 300 * time.Millisecond

	// devHungReturnBound is how soon the hung case must return: the
	// timeout, the lister's one-second pipe wait, and slack.
	devHungReturnBound = 5 * time.Second
)

// devOutput is listing l's stand-in stdout.
func devOutput(t *testing.T, l sf.DeviceListing) string {
	t.Helper()
	out, ok := sf.NvidiaSMIOutputOf(l)
	if !ok {
		t.Fatalf("unknown stand-in listing %q", l)
	}
	return out.Stdout
}

func devIdx(i int) *int { return &i }

func devGPU(uuid string, idx int) supervise.SelectedDevice {
	return supervise.SelectedDevice{UUID: uuid, GPUIndex: idx}
}

func devMIG(uuid string, gpu, mig int) supervise.SelectedDevice {
	return supervise.SelectedDevice{UUID: uuid, GPUIndex: gpu, MIGDeviceIndex: devIdx(mig)}
}

// devRequireReason fails unless err is the device error for want: it
// matches the Err* sentinel and its text is the fixed reason alone (the
// text the state and status show).
func devRequireReason(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error %v; want %v", err, want)
	}
	if err.Error() != want.Error() {
		t.Errorf("error text %q; want exactly the fixed reason %q", err.Error(), want.Error())
	}
}

// devCause is the Cause of err's *DeviceError ("" when it has none), the
// text the supervisor log gets.
func devCause(t *testing.T, err error) string {
	t.Helper()
	var de *supervise.DeviceError
	if !errors.As(err, &de) {
		t.Fatalf("error %v (%T) is not a *supervise.DeviceError", err, err)
	}
	if de.Cause == nil {
		return ""
	}
	return de.Cause.Error()
}

// devOutputLine is line n (1-based) of listing l's stand-in stdout, as
// the parser reads it (surrounding white space trimmed).
func devOutputLine(t *testing.T, l sf.DeviceListing, n int) string {
	t.Helper()
	lines := strings.Split(devOutput(t, l), "\n")
	if n < 1 || n > len(lines) {
		t.Fatalf("listing %q has no line %d", l, n)
	}
	return strings.TrimSpace(lines[n-1])
}

// devUnreadableCause is the cause of an unreadable listing whose line n
// is quoted (already sanitised and bounded) as quoted.
func devUnreadableCause(n int, quoted string) string {
	return fmt.Sprintf("line %d not in the recognised format: %q", n, quoted)
}

// devExitCause is the cause of a stand-in run that exited with code;
// first is its first non-blank output line as quoted, "" for none.
func devExitCause(program string, code int, first string) string {
	if first == "" {
		return fmt.Sprintf("%s %s: exit status %d: no output", program, supervise.NvidiaSMIListFlag, code)
	}
	return fmt.Sprintf("%s %s: exit status %d: first output line %q", program, supervise.NvidiaSMIListFlag, code, first)
}

// devGarbledQuoted is sf.GarbledLine as a cause quotes it: the escape,
// tab and carriage return each a space, the invalid byte U+FFFD, and the
// line cut to 197 bytes plus "..." (200 bytes).
var devGarbledQuoted = "garbled [1m byte \uFFFD end " + strings.Repeat("x", 172) + "..."

func TestParseDeviceListing(t *testing.T) {
	t.Parallel()
	lowerFixtureMIG := sf.ListedFixtureMIGDevice
	migGPUs := []supervise.ListedGPU{
		{Index: sf.ListedGPU0, UUID: sf.GPUDevice0, MIG: []supervise.ListedMIG{{Index: sf.ListedMIG0, UUID: sf.MIGDevice0}, {Index: sf.ListedMIG1, UUID: sf.MIGDevice1}}},
		{Index: sf.ListedGPU1, UUID: sf.GPUDevice1},
	}
	upperGPU := sf.PlaceholderDeviceUUID("GPU-", 'A')
	cases := []struct {
		name string
		out  string
		want []supervise.ListedGPU
		// unreadable: the whole listing is refused.
		unreadable bool
	}{
		{name: "default listing", out: devOutput(t, sf.ListingDefault), want: append(append([]supervise.ListedGPU(nil), migGPUs...),
			supervise.ListedGPU{Index: sf.ListedFixtureGPU, UUID: sf.FixtureGPUDevice, MIG: []supervise.ListedMIG{{Index: sf.ListedMIG0, UUID: lowerFixtureMIG}}})},
		{name: "MIG listing", out: devOutput(t, sf.ListingMIG), want: migGPUs},
		{name: "GPUs-only listing", out: devOutput(t, sf.ListingGPUs), want: []supervise.ListedGPU{
			{Index: sf.ListedGPU0, UUID: sf.GPUDevice0}, {Index: sf.ListedGPU1, UUID: sf.GPUDevice1}}},
		{name: "empty output", out: devOutput(t, sf.ListingEmpty)},
		{name: "driver's no-devices line alone", out: devOutput(t, sf.ListingNoDevicesFound)},
		{name: "unrelated lines ignored", out: "a banner line\n\n" + devOutput(t, sf.ListingGPUs) + "a trailer line\n",
			want: []supervise.ListedGPU{{Index: sf.ListedGPU0, UUID: sf.GPUDevice0}, {Index: sf.ListedGPU1, UUID: sf.GPUDevice1}}},
		{name: "CRLF line ends", out: strings.ReplaceAll(devOutput(t, sf.ListingMIG), "\n", "\r\n"), want: migGPUs},
		{name: "upper-case hex kept as listed", out: sf.GPULine(0, upperGPU), want: []supervise.ListedGPU{{Index: 0, UUID: upperGPU}}},
		{name: "legacy MIG form", out: devOutput(t, sf.ListingLegacyMIG), unreadable: true},
		{name: "truncated GPU UUID", out: devOutput(t, sf.ListingUnreadable), unreadable: true},
		{name: "MIG line before any GPU line", out: sf.MIGLine(0, sf.MIGDevice0) + sf.GPULine(0, sf.GPUDevice0), unreadable: true},
		{name: "GPU line with a MIG UUID", out: sf.GPULine(0, sf.MIGDevice0), unreadable: true},
		{name: "MIG line with a GPU UUID", out: sf.GPULine(0, sf.GPUDevice0) + sf.MIGLine(0, sf.GPUDevice1), unreadable: true},
		{name: "GPU UUID with trailing text", out: sf.GPULine(0, sf.GPUDevice0+"0"), unreadable: true},
		{name: "GPU line without a UUID", out: "GPU 0: " + sf.ListedGPUName + "\n", unreadable: true},
		{name: "unreadable line after good ones", out: devOutput(t, sf.ListingMIG) + sf.GPULine(2, "GPU-not-a-uuid"), unreadable: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := supervise.ParseDeviceListing(tc.out)
			if tc.unreadable {
				devRequireReason(t, err, supervise.ErrDeviceListingUnreadable)
				if len(got.GPUs) != 0 {
					t.Errorf("unreadable listing returned GPUs %+v; want none", got.GPUs)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseDeviceListing: %v", err)
			}
			if !reflect.DeepEqual(got.GPUs, tc.want) {
				t.Errorf("GPUs:\n got %+v\nwant %+v", got.GPUs, tc.want)
			}
		})
	}
}

// TestParseDeviceListingCauseQuotesLine pins the unreadable listing's
// cause: the 1-based number of the first unreadable line (blank lines
// counted) and the line quoted as one line of at most 200 bytes, cut on a
// character boundary and marked "...". The error text stays the fixed
// reason.
func TestParseDeviceListingCauseQuotesLine(t *testing.T) {
	t.Parallel()
	const gpuPrefix = "GPU 0: "
	cases := []struct {
		name string
		out  string
		line int
		// quoted is the line as the cause quotes it.
		quoted string
	}{
		{name: "200 bytes kept whole", out: gpuPrefix + strings.Repeat("y", 193) + "\n", line: 1,
			quoted: gpuPrefix + strings.Repeat("y", 193)},
		{name: "201 bytes cut to 197 plus ...", out: gpuPrefix + strings.Repeat("y", 194) + "\n", line: 1,
			quoted: gpuPrefix + strings.Repeat("y", 190) + "..."},
		// Byte 197 falls inside a two-byte rune: the cut moves back to 196.
		{name: "cut never splits a character", out: gpuPrefix + "x" + strings.Repeat("\u00e9", 100) + "\n", line: 1,
			quoted: gpuPrefix + "x" + strings.Repeat("\u00e9", 94) + "..."},
		{name: "control characters become spaces", out: gpuPrefix + "a\x00b\x7fc\u0085d\x1b[0me\n", line: 1,
			quoted: gpuPrefix + "a b c d [0me"},
		{name: "invalid UTF-8 becomes U+FFFD", out: gpuPrefix + "a\xc3(b\n", line: 1,
			quoted: gpuPrefix + "a\uFFFD(b"},
		{name: "line number counts blank and good lines", out: "\n" + sf.GPULine(0, sf.GPUDevice0) + "\r\n" + "GPU 1: bad\r\n" + sf.GPULine(2, "GPU-also-bad"), line: 4,
			quoted: "GPU 1: bad"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := supervise.ParseDeviceListing(tc.out)
			devRequireReason(t, err, supervise.ErrDeviceListingUnreadable)
			if want, got := devUnreadableCause(tc.line, tc.quoted), devCause(t, err); got != want {
				t.Errorf("cause\n got %q\nwant %q", got, want)
			}
			if len(tc.quoted) > 200 || strings.ContainsAny(tc.quoted, "\n\r") {
				t.Fatalf("test expectation %q is not one line of at most 200 bytes", tc.quoted)
			}
		})
	}
}

func TestSelectDevice(t *testing.T) {
	t.Parallel()
	// migOnSecondGPU: the first GPU has no MIG device, the second has one.
	migOnSecondGPU := sf.GPULine(0, sf.GPUDevice0) + sf.GPULine(1, sf.GPUDevice1) + sf.MIGLine(0, sf.MIGDevice1)
	cases := []struct {
		name     string
		out      string
		override string
		want     supervise.SelectedDevice
		wantErr  error
	}{
		{name: "MIG listing: first MIG device", out: devOutput(t, sf.ListingMIG), want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "GPUs only: first GPU", out: devOutput(t, sf.ListingGPUs), want: devGPU(sf.GPUDevice0, sf.ListedGPU0)},
		{name: "first MIG device beats an earlier whole GPU", out: migOnSecondGPU, want: devMIG(sf.MIGDevice1, 1, 0)},
		{name: "default listing: first MIG device", out: devOutput(t, sf.ListingDefault), want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "listed GPU override beats the first device", out: devOutput(t, sf.ListingDefault), override: sf.FixtureGPUDevice,
			want: devGPU(sf.FixtureGPUDevice, sf.ListedFixtureGPU)},
		{name: "listed MIG override in another case: the listed form", out: devOutput(t, sf.ListingDefault), override: sf.FixtureMIGDevice,
			want: devMIG(sf.ListedFixtureMIGDevice, sf.ListedFixtureGPU, sf.ListedMIG0)},
		{name: "second GPU as override", out: devOutput(t, sf.ListingGPUs), override: sf.GPUDevice1, want: devGPU(sf.GPUDevice1, sf.ListedGPU1)},
		{name: "second MIG device as override", out: devOutput(t, sf.ListingMIG), override: sf.MIGDevice1, want: devMIG(sf.MIGDevice1, sf.ListedGPU0, sf.ListedMIG1)},
		{name: "MIG-partitioned GPU itself as override", out: devOutput(t, sf.ListingMIG), override: sf.GPUDevice0, want: devGPU(sf.GPUDevice0, sf.ListedGPU0)},
		{name: "GPU override one digit off", out: devOutput(t, sf.ListingWithoutOverride), override: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceOverrideNotListed},
		{name: "MIG override one digit off", out: devOutput(t, sf.ListingWithoutOverride), override: sf.FixtureMIGDevice, wantErr: supervise.ErrDeviceOverrideNotListed},
		{name: "override in no listing", out: devOutput(t, sf.ListingDefault), override: sf.UnlistedDevice, wantErr: supervise.ErrDeviceOverrideNotListed},
		// An empty listing outranks the override: the driver sees no device.
		{name: "GPU override with an empty listing", out: devOutput(t, sf.ListingEmpty), override: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceNoneListed},
		{name: "MIG override with only the no-devices line", out: devOutput(t, sf.ListingNoDevicesFound), override: sf.FixtureMIGDevice, wantErr: supervise.ErrDeviceNoneListed},
		{name: "empty listing, no override", out: devOutput(t, sf.ListingEmpty), wantErr: supervise.ErrDeviceNoneListed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l, err := supervise.ParseDeviceListing(tc.out)
			if err != nil {
				t.Fatalf("ParseDeviceListing: %v", err)
			}
			got, err := supervise.SelectDevice(l, tc.override)
			if tc.wantErr != nil {
				devRequireReason(t, err, tc.wantErr)
				if got.UUID != "" {
					t.Errorf("refused selection still names device %q", got.UUID)
				}
				return
			}
			if err != nil {
				t.Fatalf("SelectDevice: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("selected %+v (mig %v); want %+v (mig %v)", got, devMIGIndex(got), tc.want, devMIGIndex(tc.want))
			}
		})
	}
}

func devMIGIndex(d supervise.SelectedDevice) string {
	if d.MIGDeviceIndex == nil {
		return "none"
	}
	return fmt.Sprint(*d.MIGDeviceIndex)
}

// TestNvidiaSMIListerRunsStandIn runs the production lister and resolver
// against the stand-in program by its absolute path. The stand-in's
// listing is chosen through its control directory in the test process's
// environment, so the test is not parallel.
func TestNvidiaSMIListerRunsStandIn(t *testing.T) {
	bins, err := testkit.EnsureSupervisorFakeBinaries()
	if err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	prog := bins.FakeNvidiaSMI
	cases := []struct {
		name       string
		listing    sf.DeviceListing
		configured string
		want       supervise.SelectedDevice
		wantErr    error
		// wantCause is the exact cause for the supervisor log ("" for
		// none).
		wantCause string
	}{
		{name: "MIG listing", listing: sf.ListingMIG, want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "GPUs only", listing: sf.ListingGPUs, want: devGPU(sf.GPUDevice0, sf.ListedGPU0)},
		{name: "listed override", listing: sf.ListingDefault, configured: sf.FixtureGPUDevice, want: devGPU(sf.FixtureGPUDevice, sf.ListedFixtureGPU)},
		{name: "override not listed", listing: sf.ListingWithoutOverride, configured: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceOverrideNotListed},
		{name: "nothing listed", listing: sf.ListingEmpty, wantErr: supervise.ErrDeviceNoneListed},
		{name: "nothing listed, override set", listing: sf.ListingEmpty, configured: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceNoneListed},
		{name: "no devices were found, non-zero exit", listing: sf.ListingNoDevicesFound, wantErr: supervise.ErrDeviceNoneListed},
		{name: "no devices were found, override set", listing: sf.ListingNoDevicesFound, configured: sf.FixtureMIGDevice, wantErr: supervise.ErrDeviceNoneListed},
		{name: "listing on stderr only is not parsed", listing: sf.ListingStderrOnly, wantErr: supervise.ErrDeviceNoneListed},
		{name: "failing run naming the override is not parsed", listing: sf.ListingFailing, configured: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceListingUnavailable,
			wantCause: devExitCause(prog, sf.FailingExit, sf.DriverFailureLine)},
		{name: "failing run, its message only on stderr", listing: sf.ListingFailingStderr, configured: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceListingUnavailable,
			wantCause: devExitCause(prog, sf.FailingStderrExit, sf.StderrFailureLine)},
		{name: "failing run with no output", listing: sf.ListingFailingSilent, wantErr: supervise.ErrDeviceListingUnavailable,
			wantCause: devExitCause(prog, sf.FailingSilentExit, "")},
		{name: "failing run, long garbled first line", listing: sf.ListingFailingGarbled, wantErr: supervise.ErrDeviceListingUnavailable,
			wantCause: devExitCause(prog, sf.FailingGarbledExit, devGarbledQuoted)},
		{name: "legacy MIG form", listing: sf.ListingLegacyMIG, wantErr: supervise.ErrDeviceListingUnreadable,
			wantCause: devUnreadableCause(2, devOutputLine(t, sf.ListingLegacyMIG, 2))},
		{name: "unreadable", listing: sf.ListingUnreadable, wantErr: supervise.ErrDeviceListingUnreadable,
			wantCause: devUnreadableCause(1, devOutputLine(t, sf.ListingUnreadable, 1))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv(sf.NvidiaSMIDirEnvVar, dir)
			if err := os.WriteFile(sf.NvidiaSMIListingPath(dir), []byte(tc.listing), 0o644); err != nil {
				t.Fatal(err)
			}
			resolve := supervise.ListingDeviceResolver(supervise.NvidiaSMILister(bins.FakeNvidiaSMI, 0))
			got, err := resolve(context.Background(), tc.configured)
			if tc.wantErr != nil {
				devRequireReason(t, err, tc.wantErr)
				if cause := devCause(t, err); cause != tc.wantCause {
					t.Errorf("cause\n got %q\nwant %q", cause, tc.wantCause)
				}
			} else if err != nil {
				t.Fatalf("resolve: %v", err)
			} else if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("selected %+v (mig %s); want %+v (mig %s)", got, devMIGIndex(got), tc.want, devMIGIndex(tc.want))
			}
			calls := devReadCalls(t, dir)
			if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, []string{supervise.NvidiaSMIListFlag}) || calls[0].Listing != tc.listing {
				t.Errorf("stand-in runs %+v; want exactly one `%s` run serving %q", calls, supervise.NvidiaSMIListFlag, tc.listing)
			}
		})
	}

	t.Run("missing program", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "absent-nvidia-smi")
		_, err := supervise.ListingDeviceResolver(supervise.NvidiaSMILister(missing, 0))(context.Background(), "")
		devRequireReason(t, err, supervise.ErrDeviceListingUnavailable)
	})

	t.Run("hung run cut off by the timeout", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv(sf.NvidiaSMIDirEnvVar, dir)
		// No writer: the stand-in blocks before recording its call. A
		// deadline must work even when startup has not reached that write.
		if err := syscall.Mkfifo(sf.NvidiaSMIListingPath(dir), 0o600); err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		run := devStartListing(t, context.Background(), bins.FakeNvidiaSMI, dir, devHungTimeout)
		select {
		case <-run.done:
		case <-time.After(devHungReturnBound):
			t.Fatal("timed-out listing did not return")
		}
		elapsed := time.Since(began)
		devRequireTimeout(t, run.err, devHungTimeout)
		if elapsed < devHungTimeout || elapsed > devHungReturnBound {
			t.Errorf("hung listing returned after %s; want after the %s timeout and within %s", elapsed, devHungTimeout, devHungReturnBound)
		}
		if calls := devReadCalls(t, dir); len(calls) != 0 {
			t.Fatalf("stand-in recorded calls before its blocked listing read completed: %+v", calls)
		}
	})

	t.Run("ready hung run is killed on deadline expiry", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv(sf.NvidiaSMIDirEnvVar, dir)
		if err := os.WriteFile(sf.NvidiaSMIListingPath(dir), []byte(sf.ListingHang), 0o644); err != nil {
			t.Fatal(err)
		}
		// Deliver DeadlineExceeded only after observing a live hang. The
		// separate FIFO case checks the real short timer before call recording.
		ctx := &devDeadlineContext{Context: context.Background(), done: make(chan struct{})}
		expire := sync.OnceFunc(func() { close(ctx.done) })
		t.Cleanup(expire)
		timeout := supStartupBound + supExitBound
		run := devStartListing(t, ctx, bins.FakeNvidiaSMI, dir, timeout)
		readyBy := time.NewTimer(supStartupBound)
		defer readyBy.Stop()
		poll := time.NewTicker(10 * time.Millisecond)
		defer poll.Stop()
		calls := devReadCalls(t, dir)
		for len(calls) == 0 {
			select {
			case <-run.done:
				t.Fatalf("listing returned before deadline expiry: %v", run.err)
			case <-readyBy.C:
				t.Fatal("stand-in did not record its run")
			case <-poll.C:
				calls = devReadCalls(t, dir)
			}
		}
		if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, []string{supervise.NvidiaSMIListFlag}) || calls[0].Listing != sf.ListingHang {
			t.Fatalf("stand-in runs %+v; want one hung listing", calls)
		}
		pid := calls[0].PID
		identity, err := supervise.ProcessIdentity(pid)
		if err != nil || identity == "" {
			t.Fatalf("stand-in pid %d must be alive before deadline expiry: identity %q, err %v", pid, identity, err)
		}
		expire()
		select {
		case <-run.done:
			devRequireTimeout(t, run.err, timeout)
		case <-time.After(supExitBound):
			t.Fatal("deadline-expired listing did not return")
		}
		testkit.WaitProcessGone(t, pid, identity, supExitBound)
		if calls := devReadCalls(t, dir); len(calls) != 1 {
			t.Fatalf("stand-in runs after deadline expiry %+v; want exactly one", calls)
		}
	})
}

// devDeadlineContext injects deadline expiry through the existing context seam.
// It owns Done/Err rather than wrapping a cancelCtx whose Err is Canceled.
// The lister still installs its own real timer, used only as a startup backstop.
type devDeadlineContext struct {
	context.Context
	done chan struct{}
}

func (c *devDeadlineContext) Done() <-chan struct{} { return c.done }
func (c *devDeadlineContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func devRequireTimeout(t *testing.T, err error, timeout time.Duration) {
	t.Helper()
	devRequireReason(t, err, supervise.ErrDeviceListingUnavailable)
	if cause := devCause(t, err); !strings.Contains(cause, "no result within "+timeout.String()) {
		t.Errorf("cause %q; want deadline-specific timeout diagnostic", cause)
	}
}

type devListingRun struct {
	done chan struct{}
	err  error // read only after done closes
}

// devStartListing installs independent failure containment. Only t.Cleanup
// kills: behavioral assertions must observe the lister's own process cleanup.
func devStartListing(t *testing.T, ctx context.Context, program, dir string, timeout time.Duration) *devListingRun {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	run := &devListingRun{done: make(chan struct{})}
	t.Cleanup(func() {
		cancel()
		bound := time.NewTimer(supExitBound)
		defer bound.Stop()
		poll := time.NewTicker(10 * time.Millisecond)
		defer poll.Stop()
		for {
			var started sf.NvidiaSMIStart
			data, err := os.ReadFile(sf.NvidiaSMIStartPath(dir))
			if err == nil {
				if err := json.Unmarshal(data, &started); err != nil {
					t.Fatalf("read stand-in start during cleanup: %v", err)
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("read stand-in start during cleanup: %v", err)
			}
			alive := testkit.ProcessMatches(started.PID, started.Identity)
			if alive {
				if !t.Failed() {
					t.Errorf("stand-in pid %d survived listing assertions; forcing cleanup", started.PID)
				}
				if err := syscall.Kill(started.PID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
					t.Errorf("kill stand-in during cleanup: %v", err)
				}
			} else {
				select {
				case <-run.done:
					return // joined and the recorded process is gone
				default:
				}
			}
			select {
			case <-bound.C:
				t.Fatal("stand-in did not terminate and listing did not join during cleanup")
			case <-poll.C:
			}
		}
	})
	go func() {
		defer close(run.done)
		_, run.err = supervise.ListingDeviceResolver(supervise.NvidiaSMILister(program, timeout))(ctx, "")
	}()
	return run
}

func devReadCalls(t *testing.T, dir string) []sf.NvidiaSMICall {
	t.Helper()
	data, err := os.ReadFile(sf.NvidiaSMICallsPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var calls []sf.NvidiaSMICall
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line == "" {
			continue
		}
		var c sf.NvidiaSMICall
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			t.Fatalf("stand-in run %q: %v", line, err)
		}
		calls = append(calls, c)
	}
	return calls
}

// TestSupervisorRun_EmbedderNeverLaunchedWithoutDevice runs supervise.Run
// in process on a FakeClock with the fake child as embedder.binary: a
// resolver success with no UUID, no resolver at all, and a resolver error
// each leave the embedder not started with its fixed reason (a device
// error's cause goes to the supervisor log, never the state), launch
// nothing, and are retried at every backoff attempt.
func TestSupervisorRun_EmbedderNeverLaunchedWithoutDevice(t *testing.T) {
	t.Parallel()
	const causeSentinel = "device-resolver-cause-sentinel"
	cases := []struct {
		name string
		// resolver is nil for the no-resolver case.
		resolver   supervise.DeviceResolver
		wantReason string
		// counted: the case's resolver counts its calls.
		counted bool
		// wantCause: the supervisor log names causeSentinel.
		wantCause bool
	}{
		{name: "resolver returns no device", wantReason: supervise.ReasonDeviceNoneListed, counted: true,
			resolver: func(context.Context, string) (supervise.SelectedDevice, error) {
				return supervise.SelectedDevice{}, nil
			}},
		{name: "no resolver", wantReason: supervise.ReasonDeviceListingUnavailable},
		{name: "resolver error with a cause", wantReason: supervise.ReasonDeviceOverrideNotListed, counted: true, wantCause: true,
			resolver: func(context.Context, string) (supervise.SelectedDevice, error) {
				return supervise.SelectedDevice{}, &supervise.DeviceError{Reason: supervise.ErrDeviceOverrideNotListed, Cause: errors.New(causeSentinel)}
			}},
	}
	bins, err := testkit.EnsureSupervisorFakeBinaries()
	if err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var configured []string
			resolver := tc.resolver
			if tc.counted {
				inner := tc.resolver
				resolver = func(ctx context.Context, c string) (supervise.SelectedDevice, error) {
					mu.Lock()
					configured = append(configured, c)
					mu.Unlock()
					return inner(ctx, c)
				}
			}
			calls := func() []string {
				mu.Lock()
				defer mu.Unlock()
				return append([]string(nil), configured...)
			}
			cfg, embedderFakeDir := devInProcessConfig(t, bins.FakeChild)
			run := devStartInProcess(t, cfg, resolver)

			const attempts = 3 // the first launch and two backoff rechecks
			st := run.waitNotStarted(t, supervise.ChildEmbedder, tc.wantReason, attempts)
			emb := st.Children[supervise.ChildEmbedder]
			if emb.PID != 0 || emb.Device != nil {
				t.Errorf("not-started embedder records pid %d device %+v; want neither", emb.PID, emb.Device)
			}
			if recs, err := os.ReadDir(sf.RunsDir(embedderFakeDir)); err == nil && len(recs) > 0 {
				t.Errorf("embedder fake launched %d times; a launch without a device must never happen", len(recs))
			}
			if tc.counted {
				got := calls()
				if len(got) < attempts {
					t.Errorf("resolver asked %d times over %d attempts; want once per attempt", len(got), attempts)
				}
				for _, c := range got {
					if c != cfg.Embedder.Device {
						t.Errorf("resolver given configured device %q; want embedder.device %q", c, cfg.Embedder.Device)
					}
				}
			}
			if err := run.stop(); err != nil {
				t.Fatalf("supervise.Run: %v", err)
			}
			stateBytes, err := os.ReadFile(config.SupervisorStatePath(cfg.Serve.StateDir))
			if err != nil {
				t.Fatalf("read state.json: %v", err)
			}
			if strings.Contains(string(stateBytes), causeSentinel) {
				t.Errorf("state.json carries the resolver's cause; only the fixed reason belongs there")
			}
			supLog := string(readOrNil(t, filepath.Join(cfg.LogDir, supervise.LogFileName(supervise.LogWriterSupervisor))))
			if got := strings.Contains(supLog, causeSentinel); got != tc.wantCause {
				t.Errorf("supervisor log names the cause: %v; want %v\n%s", got, tc.wantCause, supLog)
			}
		})
	}
}

// devInProcessConfig is an in-process supervisor config: serve is this
// test binary (TestMain makes it exit at once), the embedder is the fake
// child with the GPU fixture override, the chunker binary does not
// exist. It returns the config and the embedder fake's directory.
func devInProcessConfig(t *testing.T, fakeChild string) (config.SupervisorConfig, string) {
	t.Helper()
	root := t.TempDir()
	var ports [3]int
	for i := range ports {
		p, err := testkit.PickSupervisorPort()
		if err != nil {
			t.Fatalf("pick a port: %v", err)
		}
		ports[i] = p
	}
	model := filepath.Join(root, "models", "embedder-hub")
	cfg := config.SupervisorConfig{
		Serve: config.SupervisorServeConfig{StateDir: filepath.Join(root, "state"), MCPPort: ports[0]},
		Embedder: config.SupervisorEmbedderConfig{Binary: fakeChild, Model: model, ModelID: "placeholder/embedder-model",
			Port: ports[1], Device: testkit.SupervisorFixtureGPUDevice},
		Chunker:            config.SupervisorChunkerConfig{Binary: filepath.Join(root, "absent-chunker"), Model: filepath.Join(root, "absent-model"), Port: ports[2]},
		ReadinessBound:     time.Minute,
		HeartbeatInterval:  time.Hour,
		HeartbeatStaleness: 2 * time.Hour,
		LogDir:             filepath.Join(root, "logs"),
	}
	return cfg, sf.SidecarDir(model, sf.RoleEmbedder)
}

// devInProcess is one in-process supervise.Run on a FakeClock.
type devInProcess struct {
	cfg  config.SupervisorConfig
	clk  *supervise.FakeClock
	stop func() error
}

func devStartInProcess(t *testing.T, cfg config.SupervisorConfig, resolver supervise.DeviceResolver) *devInProcess {
	t.Helper()
	return devStartInProcessWith(t, cfg, func(o *supervise.Options) { o.DeviceResolver = resolver })
}

// devStartInProcessWith starts supervise.Run in process on a FakeClock
// with cfg, a fixed restart policy, an empty environment and no resolver,
// after adjust has changed those options.
func devStartInProcessWith(t *testing.T, cfg config.SupervisorConfig, adjust func(*supervise.Options)) *devInProcess {
	t.Helper()
	const realBound = 10 * time.Second
	clk := supervise.NewFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	opts := supervise.Options{
		Config:     cfg,
		ControlDir: filepath.Join(filepath.Dir(cfg.Serve.StateDir), "control"),
		Clock:      clk,
		Stderr:     &testkit.SafeBuffer{},
		Policy:     supervise.RestartPolicy{First: time.Minute, Max: time.Minute, HealthyAfter: time.Hour},
		LookupEnv:  func(string) (string, bool) { return "", false },
	}
	adjust(&opts)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- supervise.Run(ctx, opts)
	}()
	var once sync.Once
	var runErr error
	stop := func() error {
		once.Do(func() {
			cancel()
			select {
			case runErr = <-done:
			case <-time.After(realBound):
				runErr = fmt.Errorf("supervise.Run did not return within %s of its context ending", realBound)
			}
		})
		return runErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stop the in-process supervisor: %v", err)
		}
	})
	return &devInProcess{cfg: cfg, clk: clk, stop: stop}
}

// waitNotStarted moves the fake clock until sidecar child is not started
// with reason after at least n launch attempts that reached the device
// step, and returns the state. A refusal because another process holds
// child's port is no such attempt: it logs no device_mode line and asks no
// resolver, yet counts toward ConsecutiveFailures. A parallel test process
// can take a port devInProcessConfig picked (picked free, then released),
// so the attempts are ConsecutiveFailures less the refusals in the
// supervisor log.
func (r *devInProcess) waitNotStarted(t *testing.T, child, reason string, n int) supervise.State {
	t.Helper()
	port := r.cfg.Embedder.Port
	if child == supervise.ChildChunker {
		port = r.cfg.Chunker.Port
	}
	supLog := filepath.Join(r.cfg.LogDir, supervise.LogFileName(supervise.LogWriterSupervisor))
	return r.waitChild(t, child, func(cs supervise.ChildState) bool {
		// The log is read after the state: every refusal cs counts is
		// logged by then, unless it is the latest launch, and then cs is
		// port_conflict.
		refused := supPortRefusals(string(readOrNil(t, supLog)), child, port)
		return cs.State == supervise.ChildNotStarted && cs.Reason == reason && cs.ConsecutiveFailures-refused >= n
	})
}

// waitChild moves the fake clock to each next timer until child's record
// satisfies pred, and returns the state.
func (r *devInProcess) waitChild(t *testing.T, child string, pred func(supervise.ChildState) bool) supervise.State {
	t.Helper()
	deadline := time.Now().Add(supStartupBound)
	for {
		st, err := supervise.ReadState(r.cfg.Serve.StateDir)
		if err == nil && pred(st.Children[child]) {
			return st
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%s never reached the wanted record within %s (last %+v, read error %v)", child, supStartupBound, st.Children[child], err)
		}
		if next, ok := r.clk.NextDeadline(); ok {
			r.clk.Set(next)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSupervisorTestBuildRunsNvidiaSMIStandIn guards the hermetic rule
// every subprocess test here relies on: the hook binary's recorded build
// settings link the stand-in as its device-listing program, and the
// check would refuse a build pointing anywhere else.
func TestSupervisorTestBuildRunsNvidiaSMIStandIn(t *testing.T) {
	t.Parallel()
	bins, err := testkit.EnsureSupervisorFakeBinaries()
	if err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	if err := testkit.RequireNvidiaSMIStandIn(bins); err != nil {
		t.Fatalf("hook binary: %v", err)
	}
	other := bins
	other.FakeNvidiaSMI = filepath.Join(filepath.Dir(bins.FakeNvidiaSMI), supervise.NvidiaSMIName)
	if err := testkit.RequireNvidiaSMIStandIn(other); err == nil {
		t.Errorf("the guard accepted a hook binary for a device-listing program it was not built with")
	}
}

// devEnv returns name's value in a fake's recorded environment.
func devEnv(rec testkit.SupervisorFakeRecord, name string) (string, bool) {
	for _, e := range rec.Env {
		if n, v, ok := strings.Cut(e, "="); ok && n == name {
			return v, true
		}
	}
	return "", false
}

// devRequireLaunchedOn fails unless the running embedder cs is the
// configured binary, was given exactly want's UUID as its device
// variable, and records want as its device.
func devRequireLaunchedOn(t *testing.T, h *testkit.SupervisorHarness, cs supervise.ChildState, want supervise.SelectedDevice) {
	t.Helper()
	if cs.Device == nil || !reflect.DeepEqual(*cs.Device, want) {
		t.Errorf("embedder state device %+v; want %+v (mig %s)", cs.Device, want, devMIGIndex(want))
	}
	rec := h.FakeRecordOf(supervise.ChildEmbedder, cs.PID)
	if got, ok := devEnv(rec, supervise.EmbedderDeviceEnvVar); !ok || got != want.UUID {
		t.Errorf("embedder %s = %q (set %v); want %q", supervise.EmbedderDeviceEnvVar, got, ok, want.UUID)
	}
	exe, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", cs.PID))
	if err != nil || h.Config.Embedder.Binary == "" || exe != h.Config.Embedder.Binary {
		t.Errorf("embedder pid %d runs %q (err %v); want the configured embedder.binary %q", cs.PID, exe, err, h.Config.Embedder.Binary)
	}
}

// devRequireChunkerOnCPU fails unless the running chunker is in the
// default device mode, cpu, untouched by the embedder's device: its
// device variable set empty (every CUDA device hidden), its mode recorded
// as cpu, and no device recorded on it or on serve.
func devRequireChunkerOnCPU(t *testing.T, h *testkit.SupervisorHarness, st supervise.State) {
	t.Helper()
	ch := st.Children[supervise.ChildChunker]
	if ch.State != supervise.ChildRunning {
		t.Errorf("chunker state %q (%s); want running, unaffected by the embedder's device", ch.State, ch.Reason)
		return
	}
	if v, ok := devEnv(h.FakeRecordOf(supervise.ChildChunker, ch.PID), supervise.ChunkerDeviceEnvVar); !ok || v != "" {
		t.Errorf("chunker received %s=%q (set %v); want it set empty, every CUDA device hidden", supervise.ChunkerDeviceEnvVar, v, ok)
	}
	if ch.DeviceMode != config.ChunkerDeviceModeCPU {
		t.Errorf("chunker records device mode %q; want %q", ch.DeviceMode, config.ChunkerDeviceModeCPU)
	}
	for _, child := range []string{supervise.ChildServe, supervise.ChildChunker} {
		if d := st.Children[child].Device; d != nil {
			t.Errorf("%s records device %+v; only the embedder has one here", child, d)
		}
	}
}

// devRequireCalls fails unless every stand-in run so far was `-L` serving
// one of listings.
func devRequireCalls(t *testing.T, calls []sf.NvidiaSMICall, listings ...sf.DeviceListing) {
	t.Helper()
	for _, c := range calls {
		ok := false
		for _, l := range listings {
			ok = ok || c.Listing == l
		}
		if !ok || !reflect.DeepEqual(c.Args, []string{supervise.NvidiaSMIListFlag}) {
			t.Errorf("stand-in run %+v; want `%s` serving one of %v", c, supervise.NvidiaSMIListFlag, listings)
		}
	}
}

func TestSupervisorEmbedderDeviceFromListing(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		variant testkit.SupervisorConfigVariant
		// listing "" keeps the harness default.
		listing sf.DeviceListing
		want    supervise.SelectedDevice
	}{
		{name: "MIG listing, no override: first MIG device", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingMIG,
			want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "GPUs-only listing, no override: first GPU", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingGPUs,
			want: devGPU(sf.GPUDevice0, sf.ListedGPU0)},
		{name: "harness default listing, listed GPU override: the override", variant: testkit.SupervisorVariantFull,
			want: devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU)},
		{name: "listed MIG override in another case: the listed form", variant: testkit.SupervisorVariantMIGDevice, listing: sf.ListingDefault,
			want: devMIG(sf.ListedFixtureMIGDevice, sf.ListedFixtureGPU, sf.ListedMIG0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := []testkit.SupervisorHarnessOption{testkit.WithSupervisorHarnessVariant(tc.variant)}
			served := sf.ListingDefault
			if tc.listing != "" {
				opts = append(opts, testkit.WithSupervisorHarnessDeviceListing(tc.listing))
				served = tc.listing
			}
			h := testkit.NewSupervisorHarness(t, opts...)
			h.StartSupervisor()
			st := h.WaitAllRunning(supStartupBound)
			emb := st.Children[supervise.ChildEmbedder]
			devRequireLaunchedOn(t, h, emb, tc.want)
			devRequireChunkerOnCPU(t, h, st)
			calls := h.NvidiaSMICalls()
			if launches := len(h.FakeRecordsOf(supervise.ChildEmbedder)); len(calls) != launches {
				t.Errorf("stand-in ran %d times for %d embedder launches; want one listing per launch", len(calls), launches)
			}
			devRequireCalls(t, calls, served)
		})
	}
}

func TestSupervisorEmbedderNotStartedWithoutUsableDevice(t *testing.T) {
	t.Parallel()
	bins, err := testkit.EnsureSupervisorFakeBinaries()
	if err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	cases := []struct {
		name    string
		variant testkit.SupervisorConfigVariant
		listing sf.DeviceListing
		reason  string
		// cause, when set, is the cause the supervisor log must name and
		// state.json must not.
		cause string
	}{
		{name: "GPU override not listed", variant: testkit.SupervisorVariantFull, listing: sf.ListingWithoutOverride, reason: supervise.ReasonDeviceOverrideNotListed},
		{name: "MIG override not listed", variant: testkit.SupervisorVariantMIGDevice, listing: sf.ListingWithoutOverride, reason: supervise.ReasonDeviceOverrideNotListed},
		{name: "empty listing", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingEmpty, reason: supervise.ReasonDeviceNoneListed},
		// The override is set: an empty listing still outranks it.
		{name: "no devices were found, override set", variant: testkit.SupervisorVariantFull, listing: sf.ListingNoDevicesFound, reason: supervise.ReasonDeviceNoneListed},
		{name: "failing nvidia-smi whose output names the override", variant: testkit.SupervisorVariantFull, listing: sf.ListingFailing, reason: supervise.ReasonDeviceListingUnavailable,
			cause: devExitCause(bins.FakeNvidiaSMI, sf.FailingExit, sf.DriverFailureLine)},
		{name: "legacy MIG format", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingLegacyMIG, reason: supervise.ReasonDeviceListingUnreadable,
			cause: devUnreadableCause(2, devOutputLine(t, sf.ListingLegacyMIG, 2))},
		{name: "unreadable listing", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingUnreadable, reason: supervise.ReasonDeviceListingUnreadable,
			cause: devUnreadableCause(1, devOutputLine(t, sf.ListingUnreadable, 1))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The chunker must be ready before the short bound expires for
			// the degraded start to name the embedder alone; on a host too
			// slow for that the case runs again with a longer bound.
			run := startDegradedRun(t, supervise.ChildChunker, func(bound time.Duration) startDegradedAttempt {
				return startDegradedOn(t, testkit.NewSupervisorHarness(t,
					testkit.WithSupervisorHarnessVariant(tc.variant),
					testkit.WithSupervisorHarnessReadinessBound(bound),
					testkit.WithSupervisorHarnessDeviceListing(tc.listing)), bound)
			})
			h, serve := run.h, run.st.Children[supervise.ChildServe]
			if !serve.StartedDegraded || strings.Join(serve.MissingSidecars, ",") != supervise.ChildEmbedder {
				t.Errorf("serve started_degraded %v missing_sidecars %v; want a degraded start naming only the embedder", serve.StartedDegraded, serve.MissingSidecars)
			}
			// The listing is taken again at the next attempt under backoff
			// and still launches nothing.
			h.WaitNvidiaSMICalls(2, supRelaunchBound)
			emb := h.WaitChild(supervise.ChildEmbedder, "not started with "+tc.reason, supRelaunchBound, func(cs supervise.ChildState) bool {
				return cs.State == supervise.ChildNotStarted && cs.Reason == tc.reason && cs.ConsecutiveFailures >= 2
			})
			if emb.PID != 0 || emb.Device != nil {
				t.Errorf("not-started embedder records pid %d device %+v; want neither", emb.PID, emb.Device)
			}
			if recs := h.FakeRecordsOf(supervise.ChildEmbedder); len(recs) != 0 {
				t.Errorf("embedder launched %d times (device %v); with no usable device it must never launch", len(recs), devFirstDevice(recs))
			}
			st, err := h.ReadState()
			if err != nil {
				t.Fatalf("read state: %v", err)
			}
			devRequireChunkerOnCPU(t, h, st)
			devRequireCalls(t, h.NvidiaSMICalls(), tc.listing)
			if tc.cause != "" {
				if want, log := supervise.ChildEmbedder+": device listing: "+tc.cause, h.SupervisorLog(); !strings.Contains(log, want) {
					t.Errorf("supervisor log lacks the cause %q:\n%s", want, log)
				}
				raw, err := os.ReadFile(config.SupervisorStatePath(h.StateDir))
				if err != nil {
					t.Fatalf("read state.json: %v", err)
				}
				// The cause JSON-encoded as state.json would carry it.
				enc, _ := json.Marshal(tc.cause)
				if strings.Contains(string(raw), strings.Trim(string(enc), `"`)) || strings.Contains(string(raw), "device listing") {
					t.Errorf("state.json carries the cause %q; only the fixed reason belongs there:\n%s", tc.cause, raw)
				}
			}
		})
	}
}

// devFirstDevice is the device variable of the first record, for failure
// messages.
func devFirstDevice(recs []testkit.SupervisorFakeRecord) string {
	if len(recs) == 0 {
		return ""
	}
	v, _ := devEnv(recs[0], supervise.EmbedderDeviceEnvVar)
	return v
}

// TestSupervisorUnlistedOverrideRecheckedUntilListed: with the GPU
// override unlisted the embedder stays not started across backoff
// attempts and is never launched on another device (the listing has
// others); once the listing names the override, the next attempt launches
// it there and not on the listing's first device.
func TestSupervisorUnlistedOverrideRecheckedUntilListed(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t,
		testkit.WithSupervisorHarnessReadinessBound(devShortBound),
		testkit.WithSupervisorHarnessDeviceListing(sf.ListingWithoutOverride))
	h.StartSupervisor()
	h.WaitNvidiaSMICalls(2, supStartupBound)
	held := h.WaitChild(supervise.ChildEmbedder, "not started, override unlisted", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildNotStarted && cs.Reason == supervise.ReasonDeviceOverrideNotListed && cs.ConsecutiveFailures >= 2
	})
	if held.Backoff == nil {
		t.Errorf("not-started embedder has no next attempt; want one under the restart backoff")
	}
	if recs := h.FakeRecordsOf(supervise.ChildEmbedder); len(recs) != 0 {
		t.Fatalf("embedder launched on %q while its override was unlisted; never on another device", devFirstDevice(recs))
	}

	h.SetDeviceListing(sf.ListingDefault)
	running := h.WaitChildRunning(supervise.ChildEmbedder, supervise.DefaultRestartPolicy.Delay(3)+supStartupBound)
	devRequireLaunchedOn(t, h, running, devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU))
	if recs := h.FakeRecordsOf(supervise.ChildEmbedder); len(recs) != 1 {
		t.Errorf("embedder launched %d times; want once, after the listing named the override", len(recs))
	}
	devRequireCalls(t, h.NvidiaSMICalls(), sf.ListingWithoutOverride, sf.ListingDefault)
}

// TestSupervisorEmbedderDeviceReevaluatedAtEachLaunch: every relaunch
// takes the listing again: after the listing's first device changes, the
// relaunched embedder runs on the new one; after the listing empties, the
// embedder is not relaunched at all, not on the device it ran on.
func TestSupervisorEmbedderDeviceReevaluatedAtEachLaunch(t *testing.T) {
	t.Parallel()
	h := testkit.NewSupervisorHarness(t,
		testkit.WithSupervisorHarnessVariant(testkit.SupervisorVariantMinimal),
		testkit.WithSupervisorHarnessDeviceListing(sf.ListingGPUs))
	h.StartSupervisor()
	first := h.WaitAllRunning(supStartupBound).Children[supervise.ChildEmbedder]
	devRequireLaunchedOn(t, h, first, devGPU(sf.GPUDevice0, sf.ListedGPU0))

	h.SetDeviceListing(sf.ListingMIG)
	h.KillFakeOf(supervise.ChildEmbedder, first.PID)
	h.WaitChild(supervise.ChildEmbedder, "relaunched", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.PID > 0 && cs.PID != first.PID
	})
	second := h.WaitChildRunning(supervise.ChildEmbedder, supStartupBound)
	devRequireLaunchedOn(t, h, second, devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0))

	h.SetDeviceListing(sf.ListingEmpty)
	calls := len(h.NvidiaSMICalls())
	h.KillFakeOf(supervise.ChildEmbedder, second.PID)
	h.WaitNvidiaSMICalls(calls+1, supRelaunchBound)
	gone := h.WaitChild(supervise.ChildEmbedder, "not started, nothing listed", supRelaunchBound, func(cs supervise.ChildState) bool {
		return cs.State == supervise.ChildNotStarted && cs.Reason == supervise.ReasonDeviceNoneListed
	})
	if gone.PID != 0 || gone.Device != nil {
		t.Errorf("embedder records pid %d device %+v after an empty listing; want neither", gone.PID, gone.Device)
	}
	if recs := h.FakeRecordsOf(supervise.ChildEmbedder); len(recs) != 2 {
		t.Errorf("embedder launched %d times; want 2 (no launch once nothing is listed)", len(recs))
	}
	devRequireCalls(t, h.NvidiaSMICalls(), sf.ListingGPUs, sf.ListingMIG, sf.ListingEmpty)
}
