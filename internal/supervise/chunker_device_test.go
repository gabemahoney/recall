package supervise_test

// Scope: the chunker's device modes (chunker.device_mode: cpu, dedicated,
// shared) and its device rule, never with the real nvidia-smi:
//
//   - SelectChunkerDevice as a pure table over the nvidia-smi stand-in's
//     listings and a few inline ones: shared is exactly the embedder's
//     pick, with the embedder's reasons; dedicated takes the first device
//     in device order that does not overlap the embedder's pick (the
//     second MIG device of the GPU whose first the embedder has, a MIG
//     device before any whole GPU, never a GPU that has MIG devices
//     unless it is named), honours a listed chunker.device that does not
//     overlap (in its listed form) and refuses one that is not listed or
//     overlaps (the same device in another case, the GPU of the
//     embedder's MIG device, a MIG device of the embedder's GPU); it
//     refuses with the embedder's reasons when the embedder's pick fails
//     and with the no-spare reason when nothing else is listed; cpu takes
//     no device;
//   - ListingChunkerDeviceResolver: a cpu mode never runs the lister; a
//     nil lister and a failing one give the listing-unavailable reason, a
//     lister's own device error passes through; one listing per call;
//   - ChunkerArgs and ChunkerEnvironment per mode: the layer count last,
//     after chunker.args (0 on the CPU, also for a config built without a
//     mode; 999 in a GPU mode); the device variable set empty on the CPU
//     and to the chosen UUID otherwise; the library path only from
//     chunker.runtime_lib_dir; HOME, in every mode, the only value taken
//     from the supervisor's environment;
//   - supervise.Run in process: a GPU-mode chunker with no resolver, a
//     resolver returning no device or a resolver error is never launched,
//     records the fixed reason (a cause only in the supervisor log) and
//     is asked again at each backoff attempt with the mode,
//     embedder.device and chunker.device; a cpu-mode chunker never asks;
//     the same over the attempts after a held chunker port is let go;
//   - the test-build supervisor (testkit hook binary, nvidia-smi stand-in)
//     in each mode: the chunker's argv, device variable, recorded mode and
//     device, the "device_mode" line at each attempt, and one listing per
//     GPU-mode chunker launch (none in cpu); a GPU-mode chunker with no
//     usable device is not started with a reason telling the cases apart,
//     launches nothing, records no mode or device, is rechecked under
//     backoff, and serve starts degraded without it.
//
// Not here: the chunker's full environment allowlist (env_test.go), the
// config keys and their refusals (internal/config), how status renders
// the mode and device (status tests).

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
	sf "github.com/gabemahoney/recall/testkit/supervisorfake"
)

// The chunker's layer counts, spelled out: none offloaded on the CPU,
// every layer in a GPU mode.
const (
	chkLayersFlag = "--n-gpu-layers"
	chkLayersCPU  = "0"
	chkLayersGPU  = "999"
)

func TestSelectChunkerDevice(t *testing.T) {
	t.Parallel()
	const (
		cpu       = config.ChunkerDeviceModeCPU
		dedicated = config.ChunkerDeviceModeDedicated
		shared    = config.ChunkerDeviceModeShared
	)
	// twoMIGGPUs: one MIG device on each of two GPUs.
	twoMIGGPUs := sf.GPULine(0, sf.GPUDevice0) + sf.MIGLine(0, sf.MIGDevice0) + sf.GPULine(1, sf.GPUDevice1) + sf.MIGLine(0, sf.MIGDevice1)
	// wholeGPUFirst: a whole GPU listed before a GPU with a MIG device.
	wholeGPUFirst := sf.GPULine(0, sf.GPUDevice0) + sf.GPULine(1, sf.GPUDevice1) + sf.MIGLine(0, sf.MIGDevice1)
	singleGPU := sf.GPULine(0, sf.GPUDevice0)
	cases := []struct {
		name           string
		out            string
		mode           config.ChunkerDeviceMode
		embedderDevice string
		chunkerDevice  string
		want           supervise.SelectedDevice
		wantErr        error
	}{
		{name: "shared, MIG listing: the embedder's first MIG device", out: devOutput(t, sf.ListingMIG), mode: shared,
			want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "shared, GPUs listing: the embedder's first GPU", out: devOutput(t, sf.ListingGPUs), mode: shared,
			want: devGPU(sf.GPUDevice0, sf.ListedGPU0)},
		{name: "shared, embedder.device in another case: its listed form", out: devOutput(t, sf.ListingDefault), mode: shared,
			embedderDevice: sf.FixtureMIGDevice, want: devMIG(sf.ListedFixtureMIGDevice, sf.ListedFixtureGPU, sf.ListedMIG0)},
		{name: "shared, empty listing: the embedder's reason", out: devOutput(t, sf.ListingEmpty), mode: shared,
			wantErr: supervise.ErrDeviceNoneListed},
		{name: "shared, embedder.device unlisted: the embedder's reason", out: devOutput(t, sf.ListingWithoutOverride), mode: shared,
			embedderDevice: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceOverrideNotListed},

		{name: "dedicated, MIG listing: the second MIG device of the embedder's GPU", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			want: devMIG(sf.MIGDevice1, sf.ListedGPU0, sf.ListedMIG1)},
		{name: "dedicated, GPUs listing: the second GPU", out: devOutput(t, sf.ListingGPUs), mode: dedicated,
			want: devGPU(sf.GPUDevice1, sf.ListedGPU1)},
		{name: "dedicated, one MIG device per GPU: the other GPU's MIG device", out: twoMIGGPUs, mode: dedicated,
			want: devMIG(sf.MIGDevice1, 1, 0)},
		{name: "dedicated, embedder on a later GPU's MIG device: the earlier whole GPU", out: wholeGPUFirst, mode: dedicated,
			want: devGPU(sf.GPUDevice0, 0)},
		{name: "dedicated, embedder on a whole GPU: a MIG device, never the GPU that holds MIG devices", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			embedderDevice: sf.GPUDevice1, want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "dedicated, embedder on a GPU with MIG devices: none of them, the other GPU", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			embedderDevice: sf.GPUDevice0, want: devGPU(sf.GPUDevice1, sf.ListedGPU1)},
		{name: "dedicated, default listing, embedder on the fixture GPU: skips its MIG device", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			embedderDevice: sf.FixtureGPUDevice, want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "dedicated, one MIG device only: none spare", out: devOutput(t, sf.ListingSingleMIG), mode: dedicated,
			wantErr: supervise.ErrChunkerDeviceNoneSpare},
		{name: "dedicated, one whole GPU only: none spare", out: singleGPU, mode: dedicated,
			wantErr: supervise.ErrChunkerDeviceNoneSpare},
		{name: "dedicated, empty listing: the embedder's reason", out: devOutput(t, sf.ListingEmpty), mode: dedicated,
			wantErr: supervise.ErrDeviceNoneListed},
		{name: "dedicated, embedder.device unlisted: the embedder's reason", out: devOutput(t, sf.ListingWithoutOverride), mode: dedicated,
			embedderDevice: sf.FixtureGPUDevice, wantErr: supervise.ErrDeviceOverrideNotListed},

		{name: "dedicated override: the other MIG device of the embedder's GPU", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			chunkerDevice: sf.MIGDevice1, want: devMIG(sf.MIGDevice1, sf.ListedGPU0, sf.ListedMIG1)},
		{name: "dedicated override: a GPU holding MIG devices, named", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			chunkerDevice: sf.FixtureGPUDevice, want: devGPU(sf.FixtureGPUDevice, sf.ListedFixtureGPU)},
		{name: "dedicated override in another case: its listed form", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			chunkerDevice: sf.FixtureMIGDevice, want: devMIG(sf.ListedFixtureMIGDevice, sf.ListedFixtureGPU, sf.ListedMIG0)},
		{name: "dedicated override not listed", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			chunkerDevice: sf.UnlistedDevice, wantErr: supervise.ErrChunkerDeviceOverrideNotListed},
		{name: "dedicated override is the embedder's pick", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			chunkerDevice: sf.MIGDevice0, wantErr: supervise.ErrChunkerDeviceOverlapsEmbedder},
		{name: "dedicated override is embedder.device in another case", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			embedderDevice: sf.ListedFixtureMIGDevice, chunkerDevice: sf.FixtureMIGDevice, wantErr: supervise.ErrChunkerDeviceOverlapsEmbedder},
		{name: "dedicated override is the GPU of the embedder's MIG device", out: devOutput(t, sf.ListingMIG), mode: dedicated,
			chunkerDevice: sf.GPUDevice0, wantErr: supervise.ErrChunkerDeviceOverlapsEmbedder},
		{name: "dedicated override is a MIG device of the embedder's GPU", out: devOutput(t, sf.ListingDefault), mode: dedicated,
			embedderDevice: sf.FixtureGPUDevice, chunkerDevice: sf.FixtureMIGDevice, wantErr: supervise.ErrChunkerDeviceOverlapsEmbedder},
		{name: "dedicated override, empty listing: the embedder's reason first", out: devOutput(t, sf.ListingEmpty), mode: dedicated,
			chunkerDevice: sf.MIGDevice1, wantErr: supervise.ErrDeviceNoneListed},
		{name: "dedicated override, embedder.device unlisted: the embedder's reason first", out: devOutput(t, sf.ListingWithoutOverride), mode: dedicated,
			embedderDevice: sf.FixtureGPUDevice, chunkerDevice: sf.MIGDevice1, wantErr: supervise.ErrDeviceOverrideNotListed},

		{name: "cpu takes no device", out: devOutput(t, sf.ListingMIG), mode: cpu, wantErr: supervise.ErrDeviceListingUnavailable},
		{name: "no mode takes no device", out: devOutput(t, sf.ListingMIG), wantErr: supervise.ErrDeviceListingUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l, err := supervise.ParseDeviceListing(tc.out)
			if err != nil {
				t.Fatalf("ParseDeviceListing: %v", err)
			}
			got, err := supervise.SelectChunkerDevice(l, tc.mode, tc.embedderDevice, tc.chunkerDevice)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("error %v; want %v", err, tc.wantErr)
				}
				if got.UUID != "" {
					t.Errorf("refused selection still names device %q", got.UUID)
				}
				if tc.mode.OnGPU() {
					devRequireReason(t, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("SelectChunkerDevice: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("selected %+v (mig %s); want %+v (mig %s)", got, devMIGIndex(got), tc.want, devMIGIndex(tc.want))
			}
		})
	}
}

// TestListingChunkerDeviceResolver: the resolver takes one listing per
// call in a GPU mode and none in the cpu mode; a missing lister, a
// failing one and one returning its own device error each refuse with
// the fixed reason.
func TestListingChunkerDeviceResolver(t *testing.T) {
	t.Parallel()
	const causeSentinel = "chunker-lister-cause-sentinel"
	mig := devOutput(t, sf.ListingMIG)
	cases := []struct {
		name string
		mode config.ChunkerDeviceMode
		// list is nil for the no-lister case.
		list      func() (string, error)
		wantCalls int
		want      supervise.SelectedDevice
		wantErr   error
		wantCause string
	}{
		{name: "dedicated: one listing, the spare device", mode: config.ChunkerDeviceModeDedicated,
			list: func() (string, error) { return mig, nil }, wantCalls: 1, want: devMIG(sf.MIGDevice1, sf.ListedGPU0, sf.ListedMIG1)},
		{name: "shared: one listing, the embedder's device", mode: config.ChunkerDeviceModeShared,
			list: func() (string, error) { return mig, nil }, wantCalls: 1, want: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0)},
		{name: "cpu: no listing", mode: config.ChunkerDeviceModeCPU,
			list: func() (string, error) { return mig, nil }, wantErr: supervise.ErrDeviceListingUnavailable},
		{name: "no lister", mode: config.ChunkerDeviceModeDedicated, wantErr: supervise.ErrDeviceListingUnavailable},
		{name: "failing lister", mode: config.ChunkerDeviceModeShared,
			list: func() (string, error) { return "", errors.New(causeSentinel) }, wantCalls: 1,
			wantErr: supervise.ErrDeviceListingUnavailable, wantCause: causeSentinel},
		{name: "lister's own device error", mode: config.ChunkerDeviceModeDedicated,
			list: func() (string, error) {
				return "", &supervise.DeviceError{Reason: supervise.ErrDeviceListingUnreadable, Cause: errors.New(causeSentinel)}
			}, wantCalls: 1, wantErr: supervise.ErrDeviceListingUnreadable, wantCause: causeSentinel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			var lister supervise.DeviceLister
			if tc.list != nil {
				lister = func(context.Context) (string, error) {
					calls++
					return tc.list()
				}
			}
			got, err := supervise.ListingChunkerDeviceResolver(lister)(context.Background(), tc.mode, "", "")
			if calls != tc.wantCalls {
				t.Errorf("lister ran %d times; want %d", calls, tc.wantCalls)
			}
			if tc.wantErr != nil {
				devRequireReason(t, err, tc.wantErr)
				if tc.wantCause != "" && devCause(t, err) != tc.wantCause {
					t.Errorf("cause %q; want %q", devCause(t, err), tc.wantCause)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolve: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("selected %+v (mig %s); want %+v (mig %s)", got, devMIGIndex(got), tc.want, devMIGIndex(tc.want))
			}
		})
	}
}

// TestChunkerArgsAndEnvironmentPerMode spells out the chunker's argv and
// environment for each mode from the config alone.
func TestChunkerArgsAndEnvironmentPerMode(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	model := filepath.Join(root, "chunker-model.gguf")
	libDir := filepath.Join(root, "cuda-runtime")
	const port = 18081
	legacyArgs := []string{"--n-gpu-layers", "0", "--device", "none", "--ctx-size", "16384"}
	// Every name the allowlist knows, polluted: only HOME, the one
	// pass-through, reaches the chunker with the supervisor's value, in
	// every mode; no other of these values may.
	polluted := func(name string) (string, bool) { return "/supervisor-value-of-" + name, true }
	base := []string{"--model", model, "--host", "127.0.0.1", "--port", strconv.Itoa(port)}
	// commonEnv: the supervisor's HOME, then the fixed values.
	commonEnv := []string{"HOME=/supervisor-value-of-HOME", "PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"}
	cases := []struct {
		name    string
		mode    config.ChunkerDeviceMode
		args    []string
		libDir  string
		device  string
		wantArg []string
		wantEnv []string
	}{
		{name: "config without a mode: the CPU", wantArg: append(append([]string(nil), base...), chkLayersFlag, chkLayersCPU),
			wantEnv: append(append([]string(nil), commonEnv...), "CUDA_VISIBLE_DEVICES=")},
		{name: "cpu, pre-device_mode args: the supervisor's count still last", mode: config.ChunkerDeviceModeCPU, args: legacyArgs,
			wantArg: append(append(append([]string(nil), base...), legacyArgs...), chkLayersFlag, chkLayersCPU),
			wantEnv: append(append([]string(nil), commonEnv...), "CUDA_VISIBLE_DEVICES=")},
		{name: "cpu with runtime_lib_dir", mode: config.ChunkerDeviceModeCPU, libDir: libDir,
			wantArg: append(append([]string(nil), base...), chkLayersFlag, chkLayersCPU),
			wantEnv: append(append([]string(nil), commonEnv...), "LD_LIBRARY_PATH="+libDir, "CUDA_VISIBLE_DEVICES=")},
		{name: "dedicated on a MIG device", mode: config.ChunkerDeviceModeDedicated, args: []string{"--ctx-size", "16384"}, device: sf.MIGDevice1,
			wantArg: append(append([]string(nil), base...), "--ctx-size", "16384", chkLayersFlag, chkLayersGPU),
			wantEnv: append(append([]string(nil), commonEnv...), "CUDA_VISIBLE_DEVICES="+sf.MIGDevice1)},
		{name: "shared with runtime_lib_dir", mode: config.ChunkerDeviceModeShared, libDir: libDir, device: sf.GPUDevice0,
			wantArg: append(append([]string(nil), base...), chkLayersFlag, chkLayersGPU),
			wantEnv: append(append([]string(nil), commonEnv...), "LD_LIBRARY_PATH="+libDir, "CUDA_VISIBLE_DEVICES="+sf.GPUDevice0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg config.SupervisorConfig
			cfg.Chunker = config.SupervisorChunkerConfig{Model: model, Port: port, DeviceMode: tc.mode, RuntimeLibDir: tc.libDir, Args: tc.args}
			if got := supervise.ChunkerArgs(cfg); !reflect.DeepEqual(got, tc.wantArg) {
				t.Errorf("ChunkerArgs = %q\nwant %q", got, tc.wantArg)
			}
			if got := supervise.ChunkerEnvironment(cfg, tc.device, polluted); !reflect.DeepEqual(got, tc.wantEnv) {
				t.Errorf("ChunkerEnvironment = %q\nwant %q", got, tc.wantEnv)
			}
		})
	}
}

// chkResolverCall is one ChunkerDeviceResolver call's arguments.
type chkResolverCall struct {
	mode                          config.ChunkerDeviceMode
	embedderDevice, chunkerDevice string
}

// TestSupervisorRun_ChunkerNeverLaunchedWithoutDevice runs supervise.Run
// in process on a FakeClock (the config of
// TestSupervisorRun_EmbedderNeverLaunchedWithoutDevice, whose chunker
// binary does not exist, so any launch attempt would show as
// launch_failed): in a GPU mode, no resolver, a resolver returning no
// device and a resolver error each leave the chunker not started with the
// fixed reason, recording no mode or device, and are asked again at every
// backoff attempt with the mode, embedder.device and chunker.device; in
// the cpu mode the resolver is never asked and the launch is attempted.
// A launch refused because another process holds the chunker's port is
// not counted as an attempt (see waitNotStarted); the portHeld cases hold
// it for the first two.
func TestSupervisorRun_ChunkerNeverLaunchedWithoutDevice(t *testing.T) {
	t.Parallel()
	const causeSentinel = "chunker-resolver-cause-sentinel"
	noDevice := func(context.Context, config.ChunkerDeviceMode, string, string) (supervise.SelectedDevice, error) {
		return supervise.SelectedDevice{}, nil
	}
	// aDevice would place the chunker; the cpu mode must never ask it.
	aDevice := func(context.Context, config.ChunkerDeviceMode, string, string) (supervise.SelectedDevice, error) {
		return supervise.SelectedDevice{UUID: sf.MIGDevice1}, nil
	}
	cases := []struct {
		name          string
		mode          config.ChunkerDeviceMode
		chunkerDevice string
		// resolver is nil for the no-resolver case.
		resolver   supervise.ChunkerDeviceResolver
		wantReason string
		// wantCause: the supervisor log names causeSentinel.
		wantCause bool
		// portHeld: a listener holds the chunker's port until two
		// attempts have been refused, then lets it go.
		portHeld bool
	}{
		{name: "dedicated, no resolver", mode: config.ChunkerDeviceModeDedicated, wantReason: supervise.ReasonDeviceListingUnavailable},
		{name: "shared, resolver returns no device", mode: config.ChunkerDeviceModeShared, wantReason: supervise.ReasonDeviceNoneListed,
			resolver: noDevice},
		{name: "dedicated with chunker.device, resolver error with a cause", mode: config.ChunkerDeviceModeDedicated,
			chunkerDevice: testkit.SupervisorFixtureChunkerDevice, wantReason: supervise.ReasonChunkerDeviceOverlapsEmbedder, wantCause: true,
			resolver: func(context.Context, config.ChunkerDeviceMode, string, string) (supervise.SelectedDevice, error) {
				return supervise.SelectedDevice{}, &supervise.DeviceError{Reason: supervise.ErrChunkerDeviceOverlapsEmbedder, Cause: errors.New(causeSentinel)}
			}},
		{name: "cpu never asks the resolver", mode: config.ChunkerDeviceModeCPU, wantReason: supervise.ReasonLaunchFailed,
			resolver: aDevice},
		{name: "shared, port held at first, resolver returns no device", mode: config.ChunkerDeviceModeShared, wantReason: supervise.ReasonDeviceNoneListed,
			resolver: noDevice, portHeld: true},
		{name: "cpu, port held at first, never asks the resolver", mode: config.ChunkerDeviceModeCPU, wantReason: supervise.ReasonLaunchFailed,
			resolver: aDevice, portHeld: true},
	}
	bins, err := testkit.EnsureSupervisorFakeBinaries()
	if err != nil {
		t.Fatalf("build supervisor fakes: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var calls []chkResolverCall
			var resolver supervise.ChunkerDeviceResolver
			if tc.resolver != nil {
				resolver = func(ctx context.Context, mode config.ChunkerDeviceMode, embedderDevice, chunkerDevice string) (supervise.SelectedDevice, error) {
					mu.Lock()
					calls = append(calls, chkResolverCall{mode, embedderDevice, chunkerDevice})
					mu.Unlock()
					return tc.resolver(ctx, mode, embedderDevice, chunkerDevice)
				}
			}
			cfg, _ := devInProcessConfig(t, bins.FakeChild)
			cfg.Chunker.DeviceMode, cfg.Chunker.Device = tc.mode, tc.chunkerDevice
			var holder net.Listener
			if tc.portHeld {
				l, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("hold a port: %v", err)
				}
				t.Cleanup(func() { _ = l.Close() })
				holder, cfg.Chunker.Port = l, l.Addr().(*net.TCPAddr).Port
			}
			run := devStartInProcessWith(t, cfg, func(o *supervise.Options) { o.ChunkerDeviceResolver = resolver })
			if holder != nil {
				run.waitChild(t, supervise.ChildChunker, func(cs supervise.ChildState) bool {
					return cs.State == supervise.ChildPortConflict && cs.ConsecutiveFailures >= 2
				})
				_ = holder.Close()
			}

			const attempts = 3 // reaching the device step: the first and two backoff rechecks
			st := run.waitNotStarted(t, supervise.ChildChunker, tc.wantReason, attempts)
			ch := st.Children[supervise.ChildChunker]
			if ch.PID != 0 || ch.DeviceMode != "" || ch.Device != nil {
				t.Errorf("not-started chunker records pid %d mode %q device %+v; want none", ch.PID, ch.DeviceMode, ch.Device)
			}
			mu.Lock()
			got := append([]chkResolverCall(nil), calls...)
			mu.Unlock()
			switch {
			case !tc.mode.OnGPU() && len(got) != 0:
				t.Errorf("cpu-mode chunker asked the resolver %d times; want never", len(got))
			case tc.mode.OnGPU() && tc.resolver != nil && len(got) < attempts:
				t.Errorf("resolver asked %d times over %d attempts; want once per attempt", len(got), attempts)
			}
			for _, c := range got {
				if want := (chkResolverCall{tc.mode, cfg.Embedder.Device, tc.chunkerDevice}); c != want {
					t.Errorf("resolver given %+v; want %+v", c, want)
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
			if n := strings.Count(supLog, supervise.ChildChunker+": device_mode "+string(tc.mode)); n < attempts {
				t.Errorf("supervisor log records the chunker's device_mode %d times; want once per attempt (%d)\n%s", n, attempts, supLog)
			}
		})
	}
}

// chkRequireLaunched fails unless the running chunker cs was launched in
// mode with argv ending in the layer count, its device variable want's
// UUID ("" on the CPU) and want (nil on the CPU) recorded as its device.
func chkRequireLaunched(t *testing.T, h *testkit.SupervisorHarness, cs supervise.ChildState, mode config.ChunkerDeviceMode, want *supervise.SelectedDevice) {
	t.Helper()
	if cs.DeviceMode != mode {
		t.Errorf("chunker records device mode %q; want %q", cs.DeviceMode, mode)
	}
	if !reflect.DeepEqual(cs.Device, want) {
		t.Errorf("chunker records device %+v; want %+v", cs.Device, want)
	}
	rec := h.FakeRecordOf(supervise.ChildChunker, cs.PID)
	layers, uuid := chkLayersCPU, ""
	if want != nil {
		layers, uuid = chkLayersGPU, want.UUID
	}
	wantArgv := append(append([]string{
		"--model", h.Config.Chunker.Model,
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(h.ChunkerPort),
	}, h.Config.Chunker.Args...), chkLayersFlag, layers)
	if !reflect.DeepEqual(rec.Args, wantArgv) {
		t.Errorf("chunker argv = %q; want %q", rec.Args, wantArgv)
	}
	if got, ok := devEnv(rec, supervise.ChunkerDeviceEnvVar); !ok || got != uuid {
		t.Errorf("chunker %s = %q (set %v); want %q", supervise.ChunkerDeviceEnvVar, got, ok, uuid)
	}
	if log := h.SupervisorLog(); !strings.Contains(log, supervise.ChildChunker+": device_mode "+string(mode)) {
		t.Errorf("supervisor log lacks the chunker's device_mode %s line:\n%s", mode, log)
	}
}

func TestSupervisorChunkerDeviceModes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		variant testkit.SupervisorConfigVariant
		opts    []testkit.SupervisorConfigOption
		// listing "" keeps the harness default.
		listing      sf.DeviceListing
		mode         config.ChunkerDeviceMode
		wantEmbedder supervise.SelectedDevice
		// wantChunker is nil on the CPU.
		wantChunker *supervise.SelectedDevice
	}{
		{name: "cpu by default: every CUDA device hidden, no listing", variant: testkit.SupervisorVariantFull,
			mode: config.ChunkerDeviceModeCPU, wantEmbedder: devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU)},
		{name: "shared: the embedder's device", variant: testkit.SupervisorVariantFull,
			opts: []testkit.SupervisorConfigOption{testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeShared)},
			mode: config.ChunkerDeviceModeShared, wantEmbedder: devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU),
			wantChunker: devPtr(devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU))},
		{name: "dedicated, MIG listing: the second MIG device", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingMIG,
			opts: []testkit.SupervisorConfigOption{testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)},
			mode: config.ChunkerDeviceModeDedicated, wantEmbedder: devMIG(sf.MIGDevice0, sf.ListedGPU0, sf.ListedMIG0),
			wantChunker: devPtr(devMIG(sf.MIGDevice1, sf.ListedGPU0, sf.ListedMIG1))},
		{name: "dedicated, GPUs listing: the second GPU", variant: testkit.SupervisorVariantMinimal, listing: sf.ListingGPUs,
			opts: []testkit.SupervisorConfigOption{testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)},
			mode: config.ChunkerDeviceModeDedicated, wantEmbedder: devGPU(sf.GPUDevice0, sf.ListedGPU0),
			wantChunker: devPtr(devGPU(sf.GPUDevice1, sf.ListedGPU1))},
		{name: "dedicated with chunker.device: the override", variant: testkit.SupervisorVariantFull,
			opts: []testkit.SupervisorConfigOption{
				testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated),
				testkit.WithSupervisorChunkerDevice(testkit.SupervisorFixtureChunkerDevice),
			},
			mode: config.ChunkerDeviceModeDedicated, wantEmbedder: devGPU(testkit.SupervisorFixtureGPUDevice, sf.ListedFixtureGPU),
			wantChunker: devPtr(devMIG(testkit.SupervisorFixtureChunkerDevice, sf.ListedGPU0, sf.ListedMIG1))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := []testkit.SupervisorHarnessOption{
				testkit.WithSupervisorHarnessVariant(tc.variant),
				testkit.WithSupervisorHarnessConfig(tc.opts...),
			}
			served := sf.ListingDefault
			if tc.listing != "" {
				opts = append(opts, testkit.WithSupervisorHarnessDeviceListing(tc.listing))
				served = tc.listing
			}
			h := testkit.NewSupervisorHarness(t, opts...)
			h.StartSupervisor()
			st := h.WaitAllRunning(supStartupBound)
			devRequireLaunchedOn(t, h, st.Children[supervise.ChildEmbedder], tc.wantEmbedder)
			chkRequireLaunched(t, h, st.Children[supervise.ChildChunker], tc.mode, tc.wantChunker)
			if d := st.Children[supervise.ChildServe]; d.Device != nil || d.DeviceMode != "" {
				t.Errorf("serve records device %+v mode %q; want neither", d.Device, d.DeviceMode)
			}
			if m := st.Children[supervise.ChildEmbedder].DeviceMode; m != "" {
				t.Errorf("embedder records device mode %q; only the chunker has one", m)
			}
			// One listing per embedder launch, and per chunker launch in a
			// GPU mode only.
			launches := len(h.FakeRecordsOf(supervise.ChildEmbedder))
			if tc.wantChunker != nil {
				launches += len(h.FakeRecordsOf(supervise.ChildChunker))
			}
			calls := h.NvidiaSMICalls()
			if len(calls) != launches {
				t.Errorf("stand-in ran %d times for %d launches that take a listing; want one listing per such launch", len(calls), launches)
			}
			devRequireCalls(t, calls, served)
		})
	}
}

func devPtr(d supervise.SelectedDevice) *supervise.SelectedDevice { return &d }

// TestSupervisorChunkerNotStartedWithoutUsableDevice: a GPU-mode chunker
// with no usable device is not started with a reason telling the cases
// apart, records no mode or device, launches nothing and is rechecked
// under backoff; serve starts degraded without it, and the embedder runs
// unless it has no device either (shared with nothing listed).
func TestSupervisorChunkerNotStartedWithoutUsableDevice(t *testing.T) {
	t.Parallel()
	dedicated := testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeDedicated)
	cases := []struct {
		name    string
		variant testkit.SupervisorConfigVariant
		opts    []testkit.SupervisorConfigOption
		listing sf.DeviceListing
		reason  string
		// embedderRefused: the embedder has no device either.
		embedderRefused bool
	}{
		{name: "dedicated, one MIG device only: none spare", variant: testkit.SupervisorVariantMinimal,
			opts: []testkit.SupervisorConfigOption{dedicated}, listing: sf.ListingSingleMIG, reason: supervise.ReasonChunkerDeviceNoneSpare},
		{name: "dedicated, chunker.device not listed", variant: testkit.SupervisorVariantFull,
			opts:    []testkit.SupervisorConfigOption{dedicated, testkit.WithSupervisorChunkerDevice(sf.UnlistedDevice)},
			listing: sf.ListingDefault, reason: supervise.ReasonChunkerDeviceOverrideNotListed},
		{name: "dedicated, chunker.device the GPU of the embedder's MIG device", variant: testkit.SupervisorVariantMIGDevice,
			opts:    []testkit.SupervisorConfigOption{dedicated, testkit.WithSupervisorChunkerDevice(testkit.SupervisorFixtureGPUDevice)},
			listing: sf.ListingDefault, reason: supervise.ReasonChunkerDeviceOverlapsEmbedder},
		{name: "shared, nothing listed: the embedder's reason for both", variant: testkit.SupervisorVariantMinimal,
			opts:    []testkit.SupervisorConfigOption{testkit.WithSupervisorChunkerDeviceMode(config.ChunkerDeviceModeShared)},
			listing: sf.ListingEmpty, reason: supervise.ReasonDeviceNoneListed, embedderRefused: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The embedder must be ready before the short bound expires for
			// the degraded start to name the chunker alone; on a host too
			// slow for that the case runs again with a longer bound.
			healthy := supervise.ChildEmbedder
			wantMissing := []string{supervise.ChildChunker}
			if tc.embedderRefused {
				healthy, wantMissing = "", []string{supervise.ChildEmbedder, supervise.ChildChunker}
			}
			run := startDegradedRun(t, healthy, func(bound time.Duration) startDegradedAttempt {
				return startDegradedOn(t, testkit.NewSupervisorHarness(t,
					testkit.WithSupervisorHarnessVariant(tc.variant),
					testkit.WithSupervisorHarnessConfig(tc.opts...),
					testkit.WithSupervisorHarnessReadinessBound(bound),
					testkit.WithSupervisorHarnessDeviceListing(tc.listing)), bound)
			})
			h, serve := run.h, run.st.Children[supervise.ChildServe]
			if !serve.StartedDegraded || !reflect.DeepEqual(serve.MissingSidecars, wantMissing) {
				t.Errorf("serve started_degraded %v missing_sidecars %v; want a degraded start naming %v", serve.StartedDegraded, serve.MissingSidecars, wantMissing)
			}
			// The listing is taken again at the chunker's next attempt
			// under backoff and still launches nothing. A launch refused
			// for a held port takes no listing, so it is not counted.
			ch, _ := supWaitSidecarFailures(t, h, supervise.ChildChunker, "not started with "+tc.reason+" after two attempts", supRelaunchBound, 2, func(cs supervise.ChildState) bool {
				return cs.State == supervise.ChildNotStarted && cs.Reason == tc.reason
			})
			if ch.PID != 0 || ch.DeviceMode != "" || ch.Device != nil {
				t.Errorf("not-started chunker records pid %d mode %q device %+v; want none", ch.PID, ch.DeviceMode, ch.Device)
			}
			if ch.Backoff == nil {
				t.Errorf("not-started chunker has no next attempt; want one under the restart backoff")
			}
			if recs := h.FakeRecordsOf(supervise.ChildChunker); len(recs) != 0 {
				t.Errorf("chunker launched %d times; with no usable device it must never launch (not on the CPU, not on another device)", len(recs))
			}
			if !tc.embedderRefused {
				st, err := h.ReadState()
				if err != nil {
					t.Fatalf("read state: %v", err)
				}
				if emb := st.Children[supervise.ChildEmbedder]; emb.State != supervise.ChildRunning || emb.Device == nil {
					t.Errorf("embedder %q device %+v; want running on its device, unaffected by the chunker", emb.State, emb.Device)
				}
			}
			if want, log := supervise.ChildChunker+" not launched ("+tc.reason+")", h.SupervisorLog(); !strings.Contains(log, want) {
				t.Errorf("supervisor log lacks %q:\n%s", want, log)
			}
			devRequireCalls(t, h.NvidiaSMICalls(), tc.listing)
		})
	}
}
