package supervisorfake

// The `nvidia-smi -L` stand-in's protocol. The
// stand-in is the main package testkit/supervisorfake/fakenvidiasmi; the
// testkit hook binary links its absolute path in place of nvidia-smi
// (supervise.NvidiaSMILinkSymbol), so no supervisor test build can run the
// real nvidia-smi.
//
// One run of `<stand-in> -L`:
//
//   - any argv other than NvidiaSMIListFlag alone: exit ExitUsage;
//   - with NvidiaSMIDirEnvVar set (the harness sets it in every
//     subprocess's environment) it appends an NvidiaSMICall to
//     NvidiaSMICallsPath(dir) and serves the listing NvidiaSMIListingPath
//     (dir) names (absent: ListingDefault), read at each run, so a test
//     changes the listing between launches;
//   - without it (the respawn loop's start command gives the supervisor a
//     fixed minimal environment) it serves ListingDefault and records
//     nothing.
//
// Every listing is built only from the placeholder UUIDs below (one
// repeated hex digit in the 8-4-4-4-12 grouping: well-formed and
// obviously no real device's) in the current `nvidia-smi -L` line format.
// ListingDefault names both config fixture devices (FixtureGPUDevice and,
// in lower case, FixtureMIGDevice), so every supervisor config variant's
// embedder launches under it.

import (
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/supervise"
)

// NvidiaSMIDirEnvVar names the stand-in's control directory. Production
// reads no such variable; only the stand-in does.
const NvidiaSMIDirEnvVar = "RECALL_TEST_FAKE_NVIDIA_SMI_DIR"

// Files in the stand-in's control directory.
const (
	nvidiaSMIListingFileName = "listing"
	nvidiaSMICallsFileName   = "calls.jsonl"
)

// NvidiaSMIListingPath is the file naming the listing to serve (one
// DeviceListing name).
func NvidiaSMIListingPath(dir string) string { return filepath.Join(dir, nvidiaSMIListingFileName) }

// NvidiaSMICallsPath is the run log: one JSON NvidiaSMICall per line.
func NvidiaSMICallsPath(dir string) string { return filepath.Join(dir, nvidiaSMICallsFileName) }

// NvidiaSMIStartPath records the process before its potentially blocked listing
// read, so tests can reap it even when cancellation is broken. Publication is atomic.
func NvidiaSMIStartPath(dir string) string { return filepath.Join(dir, "started.json") }

// NvidiaSMIStart identifies the last process launched in a control directory.
type NvidiaSMIStart struct {
	PID      int    `json:"pid"`
	Identity string `json:"identity"`
}

// NvidiaSMICall is one stand-in run.
type NvidiaSMICall struct {
	PID     int           `json:"pid"`
	Args    []string      `json:"args"`
	Listing DeviceListing `json:"listing"`
}

// NvidiaSMIListFlag is the only argv the stand-in accepts (the
// supervisor's own flag).
const NvidiaSMIListFlag = supervise.NvidiaSMIListFlag

// DeviceListing names one stand-in listing.
type DeviceListing string

// The stand-in's listings.
const (
	// ListingDefault: ListingMIG plus a third GPU (FixtureGPUDevice)
	// with one MIG device (ListedFixtureMIGDevice). No override:
	// MIGDevice0; the fixture overrides: themselves.
	ListingDefault DeviceListing = "default"

	// ListingMIG: GPU 0 (GPUDevice0) with two MIG devices (MIGDevice0,
	// MIGDevice1), then GPU 1 (GPUDevice1) without MIG. No override:
	// MIGDevice0.
	ListingMIG DeviceListing = "mig"

	// ListingGPUs: GPU 0 (GPUDevice0) and GPU 1 (GPUDevice1), no MIG. No
	// override: GPUDevice0.
	ListingGPUs DeviceListing = "gpus"

	// ListingSingleMIG: GPU 0 (GPUDevice0) with one MIG device
	// (MIGDevice0) and nothing else: the embedder takes MIGDevice0 and a
	// dedicated chunker has no device left (the GPU itself holds the
	// embedder's MIG device).
	ListingSingleMIG DeviceListing = "single-mig"

	// ListingWithoutOverride: ListingMIG plus a third GPU and MIG device
	// whose UUIDs differ from the fixture overrides in their last digit
	// only (NearMissGPUDevice, NearMissMIGDevice): neither fixture
	// override is listed.
	ListingWithoutOverride DeviceListing = "without-override"

	// ListingEmpty: no output, exit 0.
	ListingEmpty DeviceListing = "empty"

	// ListingNoDevicesFound: the driver's "No devices were found" line,
	// exit NoDevicesFoundExit.
	ListingNoDevicesFound DeviceListing = "no-devices-found"

	// ListingFailing: a driver failure line and then the whole
	// ListingDefault text on stdout, exit FailingExit; a failed run's
	// output must never be used.
	ListingFailing DeviceListing = "failing"

	// ListingFailingStderr: blank lines on stdout, and on stderr
	// StderrFailureLine and then the whole ListingDefault text, exit
	// FailingStderrExit. The failure is explained by stderr's first line;
	// stderr is never parsed as the listing.
	ListingFailingStderr DeviceListing = "failing-stderr"

	// ListingStderrOnly: nothing on stdout and the whole ListingDefault
	// text on stderr, exit 0: an empty listing, since only stdout is the
	// listing.
	ListingStderrOnly DeviceListing = "stderr-only"

	// ListingFailingSilent: no output at all, exit FailingSilentExit.
	ListingFailingSilent DeviceListing = "failing-silent"

	// ListingFailingGarbled: GarbledLine (longer than any quoted cause
	// line, with control characters and an invalid UTF-8 byte) on
	// stdout, exit FailingGarbledExit.
	ListingFailingGarbled DeviceListing = "failing-garbled"

	// ListingLegacyMIG: a GPU line and a MIG line in the legacy
	// MIG-GPU-<uuid>/<gi>/<ci> form.
	ListingLegacyMIG DeviceListing = "legacy-mig"

	// ListingUnreadable: a GPU line whose UUID is truncated.
	ListingUnreadable DeviceListing = "unreadable"

	// ListingHang: no output until HangFor has passed (for the listing
	// timeout), then exit 0.
	ListingHang DeviceListing = "hang"
)

// Stand-in exit statuses.
const (
	// NoDevicesFoundExit is the status with ListingNoDevicesFound.
	NoDevicesFoundExit = 6
	// FailingExit is the status with ListingFailing.
	FailingExit = 9
	// FailingStderrExit is the status with ListingFailingStderr.
	FailingStderrExit = 7
	// FailingSilentExit is the status with ListingFailingSilent.
	FailingSilentExit = 5
	// FailingGarbledExit is the status with ListingFailingGarbled.
	FailingGarbledExit = 3
	// HangFor bounds ListingHang's sleep (a backstop: the supervisor's
	// listing timeout kills it long before).
	HangFor = time.Minute
)

// Placeholder device UUIDs. GPUDevice0, MIGDevice0, MIGDevice1 and
// GPUDevice1 are the listings' own devices; FixtureGPUDevice and
// FixtureMIGDevice are the config fixture's embedder.device values
// (testkit.SupervisorFixtureGPUDevice and SupervisorFixtureMIGDevice);
// UnlistedDevice is in no listing.
var (
	GPUDevice0       = PlaceholderDeviceUUID(gpuPrefix, '1')
	MIGDevice0       = PlaceholderDeviceUUID(migPrefix, '2')
	MIGDevice1       = PlaceholderDeviceUUID(migPrefix, '3')
	GPUDevice1       = PlaceholderDeviceUUID(gpuPrefix, '4')
	FixtureGPUDevice = PlaceholderDeviceUUID(gpuPrefix, '0')
	FixtureMIGDevice = PlaceholderDeviceUUID(migPrefix, 'F')
	UnlistedDevice   = PlaceholderDeviceUUID(gpuPrefix, 'e')

	// ListedFixtureMIGDevice is FixtureMIGDevice as ListingDefault lists
	// it: lower-case hex digits, as nvidia-smi prints them.
	ListedFixtureMIGDevice = migPrefix + strings.ToLower(strings.TrimPrefix(FixtureMIGDevice, migPrefix))

	// NearMissGPUDevice and NearMissMIGDevice are FixtureGPUDevice and
	// ListedFixtureMIGDevice with the last digit changed.
	NearMissGPUDevice = FixtureGPUDevice[:len(FixtureGPUDevice)-1] + "1"
	NearMissMIGDevice = ListedFixtureMIGDevice[:len(ListedFixtureMIGDevice)-1] + "e"
)

// Indexes in the listings: the GPU index of GPU 0, 1 and 2 (the fixture
// or near-miss GPU), and MIG device indexes under a GPU.
const (
	ListedGPU0       = 0
	ListedGPU1       = 1
	ListedFixtureGPU = 2
	ListedMIG0       = 0
	ListedMIG1       = 1
)

const (
	gpuPrefix = "GPU-"
	migPrefix = "MIG-"
	// ListedGPUName is the product name on every GPU line.
	ListedGPUName = "NVIDIA Placeholder Test GPU"
	// ListedMIGProfile is the profile on every MIG line.
	ListedMIGProfile = "1g.10gb"
	// DriverFailureLine is ListingFailing's first line.
	DriverFailureLine = "NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver."
	// StderrFailureLine is ListingFailingStderr's first stderr line.
	StderrFailureLine = "Failed to initialize NVML: Driver/library version mismatch"
)

// GarbledLine is ListingFailingGarbled's only line: an escape sequence, a
// tab, an invalid UTF-8 byte and a carriage return near the start, then
// enough text to exceed the supervisor's quoted-line bound.
var GarbledLine = "garbled\x1b[1m\tbyte \xff\rend " + strings.Repeat("x", 300)

// placeholderUUIDGroups is the canonical UUID grouping.
var placeholderUUIDGroups = []int{8, 4, 4, 4, 12}

// PlaceholderDeviceUUID is prefix followed by digit repeated in the
// canonical 8-4-4-4-12 grouping.
func PlaceholderDeviceUUID(prefix string, digit byte) string {
	groups := make([]string, len(placeholderUUIDGroups))
	for i, n := range placeholderUUIDGroups {
		groups[i] = strings.Repeat(string(digit), n)
	}
	return prefix + strings.Join(groups, "-")
}

// GPULine and MIGLine are the current `nvidia-smi -L` line forms.
func GPULine(index int, uuid string) string {
	return "GPU " + strconv.Itoa(index) + ": " + ListedGPUName + " (UUID: " + uuid + ")\n"
}

func MIGLine(index int, uuid string) string {
	return "  MIG " + ListedMIGProfile + "     Device  " + strconv.Itoa(index) + ": (UUID: " + uuid + ")\n"
}

// NvidiaSMIOutput is what one run of a listing prints and exits with.
type NvidiaSMIOutput struct {
	Stdout   string
	Stderr   string
	ExitCode int
	// Hang: sleep HangFor before printing.
	Hang bool
}

// NvidiaSMIOutputOf returns listing l's output; ok is false for an
// unknown name.
func NvidiaSMIOutputOf(l DeviceListing) (NvidiaSMIOutput, bool) {
	mig := GPULine(ListedGPU0, GPUDevice0) + MIGLine(ListedMIG0, MIGDevice0) + MIGLine(ListedMIG1, MIGDevice1) +
		GPULine(ListedGPU1, GPUDevice1)
	def := mig + GPULine(ListedFixtureGPU, FixtureGPUDevice) + MIGLine(ListedMIG0, ListedFixtureMIGDevice)
	switch l {
	case ListingDefault:
		return NvidiaSMIOutput{Stdout: def}, true
	case ListingMIG:
		return NvidiaSMIOutput{Stdout: mig}, true
	case ListingGPUs:
		return NvidiaSMIOutput{Stdout: GPULine(ListedGPU0, GPUDevice0) + GPULine(ListedGPU1, GPUDevice1)}, true
	case ListingSingleMIG:
		return NvidiaSMIOutput{Stdout: GPULine(ListedGPU0, GPUDevice0) + MIGLine(ListedMIG0, MIGDevice0)}, true
	case ListingWithoutOverride:
		return NvidiaSMIOutput{Stdout: mig + GPULine(ListedFixtureGPU, NearMissGPUDevice) + MIGLine(ListedMIG0, NearMissMIGDevice)}, true
	case ListingEmpty:
		return NvidiaSMIOutput{}, true
	case ListingNoDevicesFound:
		return NvidiaSMIOutput{Stdout: supervise.NoDevicesFoundLine + "\n", ExitCode: NoDevicesFoundExit}, true
	case ListingFailing:
		return NvidiaSMIOutput{Stdout: DriverFailureLine + "\n" + def, ExitCode: FailingExit}, true
	case ListingFailingStderr:
		return NvidiaSMIOutput{Stdout: "\n  \n", Stderr: StderrFailureLine + "\n" + def, ExitCode: FailingStderrExit}, true
	case ListingStderrOnly:
		return NvidiaSMIOutput{Stderr: def}, true
	case ListingFailingSilent:
		return NvidiaSMIOutput{ExitCode: FailingSilentExit}, true
	case ListingFailingGarbled:
		return NvidiaSMIOutput{Stdout: GarbledLine + "\n", ExitCode: FailingGarbledExit}, true
	case ListingLegacyMIG:
		return NvidiaSMIOutput{Stdout: GPULine(ListedGPU0, GPUDevice0) +
			MIGLine(ListedMIG0, migPrefix+GPUDevice0+"/1/0")}, true
	case ListingUnreadable:
		return NvidiaSMIOutput{Stdout: GPULine(ListedGPU0, GPUDevice0[:len(gpuPrefix)+8])}, true
	case ListingHang:
		return NvidiaSMIOutput{Hang: true}, true
	}
	return NvidiaSMIOutput{}, false
}
