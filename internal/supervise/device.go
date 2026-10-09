package supervise

// The embedder's device rule (SR-16.3) and the chunker's.
//
// # Rule
//
// Before every embedder launch and relaunch the supervisor lists the
// devices the driver sees (`nvidia-smi -L`) and picks one:
//
//   - embedder.device set: that device, only if the listing names it (as a
//     GPU or as a MIG device). An override the listing does not name is
//     never replaced by another device: the embedder is not launched.
//   - embedder.device unset: the first device in device order: the MIG
//     devices in listing order (across GPUs), then the whole GPUs that
//     have no MIG device, in listing order; that is, the first MIG device
//     listed, else the first GPU listed. Without an override a GPU with
//     MIG devices is never picked as a whole GPU.
//   - nothing listed: the embedder is not launched.
//
// The chosen UUID becomes the embedder's EmbedderDeviceEnvVar. A launch
// always has a device: there is no path that launches the embedder
// without one, and none that picks a CPU build. When no device can be
// used the embedder's state is not_started with one of the fixed Reason*
// texts below, serve's gate treats the embedder as not ready (serve starts
// degraded), and the listing is taken again at the next attempt under the
// restart backoff. The selected device of a launched embedder is recorded
// in its child state (ChildState.Device) and shown in the status
// supervisor block.
//
// # The chunker's rule
//
// chunker.device_mode (config.ChunkerDeviceMode) says where the chunker
// runs. The supervisor owns the chunker's device flags: it appends
// ChunkerGPULayersFlag after chunker.args (child.go) and sets
// ChunkerDeviceEnvVar in its environment (env.go).
//
//   - cpu (the default): no listing is taken. The chunker's
//     ChunkerDeviceEnvVar is set to the empty string, which hides every
//     CUDA device even from a CUDA build, and it is given
//     ChunkerGPULayersFlag ChunkerCPUGPULayers. The supported chunker
//     builds are llama.cpp's CPU build and a CUDA build; a build on
//     another GPU backend ignores ChunkerDeviceEnvVar.
//   - shared: before every launch one listing is taken and the chunker
//     gets exactly the device the embedder's rule picks from it, with the
//     embedder's not_started reasons when that rule picks none.
//   - dedicated: before every launch one listing is taken and the
//     embedder's pick computed from it (a failure is the chunker's
//     not_started reason too: without the embedder's pick nothing can be
//     kept apart from it). With chunker.device set the chunker gets that
//     device only if the listing names it
//     (ReasonChunkerDeviceOverrideNotListed) and it does not overlap the
//     embedder's pick (ReasonChunkerDeviceOverlapsEmbedder). With
//     chunker.device unset it gets the first device in device order that
//     does not overlap the embedder's pick, and none
//     (ReasonChunkerDeviceNoneSpare) when there is no such device.
//
// Two devices overlap when they are the same device (UUIDs compared
// ignoring case), or when one is a MIG device of the other, a whole GPU.
// Two MIG devices of one GPU do not overlap. In both GPU modes the chosen
// UUID becomes the chunker's ChunkerDeviceEnvVar and it is given
// ChunkerGPULayersFlag ChunkerAllGPULayers. The chunker is never launched
// in a GPU mode without a device: it never falls back to the CPU, and in
// dedicated mode never to the embedder's device. A chunker that cannot be
// placed is not_started with the fixed reason, serve's gate treats it as
// not ready, and the listing is taken again at the next attempt under the
// restart backoff, exactly as for the embedder. The launch's mode and, in
// a GPU mode, its device are recorded in the chunker's child state
// (ChildState.DeviceMode, ChildState.Device) and shown in the status
// supervisor block.
//
// The chunker's listing is its own, taken at its own launch: the
// embedder's pick is recomputed from it, never read from the embedder's
// recorded device, so the chunker's placement depends only on the config
// and that one listing.
//
// # Listing format
//
// ParseDeviceListing reads the current `nvidia-smi -L` format: one line
// per GPU,
//
//	GPU <index>: <product name> (UUID: GPU-<uuid>)
//
// followed by one indented line per MIG device of that GPU,
//
//	  MIG <profile>  Device <index>: (UUID: MIG-<uuid>)
//
// where each UUID must be exactly one config.DeviceUUIDPattern match
// (config.IsDeviceUUID, 8-4-4-4-12 hex digits) with the line's prefix. The
// legacy MIG form (MIG-GPU-<uuid>/<gi>/<ci>) is deliberately not
// supported: a MIG line in that form makes the listing unreadable, so the
// embedder is not launched rather than run on the parent GPU. Any GPU or
// MIG line not in the current form, or a MIG line before any GPU line,
// makes the listing unreadable. Other lines (for example the driver's
// "No devices were found") are ignored.
//
// # Running nvidia-smi
//
// NvidiaSMIDeviceResolver and NvidiaSMIChunkerDeviceResolver each run
// `<program> -L` once per launch, where <program> is
// NvidiaSMIProgram: "nvidia-smi", resolved through the supervisor's own
// PATH when it runs (under the respawn loop that is
// /usr/local/bin:/usr/bin:/bin, which holds the driver's nvidia-smi on a
// standard install). The run is bounded by DeviceListingTimeout; it runs
// on the supervisor's event loop, so a hung nvidia-smi delays exit and
// restart handling by at most that long. It inherits the supervisor's
// environment and reads at most MaxDeviceListingBytes of standard output;
// only standard output is ever parsed as the listing. A non-zero exit is
// "could not be run", except that a standard output whose only non-blank
// line is the driver's NoDevicesFoundLine counts as an empty listing.
// Standard error (at most maxDeviceStderrBytes) is kept only to explain a
// failure in the supervisor log.
//
// # Test seam
//
// Tests never run the real nvidia-smi:
//
//   - in process: Options.DeviceResolver takes any DeviceResolver, for
//     example ListingDeviceResolver over a DeviceLister returning stand-in
//     text, and Options.ChunkerDeviceResolver any ChunkerDeviceResolver
//     (ListingChunkerDeviceResolver). A nil Options.DeviceResolver never
//     runs a program: every embedder launch is refused with
//     ReasonDeviceListingUnavailable; a nil Options.ChunkerDeviceResolver
//     likewise refuses every chunker launch in a GPU mode (a cpu chunker
//     never consults it). Production (cmd/recall) passes
//     NvidiaSMIDeviceResolver and NvidiaSMIChunkerDeviceResolver
//     explicitly.
//   - in a test-build supervisor binary: NvidiaSMILinkSymbol (hook.go)
//     replaces NvidiaSMIProgram with a stand-in program's absolute path.
//
// # Reasons
//
// A resolver's error text is recorded verbatim in the durable state and
// shown on both status surfaces, so every error a resolver returns has a
// fixed text that names no device and no secret (DeviceError.Error is the
// reason alone; its Cause goes only to the supervisor log). A Cause names
// what an operator needs to act on: for a non-zero exit, the exit status
// and nvidia-smi's first non-blank output line; for an unreadable listing,
// the offending line and its line number. Output quoted in a Cause is
// sanitised to one line of at most maxCauseLineBytes bytes.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/config"
)

// Fixed not_started reasons for an embedder launch that has no usable
// device. They name no device.
const (
	// ReasonDeviceOverrideNotListed: embedder.device is set and the listing
	// does not name it.
	ReasonDeviceOverrideNotListed = "embedder.device is not listed by nvidia-smi -L"

	// ReasonDeviceNoneListed: the listing names no GPU and no MIG device.
	ReasonDeviceNoneListed = "nvidia-smi -L lists no GPU or MIG device"

	// ReasonDeviceListingUnavailable: nvidia-smi could not be found or
	// run, failed, or did not finish within DeviceListingTimeout.
	ReasonDeviceListingUnavailable = "nvidia-smi -L could not be run"

	// ReasonDeviceListingUnreadable: nvidia-smi ran but its output is not
	// in the recognised format (see ParseDeviceListing).
	ReasonDeviceListingUnreadable = "nvidia-smi -L output is not in the recognised format"
)

// Fixed not_started reasons for a chunker launch in dedicated mode that
// has no usable device, beside the embedder's reasons above (which the
// chunker shares in both GPU modes). They name no device.
const (
	// ReasonChunkerDeviceOverrideNotListed: chunker.device is set and the
	// listing does not name it.
	ReasonChunkerDeviceOverrideNotListed = "chunker.device is not listed by nvidia-smi -L"

	// ReasonChunkerDeviceOverlapsEmbedder: chunker.device is listed and is
	// the embedder's pick, or a MIG device of it, or the GPU it is a MIG
	// device of.
	ReasonChunkerDeviceOverlapsEmbedder = "chunker.device overlaps the embedder's device"

	// ReasonChunkerDeviceNoneSpare: chunker.device is unset and every
	// device in device order overlaps the embedder's pick.
	ReasonChunkerDeviceNoneSpare = "nvidia-smi -L lists no GPU or MIG device besides the embedder's"
)

// Errors for each reason, matched with errors.Is. Each one's text is its
// Reason* constant.
var (
	ErrDeviceOverrideNotListed  = errors.New(ReasonDeviceOverrideNotListed)
	ErrDeviceNoneListed         = errors.New(ReasonDeviceNoneListed)
	ErrDeviceListingUnavailable = errors.New(ReasonDeviceListingUnavailable)
	ErrDeviceListingUnreadable  = errors.New(ReasonDeviceListingUnreadable)

	ErrChunkerDeviceOverrideNotListed = errors.New(ReasonChunkerDeviceOverrideNotListed)
	ErrChunkerDeviceOverlapsEmbedder  = errors.New(ReasonChunkerDeviceOverlapsEmbedder)
	ErrChunkerDeviceNoneSpare         = errors.New(ReasonChunkerDeviceNoneSpare)
)

// DeviceError is a resolver failure: Reason (one of the Err* above) is
// what the state and status show; Cause, when set, is the underlying
// failure, written only to the supervisor log.
type DeviceError struct {
	Reason error
	Cause  error
}

// Error returns the reason's fixed text only.
func (e *DeviceError) Error() string { return e.Reason.Error() }

// Unwrap returns the reason, so errors.Is matches the Err* values.
func (e *DeviceError) Unwrap() error { return e.Reason }

// NvidiaSMIName is the device-listing program's name, resolved through
// PATH.
const NvidiaSMIName = "nvidia-smi"

// NvidiaSMIListFlag is the flag that makes nvidia-smi list devices.
const NvidiaSMIListFlag = "-L"

// DeviceListingTimeout bounds one `nvidia-smi -L` run.
const DeviceListingTimeout = 10 * time.Second

// deviceListingWaitDelay bounds the wait for nvidia-smi's output pipe to
// close after the process has exited or been killed.
const deviceListingWaitDelay = time.Second

// MaxDeviceListingBytes bounds how much of nvidia-smi's standard output is
// read; a longer output is unreadable (ErrDeviceListingUnreadable).
const MaxDeviceListingBytes = 1 << 20

// maxDeviceStderrBytes bounds how much of nvidia-smi's standard error is
// kept (to explain a failure only; a longer error output is truncated).
const maxDeviceStderrBytes = 4 << 10

// maxCauseLineBytes bounds a line of nvidia-smi output quoted in a
// DeviceError's Cause.
const maxCauseLineBytes = 200

// NoDevicesFoundLine is the line the driver's nvidia-smi prints (and exits
// non-zero) when it sees no device.
const NoDevicesFoundLine = "No devices were found"

// DeviceListing is a parsed `nvidia-smi -L` output, in listing order.
type DeviceListing struct {
	GPUs []ListedGPU
}

// ListedGPU is one GPU line and the MIG device lines under it.
type ListedGPU struct {
	// Index is the GPU index ("GPU <index>:").
	Index int
	// UUID is GPU-<uuid>, as listed.
	UUID string
	// MIG holds the GPU's MIG devices, in listing order.
	MIG []ListedMIG
}

// ListedMIG is one MIG device line.
type ListedMIG struct {
	// Index is the MIG device index ("Device <index>:").
	Index int
	// UUID is MIG-<uuid>, as listed.
	UUID string
}

// SelectedDevice is the device chosen for one embedder or chunker launch.
type SelectedDevice struct {
	// UUID is the GPU or MIG device UUID, as listed.
	UUID string `json:"uuid"`

	// GPUIndex is the index of the GPU (for a MIG device, of its parent
	// GPU), as listed.
	GPUIndex int `json:"gpu_index"`

	// MIGDeviceIndex is the MIG device index; nil for a whole GPU.
	MIGDeviceIndex *int `json:"mig_device_index,omitempty"`
}

// The two listing line forms. The UUID is captured loosely and then
// checked with config.IsDeviceUUID, so the device grammar lives in one
// place.
var (
	listingGPURe = regexp.MustCompile(`^GPU (\d+): .* \(UUID: ([^()]*)\)$`)
	listingMIGRe = regexp.MustCompile(`^MIG .*\bDevice\s+(\d+): \(UUID: ([^()]*)\)$`)
)

// ParseDeviceListing parses `nvidia-smi -L` output (see the package
// comment's "Listing format"). A GPU or MIG line not in the current form,
// or a MIG line before any GPU line, is an error (ErrDeviceListingUnreadable
// via DeviceError). An output with no GPU line is an empty listing.
func ParseDeviceListing(out string) (DeviceListing, error) {
	var l DeviceListing
	for n, raw := range strings.Split(out, "\n") {
		line := strings.TrimSpace(raw)
		switch {
		case strings.HasPrefix(line, "GPU "):
			m := listingGPURe.FindStringSubmatch(line)
			if m == nil || !strings.HasPrefix(m[2], "GPU-") || !config.IsDeviceUUID(m[2]) {
				return DeviceListing{}, unreadableLine(n, line)
			}
			idx, err := strconv.Atoi(m[1])
			if err != nil {
				return DeviceListing{}, unreadableLine(n, line)
			}
			l.GPUs = append(l.GPUs, ListedGPU{Index: idx, UUID: m[2]})
		case strings.HasPrefix(line, "MIG "):
			m := listingMIGRe.FindStringSubmatch(line)
			if m == nil || len(l.GPUs) == 0 || !strings.HasPrefix(m[2], "MIG-") || !config.IsDeviceUUID(m[2]) {
				return DeviceListing{}, unreadableLine(n, line)
			}
			idx, err := strconv.Atoi(m[1])
			if err != nil {
				return DeviceListing{}, unreadableLine(n, line)
			}
			g := &l.GPUs[len(l.GPUs)-1]
			g.MIG = append(g.MIG, ListedMIG{Index: idx, UUID: m[2]})
		}
	}
	return l, nil
}

// unreadableLine is the parse error for line n (0-based), whose text is
// line; the Cause quotes the line, sanitised and bounded (causeLine).
func unreadableLine(n int, line string) error {
	return &DeviceError{Reason: ErrDeviceListingUnreadable,
		Cause: fmt.Errorf("line %d not in the recognised format: %q", n+1, causeLine(line))}
}

// SelectDevice applies the rule to a parsed listing. override is
// embedder.device ("" when unset); it matches a listed UUID ignoring the
// case of its hex digits, and the listed form is returned. Errors are
// ErrDeviceNoneListed and ErrDeviceOverrideNotListed (via DeviceError). An
// empty listing is ErrDeviceNoneListed whether or not override is set: the
// driver sees no device, so the override is not the cause. An override a
// non-empty listing does not name is ErrDeviceOverrideNotListed, and is
// never replaced by another device.
func SelectDevice(l DeviceListing, override string) (SelectedDevice, error) {
	if len(l.GPUs) == 0 {
		return SelectedDevice{}, &DeviceError{Reason: ErrDeviceNoneListed}
	}
	if override != "" {
		for _, g := range l.GPUs {
			if strings.EqualFold(g.UUID, override) {
				return SelectedDevice{UUID: g.UUID, GPUIndex: g.Index}, nil
			}
			for _, m := range g.MIG {
				if strings.EqualFold(m.UUID, override) {
					return migSelection(g, m), nil
				}
			}
		}
		return SelectedDevice{}, &DeviceError{Reason: ErrDeviceOverrideNotListed}
	}
	// A non-empty listing always has a device in device order: each GPU
	// either has MIG devices or is in the order itself.
	return deviceOrder(l)[0], nil
}

// SelectDedicatedDevice applies the chunker's dedicated rule to a parsed
// listing (see the package comment's "The chunker's rule").
// embedderDevice is embedder.device and chunkerDevice chunker.device (""
// when unset); each matches a listed UUID ignoring the case of its hex
// digits, and the listed form is returned. Errors are SelectDevice's for
// the embedder's pick, then ErrChunkerDeviceOverrideNotListed,
// ErrChunkerDeviceOverlapsEmbedder and ErrChunkerDeviceNoneSpare (via
// DeviceError). The result never overlaps the embedder's pick.
func SelectDedicatedDevice(l DeviceListing, embedderDevice, chunkerDevice string) (SelectedDevice, error) {
	embedder, err := SelectDevice(l, embedderDevice)
	if err != nil {
		return SelectedDevice{}, err
	}
	if chunkerDevice != "" {
		d, err := SelectDevice(l, chunkerDevice)
		if err != nil {
			// The listing is not empty (the embedder's pick succeeded), so
			// the only failure is an override the listing does not name.
			return SelectedDevice{}, &DeviceError{Reason: ErrChunkerDeviceOverrideNotListed}
		}
		if devicesOverlap(embedder, d) {
			return SelectedDevice{}, &DeviceError{Reason: ErrChunkerDeviceOverlapsEmbedder}
		}
		return d, nil
	}
	for _, d := range deviceOrder(l) {
		if !devicesOverlap(embedder, d) {
			return d, nil
		}
	}
	return SelectedDevice{}, &DeviceError{Reason: ErrChunkerDeviceNoneSpare}
}

// SelectChunkerDevice applies the chunker's rule for a GPU mode to a parsed
// listing: shared is SelectDevice(l, embedderDevice), dedicated is
// SelectDedicatedDevice. Any other mode takes no device and is refused with
// errNotGPUMode.
func SelectChunkerDevice(l DeviceListing, mode config.ChunkerDeviceMode, embedderDevice, chunkerDevice string) (SelectedDevice, error) {
	switch mode {
	case config.ChunkerDeviceModeShared:
		return SelectDevice(l, embedderDevice)
	case config.ChunkerDeviceModeDedicated:
		return SelectDedicatedDevice(l, embedderDevice, chunkerDevice)
	}
	return SelectedDevice{}, errNotGPUMode(mode)
}

// errNotGPUMode refuses a chunker device asked for in a mode that takes
// none (ErrDeviceListingUnavailable: no listing is taken for it). The
// supervisor never asks: a cpu chunker takes no listing.
func errNotGPUMode(mode config.ChunkerDeviceMode) error {
	return &DeviceError{Reason: ErrDeviceListingUnavailable,
		Cause: fmt.Errorf("chunker.device_mode %q takes no device", mode)}
}

// deviceOrder lists l's devices in the order the rules pick from: every
// MIG device in listing order (across GPUs), then every whole GPU that has
// no MIG device, in listing order. A GPU with MIG devices is never in it
// as a whole GPU.
func deviceOrder(l DeviceListing) []SelectedDevice {
	var migs, whole []SelectedDevice
	for _, g := range l.GPUs {
		if len(g.MIG) == 0 {
			whole = append(whole, SelectedDevice{UUID: g.UUID, GPUIndex: g.Index})
			continue
		}
		for _, m := range g.MIG {
			migs = append(migs, migSelection(g, m))
		}
	}
	return append(migs, whole...)
}

// devicesOverlap reports whether a and b, chosen from one listing, share
// hardware: the same device (UUIDs compared ignoring case), or a MIG
// device and the whole GPU it belongs to. Two MIG devices of one GPU do
// not overlap.
func devicesOverlap(a, b SelectedDevice) bool {
	if strings.EqualFold(a.UUID, b.UUID) {
		return true
	}
	aMIG, bMIG := a.MIGDeviceIndex != nil, b.MIGDeviceIndex != nil
	return aMIG != bMIG && a.GPUIndex == b.GPUIndex
}

func migSelection(g ListedGPU, m ListedMIG) SelectedDevice {
	idx := m.Index
	return SelectedDevice{UUID: m.UUID, GPUIndex: g.Index, MIGDeviceIndex: &idx}
}

// DeviceResolver chooses the embedder's device for one launch. configured
// is embedder.device ("" when unset). It returns the device to run on, or
// an error when the embedder must not be launched; the error's text is
// recorded verbatim as the not_started reason, so it must be fixed text
// (a *DeviceError, whose Error is the reason alone).
type DeviceResolver func(ctx context.Context, configured string) (SelectedDevice, error)

// DeviceLister returns one device listing: the standard output of
// `nvidia-smi -L` in production, stand-in text in tests.
type DeviceLister func(ctx context.Context) (string, error)

// ChunkerDeviceResolver chooses the chunker's device for one launch in a
// GPU mode. mode is chunker.device_mode (shared or dedicated),
// embedderDevice embedder.device and chunkerDevice chunker.device (""
// when unset). It returns the device to run on, or an error when the
// chunker must not be launched, with the same contract as DeviceResolver:
// the error's text is the fixed not_started reason.
type ChunkerDeviceResolver func(ctx context.Context, mode config.ChunkerDeviceMode, embedderDevice, chunkerDevice string) (SelectedDevice, error)

// ListingDeviceResolver returns the DeviceResolver that takes a listing
// from list, parses it and applies the rule. A list error that is a
// *DeviceError is returned as it is; any other list error is
// ErrDeviceListingUnavailable (the error becomes the DeviceError's Cause);
// a nil list refuses every launch with ErrDeviceListingUnavailable and runs
// nothing.
func ListingDeviceResolver(list DeviceLister) DeviceResolver {
	return func(ctx context.Context, configured string) (SelectedDevice, error) {
		l, err := takeListing(ctx, list)
		if err != nil {
			return SelectedDevice{}, err
		}
		return SelectDevice(l, configured)
	}
}

// ListingChunkerDeviceResolver returns the ChunkerDeviceResolver that takes
// one listing from list, parses it and applies the chunker's rule
// (SelectChunkerDevice). List errors and a nil list are as for
// ListingDeviceResolver. A mode that takes no device is refused before
// anything runs.
func ListingChunkerDeviceResolver(list DeviceLister) ChunkerDeviceResolver {
	return func(ctx context.Context, mode config.ChunkerDeviceMode, embedderDevice, chunkerDevice string) (SelectedDevice, error) {
		if !mode.OnGPU() {
			return SelectedDevice{}, errNotGPUMode(mode)
		}
		l, err := takeListing(ctx, list)
		if err != nil {
			return SelectedDevice{}, err
		}
		return SelectChunkerDevice(l, mode, embedderDevice, chunkerDevice)
	}
}

// takeListing takes one listing from list and parses it. Errors are
// *DeviceError values (see ListingDeviceResolver).
func takeListing(ctx context.Context, list DeviceLister) (DeviceListing, error) {
	if list == nil {
		return DeviceListing{}, &DeviceError{Reason: ErrDeviceListingUnavailable, Cause: errors.New("no device lister configured")}
	}
	out, err := list(ctx)
	if err != nil {
		var de *DeviceError
		if errors.As(err, &de) {
			return DeviceListing{}, de
		}
		return DeviceListing{}, &DeviceError{Reason: ErrDeviceListingUnavailable, Cause: err}
	}
	return ParseDeviceListing(out)
}

// NvidiaSMIProgram is the program NvidiaSMIDeviceResolver and
// NvidiaSMIChunkerDeviceResolver run: the test-build stand-in when
// NvidiaSMILinkSymbol is set, else NvidiaSMIName
// (resolved through PATH at each run).
func NvidiaSMIProgram() string {
	if testBuildNvidiaSMI != "" {
		return testBuildNvidiaSMI
	}
	return NvidiaSMIName
}

// NvidiaSMILister returns the DeviceLister that runs `<program> -L`,
// bounded by timeout (DeviceListingTimeout when timeout <= 0). See the
// package comment's "Running nvidia-smi".
func NvidiaSMILister(program string, timeout time.Duration) DeviceLister {
	if timeout <= 0 {
		timeout = DeviceListingTimeout
	}
	return func(ctx context.Context) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, program, NvidiaSMIListFlag)
		cmd.WaitDelay = deviceListingWaitDelay
		out := limitedBuffer{limit: MaxDeviceListingBytes}
		// Standard error is kept only to explain a failure; it is never
		// parsed as the listing, and its overflow is not an error.
		stderr := limitedBuffer{limit: maxDeviceStderrBytes}
		cmd.Stdout = &out
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if out.overflow {
			return "", &DeviceError{Reason: ErrDeviceListingUnreadable,
				Cause: fmt.Errorf("%s %s: output longer than %d bytes", program, NvidiaSMIListFlag, MaxDeviceListingBytes)}
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return "", fmt.Errorf("%s %s: no result within %s", program, NvidiaSMIListFlag, timeout)
		}
		if runErr != nil {
			if onlyNoDevicesFound(out.buf.String()) {
				return "", nil
			}
			cause := fmt.Errorf("%s %s: %w", program, NvidiaSMIListFlag, runErr)
			var exitErr *exec.ExitError
			if errors.As(runErr, &exitErr) {
				// It ran and failed: its own words say why.
				cause = fmt.Errorf("%w%s", cause, outputCause(out.buf.String(), stderr.buf.String()))
			}
			return "", &DeviceError{Reason: ErrDeviceListingUnavailable, Cause: cause}
		}
		return out.buf.String(), nil
	}
}

// NvidiaSMIDeviceResolver is the production DeviceResolver:
// ListingDeviceResolver over NvidiaSMILister(NvidiaSMIProgram(),
// DeviceListingTimeout).
func NvidiaSMIDeviceResolver() DeviceResolver {
	return ListingDeviceResolver(NvidiaSMILister(NvidiaSMIProgram(), DeviceListingTimeout))
}

// NvidiaSMIChunkerDeviceResolver is the production ChunkerDeviceResolver:
// ListingChunkerDeviceResolver over the same lister as
// NvidiaSMIDeviceResolver.
func NvidiaSMIChunkerDeviceResolver() ChunkerDeviceResolver {
	return ListingChunkerDeviceResolver(NvidiaSMILister(NvidiaSMIProgram(), DeviceListingTimeout))
}

// onlyNoDevicesFound reports whether out's only non-blank line is
// NoDevicesFoundLine (optionally ending in a full stop).
func onlyNoDevicesFound(out string) bool {
	found := false
	for _, raw := range strings.Split(out, "\n") {
		line := strings.TrimSpace(raw)
		switch strings.TrimSuffix(line, ".") {
		case "":
		case NoDevicesFoundLine:
			found = true
		default:
			return false
		}
	}
	return found
}

// outputCause is the Cause suffix naming nvidia-smi's first non-blank
// output line, from standard output and else standard error, sanitised and
// bounded (causeLine); it says so when both are blank.
func outputCause(stdout, stderr string) string {
	for _, out := range []string{stdout, stderr} {
		if line := firstNonBlankLine(out); line != "" {
			return fmt.Sprintf(": first output line %q", causeLine(line))
		}
	}
	return ": no output"
}

// firstNonBlankLine returns out's first non-blank line, trimmed; "" when
// there is none.
func firstNonBlankLine(out string) string {
	for _, raw := range strings.Split(out, "\n") {
		if line := strings.TrimSpace(raw); line != "" {
			return line
		}
	}
	return ""
}

// causeLine makes a line of nvidia-smi output safe to quote in a Cause:
// invalid UTF-8 and control characters become U+FFFD and spaces, so it is
// one line, and it is cut at a rune boundary to at most maxCauseLineBytes
// bytes (ending in "..." when cut).
func causeLine(line string) string {
	line = strings.ToValidUTF8(line, "\uFFFD")
	line = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, line)
	if len(line) <= maxCauseLineBytes {
		return line
	}
	const ellipsis = "..."
	cut := maxCauseLineBytes - len(ellipsis)
	for cut > 0 && !utf8.RuneStart(line[cut]) {
		cut--
	}
	return line[:cut] + ellipsis
}

// limitedBuffer keeps at most limit bytes and records an overflow.
type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if room := b.limit - b.buf.Len(); len(p) > room {
		b.overflow = true
		if room > 0 {
			b.buf.Write(p[:room])
		}
		return len(p), nil
	}
	return b.buf.Write(p)
}
