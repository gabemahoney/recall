package supervise

// The embedder's device rule (SR-16.3).
//
// # Rule
//
// Before every embedder launch and relaunch the supervisor lists the
// devices the driver sees (`nvidia-smi -L`) and picks one:
//
//   - embedder.device set: that device, only if the listing names it (as a
//     GPU or as a MIG device). An override the listing does not name is
//     never replaced by another device: the embedder is not launched.
//   - embedder.device unset: the first MIG device listed (in listing
//     order), else the first GPU listed.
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
// NvidiaSMIDeviceResolver runs `<program> -L`, where <program> is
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
//     text. A nil Options.DeviceResolver never runs a program: every
//     embedder launch is refused with ReasonDeviceListingUnavailable.
//     Production (cmd/recall) passes NvidiaSMIDeviceResolver explicitly.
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

// Errors for each reason, matched with errors.Is. Each one's text is its
// Reason* constant.
var (
	ErrDeviceOverrideNotListed  = errors.New(ReasonDeviceOverrideNotListed)
	ErrDeviceNoneListed         = errors.New(ReasonDeviceNoneListed)
	ErrDeviceListingUnavailable = errors.New(ReasonDeviceListingUnavailable)
	ErrDeviceListingUnreadable  = errors.New(ReasonDeviceListingUnreadable)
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

// SelectedDevice is the device chosen for one embedder launch.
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
	for _, g := range l.GPUs {
		if len(g.MIG) > 0 {
			return migSelection(g, g.MIG[0]), nil
		}
	}
	return SelectedDevice{UUID: l.GPUs[0].UUID, GPUIndex: l.GPUs[0].Index}, nil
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

// ListingDeviceResolver returns the DeviceResolver that takes a listing
// from list, parses it and applies the rule. A list error that is a
// *DeviceError is returned as it is; any other list error is
// ErrDeviceListingUnavailable (the error becomes the DeviceError's Cause);
// a nil list refuses every launch with ErrDeviceListingUnavailable and runs
// nothing.
func ListingDeviceResolver(list DeviceLister) DeviceResolver {
	return func(ctx context.Context, configured string) (SelectedDevice, error) {
		if list == nil {
			return SelectedDevice{}, &DeviceError{Reason: ErrDeviceListingUnavailable, Cause: errors.New("no device lister configured")}
		}
		out, err := list(ctx)
		if err != nil {
			var de *DeviceError
			if errors.As(err, &de) {
				return SelectedDevice{}, de
			}
			return SelectedDevice{}, &DeviceError{Reason: ErrDeviceListingUnavailable, Cause: err}
		}
		l, err := ParseDeviceListing(out)
		if err != nil {
			return SelectedDevice{}, err
		}
		return SelectDevice(l, configured)
	}
}

// NvidiaSMIProgram is the program NvidiaSMIDeviceResolver runs: the
// test-build stand-in when NvidiaSMILinkSymbol is set, else NvidiaSMIName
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
