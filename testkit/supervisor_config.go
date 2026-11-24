package testkit

// Supervisor config builder and the harness config home.
//
// Scope. This file owns every supervisor.yaml a test uses. No test file
// outside testkit writes supervisor YAML inline: it asks for a
// SupervisorConfigVariant and gets a SupervisorConfigFixture back.
//
//   - WriteSupervisorConfig writes one variant into a test-owned config
//     home under tb.TempDir(), at the path config.SupervisorConfigPath
//     resolves when XDG_CONFIG_HOME points at that home. Fixture.Setenv
//     (in-process) and Fixture.Env (subprocess) point the path helper at
//     it.
//   - Every value written comes from a named constant here or from a
//     test-owned directory; nothing is hand-typed per call site.
//   - Every on-mode accepted variant carries complete embedder and chunker
//     sections (the required keys at least). Their binary and model paths
//     are test-owned and never created: config-time validation does not
//     look at them. Their ports, when written, are
//     SupervisorFixtureEmbedderPort and SupervisorFixtureChunkerPort, below
//     the ephemeral range PickFreePort draws from and never returned by
//     PickServePort or PickSupervisorPort, so they never clash with a
//     picked port.
//   - A config that starts children (the supervisor harness's) points
//     both sidecar binaries at the fake child
//     (WithSupervisorSidecarBinary) and puts every child on its own free
//     random port (WithSupervisorFreePorts, PickSupervisorPort), so no
//     fixture port and no production port is ever bound; WithSupervisorReadinessBound gives
//     the readiness-bound expiry cases a short bound.
//   - Each refused variant carries a distinctive Sentinel, written into
//     the file as a value or key wherever the variant's problem allows it
//     and otherwise as a valid sibling log_dir. A refusal line containing
//     the sentinel has echoed configured content.
//   - SupervisorConfigRefusalCases maps every refused variant to the class
//     the loader must report. Tests iterate it rather than keeping their
//     own copy.
//   - A runtime_lib_dir stand-in that a variant needs (runtime_lib_dir.go)
//     lives in its own tb.TempDir(), outside the fixture's root, so a
//     refused variant leaves nothing beside the config home in that root.
//   - The chunker's device keys (chunker.device_mode, chunker.device,
//     chunker.runtime_lib_dir) and its args can be set on Minimal,
//     IntervalOnly and every full-based variant with the
//     WithSupervisorChunker* options, so one table can run a key's
//     accepted and refused values (and a supervisor harness can run each
//     mode) without a variant per value. The refused variants for the
//     chunker's classes are in SupervisorConfigRefusalCases like every
//     other class.
//   - HarnessConfigHome is the empty, read-only config home the serve
//     harness pins XDG_CONFIG_HOME to (see sanitisedServeEnv).
//
// Extending: add a variant constant, its slug in
// supervisorVariantSlugs, its content in supervisorConfigDoc, and, for a
// refused variant, a SupervisorConfigRefusalCases row. New keys get a
// supervisorDoc field and a line in render.

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit/supervisorfake"
)

// Values the valid variants write. Each differs from its documented
// default, so a test can tell an honoured key from a default.
const (
	// SupervisorFixtureMCPPort is serve.mcp_port in the full variant. It
	// is never bound by the config tests; a test that starts a child
	// passes WithSupervisorMCPPort(PickSupervisorPort()), or
	// WithSupervisorFreePorts, instead.
	SupervisorFixtureMCPPort = 39217

	// SupervisorFixtureEmbedderPort and SupervisorFixtureChunkerPort are
	// embedder.port and chunker.port in the variants that write them. They
	// are below the Linux ephemeral port range, so a PickFreePort port
	// never equals either, PickServePort and PickSupervisorPort never
	// return either (pickerAvoidedPorts), and they are not the production
	// defaults.
	SupervisorFixtureEmbedderPort = 29218
	SupervisorFixtureChunkerPort  = 29219

	// SupervisorFixtureModelID is embedder.model_id: hub-ID shaped and
	// obviously not a real model.
	SupervisorFixtureModelID = "example-org/example-embedding-model"

	// SupervisorFixtureEmbedderArg and SupervisorFixtureChunkerArg are the
	// one extra argument the full variant gives each sidecar.
	SupervisorFixtureEmbedderArg = "--fixture-embedder-flag"
	SupervisorFixtureChunkerArg  = "--fixture-chunker-flag"

	// SupervisorFixtureReadinessBound is readiness_bound in the full
	// variant.
	SupervisorFixtureReadinessBound = 90 * time.Second

	// SupervisorFixtureHeartbeatInterval is heartbeat_interval in every
	// variant that sets it.
	SupervisorFixtureHeartbeatInterval = 2 * time.Second

	// SupervisorFixtureHeartbeatStaleness is heartbeat_staleness in the
	// full variant: above the interval and deliberately not three
	// intervals, so an explicit value is distinguishable from the
	// default.
	SupervisorFixtureHeartbeatStaleness = 7 * time.Second

	// SupervisorFixturePortLowest and SupervisorFixturePortHighest are the
	// accepted serve.mcp_port bounds.
	SupervisorFixturePortLowest  = 1
	SupervisorFixturePortHighest = 65535

	// SupervisorFixturePortAboveRange is the refused port just above the
	// range; port 0 is the refused port just below it.
	SupervisorFixturePortAboveRange = SupervisorFixturePortHighest + 1
)

// Placeholder device UUIDs (embedder.device): the GPU or MIG prefix and a
// run of one repeated hex digit in the 8-4-4-4-12 grouping, well-formed
// and obviously no real device's. The MIG one is upper case, so both
// cases are exercised. They are the nvidia-smi stand-in's fixture devices
// (package supervisorfake), so its default listing names both and a
// supervisor run with either override launches the embedder.
var (
	// SupervisorFixtureGPUDevice is the GPU-form device the full variant
	// writes.
	SupervisorFixtureGPUDevice = supervisorfake.FixtureGPUDevice

	// SupervisorFixtureMIGDevice is the MIG-form device the MIG variant
	// writes.
	SupervisorFixtureMIGDevice = supervisorfake.FixtureMIGDevice

	// SupervisorFixtureChunkerDevice is the chunker.device the chunker
	// variants write: the stand-in's second MIG device on its first GPU
	// (supervisorfake.MIGDevice1). The stand-in's default and MIG
	// listings name it, and it overlaps neither SupervisorFixtureGPUDevice
	// nor the first MIG device the embedder takes without an override, so
	// a dedicated chunker with this override launches under either.
	SupervisorFixtureChunkerDevice = supervisorfake.MIGDevice1
)

// Directory and file names inside a fixture's test-owned root.
const (
	// SupervisorFixtureConfigHomeName is the config home (the value for
	// XDG_CONFIG_HOME).
	SupervisorFixtureConfigHomeName = "config-home"

	// SupervisorFixtureStateDirName is serve.state_dir in the variants
	// that set it.
	SupervisorFixtureStateDirName = "state"

	// SupervisorFixtureLogDirName is log_dir in the full variant; it is
	// not the default ("logs" inside the state directory).
	SupervisorFixtureLogDirName = "supervisor-logs"

	// SupervisorFixtureEmbedderBinaryName, SupervisorFixtureEmbedderModelName,
	// SupervisorFixtureChunkerBinaryName and SupervisorFixtureChunkerModelName
	// are the sidecar paths every accepted variant writes. None is
	// created.
	SupervisorFixtureEmbedderBinaryName = "embedder-binary"
	SupervisorFixtureEmbedderModelName  = "embedder-hub-cache"
	SupervisorFixtureChunkerBinaryName  = "chunker-binary"
	SupervisorFixtureChunkerModelName   = "chunker-model.gguf"

	// SupervisorFixtureRuntimeLibDirName is embedder.runtime_lib_dir in
	// the full variant; it is not created (a missing directory is not a
	// config problem).
	SupervisorFixtureRuntimeLibDirName = "runtime-libs"
)

// supervisorSentinelPrefix starts every sentinel; the variant's slug
// completes it.
const supervisorSentinelPrefix = "svcfg-sentinel-"

// Supervisor config keys, as written.
const (
	supYAMLServe              = "serve"
	supYAMLStateDir           = "state_dir"
	supYAMLMCPPort            = "mcp_port"
	supYAMLEmbedder           = "embedder"
	supYAMLChunker            = "chunker"
	supYAMLBinary             = "binary"
	supYAMLModel              = "model"
	supYAMLModelID            = "model_id"
	supYAMLPort               = "port"
	supYAMLDevice             = "device"
	supYAMLDeviceMode         = "device_mode"
	supYAMLRuntimeLibDir      = "runtime_lib_dir"
	supYAMLArgs               = "args"
	supYAMLReadinessBound     = "readiness_bound"
	supYAMLHeartbeatInterval  = "heartbeat_interval"
	supYAMLHeartbeatStaleness = "heartbeat_staleness"
	supYAMLLogDir             = "log_dir"

	// supYAMLEmptyString is a present key with an empty string value.
	supYAMLEmptyString = `""`
	// supYAMLDocumentSeparator starts a second YAML document.
	supYAMLDocumentSeparator = "---"
	// supYAMLNoKeysComment is the whole of the comments-only variant.
	supYAMLNoKeysComment = "# supervisor config with no keys"
	// supYAMLIndent indents a key inside a section.
	supYAMLIndent = "  "
)

// Prefixes that make embedder.model_id a local path.
const (
	supModelIDAbsolutePrefix = "/"
	supModelIDRelativePrefix = "./"
	supModelIDHomePrefix     = "~/"
)

// supModelIDPadding is the whitespace the padded model_id variants write
// around embedder.model_id.
const supModelIDPadding = "  "

// supervisorConfigFilePerm is the mode of a written config file.
const supervisorConfigFilePerm os.FileMode = 0o600

// SupervisorConfigVariant is one supervisor config a test can ask for.
type SupervisorConfigVariant int

// Accepted variants.
const (
	// SupervisorVariantFull sets every key to a non-default value:
	// test-owned serve.state_dir and log_dir, the SupervisorFixture* ports
	// and durations, and complete embedder and chunker sections (GPU-form
	// device, an uncreated runtime_lib_dir, one argument each).
	SupervisorVariantFull SupervisorConfigVariant = iota + 1

	// SupervisorVariantMinimal sets serve.state_dir (test-owned), the
	// sidecars' required keys and the fixture sidecar ports; every other
	// key takes its default. It never resolves the default state
	// directory or a production sidecar port, so it is safe for a test
	// that starts a child.
	SupervisorVariantMinimal

	// SupervisorVariantRequiredOnly sets only the required keys: every
	// other key takes its default, including serve.state_dir (pin
	// RECALL_STATE_DIR first) and the production sidecar ports. Never
	// start a child with it.
	SupervisorVariantRequiredOnly

	// SupervisorVariantIntervalOnly is Minimal plus heartbeat_interval,
	// leaving heartbeat_staleness to its default of three intervals.
	SupervisorVariantIntervalOnly

	// SupervisorVariantTemplateFilled is the tracked deploy template with
	// only its empty sidecar paths and embedder.model_id filled in
	// (state_dir stays commented out: pin RECALL_STATE_DIR first; the
	// ports are the template's production ones: never start a child with
	// it).
	SupervisorVariantTemplateFilled

	// SupervisorVariantPortLowest and SupervisorVariantPortHighest are the
	// full variant with serve.mcp_port at each accepted bound.
	SupervisorVariantPortLowest
	SupervisorVariantPortHighest

	// SupervisorVariantStalenessJustAbove is the full variant with
	// heartbeat_staleness one nanosecond above heartbeat_interval.
	SupervisorVariantStalenessJustAbove

	// SupervisorVariantMIGDevice is the full variant with the MIG-form
	// device.
	SupervisorVariantMIGDevice

	// SupervisorVariantRuntimeLibDirSubdir is the full variant whose
	// runtime_lib_dir holds runtime libraries directly and libcuda.so*
	// only in a subdirectory (RuntimeLibDirLibcudaInSubdir).
	SupervisorVariantRuntimeLibDirSubdir

	// SupervisorVariantRuntimeLibDirOtherLibs is the full variant whose
	// runtime_lib_dir holds only runtime libraries other than libcuda
	// (RuntimeLibDirOtherLibsOnly).
	SupervisorVariantRuntimeLibDirOtherLibs

	// SupervisorVariantEmptyArgs is the full variant with both args
	// written as an empty list.
	SupervisorVariantEmptyArgs

	// SupervisorVariantModelIDPadded is the full variant with
	// embedder.model_id quoted with whitespace around it; the loader
	// trims it, so it decodes to SupervisorFixtureModelID.
	SupervisorVariantModelIDPadded
)

// Refused variants: one per validation class (the port range has one
// per side), then sub-cases of a class and multi-problem files. Each is
// the full variant with one problem unless its comment says otherwise.
// SupervisorConfigRefusalCases gives each one's class.
const (
	// SupervisorVariantMissing writes no file (the config home exists).
	SupervisorVariantMissing SupervisorConfigVariant = iota + 100

	// SupervisorVariantUnreadable puts a directory at the config path.
	SupervisorVariantUnreadable

	// SupervisorVariantUnparsable leaves a quoted heartbeat_interval
	// unterminated.
	SupervisorVariantUnparsable

	// SupervisorVariantUnknownKey adds a top-level key not in the schema.
	SupervisorVariantUnknownKey

	// SupervisorVariantWrongType gives readiness_bound a list value.
	SupervisorVariantWrongType

	// SupervisorVariantEmptyValue sets heartbeat_interval to "".
	SupervisorVariantEmptyValue

	// SupervisorVariantServeOnly is the full variant without its embedder
	// and chunker sections: refused while semantic search is on, usable
	// while explicitly off. It records StateDir, LogDir and MCPPort for
	// launchers; it never writes model_config.yaml or selects the switch.
	SupervisorVariantServeOnly

	// SupervisorVariantRelativePath sets log_dir to a relative path.
	SupervisorVariantRelativePath

	// SupervisorVariantPortZero and SupervisorVariantPortAboveRange set
	// serve.mcp_port just outside each end of 1-65535.
	SupervisorVariantPortZero
	SupervisorVariantPortAboveRange

	// SupervisorVariantMalformedDuration sets readiness_bound to text
	// that is not a Go duration.
	SupervisorVariantMalformedDuration

	// SupervisorVariantNonPositiveDuration sets readiness_bound to 0s.
	SupervisorVariantNonPositiveDuration

	// SupervisorVariantModelIDAbsolute, SupervisorVariantModelIDRelative
	// and SupervisorVariantModelIDHome set embedder.model_id to a local
	// path starting with /, . and ~.
	SupervisorVariantModelIDAbsolute
	SupervisorVariantModelIDRelative
	SupervisorVariantModelIDHome

	// SupervisorVariantDeviceMalformed sets embedder.device to text that
	// is no device UUID.
	SupervisorVariantDeviceMalformed

	// SupervisorVariantStalenessEqualsInterval and
	// SupervisorVariantStalenessBelowInterval set heartbeat_staleness to
	// the interval and to one nanosecond below it.
	SupervisorVariantStalenessEqualsInterval
	SupervisorVariantStalenessBelowInterval

	// SupervisorVariantSidecarPortsEqual puts the embedder and the
	// chunker on the same port (a port used twice).
	SupervisorVariantSidecarPortsEqual

	// SupervisorVariantEmbedderPortIsServe and
	// SupervisorVariantChunkerPortIsServe give one sidecar serve.mcp_port.
	SupervisorVariantEmbedderPortIsServe
	SupervisorVariantChunkerPortIsServe

	// SupervisorVariantRuntimeLibDirLibcuda and
	// SupervisorVariantRuntimeLibDirLibcudaVersioned point
	// runtime_lib_dir at a directory directly holding libcuda.so and
	// libcuda.so.1.
	SupervisorVariantRuntimeLibDirLibcuda
	SupervisorVariantRuntimeLibDirLibcudaVersioned

	// Sub-cases.

	// SupervisorVariantDuplicateKey repeats log_dir.
	SupervisorVariantDuplicateKey

	// SupervisorVariantSecondDocument appends a second YAML document.
	SupervisorVariantSecondDocument

	// SupervisorVariantDottedKey spells serve.mcp_port as one top-level
	// key.
	SupervisorVariantDottedKey

	// SupervisorVariantNonIntegerPort sets serve.mcp_port to text.
	SupervisorVariantNonIntegerPort

	// SupervisorVariantRootNotMapping is a top-level list, not a mapping.
	SupervisorVariantRootNotMapping

	// SupervisorVariantSeveralProblems combines an unknown key, port 0
	// and a malformed duration; the unknown key ranks first.
	SupervisorVariantSeveralProblems

	// SupervisorVariantNoKeys is comments only and SupervisorVariantEmptyFile
	// a zero-byte file: no required key is present.
	SupervisorVariantNoKeys
	SupervisorVariantEmptyFile

	// SupervisorVariantTemplate is the tracked deploy template, byte for
	// byte: its required sidecar keys are present but empty.
	SupervisorVariantTemplate

	// One required key left out, per required key.
	SupervisorVariantEmbedderBinaryMissing
	SupervisorVariantEmbedderModelMissing
	SupervisorVariantModelIDMissing
	SupervisorVariantChunkerBinaryMissing
	SupervisorVariantChunkerModelMissing

	// One required key present with an empty value, per required key.
	SupervisorVariantEmbedderBinaryEmpty
	SupervisorVariantEmbedderModelEmpty
	SupervisorVariantModelIDEmpty
	SupervisorVariantChunkerBinaryEmpty
	SupervisorVariantChunkerModelEmpty

	// One sidecar path relative, per path key.
	SupervisorVariantEmbedderBinaryRelative
	SupervisorVariantEmbedderModelRelative
	SupervisorVariantRuntimeLibDirRelative
	SupervisorVariantChunkerBinaryRelative
	SupervisorVariantChunkerModelRelative

	// SupervisorVariantEmbedderUnknownKey and
	// SupervisorVariantChunkerUnknownKey add a key not in the schema
	// inside each sidecar section.
	SupervisorVariantEmbedderUnknownKey
	SupervisorVariantChunkerUnknownKey

	// SupervisorVariantChunkerPortAboveRange sets chunker.port just above
	// 65535.
	SupervisorVariantChunkerPortAboveRange

	// SupervisorVariantModelIDAbsolutePadded sets embedder.model_id to an
	// absolute path with whitespace before it: trimming does not hide the
	// local path.
	SupervisorVariantModelIDAbsolutePadded

	// SupervisorVariantDeviceTrailingText is the GPU placeholder with text
	// after it: the whole value must be one UUID.
	SupervisorVariantDeviceTrailingText

	// SupervisorVariantArgsScalar gives embedder.args a scalar, not a
	// list.
	SupervisorVariantArgsScalar

	// SupervisorVariantArgsEmptyItem gives chunker.args an empty item.
	SupervisorVariantArgsEmptyItem

	// SupervisorVariantServePortDefaultClash leaves serve.mcp_port out
	// and sets embedder.port to its default: the clash is found after
	// defaults apply.
	SupervisorVariantServePortDefaultClash

	// SupervisorVariantSeveralSidecarProblems combines a local-path
	// model_id, a malformed device, equal sidecar ports and a libcuda
	// runtime_lib_dir; the model_id ranks first.
	SupervisorVariantSeveralSidecarProblems

	// The chunker's device classes.

	// SupervisorVariantChunkerDeviceMalformed sets chunker.device_mode
	// dedicated and chunker.device to text that is no device UUID.
	SupervisorVariantChunkerDeviceMalformed

	// SupervisorVariantChunkerDeviceModeUnknown sets chunker.device_mode
	// to a value that is none of cpu, dedicated and shared.
	SupervisorVariantChunkerDeviceModeUnknown

	// SupervisorVariantChunkerDeviceWithoutDedicated sets chunker.device
	// (SupervisorFixtureChunkerDevice) and leaves chunker.device_mode to
	// its default, cpu.
	SupervisorVariantChunkerDeviceWithoutDedicated

	// SupervisorVariantChunkerDeviceIsEmbedderDevice sets chunker.device_mode
	// dedicated, embedder.device to SupervisorFixtureMIGDevice (upper-case
	// hex digits) and chunker.device to the same UUID with lower-case hex
	// digits (supervisorfake.ListedFixtureMIGDevice): the comparison
	// ignores case.
	SupervisorVariantChunkerDeviceIsEmbedderDevice

	// SupervisorVariantChunkerArgsDeviceFlag sets chunker.device_mode
	// dedicated and gives chunker.args a layer count flag
	// (config.ChunkerGPULayersFlag), which only the supervisor sets in a
	// GPU mode.
	SupervisorVariantChunkerArgsDeviceFlag

	// SupervisorVariantChunkerRuntimeLibDirLibcuda points
	// chunker.runtime_lib_dir at a directory directly holding libcuda.so.
	SupervisorVariantChunkerRuntimeLibDirLibcuda

	// SupervisorVariantSeveralChunkerProblems combines a malformed
	// chunker.device, an unknown chunker.device_mode, equal sidecar ports
	// and a libcuda chunker.runtime_lib_dir; the device ranks first.
	SupervisorVariantSeveralChunkerProblems
)

// supervisorVariantSlugs names each variant (test names, sentinels).
var supervisorVariantSlugs = map[SupervisorConfigVariant]string{
	SupervisorVariantFull:                          "full",
	SupervisorVariantMinimal:                       "minimal",
	SupervisorVariantRequiredOnly:                  "required-only",
	SupervisorVariantIntervalOnly:                  "interval-only",
	SupervisorVariantTemplateFilled:                "template-filled",
	SupervisorVariantPortLowest:                    "port-lowest",
	SupervisorVariantPortHighest:                   "port-highest",
	SupervisorVariantStalenessJustAbove:            "staleness-just-above",
	SupervisorVariantMIGDevice:                     "mig-device",
	SupervisorVariantRuntimeLibDirSubdir:           "runtime-lib-dir-libcuda-in-subdir",
	SupervisorVariantRuntimeLibDirOtherLibs:        "runtime-lib-dir-other-libs",
	SupervisorVariantEmptyArgs:                     "empty-args",
	SupervisorVariantModelIDPadded:                 "model-id-padded",
	SupervisorVariantMissing:                       "missing",
	SupervisorVariantUnreadable:                    "unreadable",
	SupervisorVariantUnparsable:                    "unparsable",
	SupervisorVariantUnknownKey:                    "unknown-key",
	SupervisorVariantWrongType:                     "wrong-type",
	SupervisorVariantEmptyValue:                    "empty-value",
	SupervisorVariantServeOnly:                     "serve-only",
	SupervisorVariantRelativePath:                  "relative-path",
	SupervisorVariantPortZero:                      "port-zero",
	SupervisorVariantPortAboveRange:                "port-above-range",
	SupervisorVariantMalformedDuration:             "malformed-duration",
	SupervisorVariantNonPositiveDuration:           "non-positive-duration",
	SupervisorVariantModelIDAbsolute:               "model-id-absolute",
	SupervisorVariantModelIDRelative:               "model-id-relative",
	SupervisorVariantModelIDHome:                   "model-id-home",
	SupervisorVariantDeviceMalformed:               "device-malformed",
	SupervisorVariantStalenessEqualsInterval:       "staleness-equals-interval",
	SupervisorVariantStalenessBelowInterval:        "staleness-below-interval",
	SupervisorVariantSidecarPortsEqual:             "sidecar-ports-equal",
	SupervisorVariantEmbedderPortIsServe:           "embedder-port-is-serve",
	SupervisorVariantChunkerPortIsServe:            "chunker-port-is-serve",
	SupervisorVariantRuntimeLibDirLibcuda:          "runtime-lib-dir-libcuda",
	SupervisorVariantRuntimeLibDirLibcudaVersioned: "runtime-lib-dir-libcuda-versioned",
	SupervisorVariantDuplicateKey:                  "duplicate-key",
	SupervisorVariantSecondDocument:                "second-document",
	SupervisorVariantDottedKey:                     "dotted-key",
	SupervisorVariantNonIntegerPort:                "non-integer-port",
	SupervisorVariantRootNotMapping:                "root-not-mapping",
	SupervisorVariantSeveralProblems:               "several-problems",
	SupervisorVariantNoKeys:                        "no-keys",
	SupervisorVariantEmptyFile:                     "empty-file",
	SupervisorVariantTemplate:                      "template",
	SupervisorVariantEmbedderBinaryMissing:         "embedder-binary-missing",
	SupervisorVariantEmbedderModelMissing:          "embedder-model-missing",
	SupervisorVariantModelIDMissing:                "model-id-missing",
	SupervisorVariantChunkerBinaryMissing:          "chunker-binary-missing",
	SupervisorVariantChunkerModelMissing:           "chunker-model-missing",
	SupervisorVariantEmbedderBinaryEmpty:           "embedder-binary-empty",
	SupervisorVariantEmbedderModelEmpty:            "embedder-model-empty",
	SupervisorVariantModelIDEmpty:                  "model-id-empty",
	SupervisorVariantChunkerBinaryEmpty:            "chunker-binary-empty",
	SupervisorVariantChunkerModelEmpty:             "chunker-model-empty",
	SupervisorVariantEmbedderBinaryRelative:        "embedder-binary-relative",
	SupervisorVariantEmbedderModelRelative:         "embedder-model-relative",
	SupervisorVariantRuntimeLibDirRelative:         "runtime-lib-dir-relative",
	SupervisorVariantChunkerBinaryRelative:         "chunker-binary-relative",
	SupervisorVariantChunkerModelRelative:          "chunker-model-relative",
	SupervisorVariantEmbedderUnknownKey:            "embedder-unknown-key",
	SupervisorVariantChunkerUnknownKey:             "chunker-unknown-key",
	SupervisorVariantChunkerPortAboveRange:         "chunker-port-above-range",
	SupervisorVariantModelIDAbsolutePadded:         "model-id-absolute-padded",
	SupervisorVariantDeviceTrailingText:            "device-trailing-text",
	SupervisorVariantArgsScalar:                    "args-scalar",
	SupervisorVariantArgsEmptyItem:                 "args-empty-item",
	SupervisorVariantServePortDefaultClash:         "serve-port-default-clash",
	SupervisorVariantSeveralSidecarProblems:        "several-sidecar-problems",
	SupervisorVariantChunkerDeviceMalformed:        "chunker-device-malformed",
	SupervisorVariantChunkerDeviceModeUnknown:      "chunker-device-mode-unknown",
	SupervisorVariantChunkerDeviceWithoutDedicated: "chunker-device-without-dedicated",
	SupervisorVariantChunkerDeviceIsEmbedderDevice: "chunker-device-is-embedder-device",
	SupervisorVariantChunkerArgsDeviceFlag:         "chunker-args-device-flag",
	SupervisorVariantChunkerRuntimeLibDirLibcuda:   "chunker-runtime-lib-dir-libcuda",
	SupervisorVariantSeveralChunkerProblems:        "several-chunker-problems",
}

// String returns the variant's slug.
func (v SupervisorConfigVariant) String() string {
	if s, ok := supervisorVariantSlugs[v]; ok {
		return s
	}
	return fmt.Sprintf("supervisor-variant-%d", int(v))
}

// SupervisorConfigRefusalCase is one refused variant and the class the
// loader must report for it.
type SupervisorConfigRefusalCase struct {
	Variant SupervisorConfigVariant
	Class   config.SupervisorConfigClass
}

// SupervisorConfigRefusalCases lists every refused variant with its
// class: one per class first (in precedence order), then the sub-cases.
var SupervisorConfigRefusalCases = []SupervisorConfigRefusalCase{
	{SupervisorVariantMissing, config.SupervisorConfigFileMissing},
	{SupervisorVariantUnreadable, config.SupervisorConfigFileUnreadable},
	{SupervisorVariantUnparsable, config.SupervisorConfigUnparsable},
	{SupervisorVariantUnknownKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantWrongType, config.SupervisorConfigWrongType},
	{SupervisorVariantEmptyValue, config.SupervisorConfigEmptyValue},
	{SupervisorVariantServeOnly, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantRelativePath, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantPortZero, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantPortAboveRange, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantMalformedDuration, config.SupervisorConfigMalformedDuration},
	{SupervisorVariantNonPositiveDuration, config.SupervisorConfigNonPositiveDuration},
	{SupervisorVariantModelIDAbsolute, config.SupervisorConfigModelIDLocalPath},
	{SupervisorVariantModelIDRelative, config.SupervisorConfigModelIDLocalPath},
	{SupervisorVariantModelIDHome, config.SupervisorConfigModelIDLocalPath},
	{SupervisorVariantDeviceMalformed, config.SupervisorConfigDeviceMalformed},
	{SupervisorVariantChunkerDeviceMalformed, config.SupervisorConfigChunkerDeviceMalformed},
	{SupervisorVariantChunkerDeviceModeUnknown, config.SupervisorConfigChunkerDeviceModeUnknown},
	{SupervisorVariantStalenessEqualsInterval, config.SupervisorConfigStalenessNotAboveInterval},
	{SupervisorVariantStalenessBelowInterval, config.SupervisorConfigStalenessNotAboveInterval},
	{SupervisorVariantSidecarPortsEqual, config.SupervisorConfigPortsNotDistinct},
	{SupervisorVariantEmbedderPortIsServe, config.SupervisorConfigPortsNotDistinct},
	{SupervisorVariantChunkerPortIsServe, config.SupervisorConfigPortsNotDistinct},
	{SupervisorVariantChunkerDeviceWithoutDedicated, config.SupervisorConfigChunkerDeviceWithoutDedicated},
	{SupervisorVariantChunkerDeviceIsEmbedderDevice, config.SupervisorConfigChunkerDeviceIsEmbedderDevice},
	{SupervisorVariantChunkerArgsDeviceFlag, config.SupervisorConfigChunkerArgsDeviceFlag},
	{SupervisorVariantRuntimeLibDirLibcuda, config.SupervisorConfigRuntimeLibDirHoldsLibcuda},
	{SupervisorVariantRuntimeLibDirLibcudaVersioned, config.SupervisorConfigRuntimeLibDirHoldsLibcuda},
	{SupervisorVariantChunkerRuntimeLibDirLibcuda, config.SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda},
	{SupervisorVariantDuplicateKey, config.SupervisorConfigUnparsable},
	{SupervisorVariantSecondDocument, config.SupervisorConfigUnparsable},
	{SupervisorVariantDottedKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantNonIntegerPort, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantRootNotMapping, config.SupervisorConfigWrongType},
	{SupervisorVariantSeveralProblems, config.SupervisorConfigUnknownKey},
	{SupervisorVariantNoKeys, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantEmptyFile, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantTemplate, config.SupervisorConfigEmptyValue},
	{SupervisorVariantEmbedderBinaryMissing, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantEmbedderModelMissing, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantModelIDMissing, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantChunkerBinaryMissing, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantChunkerModelMissing, config.SupervisorConfigRequiredKeyMissing},
	{SupervisorVariantEmbedderBinaryEmpty, config.SupervisorConfigEmptyValue},
	{SupervisorVariantEmbedderModelEmpty, config.SupervisorConfigEmptyValue},
	{SupervisorVariantModelIDEmpty, config.SupervisorConfigEmptyValue},
	{SupervisorVariantChunkerBinaryEmpty, config.SupervisorConfigEmptyValue},
	{SupervisorVariantChunkerModelEmpty, config.SupervisorConfigEmptyValue},
	{SupervisorVariantEmbedderBinaryRelative, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantEmbedderModelRelative, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantRuntimeLibDirRelative, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantChunkerBinaryRelative, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantChunkerModelRelative, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantEmbedderUnknownKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantChunkerUnknownKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantChunkerPortAboveRange, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantModelIDAbsolutePadded, config.SupervisorConfigModelIDLocalPath},
	{SupervisorVariantDeviceTrailingText, config.SupervisorConfigDeviceMalformed},
	{SupervisorVariantArgsScalar, config.SupervisorConfigWrongType},
	{SupervisorVariantArgsEmptyItem, config.SupervisorConfigEmptyValue},
	{SupervisorVariantServePortDefaultClash, config.SupervisorConfigPortsNotDistinct},
	{SupervisorVariantSeveralSidecarProblems, config.SupervisorConfigModelIDLocalPath},
	{SupervisorVariantSeveralChunkerProblems, config.SupervisorConfigChunkerDeviceMalformed},
}

// SupervisorConfigFixture is a supervisor config written by
// WriteSupervisorConfig.
type SupervisorConfigFixture struct {
	// Variant is what was written.
	Variant SupervisorConfigVariant

	// ConfigHome is the test-owned value for XDG_CONFIG_HOME.
	ConfigHome string

	// Path is the config file's path inside ConfigHome: what
	// config.SupervisorConfigPath returns once ConfigHome is set.
	Path string

	// StateDir and LogDir are the test-owned serve.state_dir and log_dir
	// the variant writes, or "" when it leaves that key out (or writes it
	// with a refused value). Neither directory is created.
	StateDir string
	LogDir   string

	// MCPPort is the accepted serve.mcp_port written, or 0 when none is.
	MCPPort int

	// Embedder and Chunker are the sidecar values an accepted variant
	// writes, as the loader decodes them: a field is zero (Port 0, Args
	// nil, Device, DeviceMode and RuntimeLibDir "") when the variant
	// leaves that key to its default or to the template (the loader fills
	// chunker.device_mode with cpu). Both are zero for a refused variant.
	Embedder config.SupervisorEmbedderConfig
	Chunker  config.SupervisorChunkerConfig

	// Sentinel is the distinctive text a refused variant plants in the
	// file. "" for accepted variants and for the refused variants with no
	// content of their own (Missing, Unreadable, NoKeys, EmptyFile,
	// Template).
	Sentinel string
}

// Env returns the "XDG_CONFIG_HOME=<ConfigHome>" entry that points a
// subprocess's path helper at the fixture. Append it after
// sanitisedServeEnv's pin (ServeOptions.Env); last wins.
func (f SupervisorConfigFixture) Env() string {
	return config.ConfigHomeEnvVar + "=" + f.ConfigHome
}

// Setenv points this process's path helper at the fixture for the rest
// of the test.
func (f SupervisorConfigFixture) Setenv(t *testing.T) {
	t.Helper()
	t.Setenv(config.ConfigHomeEnvVar, f.ConfigHome)
}

// SupervisorConfigOption adjusts what WriteSupervisorConfig writes.
type SupervisorConfigOption func(*supervisorConfigOptions)

type supervisorConfigOptions struct {
	stateDir                  string
	mcpPort                   int
	embedderPort, chunkerPort int
	freePorts                 bool
	sidecarBinary             string
	readinessBound            time.Duration

	// The chunker's device keys and args (WithSupervisorChunker*); zero
	// leaves the variant's own.
	chunkerDeviceMode    config.ChunkerDeviceMode
	chunkerDevice        string
	chunkerRuntimeLibDir string
	chunkerArgs          []string
}

// WithSupervisorStateDir sets serve.state_dir in variants that already
// write it. Variants testing default resolution still omit the key.
func WithSupervisorStateDir(dir string) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.stateDir = dir }
}

// WithSupervisorChunkerDeviceMode writes chunker.device_mode mode in
// Minimal, IntervalOnly and every full-based variant (accepted or
// refused). Any text can be written, so a test can also write a mode the
// loader refuses.
func WithSupervisorChunkerDeviceMode(mode config.ChunkerDeviceMode) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.chunkerDeviceMode = mode }
}

// WithSupervisorChunkerDevice writes chunker.device uuid in the variants
// WithSupervisorChunkerDeviceMode names.
func WithSupervisorChunkerDevice(uuid string) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.chunkerDevice = uuid }
}

// WithSupervisorChunkerRuntimeLibDir writes chunker.runtime_lib_dir dir
// (a WriteRuntimeLibDir stand-in, or any path) in the variants
// WithSupervisorChunkerDeviceMode names.
func WithSupervisorChunkerRuntimeLibDir(dir string) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.chunkerRuntimeLibDir = dir }
}

// WithSupervisorChunkerArgs writes chunker.args args in the variants
// WithSupervisorChunkerDeviceMode names, instead of the full variant's
// SupervisorFixtureChunkerArg. No args leaves the variant's own.
func WithSupervisorChunkerArgs(args ...string) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.chunkerArgs = append([]string(nil), args...) }
}

// WithSupervisorMCPPort sets serve.mcp_port for every variant whose
// problem is not the port: the full-based variants write port instead of
// SupervisorFixtureMCPPort, and Minimal and IntervalOnly add it. Use it
// with PickSupervisorPort when the config starts a child. A port equal to a
// fixture sidecar port fails the test.
func WithSupervisorMCPPort(port int) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.mcpPort = port }
}

// WithSupervisorSidecarPorts sets embedder.port and chunker.port in every
// variant that writes the fixture sidecar ports (Minimal, IntervalOnly and
// the full-based variants) instead of SupervisorFixtureEmbedderPort and
// SupervisorFixtureChunkerPort.
func WithSupervisorSidecarPorts(embedder, chunker int) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.embedderPort, o.chunkerPort = embedder, chunker }
}

// WithSupervisorFreePorts picks a free port (PickSupervisorPort) for
// serve and each sidecar, three distinct ports, for every one not set by
// WithSupervisorMCPPort or WithSupervisorSidecarPorts. The fixture's
// MCPPort, Embedder.Port and Chunker.Port say which were written.
// ServeOnly writes only MCPPort and keeps both sidecar sections absent.
func WithSupervisorFreePorts() SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.freePorts = true }
}

// WithSupervisorSidecarBinary sets embedder.binary and chunker.binary to
// path in every variant that writes them (the fake child, for a config
// that starts children).
func WithSupervisorSidecarBinary(path string) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.sidecarBinary = path }
}

// WithSupervisorReadinessBound sets readiness_bound to d in the
// full-based variants (instead of SupervisorFixtureReadinessBound) and
// adds it to Minimal and IntervalOnly.
func WithSupervisorReadinessBound(d time.Duration) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.readinessBound = d }
}

// WriteSupervisorConfig writes variant v into a fresh test-owned config
// home under tb.TempDir() and returns where it went. It fails the test on
// any write error or an unknown variant.
func WriteSupervisorConfig(tb testing.TB, v SupervisorConfigVariant, opts ...SupervisorConfigOption) SupervisorConfigFixture {
	tb.Helper()
	var o supervisorConfigOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.freePorts {
		if err := pickSupervisorFreePorts(&o); err != nil {
			tb.Fatalf("testkit.WriteSupervisorConfig(%s): %v", v, err)
		}
	}
	if o.embedderPort == 0 {
		o.embedderPort = SupervisorFixtureEmbedderPort
	}
	if o.chunkerPort == 0 {
		o.chunkerPort = SupervisorFixtureChunkerPort
	}
	if o.mcpPort == o.embedderPort || o.mcpPort == o.chunkerPort || o.embedderPort == o.chunkerPort {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): ports serve %d, embedder %d, chunker %d are not distinct", v, o.mcpPort, o.embedderPort, o.chunkerPort)
	}
	root := tb.TempDir()
	f := SupervisorConfigFixture{
		Variant:    v,
		ConfigHome: filepath.Join(root, SupervisorFixtureConfigHomeName),
	}
	f.Path = config.SupervisorConfigPathIn(f.ConfigHome)
	if err := os.MkdirAll(f.ConfigHome, 0o755); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): create config home: %v", v, err)
	}

	switch v {
	case SupervisorVariantMissing:
		return f
	case SupervisorVariantUnreadable:
		if err := os.MkdirAll(f.Path, 0o755); err != nil {
			tb.Fatalf("testkit.WriteSupervisorConfig(%s): create directory at config path: %v", v, err)
		}
		return f
	}

	data, err := supervisorConfigDoc(tb, v, root, o, &f)
	if err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(f.Path), 0o755); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): create config dir: %v", v, err)
	}
	if err := os.WriteFile(f.Path, data, supervisorConfigFilePerm); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): write: %v", v, err)
	}
	return f
}

// pickSupervisorFreePorts fills every unset port in o with
// PickSupervisorPort, distinct from the others.
func pickSupervisorFreePorts(o *supervisorConfigOptions) error {
	for _, slot := range []*int{&o.mcpPort, &o.embedderPort, &o.chunkerPort} {
		if *slot != 0 {
			continue
		}
		p, err := PickSupervisorPort()
		if err != nil {
			return err
		}
		*slot = p
	}
	return nil
}

// supervisorDoc is a supervisor config as rendered YAML scalars. A field
// left "" is omitted; a value written verbatim (quoted paths, lists,
// broken text) is already rendered.
type supervisorDoc struct {
	stateDir, mcpPort string
	embedder          supervisorEmbedderDoc
	chunker           supervisorChunkerDoc

	readinessBound, heartbeatInterval, heartbeatStaleness string
	logDir                                                string
	extraLines                                            []string
}

// supervisorEmbedderDoc is the embedder section as rendered scalars.
// extraLines are written inside the section, indented.
type supervisorEmbedderDoc struct {
	binary, model, modelID, port, device, runtimeLibDir, args string
	extraLines                                                []string
}

// supervisorChunkerDoc is the chunker section as rendered scalars.
type supervisorChunkerDoc struct {
	binary, model, port, deviceMode, device, runtimeLibDir, args string
	extraLines                                                   []string
}

// render writes the document in schema order, then extraLines. A section
// with nothing in it is left out.
func (d supervisorDoc) render() []byte {
	var b strings.Builder
	line := func(indent, key, value string) {
		if value != "" {
			fmt.Fprintf(&b, "%s%s: %s\n", indent, key, value)
		}
	}
	section := func(name string, extra []string, values ...string) bool {
		for _, v := range values {
			if v != "" {
				b.WriteString(name + ":\n")
				return true
			}
		}
		if len(extra) > 0 {
			b.WriteString(name + ":\n")
			return true
		}
		return false
	}
	if section(supYAMLServe, nil, d.stateDir, d.mcpPort) {
		line(supYAMLIndent, supYAMLStateDir, d.stateDir)
		line(supYAMLIndent, supYAMLMCPPort, d.mcpPort)
	}
	e := d.embedder
	if section(supYAMLEmbedder, e.extraLines, e.binary, e.model, e.modelID, e.port, e.device, e.runtimeLibDir, e.args) {
		line(supYAMLIndent, supYAMLBinary, e.binary)
		line(supYAMLIndent, supYAMLModel, e.model)
		line(supYAMLIndent, supYAMLModelID, e.modelID)
		line(supYAMLIndent, supYAMLPort, e.port)
		line(supYAMLIndent, supYAMLDevice, e.device)
		line(supYAMLIndent, supYAMLRuntimeLibDir, e.runtimeLibDir)
		line(supYAMLIndent, supYAMLArgs, e.args)
		for _, l := range e.extraLines {
			b.WriteString(supYAMLIndent + l + "\n")
		}
	}
	c := d.chunker
	if section(supYAMLChunker, c.extraLines, c.binary, c.model, c.port, c.deviceMode, c.device, c.runtimeLibDir, c.args) {
		line(supYAMLIndent, supYAMLBinary, c.binary)
		line(supYAMLIndent, supYAMLModel, c.model)
		line(supYAMLIndent, supYAMLPort, c.port)
		line(supYAMLIndent, supYAMLDeviceMode, c.deviceMode)
		line(supYAMLIndent, supYAMLDevice, c.device)
		line(supYAMLIndent, supYAMLRuntimeLibDir, c.runtimeLibDir)
		line(supYAMLIndent, supYAMLArgs, c.args)
		for _, l := range c.extraLines {
			b.WriteString(supYAMLIndent + l + "\n")
		}
	}
	line("", supYAMLReadinessBound, d.readinessBound)
	line("", supYAMLHeartbeatInterval, d.heartbeatInterval)
	line("", supYAMLHeartbeatStaleness, d.heartbeatStaleness)
	line("", supYAMLLogDir, d.logDir)
	for _, l := range d.extraLines {
		b.WriteString(l + "\n")
	}
	return []byte(b.String())
}

// withSidecars returns d with its embedder and chunker sections rendered
// from e and c. A zero field is left out; a nil Args is left out and an
// empty non-nil Args is written as an empty list.
func (d supervisorDoc) withSidecars(e config.SupervisorEmbedderConfig, c config.SupervisorChunkerConfig) supervisorDoc {
	d.embedder = supervisorEmbedderDoc{
		binary:        quoteYAMLIfSet(e.Binary),
		model:         quoteYAMLIfSet(e.Model),
		modelID:       quoteYAMLIfSet(e.ModelID),
		port:          portIfSet(e.Port),
		device:        quoteYAMLIfSet(e.Device),
		runtimeLibDir: quoteYAMLIfSet(e.RuntimeLibDir),
		args:          yamlListIfSet(e.Args),
	}
	d.chunker = supervisorChunkerDoc{
		binary:        quoteYAMLIfSet(c.Binary),
		model:         quoteYAMLIfSet(c.Model),
		port:          portIfSet(c.Port),
		deviceMode:    quoteYAMLIfSet(string(c.DeviceMode)),
		device:        quoteYAMLIfSet(c.Device),
		runtimeLibDir: quoteYAMLIfSet(c.RuntimeLibDir),
		args:          yamlListIfSet(c.Args),
	}
	return d
}

// supervisorConfigDoc returns variant v's file content and records in f
// what it wrote. root is the fixture's test-owned root; a runtime_lib_dir
// stand-in goes in a separate tb.TempDir().
func supervisorConfigDoc(tb testing.TB, v SupervisorConfigVariant, root string, o supervisorConfigOptions, f *SupervisorConfigFixture) ([]byte, error) {
	tb.Helper()
	stateDir := filepath.Join(root, SupervisorFixtureStateDirName)
	if o.stateDir != "" {
		stateDir = o.stateDir
	}
	logDir := filepath.Join(root, SupervisorFixtureLogDirName)
	port := SupervisorFixtureMCPPort
	if o.mcpPort != 0 {
		port = o.mcpPort
	}
	sentinel := supervisorSentinelPrefix + v.String()
	sentinelDir := quoteYAML(filepath.Join(root, sentinel))
	interval := SupervisorFixtureHeartbeatInterval

	// The sidecar sections. required holds the required keys only;
	// minimal adds the fixture ports; full sets every key.
	requiredEmbedder := config.SupervisorEmbedderConfig{
		Binary:  filepath.Join(root, SupervisorFixtureEmbedderBinaryName),
		Model:   filepath.Join(root, SupervisorFixtureEmbedderModelName),
		ModelID: SupervisorFixtureModelID,
	}
	requiredChunker := config.SupervisorChunkerConfig{
		Binary: filepath.Join(root, SupervisorFixtureChunkerBinaryName),
		Model:  filepath.Join(root, SupervisorFixtureChunkerModelName),
	}
	if o.sidecarBinary != "" {
		requiredEmbedder.Binary, requiredChunker.Binary = o.sidecarBinary, o.sidecarBinary
	}
	minimalEmbedder, minimalChunker := requiredEmbedder, requiredChunker
	minimalEmbedder.Port, minimalChunker.Port = o.embedderPort, o.chunkerPort
	minimalChunker.DeviceMode = o.chunkerDeviceMode
	minimalChunker.Device = o.chunkerDevice
	minimalChunker.RuntimeLibDir = o.chunkerRuntimeLibDir
	minimalChunker.Args = o.chunkerArgs
	readinessBound := SupervisorFixtureReadinessBound
	optionalBound := ""
	if o.readinessBound != 0 {
		readinessBound = o.readinessBound
		optionalBound = o.readinessBound.String()
	}
	fullEmbedder, fullChunker := minimalEmbedder, minimalChunker
	fullEmbedder.Device = SupervisorFixtureGPUDevice
	fullEmbedder.RuntimeLibDir = filepath.Join(root, SupervisorFixtureRuntimeLibDirName)
	fullEmbedder.Args = []string{SupervisorFixtureEmbedderArg}
	if fullChunker.Args == nil {
		fullChunker.Args = []string{SupervisorFixtureChunkerArg}
	}

	full := supervisorDoc{
		stateDir:           quoteYAML(stateDir),
		mcpPort:            strconv.Itoa(port),
		readinessBound:     readinessBound.String(),
		heartbeatInterval:  interval.String(),
		heartbeatStaleness: SupervisorFixtureHeartbeatStaleness.String(),
		logDir:             quoteYAML(logDir),
	}.withSidecars(fullEmbedder, fullChunker)

	// accept records and renders a full-based accepted variant: d with
	// serve port p and sidecars e and c.
	accept := func(d supervisorDoc, p int, e config.SupervisorEmbedderConfig, c config.SupervisorChunkerConfig) []byte {
		f.StateDir, f.LogDir, f.MCPPort = stateDir, logDir, p
		f.Embedder, f.Chunker = e, c
		d = d.withSidecars(e, c)
		d.mcpPort = strconv.Itoa(p)
		return d.render()
	}
	// refuse plants the sentinel as log_dir and records it.
	refuse := func(d supervisorDoc) []byte {
		f.Sentinel = sentinel
		d.logDir = sentinelDir
		return d.render()
	}
	// plant records a sentinel the variant wrote somewhere other than
	// log_dir.
	plant := func(d supervisorDoc) []byte {
		f.Sentinel = sentinel
		return d.render()
	}
	// relative is a relative path holding the sentinel.
	relative := quoteYAML(filepath.Join(sentinel, SupervisorFixtureStateDirName))
	// libcudaDir lays out a runtime_lib_dir stand-in named by the
	// sentinel, outside the fixture root.
	libcudaDir := func(layout RuntimeLibDirLayout) string {
		return writeRuntimeLibDir(tb, filepath.Join(tb.TempDir(), sentinel), layout)
	}
	// optionalPort is the port line for variants that write none unless
	// WithSupervisorMCPPort asks.
	optionalPort := ""
	if o.mcpPort != 0 {
		optionalPort = strconv.Itoa(o.mcpPort)
	}

	switch v {
	case SupervisorVariantFull:
		return accept(full, port, fullEmbedder, fullChunker), nil
	case SupervisorVariantPortLowest:
		return accept(full, SupervisorFixturePortLowest, fullEmbedder, fullChunker), nil
	case SupervisorVariantPortHighest:
		return accept(full, SupervisorFixturePortHighest, fullEmbedder, fullChunker), nil
	case SupervisorVariantStalenessJustAbove:
		d := full
		d.heartbeatStaleness = (interval + time.Nanosecond).String()
		return accept(d, port, fullEmbedder, fullChunker), nil
	case SupervisorVariantMIGDevice:
		e := fullEmbedder
		e.Device = SupervisorFixtureMIGDevice
		return accept(full, port, e, fullChunker), nil
	case SupervisorVariantRuntimeLibDirSubdir:
		e := fullEmbedder
		e.RuntimeLibDir = WriteRuntimeLibDir(tb, RuntimeLibDirLibcudaInSubdir)
		return accept(full, port, e, fullChunker), nil
	case SupervisorVariantRuntimeLibDirOtherLibs:
		e := fullEmbedder
		e.RuntimeLibDir = WriteRuntimeLibDir(tb, RuntimeLibDirOtherLibsOnly)
		return accept(full, port, e, fullChunker), nil
	case SupervisorVariantEmptyArgs:
		e, c := fullEmbedder, fullChunker
		e.Args, c.Args = []string{}, []string{}
		d := full.withSidecars(e, c)
		// An empty list decodes to no arguments.
		e.Args, c.Args = nil, nil
		f.StateDir, f.LogDir, f.MCPPort = stateDir, logDir, port
		f.Embedder, f.Chunker = e, c
		return d.render(), nil
	case SupervisorVariantModelIDPadded:
		e := fullEmbedder
		e.ModelID = supModelIDPadding + SupervisorFixtureModelID + supModelIDPadding
		d := full.withSidecars(e, fullChunker)
		// The loader trims the whitespace.
		e.ModelID = SupervisorFixtureModelID
		f.StateDir, f.LogDir, f.MCPPort = stateDir, logDir, port
		f.Embedder, f.Chunker = e, fullChunker
		return d.render(), nil
	case SupervisorVariantMinimal:
		f.StateDir, f.MCPPort = stateDir, o.mcpPort
		f.Embedder, f.Chunker = minimalEmbedder, minimalChunker
		return supervisorDoc{stateDir: quoteYAML(stateDir), mcpPort: optionalPort, readinessBound: optionalBound}.withSidecars(minimalEmbedder, minimalChunker).render(), nil
	case SupervisorVariantIntervalOnly:
		f.StateDir, f.MCPPort = stateDir, o.mcpPort
		f.Embedder, f.Chunker = minimalEmbedder, minimalChunker
		return supervisorDoc{stateDir: quoteYAML(stateDir), mcpPort: optionalPort, readinessBound: optionalBound, heartbeatInterval: interval.String()}.withSidecars(minimalEmbedder, minimalChunker).render(), nil
	case SupervisorVariantRequiredOnly:
		f.Embedder, f.Chunker = requiredEmbedder, requiredChunker
		return supervisorDoc{}.withSidecars(requiredEmbedder, requiredChunker).render(), nil
	case SupervisorVariantTemplateFilled:
		f.Embedder, f.Chunker = requiredEmbedder, requiredChunker
		return fillSupervisorTemplate(deploy.SupervisorConfigTemplate(), map[string]string{
			supYAMLEmbedder + "." + supYAMLBinary:  quoteYAML(requiredEmbedder.Binary),
			supYAMLEmbedder + "." + supYAMLModel:   quoteYAML(requiredEmbedder.Model),
			supYAMLEmbedder + "." + supYAMLModelID: quoteYAML(requiredEmbedder.ModelID),
			supYAMLChunker + "." + supYAMLBinary:   quoteYAML(requiredChunker.Binary),
			supYAMLChunker + "." + supYAMLModel:    quoteYAML(requiredChunker.Model),
		})

	case SupervisorVariantNoKeys:
		return []byte(supYAMLNoKeysComment + "\n"), nil
	case SupervisorVariantEmptyFile:
		return []byte{}, nil
	case SupervisorVariantTemplate:
		return deploy.SupervisorConfigTemplate(), nil
	case SupervisorVariantServeOnly:
		d := full
		d.embedder, d.chunker = supervisorEmbedderDoc{}, supervisorChunkerDoc{}
		f.StateDir, f.LogDir, f.MCPPort = stateDir, filepath.Join(root, sentinel), port
		return refuse(d), nil

	case SupervisorVariantUnparsable:
		d := full
		d.heartbeatInterval = `"` + sentinel
		return refuse(d), nil
	case SupervisorVariantUnknownKey:
		d := full
		d.extraLines = []string{sentinel + ": " + sentinel}
		return refuse(d), nil
	case SupervisorVariantWrongType:
		d := full
		d.readinessBound = "[" + sentinel + "]"
		return refuse(d), nil
	case SupervisorVariantEmptyValue:
		d := full
		d.heartbeatInterval = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantRelativePath:
		d := full
		f.Sentinel = sentinel
		d.logDir = quoteYAML(filepath.Join(sentinel, SupervisorFixtureLogDirName))
		return d.render(), nil
	case SupervisorVariantPortZero:
		d := full
		d.mcpPort = "0"
		return refuse(d), nil
	case SupervisorVariantPortAboveRange:
		d := full
		d.mcpPort = strconv.Itoa(SupervisorFixturePortAboveRange)
		return refuse(d), nil
	case SupervisorVariantMalformedDuration:
		d := full
		d.readinessBound = sentinel
		return refuse(d), nil
	case SupervisorVariantNonPositiveDuration:
		d := full
		d.readinessBound = time.Duration(0).String()
		return refuse(d), nil
	case SupervisorVariantStalenessEqualsInterval:
		d := full
		d.heartbeatStaleness = interval.String()
		return refuse(d), nil
	case SupervisorVariantStalenessBelowInterval:
		d := full
		d.heartbeatStaleness = (interval - time.Nanosecond).String()
		return refuse(d), nil
	case SupervisorVariantDuplicateKey:
		d := full
		d.extraLines = []string{supYAMLLogDir + ": " + sentinelDir}
		return plant(d), nil
	case SupervisorVariantSecondDocument:
		d := full
		d.extraLines = []string{supYAMLDocumentSeparator, supYAMLLogDir + ": " + sentinelDir}
		return plant(d), nil
	case SupervisorVariantDottedKey:
		d := full
		d.extraLines = []string{supYAMLServe + "." + supYAMLMCPPort + ": " + strconv.Itoa(port)}
		return refuse(d), nil
	case SupervisorVariantNonIntegerPort:
		d := full
		d.mcpPort = sentinel
		return refuse(d), nil
	case SupervisorVariantRootNotMapping:
		f.Sentinel = sentinel
		return []byte("- " + sentinel + "\n"), nil
	case SupervisorVariantSeveralProblems:
		d := full
		d.mcpPort = "0"
		d.readinessBound = sentinel
		d.extraLines = []string{sentinel + ": " + sentinel}
		return refuse(d), nil

	case SupervisorVariantModelIDAbsolute:
		d := full
		d.embedder.modelID = quoteYAML(supModelIDAbsolutePrefix + sentinel)
		return plant(d), nil
	case SupervisorVariantModelIDRelative:
		d := full
		d.embedder.modelID = quoteYAML(supModelIDRelativePrefix + sentinel)
		return plant(d), nil
	case SupervisorVariantModelIDHome:
		d := full
		d.embedder.modelID = quoteYAML(supModelIDHomePrefix + sentinel)
		return plant(d), nil
	case SupervisorVariantModelIDAbsolutePadded:
		d := full
		d.embedder.modelID = quoteYAML(supModelIDPadding + supModelIDAbsolutePrefix + sentinel)
		return plant(d), nil
	case SupervisorVariantDeviceMalformed:
		d := full
		d.embedder.device = quoteYAML(sentinel)
		return plant(d), nil
	case SupervisorVariantDeviceTrailingText:
		d := full
		d.embedder.device = quoteYAML(SupervisorFixtureGPUDevice + sentinel)
		return plant(d), nil
	case SupervisorVariantSidecarPortsEqual:
		d := full
		d.chunker.port = d.embedder.port
		return refuse(d), nil
	case SupervisorVariantEmbedderPortIsServe:
		d := full
		d.embedder.port = strconv.Itoa(port)
		return refuse(d), nil
	case SupervisorVariantChunkerPortIsServe:
		d := full
		d.chunker.port = strconv.Itoa(port)
		return refuse(d), nil
	case SupervisorVariantServePortDefaultClash:
		d := full
		d.mcpPort = ""
		d.embedder.port = strconv.Itoa(config.DefaultMCPPort)
		return refuse(d), nil
	case SupervisorVariantChunkerPortAboveRange:
		d := full
		d.chunker.port = strconv.Itoa(SupervisorFixturePortAboveRange)
		return refuse(d), nil
	case SupervisorVariantRuntimeLibDirLibcuda:
		d := full
		d.embedder.runtimeLibDir = quoteYAML(libcudaDir(RuntimeLibDirLibcudaBare))
		return plant(d), nil
	case SupervisorVariantRuntimeLibDirLibcudaVersioned:
		d := full
		d.embedder.runtimeLibDir = quoteYAML(libcudaDir(RuntimeLibDirLibcudaVersioned))
		return plant(d), nil
	case SupervisorVariantSeveralSidecarProblems:
		d := full
		d.embedder.modelID = quoteYAML(supModelIDAbsolutePrefix + sentinel)
		d.embedder.device = quoteYAML(sentinel)
		d.chunker.port = d.embedder.port
		d.embedder.runtimeLibDir = quoteYAML(libcudaDir(RuntimeLibDirLibcudaBare))
		return plant(d), nil

	case SupervisorVariantChunkerDeviceMalformed:
		d := full
		d.chunker.deviceMode = quoteYAML(string(config.ChunkerDeviceModeDedicated))
		d.chunker.device = quoteYAML(sentinel)
		return plant(d), nil
	case SupervisorVariantChunkerDeviceModeUnknown:
		d := full
		d.chunker.deviceMode = quoteYAML(sentinel)
		return plant(d), nil
	case SupervisorVariantChunkerDeviceWithoutDedicated:
		d := full
		d.chunker.device = quoteYAML(SupervisorFixtureChunkerDevice)
		return refuse(d), nil
	case SupervisorVariantChunkerDeviceIsEmbedderDevice:
		d := full
		d.embedder.device = quoteYAML(SupervisorFixtureMIGDevice)
		d.chunker.deviceMode = quoteYAML(string(config.ChunkerDeviceModeDedicated))
		d.chunker.device = quoteYAML(supervisorfake.ListedFixtureMIGDevice)
		return refuse(d), nil
	case SupervisorVariantChunkerArgsDeviceFlag:
		d := full
		d.chunker.deviceMode = quoteYAML(string(config.ChunkerDeviceModeDedicated))
		d.chunker.args = yamlList([]string{SupervisorFixtureChunkerArg, config.ChunkerGPULayersFlag, sentinel})
		return plant(d), nil
	case SupervisorVariantChunkerRuntimeLibDirLibcuda:
		d := full
		d.chunker.runtimeLibDir = quoteYAML(libcudaDir(RuntimeLibDirLibcudaBare))
		return plant(d), nil
	case SupervisorVariantSeveralChunkerProblems:
		d := full
		d.chunker.device = quoteYAML(sentinel)
		d.chunker.deviceMode = quoteYAML(sentinel)
		d.chunker.port = d.embedder.port
		d.chunker.runtimeLibDir = quoteYAML(libcudaDir(RuntimeLibDirLibcudaBare))
		return plant(d), nil

	case SupervisorVariantEmbedderBinaryMissing:
		d := full
		d.embedder.binary = ""
		return refuse(d), nil
	case SupervisorVariantEmbedderModelMissing:
		d := full
		d.embedder.model = ""
		return refuse(d), nil
	case SupervisorVariantModelIDMissing:
		d := full
		d.embedder.modelID = ""
		return refuse(d), nil
	case SupervisorVariantChunkerBinaryMissing:
		d := full
		d.chunker.binary = ""
		return refuse(d), nil
	case SupervisorVariantChunkerModelMissing:
		d := full
		d.chunker.model = ""
		return refuse(d), nil
	case SupervisorVariantEmbedderBinaryEmpty:
		d := full
		d.embedder.binary = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantEmbedderModelEmpty:
		d := full
		d.embedder.model = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantModelIDEmpty:
		d := full
		d.embedder.modelID = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantChunkerBinaryEmpty:
		d := full
		d.chunker.binary = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantChunkerModelEmpty:
		d := full
		d.chunker.model = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantEmbedderBinaryRelative:
		d := full
		d.embedder.binary = relative
		return plant(d), nil
	case SupervisorVariantEmbedderModelRelative:
		d := full
		d.embedder.model = relative
		return plant(d), nil
	case SupervisorVariantRuntimeLibDirRelative:
		d := full
		d.embedder.runtimeLibDir = relative
		return plant(d), nil
	case SupervisorVariantChunkerBinaryRelative:
		d := full
		d.chunker.binary = relative
		return plant(d), nil
	case SupervisorVariantChunkerModelRelative:
		d := full
		d.chunker.model = relative
		return plant(d), nil
	case SupervisorVariantEmbedderUnknownKey:
		d := full
		d.embedder.extraLines = []string{sentinel + ": " + sentinel}
		return plant(d), nil
	case SupervisorVariantChunkerUnknownKey:
		d := full
		d.chunker.extraLines = []string{sentinel + ": " + sentinel}
		return plant(d), nil
	case SupervisorVariantArgsScalar:
		d := full
		d.embedder.args = quoteYAML(sentinel)
		return plant(d), nil
	case SupervisorVariantArgsEmptyItem:
		d := full
		d.chunker.args = yamlList([]string{sentinel, ""})
		return plant(d), nil
	}
	return nil, fmt.Errorf("unknown supervisor config variant %s", v)
}

// fillSupervisorTemplate fills the template's empty section keys. fills
// maps "section.key" to the rendered value; each must name a key the
// template holds, live and empty, inside that section, or an error says
// the template no longer has the shape the filled variant assumes.
// Everything else is kept byte for byte.
func fillSupervisorTemplate(tmpl []byte, fills map[string]string) ([]byte, error) {
	lines := strings.SplitAfter(string(tmpl), "\n")
	used := map[string]bool{}
	section := ""
	for i, l := range lines {
		body := strings.TrimRight(l, "\n")
		if body == "" || strings.HasPrefix(strings.TrimSpace(body), "#") {
			continue
		}
		if !strings.HasPrefix(body, " ") {
			section, _, _ = strings.Cut(body, ":")
			continue
		}
		key, rest, ok := strings.Cut(strings.TrimSpace(body), ":")
		name := section + "." + key
		value, want := fills[name]
		if !ok || !want || strings.TrimSpace(rest) != "" {
			continue
		}
		lines[i] = strings.TrimSuffix(body, rest) + " " + value + strings.TrimPrefix(l, body)
		used[name] = true
	}
	for name := range fills {
		if !used[name] {
			return nil, fmt.Errorf("deploy template has no empty %s to fill", name)
		}
	}
	return []byte(strings.Join(lines, "")), nil
}

// quoteYAMLIfSet is quoteYAML(s), or "" (left out) when s is "".
func quoteYAMLIfSet(s string) string {
	if s == "" {
		return ""
	}
	return quoteYAML(s)
}

// portIfSet renders port, or "" (left out) when it is 0.
func portIfSet(port int) string {
	if port == 0 {
		return ""
	}
	return strconv.Itoa(port)
}

// yamlListIfSet is yamlList(items), or "" (left out) when items is nil.
func yamlListIfSet(items []string) string {
	if items == nil {
		return ""
	}
	return yamlList(items)
}

// yamlList renders items as a YAML flow sequence of quoted scalars.
func yamlList(items []string) string {
	quoted := make([]string, len(items))
	for i, s := range items {
		quoted[i] = quoteYAML(s)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// quoteYAML renders s as a YAML double-quoted scalar. Go's quoting is a
// subset YAML accepts for the ASCII paths written here.
func quoteYAML(s string) string {
	return strconv.Quote(s)
}

// harnessConfigHomeName is HarnessConfigHome's directory under the
// testkit stable root.
const harnessConfigHomeName = "harness-config-home"

// harnessConfigHomePerm makes the harness config home read-only, so a
// harness subprocess that tries to write a config there fails instead of
// leaving state for the next run.
const harnessConfigHomePerm os.FileMode = 0o555

var harnessConfigHomeOnce sync.Once

// HarnessConfigHome returns the config home every harness subprocess
// sees as XDG_CONFIG_HOME (sanitisedServeEnv). It is one stable, empty,
// read-only directory under the testkit stable root, shared by every
// test process: there is nothing in it to leak or race on, and no
// supervisor config under it, so the path helper resolves to a missing
// file rather than the developer's real one. The path is returned even if
// creating the directory failed; the pin must hold regardless.
func HarnessConfigHome() string {
	dir := filepath.Join(stableCacheBase, stableRootName, harnessConfigHomeName)
	harnessConfigHomeOnce.Do(func() {
		if _, err := StableBuildDir(harnessConfigHomeName); err == nil {
			_ = os.Chmod(dir, harnessConfigHomePerm)
		}
	})
	return dir
}

// harnessDataHomeName is HarnessDataHome's directory under the testkit
// stable root.
const harnessDataHomeName = "harness-data-home"

// harnessDataHomePerm makes the harness data home read-only, so a
// harness subprocess that falls back to the default state directory
// cannot create one there: the state-directory resolver fails instead of
// writing a database.
const harnessDataHomePerm os.FileMode = 0o555

var harnessDataHomeOnce sync.Once

// HarnessDataHome returns the data home every harness subprocess sees as
// XDG_DATA_HOME (sanitisedServeEnv), with RECALL_STATE_DIR stripped. A
// child that resolves the state directory without --state-dir (a
// rejected command run without the flag, whose invocation-log write then
// resolves the default) lands on HarnessDataHome()/recall, which cannot
// be created, so no child ever
// resolves or writes the developer's real ~/.local/share/recall. It is
// one stable, empty, read-only directory under the testkit stable root,
// like HarnessConfigHome. The path is returned even if creating the
// directory failed; the pin must hold regardless. A test that wants a
// default-resolved state directory passes RECALL_STATE_DIR or
// XDG_DATA_HOME through ServeOptions.Env (last-wins).
func HarnessDataHome() string {
	dir := filepath.Join(stableCacheBase, stableRootName, harnessDataHomeName)
	harnessDataHomeOnce.Do(func() {
		if _, err := StableBuildDir(harnessDataHomeName); err == nil {
			_ = os.Chmod(dir, harnessDataHomePerm)
		}
	})
	return dir
}
