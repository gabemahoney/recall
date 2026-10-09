package config

// Supervisor config validation classes and the fixed-form refusal line
// (SR-3.5).
//
// A missing or invalid supervisor.yaml starts no child. The supervisor
// writes exactly one line naming the file and the class of problem, and
// exits non-zero. The line never carries a configured value, a YAML
// fragment, a key name the operator typed or a parser message: only the
// file path and the class's fixed label.
//
// # One line for many problems
//
// A file with several problems yields the class that comes first in
// supervisorConfigPrecedence, whatever the problems' positions in the file:
//
//  1. file missing
//  2. file unreadable
//  3. unparsable YAML (including duplicate keys and a second document)
//  4. unknown key
//  5. wrong type (a section that is not a mapping, a value that is not a
//     scalar, a document root that is not a mapping)
//  6. empty value
//  7. required key missing (embedder.binary, embedder.model,
//     embedder.model_id, chunker.binary, chunker.model)
//  8. path not absolute
//  9. port outside 1-65535 (including a port that is not an integer)
//  10. malformed duration
//  11. non-positive duration
//  12. embedder.model_id is a local path (starts with /, . or ~)
//  13. embedder.device not a GPU or MIG UUID
//  14. chunker.device not a GPU or MIG UUID
//  15. chunker.device_mode not one of cpu, dedicated, shared
//  16. heartbeat_staleness not greater than heartbeat_interval
//  17. serve.mcp_port, embedder.port and chunker.port not distinct
//  18. chunker.device set while chunker.device_mode is not dedicated
//  19. chunker.device equals embedder.device (ignoring case): that is
//     shared mode
//  20. chunker.args holds a llama-server device flag chunker.device_mode
//     does not allow (chunkerdevice.go)
//  21. embedder.runtime_lib_dir directly holds a libcuda.so* entry
//  22. chunker.runtime_lib_dir directly holds a libcuda.so* entry
//
// Classes 1-3 stop at the first one found. Classes 1-15 are found by one
// walk of the document. Classes 16-22 compare resolved values or read the
// filesystem, so they are checked only when classes 1-15 found nothing, in
// rank order, stopping at the first. New classes are appended to the enum
// (their numeric value is not their rank) and placed in
// supervisorConfigPrecedence at their rank.

import "fmt"

// SupervisorConfigClass is one kind of supervisor config problem. The zero
// value is not a class.
type SupervisorConfigClass int

// Supervisor config problem classes. Values are stable identifiers, not
// ranks; see SupervisorConfigClasses for the precedence order.
const (
	SupervisorConfigFileMissing SupervisorConfigClass = iota + 1
	SupervisorConfigFileUnreadable
	SupervisorConfigUnparsable
	SupervisorConfigUnknownKey
	SupervisorConfigWrongType
	SupervisorConfigEmptyValue
	SupervisorConfigPathNotAbsolute
	SupervisorConfigPortOutOfRange
	SupervisorConfigMalformedDuration
	SupervisorConfigNonPositiveDuration
	SupervisorConfigStalenessNotAboveInterval
	SupervisorConfigRequiredKeyMissing
	SupervisorConfigPortsNotDistinct
	SupervisorConfigModelIDLocalPath
	SupervisorConfigDeviceMalformed
	SupervisorConfigRuntimeLibDirHoldsLibcuda
	SupervisorConfigChunkerDeviceMalformed
	SupervisorConfigChunkerDeviceModeUnknown
	SupervisorConfigChunkerDeviceWithoutDedicated
	SupervisorConfigChunkerDeviceIsEmbedderDevice
	SupervisorConfigChunkerArgsDeviceFlag
	SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda
)

// supervisorConfigLabels holds each class's fixed, value-free label.
var supervisorConfigLabels = map[SupervisorConfigClass]string{
	SupervisorConfigFileMissing:               "file missing",
	SupervisorConfigFileUnreadable:            "file unreadable",
	SupervisorConfigUnparsable:                "not parsable as YAML",
	SupervisorConfigUnknownKey:                "unknown key",
	SupervisorConfigWrongType:                 "value of the wrong type",
	SupervisorConfigEmptyValue:                "empty value",
	SupervisorConfigPathNotAbsolute:           "path not absolute",
	SupervisorConfigPortOutOfRange:            "port outside 1-65535",
	SupervisorConfigMalformedDuration:         "malformed duration",
	SupervisorConfigNonPositiveDuration:       "duration not positive",
	SupervisorConfigStalenessNotAboveInterval: "heartbeat_staleness not greater than heartbeat_interval",
	SupervisorConfigRequiredKeyMissing:        "required key missing",
	SupervisorConfigPortsNotDistinct:          "serve.mcp_port, embedder.port and chunker.port not distinct",
	SupervisorConfigModelIDLocalPath:          "embedder.model_id is a local path, not a hub model ID",
	SupervisorConfigDeviceMalformed:           "embedder.device not a GPU or MIG UUID",
	SupervisorConfigRuntimeLibDirHoldsLibcuda: "embedder.runtime_lib_dir directly holds a libcuda.so* entry",

	SupervisorConfigChunkerDeviceMalformed:           "chunker.device not a GPU or MIG UUID",
	SupervisorConfigChunkerDeviceModeUnknown:         "chunker.device_mode not one of cpu, dedicated, shared",
	SupervisorConfigChunkerDeviceWithoutDedicated:    "chunker.device set without chunker.device_mode dedicated",
	SupervisorConfigChunkerDeviceIsEmbedderDevice:    "chunker.device equals embedder.device; sharing the embedder's device is chunker.device_mode shared",
	SupervisorConfigChunkerArgsDeviceFlag:            "chunker.args holds a device flag chunker.device_mode does not allow",
	SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda: "chunker.runtime_lib_dir directly holds a libcuda.so* entry",
}

// supervisorConfigPrecedence ranks the classes: when a file has several
// problems, the first class here that applies is reported.
var supervisorConfigPrecedence = []SupervisorConfigClass{
	SupervisorConfigFileMissing,
	SupervisorConfigFileUnreadable,
	SupervisorConfigUnparsable,
	SupervisorConfigUnknownKey,
	SupervisorConfigWrongType,
	SupervisorConfigEmptyValue,
	SupervisorConfigRequiredKeyMissing,
	SupervisorConfigPathNotAbsolute,
	SupervisorConfigPortOutOfRange,
	SupervisorConfigMalformedDuration,
	SupervisorConfigNonPositiveDuration,
	SupervisorConfigModelIDLocalPath,
	SupervisorConfigDeviceMalformed,
	SupervisorConfigChunkerDeviceMalformed,
	SupervisorConfigChunkerDeviceModeUnknown,
	SupervisorConfigStalenessNotAboveInterval,
	SupervisorConfigPortsNotDistinct,
	SupervisorConfigChunkerDeviceWithoutDedicated,
	SupervisorConfigChunkerDeviceIsEmbedderDevice,
	SupervisorConfigChunkerArgsDeviceFlag,
	SupervisorConfigRuntimeLibDirHoldsLibcuda,
	SupervisorConfigChunkerRuntimeLibDirHoldsLibcuda,
}

// SupervisorConfigClasses returns every class in precedence order.
func SupervisorConfigClasses() []SupervisorConfigClass {
	return append([]SupervisorConfigClass(nil), supervisorConfigPrecedence...)
}

// String returns the class's fixed label.
func (c SupervisorConfigClass) String() string {
	if label, ok := supervisorConfigLabels[c]; ok {
		return label
	}
	return fmt.Sprintf("unknown problem class %d", int(c))
}

// SupervisorConfigRefusal formats the single refusal line for a supervisor
// config problem, without a trailing newline:
//
//	supervisor config "<path>" refused: <label>
//
// The path is Go-quoted so the line stays one line whatever the path holds.
func SupervisorConfigRefusal(path string, class SupervisorConfigClass) string {
	return fmt.Sprintf("supervisor config %q refused: %s", path, class)
}

// SupervisorConfigError is a supervisor config validation failure. Its
// Error() is the refusal line.
type SupervisorConfigError struct {
	// Path is the config file's path.
	Path string

	// Class is the problem found, by precedence.
	Class SupervisorConfigClass
}

// Error returns the fixed-form refusal line.
func (e *SupervisorConfigError) Error() string {
	return SupervisorConfigRefusal(e.Path, e.Class)
}

// firstSupervisorConfigClass returns the highest-precedence class present
// in found.
func firstSupervisorConfigClass(found map[SupervisorConfigClass]bool) (SupervisorConfigClass, bool) {
	for _, c := range supervisorConfigPrecedence {
		if found[c] {
			return c, true
		}
	}
	return 0, false
}
