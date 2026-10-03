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
//  7. path not absolute
//  8. port outside 1-65535 (including a port that is not an integer)
//  9. malformed duration
//  10. non-positive duration
//  11. heartbeat_staleness not greater than heartbeat_interval
//
// Classes 1-3 stop at the first one found. Class 11 is checked only when
// classes 1-10 found nothing. New classes are appended to the enum (their
// numeric value is not their rank) and placed in supervisorConfigPrecedence
// at their rank.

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
	SupervisorConfigPathNotAbsolute,
	SupervisorConfigPortOutOfRange,
	SupervisorConfigMalformedDuration,
	SupervisorConfigNonPositiveDuration,
	SupervisorConfigStalenessNotAboveInterval,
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
