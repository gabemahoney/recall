package config

// connectors.yaml problem kinds, the typed error and its one formatter
// (SR-3.2, SR-3.4, SR-1.1).
//
// An invalid connectors.yaml, or a missing one while the database holds
// instance data, is reported by one *ConnectorsConfigError. Its text,
// built by FormatConnectorsConfigError, is what serve's stderr, the CLI
// refusal and status all show, so the three always agree.
//
// The text names the file, the problem kind and, where one applies, the
// schema key (for example instances[1].name) and the 1-based line. It
// never carries a value from the file: no configured value, no key name
// the operator typed, no YAML fragment and no parser message. The one
// name it may carry is an instance name taken from the database for a
// name-permanence problem, because that name does not come from the
// file.
//
// # One problem for many
//
// A file with several problems reports the kind that comes first in
// connectorsConfigPrecedence; among problems of that kind, the first in
// document order: the lowest line, then the lowest column, then the
// first found. A problem with no known line comes after every problem
// with one. An absent required key is placed at its entry's position.
// Unreadable and unparsable files stop at that kind. The
// cross-value checks (cycle against its minimum, budget against cycle,
// then each slack entry's thread_reread_window against its
// thread_horizon) run only when the walk found nothing, and the
// name-permanence check
// only on an otherwise valid file. The bound of cycle_interval by
// visibility.yaml's membership_max_age is not a connectors.yaml problem:
// it is the cross-file rule (ConfigPairError). New kinds are
// appended to the enum (their numeric value is not their rank) and
// placed in connectorsConfigPrecedence at their rank.

import (
	"fmt"
	"strings"
	"time"
)

// ConnectorsConfigProblem is one kind of connectors.yaml problem. The
// zero value is not a kind.
type ConnectorsConfigProblem int

// connectors.yaml problem kinds. Values are stable identifiers, not
// ranks; see ConnectorsConfigProblems for the precedence order.
const (
	// ConnectorsConfigFileUnreadable: the file exists but cannot be
	// read (for example a directory, or no read permission).
	ConnectorsConfigFileUnreadable ConnectorsConfigProblem = iota + 1
	// ConnectorsConfigUnparsable: not one YAML document, or a mapping
	// with a duplicate key.
	ConnectorsConfigUnparsable
	// ConnectorsConfigUnknownKey: a key the schema does not list, at
	// any level.
	ConnectorsConfigUnknownKey
	// ConnectorsConfigWrongType: a root that is not a mapping,
	// instances that is not a list, an entry that is not a mapping, a
	// value that is not a scalar, or enabled that is not a boolean.
	ConnectorsConfigWrongType
	// ConnectorsConfigEmptyValue: an optional key present with no value.
	ConnectorsConfigEmptyValue
	// ConnectorsConfigRequiredKeyMissing: an instance's name, kind,
	// (for jsonl) path or (for slack) token_key is absent or empty.
	ConnectorsConfigRequiredKeyMissing
	// ConnectorsConfigUnknownKind: an instance kind other than jsonl and
	// slack.
	ConnectorsConfigUnknownKind
	// ConnectorsConfigPathNotAbsolute: a jsonl path that is relative.
	ConnectorsConfigPathNotAbsolute
	// ConnectorsConfigMalformedName: an instance name outside the
	// SR-1.1 rule (internal/ident).
	ConnectorsConfigMalformedName
	// ConnectorsConfigReservedName: the reserved instance name.
	ConnectorsConfigReservedName
	// ConnectorsConfigDuplicateName: two instances with one name.
	ConnectorsConfigDuplicateName
	// ConnectorsConfigMalformedDuration: a duration that is not a Go
	// duration string.
	ConnectorsConfigMalformedDuration
	// ConnectorsConfigNonPositiveDuration: a duration zero or below.
	ConnectorsConfigNonPositiveDuration
	// ConnectorsConfigCycleBelowMinimum: cycle_interval below
	// MinConnectorCycleInterval.
	ConnectorsConfigCycleBelowMinimum
	// ConnectorsConfigBudgetNotBelowCycle: backfill_budget not less
	// than the effective cycle_interval.
	ConnectorsConfigBudgetNotBelowCycle
	// ConnectorsConfigMissingWithInstanceData: no file while the
	// database holds instance data (SR-1.1, SR-3.1).
	ConnectorsConfigMissingWithInstanceData
	// ConnectorsConfigInstanceOmitted: the file has no entry for an
	// instance that holds instance data (SR-1.1).
	ConnectorsConfigInstanceOmitted
	// ConnectorsConfigMalformedChannelID: a slack channels entry that is
	// not a well-formed native conversation ID
	// (ident.ValidateComposableNative).
	ConnectorsConfigMalformedChannelID
	// ConnectorsConfigMalformedTokenKey: a slack token_key that is not a
	// valid secrets-file key name (ValidSecretsKey).
	ConnectorsConfigMalformedTokenKey
	// ConnectorsConfigTokenKeyIsAdminKey: a slack token_key naming the
	// admin secret's key (AdminSecretKey).
	ConnectorsConfigTokenKeyIsAdminKey
	// ConnectorsConfigRereadWindowOverHorizon: a slack
	// thread_reread_window longer than the effective thread_horizon.
	ConnectorsConfigRereadWindowOverHorizon
	// ConnectorsConfigMalformedUserID: a slack dm_bots_add or
	// dm_bots_only entry that is not a well-formed native user ID
	// (ident.ValidateComposableNative).
	ConnectorsConfigMalformedUserID
)

// connectorsProblemInfo is a kind's stable code and fixed label.
type connectorsProblemInfo struct {
	code  string
	label string
}

var connectorsProblemInfos = map[ConnectorsConfigProblem]connectorsProblemInfo{
	ConnectorsConfigFileUnreadable:          {"file_unreadable", "file unreadable"},
	ConnectorsConfigUnparsable:              {"unparsable", "not parsable as YAML"},
	ConnectorsConfigUnknownKey:              {"unknown_key", "unknown key"},
	ConnectorsConfigWrongType:               {"wrong_type", "value of the wrong type"},
	ConnectorsConfigEmptyValue:              {"empty_value", "empty value"},
	ConnectorsConfigRequiredKeyMissing:      {"required_key_missing", "required key missing or empty"},
	ConnectorsConfigUnknownKind:             {"unknown_kind", "unknown instance kind"},
	ConnectorsConfigPathNotAbsolute:         {"path_not_absolute", "path not absolute"},
	ConnectorsConfigMalformedName:           {"malformed_name", "malformed instance name"},
	ConnectorsConfigReservedName:            {"reserved_name", "reserved instance name"},
	ConnectorsConfigDuplicateName:           {"duplicate_name", "duplicate instance name"},
	ConnectorsConfigMalformedDuration:       {"malformed_duration", "malformed duration"},
	ConnectorsConfigNonPositiveDuration:     {"non_positive_duration", "duration not positive"},
	ConnectorsConfigCycleBelowMinimum:       {"cycle_below_minimum", "cycle_interval below " + shortDuration(MinConnectorCycleInterval)},
	ConnectorsConfigBudgetNotBelowCycle:     {"budget_not_below_cycle", "backfill_budget not less than cycle_interval"},
	ConnectorsConfigMissingWithInstanceData: {"missing_with_instance_data", "file missing while the database holds instance data"},
	ConnectorsConfigInstanceOmitted:         {"instance_omitted", "no entry for an instance that holds instance data"},
	ConnectorsConfigMalformedChannelID:      {"malformed_channel_id", "malformed conversation ID"},
	ConnectorsConfigMalformedTokenKey:       {"malformed_token_key", "token_key not a valid secrets-file key name"},
	ConnectorsConfigTokenKeyIsAdminKey:      {"token_key_is_admin_key", "token_key names the admin secret's key"},
	ConnectorsConfigRereadWindowOverHorizon: {"reread_window_over_horizon", "thread_reread_window longer than thread_horizon"},
	ConnectorsConfigMalformedUserID:         {"malformed_user_id", "malformed user ID"},
}

// connectorsConfigPrecedence ranks the kinds: when a file has several
// problems, the first kind here that applies is reported.
var connectorsConfigPrecedence = []ConnectorsConfigProblem{
	ConnectorsConfigFileUnreadable,
	ConnectorsConfigUnparsable,
	ConnectorsConfigUnknownKey,
	ConnectorsConfigWrongType,
	ConnectorsConfigEmptyValue,
	ConnectorsConfigRequiredKeyMissing,
	ConnectorsConfigUnknownKind,
	ConnectorsConfigPathNotAbsolute,
	ConnectorsConfigMalformedName,
	ConnectorsConfigReservedName,
	ConnectorsConfigDuplicateName,
	ConnectorsConfigMalformedChannelID,
	ConnectorsConfigMalformedUserID,
	ConnectorsConfigMalformedTokenKey,
	ConnectorsConfigTokenKeyIsAdminKey,
	ConnectorsConfigMalformedDuration,
	ConnectorsConfigNonPositiveDuration,
	ConnectorsConfigCycleBelowMinimum,
	ConnectorsConfigBudgetNotBelowCycle,
	ConnectorsConfigRereadWindowOverHorizon,
	ConnectorsConfigMissingWithInstanceData,
	ConnectorsConfigInstanceOmitted,
}

// ConnectorsConfigProblems returns every kind in precedence order.
func ConnectorsConfigProblems() []ConnectorsConfigProblem {
	return append([]ConnectorsConfigProblem(nil), connectorsConfigPrecedence...)
}

// String returns the kind's fixed label.
func (p ConnectorsConfigProblem) String() string {
	if info, ok := connectorsProblemInfos[p]; ok {
		return info.label
	}
	return fmt.Sprintf("unknown problem kind %d", int(p))
}

// Code returns the kind's stable snake_case identifier, for a
// machine-readable field (for example in status).
func (p ConnectorsConfigProblem) Code() string {
	if info, ok := connectorsProblemInfos[p]; ok {
		return info.code
	}
	return fmt.Sprintf("unknown_%d", int(p))
}

// Operator guidance on the name-permanence problems (SR-1.1).
const (
	connectorsMissingGuidance = "restore the file, and set enabled: false on an instance instead of removing it"
	connectorsOmittedGuidance = "set enabled: false on the instance instead of removing or renaming it"
)

// shortDuration formats d without trailing zero units: 15m, not 15m0s.
func shortDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

// ConnectorsConfigError is an invalid connectors.yaml, or a missing one
// while the database holds instance data. Its Error() is
// FormatConnectorsConfigError's text.
type ConnectorsConfigError struct {
	// Path is the file's path (ConnectorsConfigPath).
	Path string

	// Problem is the problem found, by precedence.
	Problem ConnectorsConfigProblem

	// Key is the schema key the problem is at, for example
	// "cycle_interval" or "instances[1].name" (0-based entry index),
	// or "instances[1]" for an unknown key inside an entry. Empty when
	// no schema key applies (an unknown key at the root, an unparsable
	// or unreadable file, a permanence problem). It is built from the
	// schema, never from a key the operator typed.
	Key string

	// Line is the 1-based line of the problem in the file, or 0 when
	// none applies or is known.
	Line int

	// Instance is, for a permanence problem, the first (bytewise) name
	// holding instance data that the file lacks. It comes from the
	// database, never from the file. Empty for every other kind.
	Instance string
}

// Error returns FormatConnectorsConfigError(e).
func (e *ConnectorsConfigError) Error() string {
	return FormatConnectorsConfigError(e)
}

// FormatConnectorsConfigError is the one formatter for a connectors.yaml
// problem, shared by serve's stderr, the CLI refusal and status. One
// line, no trailing newline:
//
//	connectors config "<path>" invalid: <label>[ (key <key>, line <n>)]
//	connectors config "<path>" invalid: <label> (instance "<name>"); <guidance>
//
// where the guidance, on a name-permanence problem only, tells the
// operator to set enabled: false instead of removing or renaming the
// instance.
//
// The path is Go-quoted so the line stays one line whatever it holds.
// No value from the file appears (see the file comment).
func FormatConnectorsConfigError(e *ConnectorsConfigError) string {
	var b strings.Builder
	fmt.Fprintf(&b, "connectors config %q invalid: %s", e.Path, e.Problem)
	var where []string
	if e.Key != "" {
		where = append(where, "key "+e.Key)
	}
	if e.Line > 0 {
		where = append(where, fmt.Sprintf("line %d", e.Line))
	}
	if e.Instance != "" {
		where = append(where, fmt.Sprintf("instance %q", e.Instance))
	}
	if len(where) > 0 {
		b.WriteString(" (" + strings.Join(where, ", ") + ")")
	}
	switch e.Problem {
	case ConnectorsConfigMissingWithInstanceData:
		b.WriteString("; " + connectorsMissingGuidance)
	case ConnectorsConfigInstanceOmitted:
		b.WriteString("; " + connectorsOmittedGuidance)
	}
	return b.String()
}

// connectorsFinding is one problem found while walking the file. line
// and column are 1-based; 0 means unknown. The column only orders
// findings and is never shown.
type connectorsFinding struct {
	problem ConnectorsConfigProblem
	key     string
	line    int
	column  int
}

// firstConnectorsFinding returns the finding of the highest-precedence
// kind present and, among several of that kind, the first in document
// order (see connectorsFindingBefore). found is in walk order, which is
// not always document order.
func firstConnectorsFinding(found []connectorsFinding) (connectorsFinding, bool) {
	for _, p := range connectorsConfigPrecedence {
		var best connectorsFinding
		ok := false
		for _, f := range found {
			if f.problem == p && (!ok || connectorsFindingBefore(f, best)) {
				best, ok = f, true
			}
		}
		if ok {
			return best, true
		}
	}
	return connectorsFinding{}, false
}

// connectorsFindingBefore reports whether a comes strictly before b in
// document order: by line, then by column, an unknown (0) position after
// every known one. Equal positions are not before each other, so the
// first found wins a tie.
func connectorsFindingBefore(a, b connectorsFinding) bool {
	if a.line != b.line {
		return positionBefore(a.line, b.line)
	}
	return positionBefore(a.column, b.column)
}

// positionBefore orders two 1-based positions, 0 (unknown) last.
func positionBefore(a, b int) bool {
	switch {
	case a == b:
		return false
	case a == 0:
		return false
	case b == 0:
		return true
	default:
		return a < b
	}
}
