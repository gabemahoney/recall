package config

// The cross-file rule between connectors.yaml and visibility.yaml
// (SR-3.4): the effective cycle_interval must be less than the effective
// membership_max_age, so a membership snapshot taken every cycle is never
// stale between two cycles. CheckConfigPair is the one place the rule
// lives.
//
// The rule applies with either file absent: an absent connectors.yaml
// has the default cycle_interval (DefaultConnectorCycleInterval) and an
// absent visibility.yaml the default membership_max_age
// (DefaultMembershipMaxAge), and the defaults satisfy it. A pair that
// breaks it is a config error with the effects of an invalid file. The
// error names both files and both keys, and never a value: neither
// duration, configured or default, appears in it.
//
// Its stable code, ConfigPairProblemCode, is the machine-readable name
// of the cross-file rule's problem in status (config_problem.problem).

import (
	"fmt"
	"strings"
)

// ConfigPairProblemCode is the stable code of the cross-file rule's
// problem, for a machine-readable field (status config_problem.problem).
const ConfigPairProblemCode = "cycle_not_below_membership_max_age"

// ConfigPairProblemLabel is the cross-file rule's fixed problem text.
const ConfigPairProblemLabel = "cycle_interval not less than membership_max_age"

// The keys the cross-file rule names, one in each file.
const (
	ConfigPairConnectorsKey = connKeyCycleInterval
	ConfigPairVisibilityKey = visKeyMembershipMaxAge
)

// ConfigPairError is a connectors.yaml and visibility.yaml pair that
// breaks the cross-file rule. Each file is valid on its own. Its Error()
// is FormatConfigPairError's text, which serve's stderr, the CLI refusal
// and status all show.
type ConfigPairError struct {
	// ConnectorsPath is connectors.yaml's path (ConnectorsConfigPath),
	// whether or not the file exists.
	ConnectorsPath string

	// ConnectorsLine is the 1-based line of cycle_interval in
	// connectors.yaml, or 0 when it is unset (the default applies).
	ConnectorsLine int

	// VisibilityPath is visibility.yaml's path (VisibilityConfigPath),
	// whether or not the file exists.
	VisibilityPath string

	// VisibilityLine is the 1-based line of membership_max_age in
	// visibility.yaml, or 0 when it is unset (the default applies).
	VisibilityLine int
}

// Error returns FormatConfigPairError(e).
func (e *ConfigPairError) Error() string {
	return FormatConfigPairError(e)
}

// FormatConfigPairError is the one formatter for the cross-file rule's
// problem. One line, no trailing newline:
//
//	connectors config "<path>" and visibility config "<path>" invalid together: cycle_interval not less than membership_max_age (connectors.yaml key cycle_interval[, line <n>]; visibility.yaml key membership_max_age[, line <n>])
//
// Paths are Go-quoted. No value from either file appears.
func FormatConfigPairError(e *ConfigPairError) string {
	var b strings.Builder
	fmt.Fprintf(&b, "connectors config %q and visibility config %q invalid together: %s", e.ConnectorsPath, e.VisibilityPath, ConfigPairProblemLabel)
	b.WriteString(" (" + ConnectorsConfigFileName + " " + problemWhere(ConfigPairConnectorsKey, e.ConnectorsLine))
	b.WriteString("; " + VisibilityConfigFileName + " " + problemWhere(ConfigPairVisibilityKey, e.VisibilityLine) + ")")
	return b.String()
}

// CheckConfigPair applies the cross-file rule to a loaded connectors.yaml
// and a loaded visibility.yaml (either may be absent: its defaults are
// then in effect). It returns nil when the effective cycle_interval is
// less than the effective membership_max_age, and a *ConfigPairError
// otherwise.
func CheckConfigPair(conn ConnectorsConfig, vis VisibilityConfig) error {
	if conn.CycleInterval < vis.MembershipMaxAge {
		return nil
	}
	return &ConfigPairError{
		ConnectorsPath: conn.File,
		ConnectorsLine: conn.cycleIntervalLine,
		VisibilityPath: vis.File,
		VisibilityLine: vis.membershipMaxAgeLine,
	}
}
