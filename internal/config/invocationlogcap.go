package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// DefaultInvocationLogCap is the default upper bound on the number of rows
// retained in the invocation log (SR-6.1). The store enforces the cap
// transactionally, evicting the oldest rows once the count would exceed it;
// this package owns the default so the store and core wrapper can carry the
// value as a caller-supplied parameter without importing a spelling of their
// own.
//
// # Sizing rationale (SR-6.1)
//
// Rows record REJECTED invocations — verbatim argv/arguments (raw_input) plus
// error text, alongside surface, rejection_class, and tool_name — and are
// typically well under 1 KB, so even at the cap the worst-case table size
// stays bounded and modest. 10000 rows absorbs a tight bad-client loop — a
// misbehaving agent hammering the service — without unbounded growth, while at
// normal invocation volume it still retains multiple days of rejection
// evidence. The value is a deliberate midpoint: large enough to keep
// meaningful history, small enough that a runaway caller cannot balloon the
// store.
const DefaultInvocationLogCap = 10000

// InvocationLogCapEnvVar is the environment variable that overrides the
// invocation-log row cap (SR-6.1). It is the single operator knob for the
// retention bound — no CLI flag exists — mirroring the QueryLogEnvVar and
// EmbedderEnvVar precedents where the setting is env-var-only.
//
// # Default: DefaultInvocationLogCap (unset/empty keeps the default cap)
//
// Unset OR empty (after trimming) resolves to DefaultInvocationLogCap,
// mirroring the RECALL_EMBEDDER and RECALL_QUERY_LOG precedents where an
// unset/empty value selects the built-in default rather than erroring. An
// operator who needs a tighter or looser retention bound on a given deployment
// sets RECALL_INVOCATION_LOG_CAP to a positive integer.
//
// # Accepted values (trimmed)
//
//   - unset / ""              → DefaultInvocationLogCap
//   - positive decimal integer → that value (the override)
//
// Surrounding whitespace is trimmed before parsing. Any other value —
// non-integer, zero, or negative — is a loud resolution error naming this
// variable, quoting the raw value, and stating the accepted form.
//
// Invalid-value handling is surface-specific and wired by later epics — this
// package only resolves. The serve startup path HARD-FAILS on the error
// (epic t1.d9w.72), while the CLI rejection path silently skips the write
// (epic t1.d9w.i8).
const InvocationLogCapEnvVar = "RECALL_INVOCATION_LOG_CAP"

// ResolveInvocationLogCap reads InvocationLogCapEnvVar and returns the cap the
// invocation-log store should enforce. Precedence:
//
//   - unset / empty            → DefaultInvocationLogCap (the default)
//   - positive decimal integer → that value (the override)
//   - anything else            → error naming the variable and accepted form
//
// The raw value is trimmed before parsing. A non-integer, zero, or negative
// value is a loud resolution error, per the surface-specific handling the
// later epics wire (serve hard-fails; CLI skips the write). Callers resolve
// this ONCE at serve startup or per invocation in the CLI one-shot path.
func ResolveInvocationLogCap() (int, error) {
	raw := os.Getenv(InvocationLogCapEnvVar)
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultInvocationLogCap, nil
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s=%q: invalid value (want a positive decimal integer)",
			InvocationLogCapEnvVar, raw)
	}
	return n, nil
}
