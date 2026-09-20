package config

import (
	"fmt"
	"os"
	"strings"
)

// QueryLogEnvVar is the environment variable that gates the SR-3
// query-log capture stage across every surface (CLI one-shot, and the
// resident REST + MCP surfaces under `recall serve`). It is the single
// operator knob for the feature — no CLI flag exists, matching the
// EmbedderEnvVar precedent in tei.go where backend selection is
// env-var-only.
//
// # Default: enabled (privacy-neutral capture is ON)
//
// Unset OR empty resolves to ENABLED, mirroring the RECALL_EMBEDDER
// precedent where an unset/empty value selects the production default
// rather than erroring. The query log records the query text, resolved
// surface, and request id so an operator can audit what was searched and
// reproduce a result; capture is the expected posture. An operator who
// must not retain query text on a given deployment (a shared box, a
// privacy-sensitive corpus, an ephemeral debugging run) sets
// RECALL_QUERY_LOG=off to suppress ALL capture writes — the query still
// runs and returns a schema-identical response carrying a fresh request
// id; only the durable log line is withheld.
//
// # Accepted values (trimmed + case-folded)
//
//   - unset / "" / "on" → enabled  (default; capture writes on)
//   - "off"             → disabled (no capture writes)
//
// Surrounding whitespace is trimmed and the value is case-folded, so
// "ON", " off ", and "On" are all accepted. Any other value is a loud
// resolution error naming this variable and both accepted values — the
// serve startup path HARD-FAILS on it (a deliberate deviation from the
// embedder's degrade-and-continue posture, per SR-4) and the CLI errors
// per invocation.
const QueryLogEnvVar = "RECALL_QUERY_LOG"

// Query-log switch values accepted by QueryLogEnvVar. Kept as constants
// so the resolver, tests (SR-7.3), and any future selector code agree on
// the spelling; no package outside this file carries the literal.
const (
	QueryLogOn  = "on"
	QueryLogOff = "off"
)

// ResolveQueryLogging reads QueryLogEnvVar and returns whether the SR-3
// query-log capture stage should run. Precedence + folding:
//
//   - unset / empty / "on" → true  (enabled; the default)
//   - "off"                → false (disabled)
//   - anything else        → error naming the variable and both values
//
// The raw value is trimmed and case-folded before comparison. Callers
// resolve this ONCE at serve startup (hard-failing the command on the
// error, per SR-4) or per invocation in the CLI one-shot path.
func ResolveQueryLogging() (bool, error) {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(QueryLogEnvVar))) {
	case "", QueryLogOn:
		return true, nil
	case QueryLogOff:
		return false, nil
	default:
		return false, fmt.Errorf("%s=%q: unknown value (want %q or %q)",
			QueryLogEnvVar, os.Getenv(QueryLogEnvVar), QueryLogOn, QueryLogOff)
	}
}
