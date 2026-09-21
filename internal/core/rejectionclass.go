package core

// Rejection-class attribution seam (SR-2.1, SR-2.2).
//
// The rejection class names WHICH pre-core gate turned away a CLI or MCP
// invocation before it reached the request-processing core — so the
// invocation-log capture (SR-1.2, Task 2's record-rejection wrapper) can
// stamp it into the rejection_class column alongside the surface. Like
// Surface (surface.go), it is a core LOGGING concern that never crosses
// the wire: it is not part of any response, cursor, or error payload,
// which is why it lives here in internal/core rather than in coretype.
//
// # Closed set, default-deny (SR-2.2)
//
// The value set is CLOSED: exactly the five constants below and no sixth.
// Classes are stamped as CONSTANTS at the hook sites, as data — a hook
// site names the class it belongs to and passes that constant to the
// record-rejection seam. No code may DERIVE a class from error prose,
// error prefixes, or substring matching; there is deliberately no helper
// that parses a class out of a string or an error. The rule is
// default-deny: an error that no hook site stamps with a class produces
// NO invocation_log row at all. Only an explicitly-stamped rejection is
// recorded.

// RejectionClass is the enumerated string naming the pre-core gate that
// rejected an invocation. The value set is closed to the five constants
// declared below (SR-2.1); it is stamped as a constant at each hook site
// and never derived from error text (SR-2.2).
type RejectionClass string

const (
	// RejectionCLIParse marks a cobra/pflag parse rejection or a
	// positional-argument rejection on the CLI surface — the invocation
	// failed before its cobra run-function body executed.
	RejectionCLIParse RejectionClass = "cli_parse"
	// RejectionCLIValidation marks a pre-execution validation rejection
	// inside a CLI run-function, before any core call is made — argument
	// shape/value checks the run-function performs itself.
	RejectionCLIValidation RejectionClass = "cli_validation"
	// RejectionMCPDispatch marks an unknown or hallucinated tool name
	// rejected at the receiving MCP middleware, before any tool handler is
	// selected.
	RejectionMCPDispatch RejectionClass = "mcp_dispatch"
	// RejectionMCPSchema marks an in-process MCP schema-validator
	// rejection, including its arguments-decode branch — the call named a
	// known tool but its arguments failed schema validation.
	RejectionMCPSchema RejectionClass = "mcp_schema"
	// RejectionMCPHandler marks a handler-level validation rejection inside
	// an MCP tool handler, before the injected core closure runs — checks
	// the handler performs after schema validation but ahead of core.
	RejectionMCPHandler RejectionClass = "mcp_handler"
)
