package core

// The access gate for message reads and annotate (SR-11.3 steps 1 and
// 4, SR-3.4, SR-13).
//
// Every message read (query in every mode, fresh and continued) and
// every annotate consults this gate first: before the availability and
// ingest gates, before cursor decode, mode resolution and item-reference
// resolution, and before any store read or write. In order:
//
//  1. a recall config file is invalid (or connectors.yaml is missing
//     over instance data): the config-error refusal, whose text is
//     config.FormatConnectorsConfigError's, for every caller;
//  2. (later work: an admin declaration proceeds as admin)
//  3. (later work: a connector deployment without visibility.yaml)
//  4. a connector deployment where nothing is declared: "caller identity
//     missing". No caller can declare itself yet, so in a connector
//     deployment every read and annotate stops here.
//  5. (later work: a declaration that is not an accepted caller)
//
// In open mode the gate is a no-op.
//
// # What a refusal carries
//
// Exactly its fixed text: no items, no counts, no request id and nothing
// derived from a message. A refused query writes no query_log row, and a
// refusal is never an invocation-log rejection (the closed five-class
// set is unchanged, SR-17). Surfaces render the text bare: the CLI as
// `recall: <text>` with exit code 1, MCP as a tool error.
//
// # How surfaces pass the gate
//
// A surface resolves the deployment (ResolveDeployment or
// ResolveDeploymentStateDir) and passes it with WithDeployment (query)
// or WithWriteDeployment (annotate). A call without it has no gate,
// which is open mode's behaviour; in-process and test entry points keep
// their short path.

import (
	"errors"
)

// RefusalCallerIdentityMissing is the fixed refusal text when nothing
// is declared in a connector deployment (SR-11.3 step 4).
const RefusalCallerIdentityMissing = "caller identity missing"

// AccessRefusalError is the gate's refusal. Error() is exactly Text, the
// fixed refusal text the surfaces render.
type AccessRefusalError struct {
	// Text is the refusal text: RefusalCallerIdentityMissing, or a config
	// problem's config.FormatConnectorsConfigError text.
	Text string
}

// Error returns Text.
func (e *AccessRefusalError) Error() string { return e.Text }

// ErrAccessRefused is the sentinel every AccessRefusalError unwraps to.
var ErrAccessRefused = errors.New("recall: message access refused")

// Unwrap so errors.Is(err, ErrAccessRefused) succeeds.
func (e *AccessRefusalError) Unwrap() error { return ErrAccessRefused }

// CheckMessageAccess runs the gate for a message read or an annotate
// in deployment d. It returns nil when the operation may proceed and an
// *AccessRefusalError otherwise. It reads nothing: the decision is a
// pure function of the resolved deployment.
func (d Deployment) CheckMessageAccess() error {
	switch d.Kind {
	case DeploymentConfigError:
		// Step 1. A config-error deployment always carries its problem;
		// the fallback keeps a hand-built value failing closed.
		if d.ConfigError != nil {
			return &AccessRefusalError{Text: d.ConfigError.Error()}
		}
		return &AccessRefusalError{Text: RefusalCallerIdentityMissing}
	case DeploymentOpen, "":
		return nil
	default:
		// Step 4 for a connector deployment: nothing can be declared
		// yet. An unknown kind fails closed the same way.
		return &AccessRefusalError{Text: RefusalCallerIdentityMissing}
	}
}

// WithDeployment installs the access gate on a query (QueryPage,
// QueryPageStateDir, Query, QueryStateDir). The gate runs before
// anything else the query does; see the file comment.
func WithDeployment(d Deployment) QueryOption {
	return func(c *queryConfig) { c.deployment = &d }
}

// WithWriteDeployment installs the access gate on an annotate
// (Annotate, AnnotateStateDir), the one caller write. The gate runs
// before the ingest gate, input validation, item-reference resolution
// and any store access. (The name keeps out of the annotate export
// namespace, which is closed to new names: annotate_no_remove_test.go.)
func WithWriteDeployment(d Deployment) AnnotateOption {
	return func(c *annotateConfig) { c.deployment = &d }
}

// checkAccessGate is the single enforcement point: nil (no deployment
// passed) is open mode's no-op.
func checkAccessGate(d *Deployment) error {
	if d == nil {
		return nil
	}
	return d.CheckMessageAccess()
}

// queryAccessGate folds opts and runs the gate, for the entry points
// that must refuse before opening the store or decoding anything.
func queryAccessGate(opts []QueryOption) error {
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	return checkAccessGate(cfg.deployment)
}

// annotateAccessGate is queryAccessGate for annotate.
func annotateAccessGate(opts []AnnotateOption) error {
	var cfg annotateConfig
	for _, o := range opts {
		o(&cfg)
	}
	return checkAccessGate(cfg.deployment)
}
