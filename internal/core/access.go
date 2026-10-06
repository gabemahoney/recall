package core

// The caller gate for message reads and annotate (SR-11.2, SR-11.3,
// SR-3.4, SR-13).
//
// Every message read (query in every mode, fresh and continued) and
// every annotate consults this gate first: before the availability and
// ingest gates, before any embedder access, before cursor decode, mode
// resolution and item-reference resolution, and before any store read or
// write. One implementation serves both surfaces. In order, the first
// step that applies decides:
//
//  1. a recall config file is invalid, the connectors.yaml and
//     visibility.yaml pair breaks the cross-file rule, or
//     connectors.yaml is missing over instance data: the config-error
//     refusal, whose text is the problem's one formatter line
//     (config.FormatConnectorsConfigError, FormatVisibilityConfigError
//     or FormatConfigPairError), for every caller, admin included;
//  2. admin is enabled (the admin secret's state is present) and the
//     declaration matches the admin secret, compared in constant time
//     (adminSecretMatches) before any other caller check: the read
//     proceeds as admin;
//  3. the deployment's visibility.yaml is missing
//     (Deployment.VisibilityConfigMissing): RefusalVisibilityConfigMissing,
//     for every declaration that is not the admin secret and for none;
//  4. nothing is declared: RefusalCallerIdentityMissing;
//  5. any other declaration: RefusalCallerNotRecognized. No caller is
//     accepted yet (later work adds accepted callers and step 6), so a
//     wrong admin secret, a poster ID and anything else declared all
//     stop here, with the same refusal value.
//
// In open mode the gate is a no-op: the declaration is ignored, and the
// secrets file is never read (Deployment.LoadAdminSecret leaves an open
// deployment unchanged). In disabled mode (Deployment.EnforcementDisabled)
// only step 1 applies, and it cannot hold there: every call proceeds,
// declared or not, with the explicit open decision (SR-13.1, SR-11.3).
//
// # Who proceeds, and what they see
//
// Only three kinds of call pass the gate: every call in open mode, every
// call in disabled mode, and an admin call in an enforced connector
// deployment. All see everything, through the
// explicit open visibility decision (OpenVisibility) the surfaces pass;
// the gate never widens a decision. Accepted callers with a restricted
// decision are later work.
//
// # Wrong secret and unknown ID
//
// A declaration that does not match the admin secret goes on to step 4
// or 5 exactly like one made with admin disabled: there is no branch on
// "looked like an admin attempt". The refusal value, and so every
// surface's bytes and exit code, is the same for a wrong secret and an
// unknown ID. No text names admin.
//
// # Authentication seam
//
// Callers are trusted to declare their own identity; nothing is
// authenticated yet. The gate is the one reader of a declaration's value
// (CallerDeclaration.value) and of the admin secret's (config.Secret
// .Reveal). Step 5 is resolveDeclaredCaller, the one place a non-admin
// declaration is judged: a future authentication step verifies the
// claim there, before it is resolved to a caller, without any surface
// changing.
//
// # What a refusal carries
//
// Exactly its fixed text: no items, no counts, no request id, nothing
// derived from a message and never the declared value. Surfaces render
// the text bare: the CLI as `recall: <text>` with exit code 1, MCP as a
// tool error, with no request_id line on either. A refusal is never an
// invocation-log rejection (the closed five-class set is unchanged).
// While the query log is on, a fresh query refused at step 3, 4 or 5
// writes one refused query_log row carrying a request id and the refusal
// text as its reason (logAccessRefusal); a refused continuation, any
// refused query with logging off, and a config-error refusal (step 1;
// see accessRefusalLogged) write nothing.
//
// # How surfaces pass the gate
//
// A surface resolves the deployment (ResolveDeployment or
// ResolveDeploymentStateDir), loads its admin secret where the secrets
// file is read (Deployment.LoadAdminSecret), puts the caller's
// declaration on the request (PageRequest.Caller,
// AnnotateRequest.Caller) and passes the deployment with WithDeployment
// (query) or WithWriteDeployment (annotate). A call without a deployment
// has no gate, which is open mode's behaviour; in-process and test entry
// points keep that short path.

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"os"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// Fixed caller-refusal texts (SR-11.3). They never echo a declared value
// and never mention admin.
const (
	// RefusalCallerIdentityMissing: nothing is declared in a connector
	// deployment (step 4).
	RefusalCallerIdentityMissing = "caller identity missing"

	// RefusalCallerNotRecognized: a declaration that is neither the
	// admin secret nor an accepted caller (step 5).
	RefusalCallerNotRecognized = "caller not recognized"

	// RefusalVisibilityConfigMissing: a connector deployment without
	// visibility.yaml, for every caller but admin (step 3, SR-3.4).
	RefusalVisibilityConfigMissing = "visibility config missing"
)

// AccessRefusalKind says which step of the gate refused. Every kind is
// an access refusal: they render and exit the same way, and none is an
// availability refusal (QueryRefusalError, IngestRefusalError) or an
// invocation-log rejection class. Every refusal of a fresh query but a
// config error's is written to the query log (accessRefusalLogged).
type AccessRefusalKind string

// Access refusal kinds.
const (
	// AccessRefusalConfig: step 1, a config error, for every caller.
	AccessRefusalConfig AccessRefusalKind = "config_error"

	// AccessRefusalVisibilityConfigMissing: step 3,
	// RefusalVisibilityConfigMissing.
	AccessRefusalVisibilityConfigMissing AccessRefusalKind = "visibility_config_missing"

	// AccessRefusalCaller: steps 4 and 5, the caller refusals
	// (RefusalCallerIdentityMissing, RefusalCallerNotRecognized).
	AccessRefusalCaller AccessRefusalKind = "caller"
)

// AccessRefusalError is the gate's refusal. Error() is exactly Text, the
// fixed refusal text the surfaces render.
type AccessRefusalError struct {
	// Text is the refusal text: a config problem's one formatter line,
	// or one of the fixed refusal texts.
	Text string

	// Kind is the step that refused.
	Kind AccessRefusalKind
}

// Error returns Text.
func (e *AccessRefusalError) Error() string { return e.Text }

// ErrAccessRefused is the sentinel every AccessRefusalError unwraps to.
var ErrAccessRefused = errors.New("recall: message access refused")

// Unwrap so errors.Is(err, ErrAccessRefused) succeeds.
func (e *AccessRefusalError) Unwrap() error { return ErrAccessRefused }

// CheckMessageAccess runs the gate for a message read or an annotate by
// caller in deployment d. It returns nil when the operation may proceed
// and an *AccessRefusalError otherwise. It reads nothing: the decision is
// a pure function of the resolved deployment (with its loaded admin
// secret) and the declaration.
func (d Deployment) CheckMessageAccess(caller CallerDeclaration) error {
	switch d.Kind {
	case DeploymentOpen, "":
		// Open mode: the declaration is ignored.
		return nil
	case DeploymentConfigError:
		// Step 1, for every caller. A config-error deployment always
		// carries its problem; the fallback keeps a hand-built value
		// failing closed.
		if problem := d.configProblem(); problem != nil {
			return &AccessRefusalError{Text: problem.Error(), Kind: AccessRefusalConfig}
		}
		return &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalConfig}
	case DeploymentConnector:
		// Disabled mode: only step 1 applies, and a connector
		// deployment has no config error, so every call proceeds.
		if d.EnforcementDisabled() {
			return nil
		}
		// Step 2, before any other caller check. Admin is enabled only
		// in the present state; Secret() is the zero Secret otherwise.
		if d.AdminSecret.Enabled() && adminSecretMatches(d.AdminSecret.Secret(), caller) {
			return nil
		}
		// Step 3: no visibility.yaml. Access never widens because the
		// file is gone; admin alone proceeds.
		if d.VisibilityConfigMissing {
			return &AccessRefusalError{Text: RefusalVisibilityConfigMissing, Kind: AccessRefusalVisibilityConfigMissing}
		}
		return refuseCaller(d, caller)
	default:
		// An unknown kind fails closed and never grants admin.
		return refuseCaller(d, caller)
	}
}

// refuseCaller is steps 4 and 5 for a caller that is not admin.
func refuseCaller(d Deployment, caller CallerDeclaration) error {
	if !caller.Declared() {
		return &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalCaller}
	}
	return resolveDeclaredCaller(d, caller)
}

// resolveDeclaredCaller is step 5, the one place a non-admin declaration
// is judged, and the seam where later work authenticates the claim and
// resolves accepted callers. Today no caller is accepted, so every
// declaration that reaches it is refused with the same value.
func resolveDeclaredCaller(_ Deployment, _ CallerDeclaration) error {
	return &AccessRefusalError{Text: RefusalCallerNotRecognized, Kind: AccessRefusalCaller}
}

// adminSecretMatches compares the declaration with the admin secret in
// constant time (SR-11.2). Both values are hashed to fixed-size SHA-256
// digests first and the digests compared with
// subtle.ConstantTimeCompare, so the comparison's time depends on
// neither the secret's content nor on how long a common prefix the
// declaration shares with it, and values of different lengths take the
// same path as values of equal length (no early length check). The
// presence checks are applied after the comparison: they depend on
// state status already reports and on the caller's own input, never on
// the secret's value. Neither value nor digest leaves this function.
func adminSecretMatches(secret config.Secret, caller CallerDeclaration) bool {
	want := sha256.Sum256([]byte(secret.Reveal()))
	got := sha256.Sum256([]byte(caller.value()))
	equal := subtle.ConstantTimeCompare(want[:], got[:]) == 1
	return equal && secret.IsSet() && caller.Declared()
}

// WithDeployment installs the access gate on a query (QueryPage,
// QueryPageStateDir, CheckQueryAccessStateDir, Query). The gate runs
// before anything else the query does; see the file comment.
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
func checkAccessGate(d *Deployment, caller CallerDeclaration) error {
	if d == nil {
		return nil
	}
	return d.CheckMessageAccess(caller)
}

// queryAccessGate folds opts and runs the gate, for the entry points
// that must refuse before opening the store or decoding anything.
func queryAccessGate(caller CallerDeclaration, opts []QueryOption) error {
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	return checkAccessGate(cfg.deployment, caller)
}

// annotateAccessGate is queryAccessGate for annotate.
func annotateAccessGate(caller CallerDeclaration, opts []AnnotateOption) error {
	var cfg annotateConfig
	for _, o := range opts {
		o(&cfg)
	}
	return checkAccessGate(cfg.deployment, caller)
}

// CheckQueryAccessStateDir runs the access gate for a query request
// against stateDir, for a binding that must refuse before it builds
// anything else (the CLI checks it before opening its availability
// provider). It returns nil when the query may proceed, and otherwise
// the *AccessRefusalError after logging a fresh query's refusal at
// step 3, 4 or 5 (logAccessRefusal). The database is opened only to write that row,
// and only when it already exists, so a refusal never creates one.
// QueryPageStateDir runs it first too, so a binding that calls only
// QueryPageStateDir gets the same refusal and the same row.
//
// opts are the query's options; only the deployment and the query-log
// settings (WithSurface, WithQueryLogging, WithQueryLogDiagnostics) are
// read here.
func CheckQueryAccessStateDir(ctx context.Context, stateDir string, req PageRequest, opts ...QueryOption) error {
	entry := time.Now()
	err := queryAccessGate(req.Caller, opts)
	var refusal *AccessRefusalError
	if !errors.As(err, &refusal) {
		return err
	}
	if !accessRefusalLogged(req, refusal, opts) || !databaseExists(stateDir) {
		return err
	}
	requestID := newRequestID()
	s, oerr := store.Open(stateDir)
	if oerr != nil {
		var cfg queryConfig
		for _, o := range opts {
			o(&cfg)
		}
		noteLogFailure(cfg.queryLogDiag, "insert", requestID, oerr)
		return err
	}
	defer func() { _ = s.Close() }()
	logAccessRefusal(ctx, s, requestID, req, refusal, opts, entry)
	return err
}

// databaseExists reports whether stateDir holds a database file, without
// creating or opening anything.
func databaseExists(stateDir string) bool {
	if stateDir == "" {
		return false
	}
	info, err := os.Stat(config.DBPath(stateDir))
	return err == nil && info.Mode().IsRegular()
}

// accessRefusalLogged reports whether refusal of req writes a query_log
// row: only a step-3 refusal (AccessRefusalVisibilityConfigMissing) or a
// caller refusal (AccessRefusalCaller) of a fresh query (no cursor)
// while the query log is on. A refused continuation writes nothing, as
// an availability refusal of one does. Step 3 happens in a known, valid
// configuration (the deployment is resolved), so it logs as the caller
// refusals do (SRD Decision 17).
//
// A config-error refusal (step 1) writes nothing, and the database is
// not opened, created or migrated. Step 1 occurs only on the one-shot
// CLI (serve refuses to start under a config error), where Epic 10's
// rule keeps the database bytes unchanged under an invalid config;
// store.Open always migrates, so logging would migrate the database
// under an undetermined config. The PRD's logging sentence sits in its
// caller-refusal bullet. This narrows SRD Decision 17, pending the
// operator's acknowledgement.
func accessRefusalLogged(req PageRequest, refusal *AccessRefusalError, opts []QueryOption) bool {
	if refusal == nil || req.Cursor != "" {
		return false
	}
	if refusal.Kind != AccessRefusalCaller && refusal.Kind != AccessRefusalVisibilityConfigMissing {
		return false
	}
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	return cfg.queryLoggingEnabled()
}

// logAccessRefusal writes the one refused query_log row for a fresh
// query the caller gate refused (steps 3, 4 and 5), when the query log
// is on (SR-11.3):
// requestID (freshly minted by the caller), the refusal text as the
// reason, refused set, no query_results rows, result_count 0, has_more
// false and the entry-to-refusal latency. The request id is never returned or
// rendered: the refusal shows no request_id line.
//
// The gate decides before request validation, so the row records the
// request as given: k is the requested page size (DefaultK when none
// was given) and mode is the effective mode when the requested one is
// valid, the requested mode otherwise. The declaration is never part
// of the row. Like every capture write, a failure is swallowed (at most
// one diagnostics line) and never changes the refusal.
func logAccessRefusal(ctx context.Context, s *store.Store, requestID string, req PageRequest, refusal *AccessRefusalError, opts []QueryOption, entry time.Time) {
	if s == nil || !accessRefusalLogged(req, refusal, opts) {
		return
	}
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	k := DefaultK
	if req.KHasValue {
		k = req.K
	}
	mode, err := QueryRequest{Text: req.Text, Mode: req.Mode}.resolveMode()
	if err != nil {
		mode = req.Mode
	}
	rec := buildQueryLogRecord(queryLogInputs{
		requestID:     requestID,
		timestamp:     time.Now().UTC().Unix(),
		surface:       resolveSurface(opts),
		text:          req.Text,
		mode:          mode,
		filterSpec:    req.Filter.Spec(),
		k:             k,
		halfLifeDays:  req.HalfLifeDays,
		intent:        normalizeIntent(req.Intent),
		refused:       true,
		refusalReason: refusal.Text,
		latencyMS:     time.Since(entry).Milliseconds(),
		resultCount:   0,
		hasMore:       false,
	})
	swallowInsertQueryLog(ctx, s, cfg.queryLogDiag, rec, nil)
}
