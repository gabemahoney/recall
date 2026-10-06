package core

// The caller gate for message reads and annotate (SR-11.2, SR-11.3,
// SR-3.4, SR-13).
//
// Every message read (query in every mode, fresh and continued) and
// every annotate consults this gate first: before the availability and
// ingest gates, before any embedder access, before cursor decode, mode
// resolution and item-reference resolution, and before any store read or
// write but its own (steps 5 and 6, below). One implementation serves both surfaces. In order, the first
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
//  5. any other declaration is resolved (resolveCaller, SR-11.2): one
//     that is not an accepted caller gets RefusalCallerNotRecognized,
//     the same value whatever the cause, and so does a wrong admin
//     secret;
//  6. an accepted caller proceeds under its restricted decision: its
//     visible set, fresh current memberships, plus grants, minus denies
//     (callerVisibleSet, SR-12.2).
//
// In open mode the gate is a no-op: the declaration is ignored, and the
// secrets file is never read (Deployment.LoadAdminSecret leaves an open
// deployment unchanged). In disabled mode (Deployment.EnforcementDisabled)
// only step 1 applies, and it cannot hold there: every call proceeds,
// declared or not, with the explicit open decision (SR-13.1, SR-11.3). A
// deployment that was never resolved (the zero Kind) or of an unknown kind
// fails closed: step 4's refusal for no declaration, step 5's for any.
//
// # Who proceeds, and what they see
//
// Every call in open mode, every call in disabled mode and an admin call
// in an enforced connector deployment proceed under the explicit open
// decision (OpenVisibility). An accepted caller proceeds under its
// restricted decision, which may be empty: it then sees nothing, never
// everything. The gate never widens a decision.
//
// # Wrong secret and unknown ID
//
// A declaration that does not match the admin secret goes on to step 4
// or 5 exactly like one made with admin disabled: there is no branch on
// "looked like an admin attempt". The refusal value, and so every
// surface's bytes and exit code, is the same for a wrong secret and an
// unknown ID. No text names admin.
//
// # What the gate reads
//
// Steps 1 to 4 read nothing. Steps 5 and 6 read the poster record and
// the poster's fresh current memberships, per request and never cached,
// so a join or leave shows on the next query (Q12). They read the open
// store an entry point was given, or, for the state-directory entry
// points that must refuse before opening the store, the database opened
// read-only (CallerVisibilityStateDir): a refusal never creates,
// migrates or writes a database, and a missing one is empty (every
// declared poster unknown).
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
// AnnotateRequest.Caller) and passes GatedVisibility(deployment) as the
// required decision. The gate is therefore part of the required
// parameter: a call cannot omit it and still be served as open. Open
// access without the gate takes an explicit OpenVisibility, which only
// the paths that are open by design and test entry points pass. The
// deployment options (WithDeployment, WithWriteDeployment) remain for
// in-process callers that pass an explicit decision too; their gate's
// outcome narrows it.

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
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

// CallerVisibilityStateDir runs the caller gate (steps 1 to 6, see the
// file comment) for caller in deployment d over the database of
// stateDir, and returns its outcome: the explicit decision the call
// proceeds under (open, or an accepted caller's restricted visible set),
// or an *AccessRefusalError. The database is opened read-only
// (store.WithReadOnlyRecords) and only when step 5 needs it: nothing is
// created, migrated or written, so a binding can run the gate before it
// opens anything. A missing database is an empty one: every declared
// poster is unknown. Nothing is cached between calls. Any other error is
// a failure to read the database: the call fails, closed.
func (d Deployment) CallerVisibilityStateDir(ctx context.Context, stateDir string, caller CallerDeclaration) (Visibility, error) {
	vis, resolve, err := d.gateSteps(caller)
	if !resolve {
		return vis, err
	}
	var gerr error
	if oerr := store.WithReadOnlyRecords(ctx, stateDir, func(ctx context.Context, r store.ReadOnlyRecords) error {
		vis, gerr = d.resolveDeclaredCaller(ctx, r, caller)
		return nil
	}); oerr != nil {
		return Visibility{}, fmt.Errorf("%s: %w", errCallerResolution, oerr)
	}
	return vis, gerr
}

// callerVisibility is the gate over recs (nil: an empty database).
func (d Deployment) callerVisibility(ctx context.Context, recs callerRecords, caller CallerDeclaration) (Visibility, error) {
	vis, resolve, err := d.gateSteps(caller)
	if !resolve {
		return vis, err
	}
	return d.resolveDeclaredCaller(ctx, recs, caller)
}

// gateSteps runs steps 1 to 4, which read nothing. When they decide,
// resolve is false and vis or err is the outcome; resolve true means
// the declaration goes on to step 5 (resolveDeclaredCaller).
func (d Deployment) gateSteps(caller CallerDeclaration) (vis Visibility, resolve bool, err error) {
	switch d.Kind {
	case DeploymentOpen:
		// Open mode: the declaration is ignored.
		return OpenVisibility(), false, nil
	case DeploymentConfigError:
		// Step 1, for every caller. A config-error deployment always
		// carries its problem; the fallback keeps a hand-built value
		// failing closed.
		if problem := d.configProblem(); problem != nil {
			return Visibility{}, false, &AccessRefusalError{Text: problem.Error(), Kind: AccessRefusalConfig}
		}
		return Visibility{}, false, &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalConfig}
	case DeploymentConnector:
		// Disabled mode: only step 1 applies, and a connector
		// deployment has no config error, so every call proceeds.
		if d.EnforcementDisabled() {
			return OpenVisibility(), false, nil
		}
		// Step 2, before any other caller check. Admin is enabled only
		// in the present state; Secret() is the zero Secret otherwise.
		if d.AdminSecret.Enabled() && adminSecretMatches(d.AdminSecret.Secret(), caller) {
			return OpenVisibility(), false, nil
		}
		// Step 3: no visibility.yaml. Access never widens because the
		// file is gone; admin alone proceeds.
		if d.VisibilityConfigMissing {
			return Visibility{}, false, &AccessRefusalError{Text: RefusalVisibilityConfigMissing, Kind: AccessRefusalVisibilityConfigMissing}
		}
		// Step 4.
		if !caller.Declared() {
			return Visibility{}, false, &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalCaller}
		}
		return Visibility{}, true, nil
	default:
		// The zero (unresolved) kind and an unknown kind fail closed:
		// they never grant admin, open access or an accepted caller.
		if !caller.Declared() {
			return Visibility{}, false, &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalCaller}
		}
		return Visibility{}, false, &AccessRefusalError{Text: RefusalCallerNotRecognized, Kind: AccessRefusalCaller}
	}
}

// resolveDeclaredCaller is steps 5 and 6, the one place a non-admin
// declaration is judged, and the seam where later work authenticates the
// claim before it is resolved. Step 5 resolves the declaration
// (resolveCaller, SR-11.2): one refusal value for every way it is not
// recognized. Step 6 returns an accepted caller's restricted decision
// (callerVisibleSet, SR-12.2), with freshness measured on d's clock.
func (d Deployment) resolveDeclaredCaller(ctx context.Context, recs callerRecords, caller CallerDeclaration) (Visibility, error) {
	posterID := caller.value()
	accepted, err := resolveCaller(ctx, recs, d.Config, posterID)
	if err != nil {
		return Visibility{}, err
	}
	if !accepted {
		return Visibility{}, &AccessRefusalError{Text: RefusalCallerNotRecognized, Kind: AccessRefusalCaller}
	}
	return callerVisibleSet(ctx, recs, d.Config, posterID, d.now())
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
// QueryPageStateDir, CheckQueryAccessStateDir, Query) beside an explicit
// decision: the gate runs before anything else the query does (see the
// file comment), and its outcome narrows the decision passed, so it
// never widens it. Passing GatedVisibility(d) as the decision is the
// same gate on its own; surfaces do that.
func WithDeployment(d Deployment) QueryOption {
	return func(c *queryConfig) { c.deployment = &d }
}

// WithWriteDeployment is WithDeployment for an annotate (Annotate,
// AnnotateStateDir), the one caller write. The gate runs before the
// ingest gate, input validation, item-reference resolution and any store
// access. (The name keeps out of the annotate export namespace, which is
// closed to new names: annotate_no_remove_test.go.)
func WithWriteDeployment(d Deployment) AnnotateOption {
	return func(c *annotateConfig) { c.deployment = &d }
}

// withoutAccessGate clears a query's WithDeployment gate. A core entry
// point that has already taken the gate's outcome passes it, with that
// outcome as the decision, to the entry point it calls next, so the
// gate runs once per call.
func withoutAccessGate() QueryOption {
	return func(c *queryConfig) { c.deployment = nil }
}

// withoutWriteGate is withoutAccessGate for an annotate.
func withoutWriteGate() AnnotateOption {
	return func(c *annotateConfig) { c.deployment = nil }
}

// accessDecision is the single enforcement point. It runs every caller
// gate a call carries against recs and returns the explicit decision the
// call proceeds under, or the first refusal:
//
//   - a gated decision (GatedVisibility) is replaced by its gate's
//     outcome;
//   - a deployment option (WithDeployment, WithWriteDeployment) runs its
//     gate, and the outcome narrows the decision (Visibility.narrow).
//
// A call with neither keeps the explicit decision it was given; the zero
// decision then fails closed at the missing-decision check.
func accessDecision(ctx context.Context, recs callerRecords, caller CallerDeclaration, vis Visibility, d *Deployment) (Visibility, error) {
	return combineGates(vis, d, func(g Deployment) (Visibility, error) {
		return g.callerVisibility(ctx, recs, caller)
	})
}

// accessDecisionStateDir is accessDecision over the database of
// stateDir, read-only and opened only when a gate reaches step 5
// (CallerVisibilityStateDir), for the entry points that must refuse
// before they open the store.
func accessDecisionStateDir(ctx context.Context, stateDir string, caller CallerDeclaration, vis Visibility, d *Deployment) (Visibility, error) {
	return combineGates(vis, d, func(g Deployment) (Visibility, error) {
		return g.CallerVisibilityStateDir(ctx, stateDir, caller)
	})
}

// combineGates applies the gates of vis and d (see accessDecision), each
// run by gate.
func combineGates(vis Visibility, d *Deployment, gate func(Deployment) (Visibility, error)) (Visibility, error) {
	if vis.kind == visibilityGated {
		out, err := gate(*vis.gate)
		if err != nil {
			return Visibility{}, err
		}
		vis = out
	}
	if d != nil {
		out, err := gate(*d)
		if err != nil {
			return Visibility{}, err
		}
		vis = vis.narrow(out)
	}
	return vis, nil
}

// CheckQueryAccessStateDir runs the access gate for a query request
// against stateDir, for a binding that must refuse before it builds
// anything else (the CLI checks it before opening its availability
// provider). vis is the query's decision (GatedVisibility on the
// surfaces). It returns nil when the query may proceed, and otherwise
// the *AccessRefusalError after logging a fresh query's refusal at
// step 3, 4 or 5 (logAccessRefusal). The gate reads the database
// read-only (CallerVisibilityStateDir); it is opened for writing only to
// write that row, and only when it already exists, so a refusal never
// creates one. QueryPageStateDir runs it first too, so a binding that
// calls only QueryPageStateDir gets the same refusal and the same row.
//
// opts are the query's options; only the deployment and the query-log
// settings (WithSurface, WithQueryLogging, WithQueryLogDiagnostics) are
// read here.
func CheckQueryAccessStateDir(ctx context.Context, stateDir string, req PageRequest, vis Visibility, opts ...QueryOption) error {
	_, err := checkQueryAccessStateDir(ctx, stateDir, req, vis, opts)
	return err
}

// checkQueryAccessStateDir is CheckQueryAccessStateDir, returning the
// gate's outcome when the query may proceed.
func checkQueryAccessStateDir(ctx context.Context, stateDir string, req PageRequest, vis Visibility, opts []QueryOption) (Visibility, error) {
	entry := time.Now()
	var cfg queryConfig
	for _, o := range opts {
		o(&cfg)
	}
	out, err := accessDecisionStateDir(ctx, stateDir, req.Caller, vis, cfg.deployment)
	var refusal *AccessRefusalError
	if !errors.As(err, &refusal) {
		return out, err
	}
	if !accessRefusalLogged(req, refusal, opts) || !databaseExists(stateDir) {
		return Visibility{}, err
	}
	requestID := newRequestID()
	s, oerr := store.Open(stateDir)
	if oerr != nil {
		noteLogFailure(cfg.queryLogDiag, "insert", requestID, oerr)
		return Visibility{}, err
	}
	defer func() { _ = s.Close() }()
	logAccessRefusal(ctx, s, requestID, req, refusal, opts, entry)
	return Visibility{}, err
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
