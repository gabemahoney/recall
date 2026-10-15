package core

// The Topic usage operation, and the request, option and result-encoding
// shapes every Topic operation shares (SR-5.1, SR-5.9, SR-7.2, SR-7.5,
// SR-14.1, SR-4.2; Resolutions 6, 12 and 35). Design:
// docs/architecture/topics.md §4 and §5.
//
// # Two forms
//
// Core offers each Topic operation in two forms (SR-14.1):
//
//   - TopicUsage, over an open store: serve's closure calls it with the
//     deployment and admin secret serve resolved and loaded at start, the
//     Topics config serve loaded, and serve's database probe;
//   - TopicUsageStateDir, over a state directory: the one-shot CLI calls
//     it with the deployment it resolved read-only
//     (ResolveTopicDeploymentStateDir) and whose admin secret it loaded
//     (Deployment.LoadAdminSecret), and the topics.yaml it read.
//
// # Call order
//
// Tier 1 (parse and decode) belongs to the bindings and is done before
// either form is called. Each form then runs, stopping at the first
// error:
//
//  1. tier 2: the database-availability probe, when one is given,
//     reports the database down; in the open-store form a nil store is
//     down too;
//  2. tier 3: the Topic caller classification (ClassifyTopicCaller,
//     ClassifyTopicCallerStateDir), whose failure to read the poster
//     records is also tier 2;
//  3. tier 4: admin targeting (TopicCaller.Target);
//  4. tier 5, in usage's documented parameter order, `owner` then
//     `intent`: the well-formed owner check
//     (PendingTopicTarget.CheckOwner); `intent` has no rule;
//  5. the usage read of the acting owner (store.TopicUsage,
//     store.ReadTopicUsage), in one read snapshot. A read failure is
//     tier 2.
//
// Every refusal is a catalogue TopicError (topics_errors.go). An operation's
// store error is dropped, never wrapped into its refusal: no submitted text
// reaches a refusal. Owner text and the declaration never enter query-log
// rows or diagnostics (SR-13.2). The shared Topic query-log step
// (topics_querylog.go) captures only its allowed parameters; `intent` has no
// effect on results and is recorded only there.
//
// # Availability
//
// Topic calls never pass the message availability gate
// (WithAvailability) or the ingest gate, and never the embedder gate:
// TopicOption is its own type, so neither QueryOption nor AnnotateOption
// can be given to a Topic operation. The database probe is the only
// signal consulted. A model upgrade, an upgrade-in-progress status, a
// down chunker, a missing ingest source, connector health and the
// embedder never refuse a Topic call (SR-7.5), and usage never embeds.
//
// # The CLI's Topic reads
//
// TopicUsageStateDir classifies through store.WithReadOnlyRecords and
// reads usage through store.ReadTopicUsage, both read-only. After the
// outcome, the shared logging step may open an existing database for its row;
// it never creates a database for logging. A missing database, or one
// whose schema predates the Topic tables, reads as zeros; an existing
// database that cannot be opened or read is tier 2.
//
// # One encoding
//
// EncodeTopicResult is the one JSON encoding of a Topic result. MCP
// carries its bytes as the result's text content (with the same result
// as structured content) and the CLI's --json prints them plus one
// newline, so the two are the same bytes by construction (SR-14.2,
// SR-14.3). No Topic result carries a request id, timestamp, author or
// internal ID (SR-5.9).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// TopicRequest holds the parameters common to every Topic operation
// (SR-5.1): the caller's declaration, the admin-only `owner` and
// `intent`. A parameter is supplied whenever it is present, the empty
// string included: a property present in the MCP arguments, a flag given
// on the CLI. Values are as given, never trimmed or normalized. Later
// operations' requests carry their own parameters beside these.
type TopicRequest struct {
	// Caller is what the caller declared about itself.
	Caller CallerDeclaration

	// Owner is the `owner` parameter's value.
	Owner string

	// OwnerSupplied reports whether `owner` was supplied.
	OwnerSupplied bool

	// Intent is the `intent` parameter's value. It has no effect on the
	// result.
	Intent string

	// IntentSupplied reports whether `intent` was supplied.
	IntentSupplied bool
}

// topicRequest exposes the common input to the shared call preamble. Embedded
// TopicRequest promotes this method to every operation's request.
func (r TopicRequest) topicRequest() TopicRequest { return r }

// targeting returns the request's input to the admin-targeting steps.
func (r TopicRequest) targeting() TopicTargeting {
	return TopicTargeting{Owner: r.Owner, OwnerSupplied: r.OwnerSupplied}
}

// usageTarget runs usage's targeting checks in order (see the file
// comment): tier 4 (TopicCaller.Target), then tier 5's owner check
// (PendingTopicTarget.CheckOwner), usage's only tier-5 rule.
func usageTarget(caller TopicCaller, req TopicRequest) (TopicTarget, error) {
	pending, err := caller.Target(req.targeting())
	if err != nil {
		return TopicTarget{}, err
	}
	return pending.CheckOwner()
}

// TopicDatabaseProbe reports whether the database is up. Serve passes its
// database probe; tests inject one.
type TopicDatabaseProbe func(ctx context.Context) bool

// TopicOption configures a Topic operation. It is its own type, so no
// message-path option (WithAvailability and the other QueryOptions, the
// AnnotateOptions) can be given to a Topic operation.
type TopicOption func(*topicConfig)

// topicConfig is a Topic operation's configuration, built from its
// options.
type topicConfig struct {
	// limits is the Topics config the call was given. Without
	// WithTopicsConfig, every default (an absent topics.yaml).
	limits config.TopicsConfig

	// deployment classifies the caller. Without WithTopicDeployment it is
	// the zero (unresolved) deployment, which refuses every caller.
	deployment Deployment

	// dbProbe, when set, is consulted first (tier 2).
	dbProbe                TopicDatabaseProbe
	loggingDisabled        bool
	queryLogDiag           io.Writer
	surface                Surface
	searchEmbedder         Embedder
	searchEmbedderProbe    TopicEmbedderProbe
	searchEmbedderResolver TopicSearchEmbedderResolver
}

// WithTopicsConfig sets the Topics config (topics.yaml) whose limits the
// call reports and enforces.
func WithTopicsConfig(c config.TopicsConfig) TopicOption {
	return func(cfg *topicConfig) { cfg.limits = c }
}

// WithTopicDeployment sets the deployment, with its admin secret loaded,
// that classifies the caller.
func WithTopicDeployment(d Deployment) TopicOption {
	return func(cfg *topicConfig) { cfg.deployment = d }
}

// WithTopicDatabaseProbe sets the database-availability probe consulted
// before anything else; a probe reporting down is tier 2. Nil means no
// probe.
func WithTopicDatabaseProbe(p TopicDatabaseProbe) TopicOption {
	return func(cfg *topicConfig) { cfg.dbProbe = p }
}

// WithTopicQueryLogging toggles Topic capture, enabled by default.
func WithTopicQueryLogging(enabled bool) TopicOption {
	return func(cfg *topicConfig) { cfg.loggingDisabled = !enabled }
}

// WithTopicQueryLogDiagnostics sets the best-effort failure sink; nil is silent.
func WithTopicQueryLogDiagnostics(w io.Writer) TopicOption {
	return func(cfg *topicConfig) { cfg.queryLogDiag = w }
}

// WithTopicSurface labels Topic rows; omitted labels resolve to direct.
func WithTopicSurface(surface Surface) TopicOption {
	return func(cfg *topicConfig) { cfg.surface = surface }
}

// newTopicConfig applies opts over the defaults.
func newTopicConfig(opts []TopicOption) topicConfig {
	cfg := topicConfig{limits: config.TopicsConfig{
		MaxTopics:       config.DefaultTopicsMaxTopics,
		MaxValues:       config.DefaultTopicsMaxValues,
		MaxStorageBytes: config.DefaultTopicsMaxStorageBytes,
		MaxValueBytes:   config.DefaultTopicsMaxValueBytes,
		MaxKeyBytes:     config.DefaultTopicsMaxKeyBytes,
	}}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return cfg
}

// databaseDown reports whether the probe, when one is set, reports the
// database down.
func (cfg topicConfig) databaseDown(ctx context.Context) bool {
	return cfg.dbProbe != nil && !cfg.dbProbe(ctx)
}

// TopicResult is a Topic operation's result, as EncodeTopicResult
// encodes it. Only this package's result types implement it.
type TopicResult interface {
	isTopicResult()
}

// TopicUsageResult is the usage result (SR-5.9): the acting owner's
// usage beside the limits of the Topics config the call was given, read
// in one snapshot. For an admin call every figure describes the target
// owner. The field order is the JSON order.
type TopicUsageResult struct {
	TopicsUsed  int64 `json:"topics_used"`
	TopicsLimit int64 `json:"topics_limit"`
	ValuesUsed  int64 `json:"values_used"`
	ValuesLimit int64 `json:"values_limit"`
	BytesUsed   int64 `json:"bytes_used"`
	BytesLimit  int64 `json:"bytes_limit"`
}

func (TopicUsageResult) isTopicResult() {}

// newTopicUsageResult joins an owner's usage and the configured limits.
func newTopicUsageResult(u store.TopicUsage, limits config.TopicsConfig) TopicUsageResult {
	return TopicUsageResult{
		TopicsUsed:  u.TopicsUsed,
		TopicsLimit: limits.MaxTopics,
		ValuesUsed:  u.ValuesUsed,
		ValuesLimit: limits.MaxValues,
		BytesUsed:   u.BytesUsed,
		BytesLimit:  limits.MaxStorageBytes,
	}
}

// errNilTopicResult is EncodeTopicResult's error for a nil result.
var errNilTopicResult = errors.New("recall: encode Topic result: nil result")

// EncodeTopicResult is the one JSON encoding of a Topic result: the
// bytes MCP returns as text content and the CLI's --json prints before
// its one newline. Objects are indented two spaces, as every recall
// result is, with no trailing newline. Strings are written as they are:
// no HTML escaping of <, > and & (a get result carries value text that
// must read back byte for byte); only the characters JSON requires, and
// U+2028 and U+2029, are escaped, all losslessly.
func EncodeTopicResult(r TopicResult) ([]byte, error) {
	if r == nil {
		return nil, errNilTopicResult
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// TopicUsage is the usage operation over the open store s, the form
// serve's closure calls (see the file comment for the call order). It
// returns the acting owner's usage and limits, or the one TopicError of
// the earliest tier that applies.
func TopicUsage(ctx context.Context, s *store.Store, req TopicRequest, opts ...TopicOption) (TopicUsageResult, error) {
	return runTopicCall(ctx, s, nil, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicUsageResult, error) {
		target, err := usageTarget(caller, req)
		if err != nil {
			return TopicUsageResult{}, err
		}
		u, err := s.TopicUsage(ctx, target.Owner())
		if err != nil {
			return TopicUsageResult{}, ErrTopicDatabaseUnavailable
		}
		return newTopicUsageResult(u, cfg.limits), nil
	})
}

// TopicUsageStateDir is the usage operation over the database of
// stateDir, the form the one-shot CLI calls. Its usage read is read-only;
// a missing database reads as zeros and is never created for logging
// (see the file comment).
func TopicUsageStateDir(ctx context.Context, stateDir string, req TopicRequest, opts ...TopicOption) (TopicUsageResult, error) {
	return runTopicCall(ctx, nil, &stateDir, req, opts, func(cfg topicConfig, caller TopicCaller, call *topicQueryCall) (TopicUsageResult, error) {
		target, err := usageTarget(caller, req)
		if err != nil {
			return TopicUsageResult{}, err
		}
		u, err := store.ReadTopicUsage(ctx, stateDir, target.Owner())
		if err != nil {
			return TopicUsageResult{}, ErrTopicDatabaseUnavailable
		}
		return newTopicUsageResult(u, cfg.limits), nil
	})
}
