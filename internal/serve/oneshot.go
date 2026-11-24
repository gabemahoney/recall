package serve

// One-shot availability wiring for a non-resident CLI process. Three callers today:
//
//   - `recall status` (cmd/recall/status.go) — renders the status
//     shared struct on both surfaces; the one-shot CLI variant
//     builds its provider here, takes its caller-scoped audience from
//     the same store (OneshotAvailability.StatusAudience), then calls
//     core.Status through them.
//   - `recall query`  (cmd/recall/query.go)  — the pre-dispatch
//     query-refusal gate must hold in every process that
//     runs a query, including a one-shot CLI. The provider built here
//     is passed to core.QueryPageStateDir via core.WithAvailability.
//   - `recall annotate` (cmd/recall/annotate.go) — the ingest-refusal
//     gate refuses the write before it touches the
//     store; the provider built here is passed to
//     core.AnnotateStateDir via core.WithIngestAvailability.
//
// # Why here, not cmd/recall
//
// Bindings under cmd/ may not import internal/store (grep
// audit). The availability probes need a *sql.DB for ProbeDB and
// UpgradeStateReader — that means opening the store. So the store
// open + probe wiring live inside internal/serve (this file), which
// is the process host, and cmd/recall reaches the provider through a
// small handle exposing only core.StatusProvider + Close().
//
// # Why not Runtime
//
// serve.OpenRuntime starts background workers (embed / chunk /
// summary / propagate). A `recall status` invocation must NOT start
// those — the CLI is expected to fan out its probes, print, and exit.
// A separate OpenOneshotAvailability keeps the two lifecycles cleanly
// distinct: worker start-up only happens for `recall serve`.
//
// # Ingest source in a one-shot process
//
// The ingest-source signal comes from the deployment, not from this
// process: with WithOneshotDeployment it is set exactly when serve's is
// (a connector instance configured, enabled or not), so `recall status`
// reports the same ingest path the resident process does. Open mode,
// a config error and a provider built without a deployment have none,
// and their ingest path reports ReasonNoIngestSource. It never triggers
// query refusal (it affects only the ingest path).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/llm"
	"github.com/gabemahoney/recall/internal/store"
)

// OneshotAvailability is the handle a one-shot CLI holds while
// serving its single status render (or its single query). Close
// closes the underlying store handle; the provider must not be used
// after Close returns.
type OneshotAvailability struct {
	// Provider is the fan-out provider. Satisfies
	// core.StatusProvider (Status + QueryVerdict + IngestRefusalReason;
	// the core query gate reads QueryVerdict) so a caller
	// can pass it to either core.Status or core.WithAvailability
	// without repeating the interface dance.
	Provider core.StatusProvider

	store *store.Store
}

// OpenOneshotAvailability opens the store at stateDir and assembles
// an availability.Probes over the four one-shot-relevant signals: DB
// (via *store.Store.DB()), TEI embedder health (via tei.Client.Health),
// llama-server chunker health (via llm.HTTPClient.Health), and the
// canonical upgrade-state reader. A sidecar whose client constructor
// rejects the configured endpoint (mis-configured RECALL_TEI_ENDPOINT
// / RECALL_LLM_ENDPOINT) surfaces as an operator-facing warning on
// logSink and a nil health seam — the corresponding probe then reports
// down with ReasonEmbedderDown / ReasonChunkerDown, matching the
// contract for an absent dependency.
// The semantic-search switch is read leniently once per invocation, unless
// the caller supplies its snapshot. Off skips all sidecar resolution and probing.
//
// logSink receives one-line warnings at construction and, at probe time,
// initial panic stacks and counted probe summaries (Probes.Log); pass io.Discard to
// suppress. A nil logSink is treated as io.Discard.
func OpenOneshotAvailability(stateDir string, logSink io.Writer, opts ...OneshotOption) (*OneshotAvailability, error) {
	var oc oneshotConfig
	for _, o := range opts {
		o(&oc)
	}
	if stateDir == "" {
		return nil, errors.New("serve.OpenOneshotAvailability: state directory is required")
	}
	var semanticSearch bool
	if oc.semanticSearch != nil {
		semanticSearch = *oc.semanticSearch
	} else {
		semanticSearch = config.ReadSemanticSearch(stateDir)
	}
	if logSink == nil {
		logSink = io.Discard
	}
	open := store.Open
	if oc.readOnly {
		open = store.OpenReadOnly
	}
	s, err := open(stateDir)
	if err != nil {
		return nil, fmt.Errorf("serve.OpenOneshotAvailability: %w", err)
	}

	// Embedder health seam — tier-aware. See resolveEmbedderHealth
	// for the rationale: the fake tier serves embeds in-process, so
	// the availability probe must NOT dial a TEI endpoint that isn't
	// running under a fake-tier deployment.
	var embHealth availability.HealthChecker

	// llama-server (chunker) health seam. llm.HTTPClient satisfies
	// availability.HealthChecker directly via its Health method.
	var chunkHealth availability.HealthChecker
	if semanticSearch {
		embHealth = resolveEmbedderHealth(logSink)
		if endpoint, lerr := config.ResolveLLMEndpoint(""); lerr == nil {
			if c, cerr := llm.New(llm.Options{BaseURL: endpoint}); cerr == nil {
				chunkHealth = c
			} else {
				warn(logSink, "status: llama-server health seam disabled: %v", cerr)
			}
		} else {
			warn(logSink, "status: llama-server health seam disabled: %v", lerr)
		}
	}

	probes := &availability.Probes{
		SemanticSearchOff: !semanticSearch,
		DB:                s.DB(),
		Embedder:          embHealth,
		Chunker:           chunkHealth,
		Upgrade:           availability.NewUpgradeStateReader(s.DB()),
		CatchUp:           newCatchUpReader(s),
		// The supervisor block reads the state directory itself, not
		// serve, so the CLI shows it while serve is down.
		Supervisor: availability.NewSupervisorStateReader(stateDir, nil),
		Log:        logSink,
		Timeout:    oc.probeTimeout,
	}
	if oc.deployment != nil {
		// The connector health of the enabled instances, from
		// the same durable rows serve's status reads, and whether the
		// deployment has an ingest source at all, the same rule serve
		// applies.
		probes.Connectors = newConnectorHealthSource(s, *oc.deployment)
		probes.IngestSourceConfigured = hasIngestSource(*oc.deployment)
	}
	return &OneshotAvailability{Provider: probes, store: s}, nil
}

// newCatchUpReader shares the store's active-only snapshot between resident
// and one-shot status, including read-only handles and missing legacy records.
// It never opens another handle or changes the Catch-Up lifecycle.
func newCatchUpReader(s *store.Store) availability.CatchUpReader {
	if s == nil {
		return nil
	}
	return func(ctx context.Context) (availability.CatchUpSnapshot, error) {
		snapshot, err := s.ReadSemanticCatchUpStatus(ctx)
		if err != nil {
			return availability.CatchUpSnapshot{}, err
		}
		return availability.CatchUpSnapshot{
			InProgress: snapshot.Record.CatchUp,
			Total:      snapshot.Record.Total,
			Remaining:  snapshot.Remaining.Total(),
		}, nil
	}
}

// OneshotOption tunes OpenOneshotAvailability.
type OneshotOption func(*oneshotConfig)

type oneshotConfig struct {
	deployment     *core.Deployment
	semanticSearch *bool
	readOnly       bool
	probeTimeout   time.Duration
}

// WithOneshotSemanticSearch supplies an invocation's already-read switch so
// inference resolution and availability use the same snapshot. Without this
// option OpenOneshotAvailability reads config.ReadSemanticSearch itself.
func WithOneshotSemanticSearch(enabled bool) OneshotOption {
	return func(c *oneshotConfig) { c.semanticSearch = &enabled }
}

// WithOneshotReadOnly opens the existing database read-only
// (store.OpenReadOnly) instead of creating and migrating it: no
// statement can write, and a state directory with no database is an
// error wrapping core.ErrNoDatabase. For the secrets-exposure check,
// which must write nothing; the status it produces is otherwise the
// same.
func WithOneshotReadOnly() OneshotOption {
	return func(c *oneshotConfig) { c.readOnly = true }
}

// WithOneshotDeployment passes the deployment the one-shot command
// resolved. In a connector deployment the provider then carries the
// connector health of its enabled instances and, when an
// instance is configured, an ingest source; under a config error (the
// enabled set is unknown) and in open mode it adds neither, so the
// ingest path reports ReasonNoIngestSource. Without it the provider
// carries no connector health and no ingest source either.
func WithOneshotDeployment(d core.Deployment) OneshotOption {
	return func(c *oneshotConfig) { c.deployment = &d }
}

// WithOneshotProbeTimeout sets the provider's per-probe deadline
// (availability.Probes.Timeout) to d when d > 0. Without it, or with
// d <= 0, Probes.Timeout stays 0 and every probe runs on
// availability.DefaultProbeTimeout, the deadline serve's probes use. No
// production caller passes it: it is the seam that lets cmd/recall's
// in-process tests raise the deadline, so a loaded host cannot time out
// a healthy probe.
func WithOneshotProbeTimeout(d time.Duration) OneshotOption {
	return func(c *oneshotConfig) {
		if d > 0 {
			c.probeTimeout = d
		}
	}
}

// StatusAudience is the caller-scoped status audience for caller in
// deployment d (core.Deployment.StatusAudience) over this handle's store:
// the caller is resolved and the conversation rows it may see are read
// from the one-shot database, so `recall status` scopes its output from
// the same durable state serve's recall_status reads without
// cmd/ touching the store. It never fails: status never refuses. Call it
// before Close.
func (o *OneshotAvailability) StatusAudience(ctx context.Context, d core.Deployment, caller core.CallerDeclaration) core.StatusAudience {
	return d.StatusAudience(ctx, o.store, caller)
}

// Close releases the underlying store handle. Idempotent — a second
// call is a no-op.
func (o *OneshotAvailability) Close() error {
	if o == nil || o.store == nil {
		return nil
	}
	err := o.store.Close()
	o.store = nil
	return err
}

// resolveEmbedderHealth returns an availability.HealthChecker for the
// embedder path that mirrors the SAME tier resolution the query and
// ingest workers use (RECALL_EMBEDDER). The tier switch here MUST
// match cmd/recall/query.go's resolveEmbedder and Runtime's
// resolveEmbedder, because the probe's decision — "is the embedder
// usable?" — is the answer to the same question those two ask.
// A drift here re-introduces the pre-fix bug: a fake-tier deployment
// (unit-tier CLI seam / test harness) whose TEI endpoint is
// unreachable would see its probe report the embedder down, and in open
// mode every query — semantic, lexical, hybrid, browse — would refuse
// under the no-partial-degradation rule (browse and lexical don't
// touch the embedder, but in open mode aggregation collapses embedder-down onto
// the whole query path; a connector deployment would still serve browse
// and lexical, core.ServedQueryModes).
//
// Tier semantics:
//
//   - Empty or "tei": resolve the TEI endpoint through the standard
//     config precedence and use tei.Client.Health as the health seam.
//     It reads metadata without submitting inference, so a busy backend
//     does not spend the availability deadline waiting in its queue.
//   - "fake":         the fake concept-basis embedder serves embeds
//     in-process — no network dependency to be down. When the concept
//     table loads successfully (matches what the CLI's resolveEmbedder
//     requires), health is a no-op function that always returns nil.
//     A missing / malformed table logs a warning and leaves the seam
//     nil so the probe reports down with ReasonEmbedderDown, matching
//     the operator's actual state (the fake tier can't serve embeds
//     without a loaded table).
//   - Anything else:  unknown tier — leave the seam nil so the probe
//     reports down; the resolver at the query call site will surface
//     the same "unknown tier" error to the operator.
//
// logSink==nil is treated as io.Discard.
func resolveEmbedderHealth(logSink io.Writer) availability.HealthChecker {
	if logSink == nil {
		logSink = io.Discard
	}
	tier := strings.ToLower(strings.TrimSpace(os.Getenv(config.EmbedderEnvVar)))
	switch tier {
	case config.EmbedderTierFake:
		path := os.Getenv(config.FakeConceptTablePathEnvVar)
		if path == "" {
			warn(logSink, "status: fake embedder health seam disabled: %s is empty",
				config.FakeConceptTablePathEnvVar)
			return nil
		}
		if _, err := fake.LoadConceptTable(path); err != nil {
			warn(logSink, "status: fake embedder health seam disabled: %v", err)
			return nil
		}
		// In-process, no network — always healthy. Wrapping in
		// HealthCheckFunc keeps the seam a HealthChecker so
		// availability.Probes treats it identically to a TEI client.
		return availability.HealthCheckFunc(func(ctx context.Context) error { return nil })
	case "", config.EmbedderTierTEI:
		endpoint, err := config.ResolveTEIEndpoint("")
		if err != nil {
			warn(logSink, "status: TEI health seam disabled: %v", err)
			return nil
		}
		c, cerr := tei.New(tei.Options{BaseURL: endpoint})
		if cerr != nil {
			warn(logSink, "status: TEI health seam disabled: %v", cerr)
			return nil
		}
		return c
	default:
		warn(logSink, "status: embedder health seam disabled: unknown %s=%q",
			config.EmbedderEnvVar, tier)
		return nil
	}
}
