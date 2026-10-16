package testkit

// E15 upgrade-test fake embedder (t3.o7w.zn.3b.f1).
//
// # Purpose
//
// E15's model-upgrade acceptance tests need an in-process embedder that
// can (a) pretend to be three distinguishable models that produce
// different deterministic vector spaces — so a "config names model B,
// DB records model A" mismatch is visible in rankings and by identity
// string — and (b) simulate the four backend failure modes E15 must
// route around at startup and during upgrade entry:
//
//   - probe refuses (SR-4.2 "unservable" refusal case);
//   - probe reports an arbitrary dimension (SR-4.2 "dimension mismatch");
//   - embedding is slow (drives the "upgrade in progress, progress
//     ticks" acceptance);
//   - embedding pauses at a chosen call count so a test can freeze the
//     re-embed lifecycle at a known point and inspect status;
//   - embedding fails after a successful probe but before the first
//     embed call (never-wedge acceptance: the process must exit rather
//     than idle not_operational).
//
// # Why in-process wrappers, not subprocess env seams
//
// This file exposes core.Embedder-implementing wrappers. Tests that
// build the embedder in-process (testkit.Load with EmbedderOptions,
// unit-tier tests using the fake directly) can wire the faults
// straight in.
//
// The E15 acceptance tests that drive the resident `recall serve`
// subprocess (StartServe) will need parallel env-var seams landing in
// `internal/embed/fake` so the subprocess's fake reports the requested
// model ID and enters the requested fault mode — that piece is scoped
// to a follow-up landing (Engineer-owned when Task 2 lands) because it
// requires a change under internal/. Until then, this file gives the
// unit-tier tests all their needed knobs, and the exported model
// IDs / seeds pin the identifiers the subprocess seams must honour so
// there is one source of truth for the model-A / model-B contract.
//
// # Determinism
//
// Distinct PRNG seeds produce mutually-independent orthonormal
// bases from fake.generateBasis (modified Gram-Schmidt over a seeded
// stream — same seed produces the same basis on every build). Given
// the same concept table but different bases, the same query text
// ranks corpus items in a different order under each space — the
// self-test in upgrade_embedder_test.go pins that property against
// the E14 corpus fixtures.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
)

// UpgradeFakeModelIDAlpha / UpgradeFakeModelIDBeta / UpgradeFakeModelIDGamma are named
// model modes E15 upgrade tests use. Deliberately prefixed
// "recall-fake-upgrade-" so the identifiers cannot collide with the
// default fake.ModelID ("recall-fake-embedder-v1") that the SR-8
// unit-tier tests already exercise — an accidental cross-wire between
// suites shows up as a fatal test-time refusal rather than a silent
// pass.
const (
	UpgradeFakeModelIDAlpha = "recall-fake-upgrade-alpha"
	UpgradeFakeModelIDBeta  = "recall-fake-upgrade-beta"
	UpgradeFakeModelIDGamma = "recall-fake-upgrade-gamma"
)

// UpgradeFakeSeedAlpha / UpgradeFakeSeedBeta / UpgradeFakeSeedGamma are PRNG seeds
// paired with the model IDs. Distinct high-entropy values so the
// Gram-Schmidt basis for each is independent of the other — the
// property that makes the two vector spaces produce different rankings
// for the same query.
const (
	UpgradeFakeSeedAlpha uint64 = 0xA1FA_5EED_A1FA_5EED
	UpgradeFakeSeedBeta  uint64 = 0xBE7A_5EED_BE7A_5EED
	UpgradeFakeSeedGamma uint64 = 0x6A33_5EED_6A33_5EED
)

// UpgradeFakeAllModelIDs enumerates every model ID this file exposes
// in a stable order. Kept so tests iterate the models without repeating
// literals.
var UpgradeFakeAllModelIDs = []string{
	UpgradeFakeModelIDAlpha,
	UpgradeFakeModelIDBeta,
	UpgradeFakeModelIDGamma,
}

// upgradeFakeSeedFor maps a supported model ID to its paired seed.
// Unknown IDs return (0, false) so the constructor can refuse rather
// than silently reuse the default fake seed.
func upgradeFakeSeedFor(modelID string) (uint64, bool) {
	switch modelID {
	case UpgradeFakeModelIDAlpha:
		return UpgradeFakeSeedAlpha, true
	case UpgradeFakeModelIDBeta:
		return UpgradeFakeSeedBeta, true
	case UpgradeFakeModelIDGamma:
		return UpgradeFakeSeedGamma, true
	}
	return 0, false
}

// UpgradeFakeOption tunes an UpgradeFakeEmbedder. Options are pure
// setters; validation lives on NewUpgradeFakeEmbedder so a caller
// combining several sees one set of errors.
type UpgradeFakeOption func(*upgradeFakeConfig)

type upgradeFakeConfig struct {
	failureMarker     string
	chargedFailure    bool
	dim               int
	refuseProbeIf     map[string]struct{} // config model IDs to refuse probe on
	refuseProbeAlways bool
	slowEmbed         time.Duration
	pauseAfter        int
	failAfterProbe    bool
}

// UpgradeFakeWithProbeDimension makes Probe report d as the served
// dimension regardless of the underlying fake's basis dimension. Used
// to drive the SR-4.2 dimension-mismatch refusal at startup (E15
// config loader): a d that differs from store.EmbeddingDim triggers
// the refusal path deterministically.
//
// A non-positive d is silently ignored (caller bug; the default is
// the fake's real dimension, which is store.EmbeddingDim).
func UpgradeFakeWithProbeDimension(d int) UpgradeFakeOption {
	return func(c *upgradeFakeConfig) {
		if d > 0 {
			c.dim = d
		}
	}
}

// UpgradeFakeRefuseProbeForModel arms the fake to refuse Probe with a
// BackendUnreachableError when the resident-process's configured model
// ID (recorded on the embedder at construction) matches configModelID.
// Semantics mirror the SR-4.2 "unservable" refusal case: the backend
// is reachable in principle but has no such model.
//
// This variant is the natural shape for a subprocess seam later:
// "refuse when the config asks for X" is the exact question the
// resident process asks its embedder at startup.
func UpgradeFakeRefuseProbeForModel(configModelID string) UpgradeFakeOption {
	return func(c *upgradeFakeConfig) {
		if configModelID == "" {
			return
		}
		if c.refuseProbeIf == nil {
			c.refuseProbeIf = map[string]struct{}{}
		}
		c.refuseProbeIf[configModelID] = struct{}{}
	}
}

// UpgradeFakeRefuseProbeAlways is the unconditional variant — Probe
// returns BackendUnreachableError regardless of the model ID the
// embedder is built for. Useful for smoke checks where the caller
// does not want to bookkeep the configured-model ID.
func UpgradeFakeRefuseProbeAlways() UpgradeFakeOption {
	return func(c *upgradeFakeConfig) { c.refuseProbeAlways = true }
}

// UpgradeFakeSlowEmbed pauses d before each Embed and EmbedOne call
// returns. Used to drive the "upgrade in progress" acceptance where a
// test must observe a partial done/total before completion. A zero or
// negative duration is a no-op.
func UpgradeFakeSlowEmbed(d time.Duration) UpgradeFakeOption {
	return func(c *upgradeFakeConfig) {
		if d > 0 {
			c.slowEmbed = d
		}
	}
}

// UpgradeFakePauseAfter arms the fake to block every Embed/EmbedOne
// call that arrives AFTER the first n calls have started, until
// UpgradeFakeEmbedder.Unblock is called (or ctx expires). n <= 0 is
// treated as "pause immediately" — useful for the freeze-at-entry
// acceptance.
//
// The unblock signal is idempotent and safe to call from any
// goroutine (sync.Once). Call counts and the CallLog reflect EVERY
// invocation including calls that ultimately failed on ctx.
func UpgradeFakePauseAfter(n int) UpgradeFakeOption {
	return func(c *upgradeFakeConfig) { c.pauseAfter = n }
}

// UpgradeFakeFailAfterProbe arms the fake to return
// BackendUnreachableError from EVERY Embed/EmbedOne call after the
// first Probe succeeds. Simulates a backend that answered its
// identity probe then died before the first embed request — the
// never-wedge acceptance requires the resident process to exit
// cleanly rather than idle not_operational in that shape.
func UpgradeFakeFailAfterProbe() UpgradeFakeOption {
	return func(c *upgradeFakeConfig) { c.failAfterProbe = true }
}

// UpgradeFakeInputFailure injects a marker refusal or charged failure in this model.
func UpgradeFakeInputFailure(marker string, charged bool) UpgradeFakeOption {
	return func(c *upgradeFakeConfig) { c.failureMarker, c.chargedFailure = marker, charged }
}

// ReleaseInjection clears marker failures while preserving model identity.
func (e *UpgradeFakeEmbedder) ReleaseInjection() { e.inner.ReleaseInjection() }

// UpgradeFakeEmbedder is a testkit-side core.Embedder that impersonates
// one of the named model modes and can be armed with the fault modes
// E15 acceptance tests need. Constructed via NewUpgradeFakeEmbedder.
type UpgradeFakeEmbedder struct {
	// servedModelID is the identity Probe reports and the identity
	// against which the SR-1.4 active-model gate compares. One of
	// UpgradeFakeAllModelIDs.
	servedModelID string

	// configModelID is what the caller thinks the CONFIG names. When
	// the "refuse-probe-if" table matches, Probe returns an
	// unreachable error — the shape the resident process observes when
	// the backend can be reached but does not know the named model.
	//
	// Currently only used by the refuseProbeIf lookup; keeping it as
	// state (rather than a Probe argument) means the fault is armed
	// once at construction and the Probe seam stays identical to
	// core.Embedder's shape.
	configModelID string

	// probeDim is the dimension Probe reports. Defaults to
	// store.EmbeddingDim so a plain construction is a match; overridden
	// by UpgradeFakeWithProbeDimension for the dim-mismatch fault.
	probeDim int

	refuseProbeAlways bool
	refuseProbeIf     map[string]struct{}
	slowEmbed         time.Duration
	pauseAfter        int
	failAfterProbe    bool

	// inner is the underlying fake.Embedder built with the seeded
	// basis. Delegated to for the actual embedding math when no fault
	// is armed.
	inner *fake.Embedder

	// Concurrency state.
	mu          sync.Mutex
	probeCount  atomic.Int64
	embedCount  atomic.Int64
	callLog     []string
	pauseGate   chan struct{}
	unblockOnce sync.Once
}

// NewUpgradeFakeEmbedder builds an *UpgradeFakeEmbedder that reports
// modelID from Probe and produces vectors from the seeded basis paired
// with modelID. modelID MUST be one of the exported UpgradeFakeModelID*
// constants; anything else is a caller bug (unrecognised seed) and
// returns an error.
//
// concepts is the shared concept table (typically testkit.NewFakeConceptTable's
// result) — every model mode uses the SAME keyword→concept mapping so
// the difference between spaces lives strictly in the basis rotation,
// not in what tokens activate which axes.
func NewUpgradeFakeEmbedder(modelID string, concepts *fake.ConceptTable, opts ...UpgradeFakeOption) (*UpgradeFakeEmbedder, error) {
	seed, ok := upgradeFakeSeedFor(modelID)
	if !ok {
		return nil, fmt.Errorf("testkit.NewUpgradeFakeEmbedder: unknown modelID %q (want one of %v)",
			modelID, UpgradeFakeAllModelIDs)
	}
	if concepts == nil {
		return nil, errors.New("testkit.NewUpgradeFakeEmbedder: nil concept table")
	}
	inner, err := fake.New(concepts, fake.WithSeed(seed))
	if err != nil {
		return nil, fmt.Errorf("testkit.NewUpgradeFakeEmbedder: build inner fake: %w", err)
	}

	cfg := upgradeFakeConfig{dim: store.EmbeddingDim}
	for _, o := range opts {
		o(&cfg)
	}

	if cfg.failureMarker != "" {
		if cfg.chargedFailure {
			inner.ArmChargedFailure(cfg.failureMarker)
		} else {
			inner.ArmRefusal(cfg.failureMarker)
		}
	}
	return &UpgradeFakeEmbedder{
		servedModelID:     modelID,
		probeDim:          cfg.dim,
		refuseProbeAlways: cfg.refuseProbeAlways,
		refuseProbeIf:     cfg.refuseProbeIf,
		slowEmbed:         cfg.slowEmbed,
		pauseAfter:        cfg.pauseAfter,
		failAfterProbe:    cfg.failAfterProbe,
		inner:             inner,
		pauseGate:         make(chan struct{}),
	}, nil
}

// WithConfiguredModelID pins the "config asked for X" identity used by
// the refuse-probe-if match. Returns the receiver so it composes in a
// builder-style expression at test setup. Zero-length ID clears the
// pin (the default).
//
// Kept as a mutator rather than a constructor argument because tests
// often want to build one embedder and toggle the "configured" side
// across sub-cases.
func (e *UpgradeFakeEmbedder) WithConfiguredModelID(configModelID string) *UpgradeFakeEmbedder {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.configModelID = configModelID
	return e
}

// ServedModelID returns the model ID this embedder reports through
// Probe (and the identity the SR-1.4 active-model gate will observe).
// Exposed so tests do not repeat a literal.
func (e *UpgradeFakeEmbedder) ServedModelID() string { return e.servedModelID }

// ProbeCalls returns the total observed Probe invocations.
func (e *UpgradeFakeEmbedder) ProbeCalls() int64 { return e.probeCount.Load() }

// EmbedCalls returns the total observed Embed + EmbedOne invocations,
// including those that ultimately failed on ctx or a fault gate.
func (e *UpgradeFakeEmbedder) EmbedCalls() int64 { return e.embedCount.Load() }

// CallLog returns a snapshot of every text this embedder has been
// asked to embed, in call order. Duplicates are preserved so a
// reader can count multiplicity. Safe to call from any goroutine —
// returns a defensive copy.
func (e *UpgradeFakeEmbedder) CallLog() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, len(e.callLog))
	copy(out, e.callLog)
	return out
}

// Unblock releases every currently-parked and every future
// Embed/EmbedOne call. Idempotent; safe from any goroutine. No-op
// when PauseAfter was not armed.
func (e *UpgradeFakeEmbedder) Unblock() {
	e.unblockOnce.Do(func() { close(e.pauseGate) })
}

// Probe satisfies core.Embedder. Records the call, applies the
// refuse-probe fault if armed, and otherwise reports the served model
// ID + dimension.
func (e *UpgradeFakeEmbedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	e.probeCount.Add(1)
	if err := ctx.Err(); err != nil {
		return core.ProbeResult{}, err
	}
	if e.refuseProbeAlways {
		return core.ProbeResult{}, &core.BackendUnreachableError{
			Op:  "probe",
			Err: fmt.Errorf("testkit upgrade-fake refusing probe (armed unconditionally)"),
		}
	}
	e.mu.Lock()
	cfgID := e.configModelID
	e.mu.Unlock()
	if cfgID != "" {
		if _, hit := e.refuseProbeIf[cfgID]; hit {
			return core.ProbeResult{}, &core.BackendUnreachableError{
				Op: "probe",
				Err: fmt.Errorf(
					"testkit upgrade-fake refusing probe for configured model %q (unservable)",
					cfgID,
				),
			}
		}
	}
	return core.ProbeResult{ModelID: e.servedModelID, Dim: e.probeDim}, nil
}

// Embed satisfies core.Embedder. Applies SlowEmbed pacing and
// PauseAfter gating before delegating to the seeded fake. Records the
// input texts in CallLog.
func (e *UpgradeFakeEmbedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, errors.New("testkit.UpgradeFakeEmbedder.Embed: texts must be non-empty")
	}
	if err := e.beforeEmbed(ctx, texts); err != nil {
		return nil, err
	}
	return e.inner.Embed(ctx, texts)
}

// EmbedOne satisfies core.Embedder. See Embed for the fault-mode
// behaviour.
func (e *UpgradeFakeEmbedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	if err := e.beforeEmbed(ctx, []string{text}); err != nil {
		return nil, err
	}
	return e.inner.EmbedOne(ctx, text)
}

// beforeEmbed runs the pre-delegate checks common to Embed and
// EmbedOne: record the call, apply FailAfterProbe, honour SlowEmbed,
// then block on the pause gate if PauseAfter's threshold has been
// crossed.
func (e *UpgradeFakeEmbedder) beforeEmbed(ctx context.Context, texts []string) error {
	count := e.embedCount.Add(1)
	e.mu.Lock()
	e.callLog = append(e.callLog, texts...)
	e.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if e.failAfterProbe && e.probeCount.Load() > 0 {
		return &core.BackendUnreachableError{
			Op: "embed",
			Err: fmt.Errorf(
				"testkit upgrade-fake failing embed after successful probe (never-wedge fixture)",
			),
		}
	}
	if e.slowEmbed > 0 {
		select {
		case <-time.After(e.slowEmbed):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// PauseAfter: when armed (pauseAfter > 0) and the running count has
	// crossed the threshold, park on the gate until Unblock is called
	// or ctx expires. pauseAfter == 0 is the default (unarmed) — the
	// zero-value struct field means "PauseAfter option was never
	// passed", so calls flow through untouched. Callers wanting to
	// pause from the very first call pass n=1 (block from the second
	// call onward — the shape every acceptance scenario needs).
	if e.pauseAfter > 0 && count > int64(e.pauseAfter) {
		select {
		case <-e.pauseGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Compile-time assertion.
var _ core.Embedder = (*UpgradeFakeEmbedder)(nil)
