package worker

// Topic embedding runs after startup routing and model reconciliation. Each
// round selects in a read snapshot, builds core's embedding texts and takes
// their longest in-order prefix within 32 inputs and 65,536 bytes. Every
// embed, including a split retry, passes the optional gate as Topic work,
// carries no-truncation and uses only serve's resolved local embedder. Gate
// completion precedes outcome writes; no transaction spans a gate wait,
// embed or probe. Design: docs/architecture/topics.md, background embedding.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	// TopicEmbedMaxInputs and TopicEmbedMaxBytes bound every embed call,
	// including split single-input retries.
	TopicEmbedMaxInputs = 32
	TopicEmbedMaxBytes  = 65_536
	// DefaultTopicEmbedPollInterval also caps a configured poll interval.
	DefaultTopicEmbedPollInterval = time.Second
)

// TopicEmbedClass describes a call, before any value is charged.
type TopicEmbedClass string

const (
	TopicEmbedOK          TopicEmbedClass = "success"
	TopicEmbedRefused     TopicEmbedClass = "refused_whole"
	TopicEmbedMalformed   TopicEmbedClass = "malformed"
	TopicEmbedUnavailable TopicEmbedClass = "unavailable"
	TopicEmbedShutdown    TopicEmbedClass = "shutdown"
)

// ClassifyTopicEmbed differs from rejectedStatus: status zero is a malformed
// answer, and only explicit 400/413/422 refusals identify an input problem.
// The worker's own context, rather than a per-call timeout error, determines
// shutdown. Successful answers require one finite, store-sized vector per input.
func ClassifyTopicEmbed(ctx context.Context, inputs int, vectors [][]float32, err error) TopicEmbedClass {
	if ctx.Err() != nil {
		return TopicEmbedShutdown
	}
	if err != nil {
		var rejected *core.BackendRejectedInputError
		if errors.As(err, &rejected) {
			switch rejected.StatusCode {
			case 400, 413, 422:
				return TopicEmbedRefused
			case 0:
				return TopicEmbedMalformed
			}
		}
		return TopicEmbedUnavailable
	}
	if len(vectors) != inputs {
		return TopicEmbedMalformed
	}
	for _, vector := range vectors {
		if len(vector) != store.EmbeddingDim {
			return TopicEmbedMalformed
		}
		for _, component := range vector {
			if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
				return TopicEmbedMalformed
			}
		}
	}
	return TopicEmbedOK
}

// TopicEmbedOptions configures NewTopicEmbed. Store and Embedder are required.
type TopicEmbedOptions struct {
	Store        *store.Store
	Embedder     core.Embedder
	Gate         *embedgate.Gate
	Clock        Clock
	PollInterval time.Duration
	Log          io.Writer
	// Wake is a coalesced visible-write signal, normally SubscribeTopicWrites.
	// Its subscriber owns cancellation; nil uses polling alone.
	Wake <-chan struct{}
}

// TopicEmbedStats reports one round. Applied and Discarded describe the store
// commit; Unavailable means the worker is paused with no value charged for
// the unavailable call. A split may have earlier, independently valid outcomes.
type TopicEmbedStats struct {
	Inputs      int
	Applied     int
	Discarded   int
	Unavailable bool
}

// TopicEmbed is the Topic work producer. Round is synchronous and must not run
// concurrently with Start or another Round. Lifecycle methods are safe together.
type TopicEmbed struct {
	store        *store.Store
	embedder     core.Embedder
	gate         *embedgate.Gate
	clock        Clock
	pollInterval time.Duration
	log          io.Writer
	wake         <-chan struct{}
	paused       bool
	reprobeDelay time.Duration

	lifeMu  sync.Mutex
	started bool
	cancel  context.CancelFunc
	stopped chan struct{}
}

// NewTopicEmbed constructs a worker without subscribing or starting it.
func NewTopicEmbed(opts TopicEmbedOptions) (*TopicEmbed, error) {
	if opts.Store == nil || opts.Embedder == nil {
		return nil, errors.New("worker.NewTopicEmbed: Store and Embedder are required")
	}
	if opts.Clock == nil {
		opts.Clock = RealClock{}
	}
	if opts.Log == nil {
		opts.Log = io.Discard
	}
	if opts.PollInterval <= 0 || opts.PollInterval > DefaultTopicEmbedPollInterval {
		opts.PollInterval = DefaultTopicEmbedPollInterval
	}
	return &TopicEmbed{store: opts.Store, embedder: opts.Embedder, gate: opts.Gate,
		clock: opts.Clock, pollInterval: opts.PollInterval, log: opts.Log, wake: opts.Wake}, nil
}

// Round selects and attempts one bounded prefix. It never sleeps for probe
// backoff: the background loop owns that wait. Once unavailable, a later Round
// probes before selecting or embedding anything; durable retry eligibility
// remains the store clock's decision. Returned errors concern store operations
// or shutdown; backend errors are reduced to classes and never logged verbatim.
func (w *TopicEmbed) Round(ctx context.Context) (TopicEmbedStats, error) {
	var stats TopicEmbedStats
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if w.paused {
		if _, err := w.embedder.Probe(ctx); err != nil {
			if ctx.Err() != nil {
				return stats, ctx.Err()
			}
			w.reprobeDelay = min(w.reprobeDelay*2, DefaultMaxBackoff)
			stats.Unavailable = true
			return stats, nil
		}
		w.paused, w.reprobeDelay = false, 0
	}
	work, err := w.store.SelectTopicEmbedWork(ctx, TopicEmbedMaxInputs)
	if err != nil {
		w.logf("selection_failed", 1)
		return stats, err
	}
	var texts []string
	total := 0
	for _, candidate := range work.Candidates {
		text := core.TopicEmbeddingText(candidate.Keys, string(candidate.Bytes))
		if total+len(text) > TopicEmbedMaxBytes {
			break
		}
		texts = append(texts, text)
		total += len(text)
	}
	stats.Inputs = len(texts)
	if len(texts) == 0 {
		return stats, nil
	}
	candidates := work.Candidates[:len(texts)]
	vectors, class, err := w.embed(ctx, texts)
	if err != nil {
		return stats, err
	}
	w.logf(string(class), len(texts))
	var outcomes []store.TopicEmbedOutcome
	if len(texts) > 1 && (class == TopicEmbedRefused || class == TopicEmbedMalformed) {
		for i, text := range texts {
			vectors, class, err = w.embed(ctx, []string{text})
			if err != nil {
				return stats, err
			}
			w.logf(string(class), 1)
			outcome, unavailable, err := w.singleOutcome(ctx, work.Model, candidates[i], vectors, class)
			if err != nil {
				return stats, err
			}
			if unavailable {
				stats.Unavailable = true
				break
			}
			outcomes = append(outcomes, outcome)
		}
	} else if class == TopicEmbedOK {
		for i, candidate := range candidates {
			outcomes = append(outcomes, topicOutcome(work.Model, candidate, store.TopicEmbedSuccess, vectors[i]))
		}
	} else {
		outcome, unavailable, err := w.singleOutcome(ctx, work.Model, candidates[0], vectors, class)
		if err != nil {
			return stats, err
		}
		stats.Unavailable = unavailable
		if !unavailable {
			outcomes = append(outcomes, outcome)
		}
	}
	if stats.Unavailable {
		w.paused, w.reprobeDelay = true, DefaultBaseBackoff
	}
	// A shutdown during a split abandons all collected outcomes. In
	// particular no refusal or malformed answer is charged by stopping.
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if len(outcomes) != 0 {
		result, err := w.store.WriteTopicEmbedOutcomes(ctx, outcomes)
		if err != nil {
			w.logf("write_failed", len(outcomes))
			return stats, err
		}
		stats.Applied, stats.Discarded = result.Applied, result.Discarded
		w.logf("applied", stats.Applied)
		w.logf("discarded", stats.Discarded)
	}
	return stats, nil
}

func topicOutcome(model string, candidate store.TopicEmbedCandidate, kind store.TopicEmbedOutcomeKind, vector []float32) store.TopicEmbedOutcome {
	return store.TopicEmbedOutcome{Owner: candidate.Owner, ValueNumber: candidate.ValueNumber,
		KeyVersion: candidate.KeyVersion, Model: model, Kind: kind, Vector: vector}
}

func (w *TopicEmbed) singleOutcome(ctx context.Context, model string, candidate store.TopicEmbedCandidate, vectors [][]float32, class TopicEmbedClass) (store.TopicEmbedOutcome, bool, error) {
	kind := store.TopicEmbedRefused
	var vector []float32
	switch class {
	case TopicEmbedOK:
		kind, vector = store.TopicEmbedSuccess, vectors[0]
	case TopicEmbedMalformed:
		if _, err := w.embedder.Probe(ctx); err != nil {
			if ctx.Err() != nil {
				return store.TopicEmbedOutcome{}, false, ctx.Err()
			}
			return store.TopicEmbedOutcome{}, true, nil
		}
		kind = store.TopicEmbedChargedFailure
	case TopicEmbedUnavailable:
		return store.TopicEmbedOutcome{}, true, nil
	case TopicEmbedShutdown:
		return store.TopicEmbedOutcome{}, false, ctx.Err()
	}
	return topicOutcome(model, candidate, kind, vector), false, nil
}

func (w *TopicEmbed) embed(ctx context.Context, texts []string) ([][]float32, TopicEmbedClass, error) {
	batch, err := w.gate.AdmitTopicWork(ctx, len(texts))
	if err != nil {
		return nil, TopicEmbedShutdown, err
	}
	defer batch.Done()
	vectors, err := w.embedder.Embed(core.WithNoTruncation(ctx), texts)
	batch.Done()
	class := ClassifyTopicEmbed(ctx, len(texts), vectors, err)
	if class == TopicEmbedShutdown {
		return nil, class, ctx.Err()
	}
	return vectors, class, nil
}

// Start runs one loop; calling it while started is harmless. Stop cancels this
// worker's context, including gate waits, probes and in-flight embed calls.
func (w *TopicEmbed) Start(ctx context.Context) error {
	w.lifeMu.Lock()
	defer w.lifeMu.Unlock()
	if w.started {
		return nil
	}
	ctx, w.cancel = context.WithCancel(ctx)
	w.stopped = make(chan struct{})
	stopped, cancel := w.stopped, w.cancel
	w.started = true
	go func() {
		defer close(stopped)
		defer cancel()
		for ctx.Err() == nil {
			stats, err := w.Round(ctx)
			if ctx.Err() != nil {
				return
			}
			if w.paused {
				w.clock.Sleep(ctx, w.reprobeDelay)
			} else if err != nil || stats.Applied == 0 {
				w.wait(ctx)
			}
		}
	}()
	return nil
}

// Stop cancels work and waits for the loop to exit, bounded by ctx. It is
// idempotent; serve stops the worker before closing its subscription and store.
func (w *TopicEmbed) Stop(ctx context.Context) error {
	w.lifeMu.Lock()
	if !w.started {
		w.lifeMu.Unlock()
		return nil
	}
	w.cancel()
	stopped := w.stopped
	w.lifeMu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-stopped:
		w.lifeMu.Lock()
		if w.stopped == stopped {
			w.started = false
		}
		w.lifeMu.Unlock()
		return nil
	}
}

func (w *TopicEmbed) wait(ctx context.Context) {
	// Use the worker clock for polls as well as backoff. Cancel and join
	// the sleep on a wake, so no timer goroutine survives a poll or Stop.
	sleepCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.clock.Sleep(sleepCtx, w.pollInterval)
	}()
	select {
	case <-ctx.Done():
	case <-w.wake:
	case <-done:
	}
	cancel()
	<-done
}

func (w *TopicEmbed) logf(class string, count int) {
	// Like the other workers, a failed diagnostic write is nonfatal.
	_, _ = fmt.Fprintf(w.log, "topic embed: class=%s count=%d\n", class, count)
}
