package worker

// Failure policy shared by the two LLM-backed drainers, ChunkWorker and
// SummaryWorker. The message embed worker keeps its own failure policy
// in embed.go.
//
// # Rejections
//
// A rejection is a failure where the backend was reached and refused
// or garbled one request: an HTTP status that blames the request's
// content (400, 413 or 422; rejectedStatus) from llama-server or from
// the embedder, such as a prompt over the chunker's context size or a
// chunk text over the embedder's token limit; a malformed or truncated
// completion; a Resolver response whose verdicts do not match its
// boundaries; or an embedder 2xx whose body does not decode or holds
// the wrong number of vectors. isRejection names the class. A row
// builds the same requests on every attempt, so a rejection of the
// row's own request repeats. A backend that refuses every request (a
// context too small for any prompt, the wrong model, a server that
// cannot take the schema, an endpoint that answers garbage) rejects
// every row the same way, though, and must not fail or permanently
// split the whole queue. So a worker acts on a rejection as the row's
// own only once its health breaker (backendHealth, one per backend per
// worker) shows that the backend still answers other requests.
//
// # The health breaker
//
// A rejection is the row's own when the backend answered some other
// request of the same attempt, or answers the probe: a re-send of the
// latest request it answered, which a working backend answers again.
// The breaker holds that probe and one state:
//
//   - healthy: the latest evidence is an answer (any answered request,
//     the probe included);
//   - refusing: the latest probe was refused, or the backend has
//     answered nothing since the worker started (no probe yet) and an
//     attempt found no answer. A new worker starts here, with a trial
//     due at once, so it never fails or splits a row before the
//     backend has answered at least once.
//
// Transitions: any answer → healthy; a refused probe, or a probe
// needed when there is none → refusing, with the next trial
// refusingTrialInterval later by the worker's Clock (starting a trial
// pushes the next one back the same way). A probe that can no longer
// be sent (errProbeGone: the summary worker's, once its chunk has been
// dissolved or deleted) counts as no probe. A probe that fails some
// other way (unreachable) proves nothing and changes no state; the
// attempt keeps nothing for that backend and is retried, and its error
// reports the probe's failure. The Clock only spaces trials; the
// classification itself never depends on time, only on the order of
// answers and refusals.
//
// At an attempt's first rejection from a backend (backendHealth.admit):
//
//   - healthy: the attempt works around it (below);
//   - refusing: the attempt stops there and is retried, one request
//     spent, except for one trial attempt per refusingTrialInterval,
//     which works around like a healthy one. The trial is how a backend
//     that answers only small requests (a context smaller than every
//     full batch) still proves healthy: its halved requests get
//     answers.
//
// The workaround of a rejected request runs in full; only then, before
// the attempt keeps a result that rests on a rejection being the row's
// own (a split, a given-up piece, a count against the row), it checks
// (refusals.rowsOwn): when no request of the attempt was answered, it
// sends the probe. Answered: the rejections are the row's own and the
// result is kept. Refused, or no probe yet: the backend appears to
// refuse every request; the attempt stops, keeps no such result for
// that backend, and the row is retried. So a backend that starts refusing
// everything costs one full workaround and the probe, after which the
// breaker stops each attempt at its first rejection, and one trial per
// refusingTrialInterval repeats that cost. The summary worker has no
// workaround: its check is the probe itself, skipped only for a row
// whose earlier rejection was already confirmed while the breaker is
// healthy. The probe never changes what a healthy backend's attempt
// sends or writes: its answer is discarded.
//
// # Outcomes
//
//	failure                        chunk: tier-2 resolver        chunk: embedder                summary
//	rejection, the row's own       batch halved, recursively;    span halved, recursively;      counts toward the row's cap;
//	                               a single boundary still       a piece of 2 or 3 items still  MaxRejectedAttempts → failed
//	                               rejected stands as a split;   rejected is given up and
//	                               the row completes             remembered; the row completes
//	rejection, backend refusing    retried without limit,        retried without limit,         retried without limit,
//	                               nothing written               nothing written by the path    not counted
//	anything else                  retried without limit         retried without limit          retried without limit
//	malformed payload              failed                        failed                         failed
//
// "Anything else" is a backend that is unreachable (connection refused,
// timeout, HTTP 5xx), one that answers with any other 4xx (a wrong
// endpoint or credentials: 401, 403, 404, 405; "busy": 408, 429), a
// cancelled context, a store error or an untyped error. It says nothing
// about the row, fails every row alike until the sidecar or its
// configuration is fixed, and never halves a batch or splits a span.
//
// A summary row's rejection count lives in its in-memory backoff entry,
// so a restart allows a fresh MaxRejectedAttempts. Once a summary row's
// rejection has been confirmed as its own, its later rejections count
// without another probe while the breaker is healthy. The pieces a
// completed chunk row gave up on, and the boundaries it left as splits
// with one item alone on each side, refused even alone or answered
// split alike, are remembered in memory too (at most maxRunSetMembers
// of each), so later rows of the conversation skip them instead of
// re-sending them, until a restart or a change to one of their items'
// text or thread grouping, or a deletion: a given-up piece's items are
// left out of every later span, as if covered, and a remembered boundary
// stands as a split without a request. A split with two or more items
// on a side needs no memory: that side's chunk covers it, so later
// rows never derive the boundary again (chunk.go).
//
// # Retried rows step aside
//
// Every retry goes through store.RetryPendingLast, which moves the row
// behind the rest of its queue. ClaimPending takes rows oldest first,
// so without that a few failing rows at the head, retried in place,
// are claimed again ahead of every younger row once one pass over them
// outlasts their backoff, and the rest of the queue never runs.
//
// # Logging
//
// Failure lines go to the worker's Log (serve passes its own log). A
// terminal failure gets one line, and so does a completed chunk row
// that worked around rejections (the halved batch, the split spans and
// every piece given up). Retries are rate-limited: at most one retry
// line per retryLogInterval, so neither an outage nor a refusing
// backend floods the log; the next line of any kind reports how many
// retries were left out. A chunk row's retry line carries the
// workarounds of its attempt, except the one of a backend the attempt
// stopped at, because it appears to refuse every request or its probe
// failed, which the line's error itself reports.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/llm"
)

// DefaultMaxRejectedAttempts is how many attempts of one summary row
// may end in a rejection that is the row's own before the row is
// marked failed. A rejection of the row's own request is
// deterministic, so the cap only has to absorb a one-off backend glitch
// reported as one; three bounds the futile load a rejected row puts on
// a shared sidecar. Overridable via SummaryOptions.
const DefaultMaxRejectedAttempts = 3

// retryLogInterval is the minimum time between two retry lines from
// one worker. The first retry after a quiet spell is logged at once.
const retryLogInterval = time.Minute

// refusingTrialInterval is the time between two trial attempts while a
// backend appears to refuse every request (backendHealth). It bounds
// the futile load of such a backend to one worked-around attempt (2n-1
// requests for the first call's n <= boundaryBatchMax boundaries, or
// one request per piece of a halved span, and the probe) per minute
// per worker, above the one request each other retried attempt
// spends, and bounds how long a recovered backend whose every pending
// row needs a workaround waits to be noticed.
const refusingTrialInterval = time.Minute

// maxBackoffExclusions caps the row IDs one claim skips for backoff.
// The list becomes a SQL `NOT IN (?,…)`, and during an outage every
// row fails, so uncapped it grows with the queue. Leaving a row off
// the list is harmless: a retried row sits behind every other pending
// row (RetryPendingLast), so it is claimed early only once the rows
// ahead of it have been tried, and an early retry costs one attempt.
const maxBackoffExclusions = 256

// backoffExclusions returns the bounded claim exclusions shared by the
// embed, chunk and summary workers. The caller holds its backoff mutex.
func backoffExclusions(backoff map[int64]backoffEntry, now time.Time) []int64 {
	var out []int64
	for id, e := range backoff {
		if now.Before(e.notBefore) {
			out = append(out, id)
			if len(out) == maxBackoffExclusions {
				break
			}
		}
	}
	return out
}

// isRejection reports whether err is a rejection (see the file header):
// the backend refused or garbled one request, so a retry of the same
// request would fail the same way. A backend's refusal counts only when
// its status blames the request's content (rejectedStatus).
func isRejection(err error) bool {
	var req *llm.BackendRejectedRequestError
	if errors.As(err, &req) {
		return rejectedStatus(req.StatusCode)
	}
	var in *core.BackendRejectedInputError
	if errors.As(err, &in) {
		return rejectedStatus(in.StatusCode)
	}
	return llm.IsMalformedResponse(err) || errors.Is(err, errVerdictMismatch)
}

// rejectedStatus reports whether the HTTP status of a backend's refusal
// blames the request's content, so a different request may pass where
// this one did not: 400 Bad Request (llama-server's answer to a prompt
// over its context; TEI's to an empty input), 413 Content Too Large (a
// body over the server's limit) or 422 Unprocessable Content (TEI's
// answer to an input over its token limit or one it cannot tokenize).
// Zero, a refusal with no HTTP status (an embedder 2xx whose body does
// not decode), counts too: an endpoint that garbles every answer is
// caught by the health breaker like any backend that refuses
// everything. Every other 4xx is about the endpoint, the credentials or
// the load (401, 403, 404 and 405 from a wrong URL or key; 408 and 429
// "busy"; TEI's 424 inference failure), so it fails every row alike
// and is retried like an outage.
func rejectedStatus(code int) bool {
	switch code {
	case 0, http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// errBackendRefusing marks an attempt stopped because its backend
// appears to refuse every request (see the file header). It is not a
// rejection: the row is retried without limit and nothing counts
// against it.
var errBackendRefusing = errors.New("appears to refuse every request, not only this row's")

// errProbeGone is a probe's report that it can no longer re-send the
// request it was made from, so it sent nothing: the summary worker's,
// once the chunk it summarised has been dissolved or deleted. The
// breaker treats it as no probe yet (confirm).
var errProbeGone = errors.New("the probe's request can no longer be sent")

// backendHealth is one worker's health breaker for one backend (see
// the file header). It is safe for concurrent use; it never holds its
// lock across a request.
type backendHealth struct {
	name  string // the sidecar as the operator knows it: "chunker", "embedder"
	hint  string // what to check when it refuses everything
	clock Clock

	mu      sync.Mutex
	healthy bool                        // the latest evidence is an answer
	trialAt time.Time                   // when not healthy: the earliest next trial
	probe   func(context.Context) error // re-sends the latest answered request; nil until the first answer
}

func newBackendHealth(name, hint string, clock Clock) *backendHealth {
	return &backendHealth{name: name, hint: hint, clock: clock}
}

// answered records an answered request; probe re-sends it.
func (h *backendHealth) answered(probe func(context.Context) error) {
	h.mu.Lock()
	h.healthy, h.probe = true, probe
	h.mu.Unlock()
}

// admit is called at an attempt's first rejection from the backend. It
// reports whether the attempt may work around the rejection: always
// while the breaker is healthy; while it is refusing, only as a trial,
// at most once per refusingTrialInterval.
func (h *backendHealth) admit() (admitted, trial bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.healthy {
		return true, false
	}
	now := h.clock.Now()
	if now.Before(h.trialAt) {
		return false, false
	}
	h.trialAt = now.Add(refusingTrialInterval)
	return true, true
}

// confirm reports whether the backend still answers other requests,
// by sending the probe. With no probe yet, or one that can no longer
// be sent (errProbeGone), it reports false and turns the breaker
// refusing. A probe that fails other than by a rejection (the backend
// unreachable, say) proves nothing either way: confirm reports false
// with that failure as err and changes no state, and the caller
// reports it with uncheckedErr.
func (h *backendHealth) confirm(ctx context.Context) (ok bool, err error) {
	h.mu.Lock()
	probe := h.probe
	h.mu.Unlock()
	if probe == nil {
		h.refused()
		return false, nil
	}
	return h.runProbe(ctx, probe)
}

// runProbe sends probe and records its outcome, as confirm reports it.
func (h *backendHealth) runProbe(ctx context.Context, probe func(context.Context) error) (bool, error) {
	err := probe(ctx)
	if err == nil {
		h.mu.Lock()
		h.healthy = true
		h.mu.Unlock()
		return true, nil
	}
	if !isRejection(err) && !errors.Is(err, errProbeGone) {
		return false, err
	}
	h.refused()
	return false, nil
}

// refused turns the breaker refusing until the next trial.
func (h *backendHealth) refused() {
	h.mu.Lock()
	h.healthy = false
	h.trialAt = h.clock.Now().Add(refusingTrialInterval)
	h.mu.Unlock()
}

// refusingErr is the error of an attempt stopped because the backend
// appears to refuse every request; last is its latest rejection. The
// rejection is formatted, not wrapped, so the result is not itself a
// rejection.
func (h *backendHealth) refusingErr(last error) error {
	return fmt.Errorf("the %s %w (%s); its latest rejection: %v", h.name, errBackendRefusing, h.hint, last)
}

// uncheckedErr is the error of an attempt stopped because the probe
// that was to check its rejections failed other than by a rejection
// (probeErr: the backend unreachable, say), so whether the backend
// still answers other requests is unknown; last is the attempt's latest
// rejection. probeErr is wrapped and last only formatted, so the result
// is not a rejection.
func (h *backendHealth) uncheckedErr(last, probeErr error) error {
	return fmt.Errorf("could not check whether the %s still answers other requests, its probe failed: %w; its latest rejection: %v",
		h.name, probeErr, last)
}

// refusals tracks one attempt's rejections from one backend and decides
// whether the attempt may act on them as the row's own (see the file
// header).
type refusals struct {
	h *backendHealth

	first, last error // the attempt's first and latest rejection; nil when none
	answered    int   // the backend's answers to this attempt's requests
	admitted    bool  // the breaker let the attempt work around its rejections
	confirmed   bool  // the backend answered the probe (rowsOwn)
	probeErr    error // the probe failed other than by a rejection (rowsOwn): unreachable, say
	stopped     bool  // the attempt stopped and kept nothing for this backend (stop)
}

// answer records one of the attempt's requests answered; probe re-sends
// it.
func (r *refusals) answer(probe func(context.Context) error) {
	r.answered++
	r.h.answered(probe)
}

// reject records a rejection and reports whether the attempt may work
// around it. The breaker decides once, at the attempt's first one.
func (r *refusals) reject(err error) bool {
	r.last = err
	if r.first == nil {
		r.first = err
		r.admitted, _ = r.h.admit()
	}
	return r.admitted
}

// rowsOwn reports whether the attempt's rejections are the row's own:
// the backend answered another of its requests or the probe. Called
// once the workaround is done, it sends the probe only when nothing
// else was answered, and records a probe that failed other than by a
// rejection for stop.
func (r *refusals) rowsOwn(ctx context.Context) bool {
	if r.answered > 0 || r.confirmed {
		return true
	}
	r.confirmed, r.probeErr = r.h.confirm(ctx)
	return r.confirmed
}

// stop marks the attempt stopped, keeping nothing for this backend, and
// returns its error: the probe's failure when rowsOwn's probe failed
// other than by a rejection (uncheckedErr), else that the backend
// appears to refuse every request (refusingErr).
func (r *refusals) stop() error {
	r.stopped = true
	if r.probeErr != nil {
		return r.h.uncheckedErr(r.last, r.probeErr)
	}
	return r.h.refusingErr(r.last)
}

// kept reports whether the attempt worked around a rejection and kept
// the result, so its log lines should describe the workaround.
func (r *refusals) kept() bool {
	return r.first != nil && !r.stopped
}

// failureLog writes one worker's failure lines to the operator log. It
// serializes its writes so a pool of goroutines never interleaves a
// line, and rate-limits retry lines (see retry).
type failureLog struct {
	w      io.Writer
	prefix string
	clock  Clock

	mu         sync.Mutex
	lastRetry  time.Time // when the last retry line was written; zero: never
	quietRetry int       // retries left out and not yet reported
}

// newFailureLog returns a failureLog writing to w with the given line
// prefix. A nil w discards every line.
func newFailureLog(w io.Writer, prefix string, clock Clock) *failureLog {
	if w == nil {
		w = io.Discard
	}
	return &failureLog{w: w, prefix: prefix, clock: clock}
}

// printf writes one line.
func (l *failureLog) printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.write(fmt.Sprintf(format, args...))
}

// retry writes one retry line, unless a retry line was written less
// than retryLogInterval ago; then it only counts the retry, and the
// next line of any kind reports the count.
func (l *failureLog) retry(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock.Now()
	if !l.lastRetry.IsZero() && now.Sub(l.lastRetry) < retryLogInterval {
		l.quietRetry++
		return
	}
	l.lastRetry = now
	l.write(fmt.Sprintf(format, args...))
}

// write emits one prefixed line, ending with the count of retries left
// out since a line last reported one. The caller holds l.mu. A
// failed log write has nowhere better to be reported, so its error is
// dropped.
func (l *failureLog) write(line string) {
	if l.quietRetry > 0 {
		line += fmt.Sprintf(" (plus %d retries not logged)", l.quietRetry)
		l.quietRetry = 0
	}
	_, _ = fmt.Fprintf(l.w, "%s%s\n", l.prefix, line)
}
