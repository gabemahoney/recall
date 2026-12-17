package slackconn

// Ordered Reader lifecycle, shared by discovery and routed calls. The runner
// serializes cycle operations; c.mu protects concurrent report snapshots.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ReaderConfig supplies one non-secret key and its lazy token provider.
type ReaderConfig struct {
	Key   string
	Token TokenProvider
	// ConfigureClient adjusts observers, transport and timeouts before creation.
	// Common clock, base URL, credentials and shared window remain fixed.
	ConfigureClient func(*ClientConfig)
}

type reader struct {
	key                               string
	client                            *Client
	state                             ingest.CredentialState
	identity                          string
	duplicateOf                       string
	neededScope                       string
	lastAttempt                       time.Time
	attempted, bound, usable, limited bool
	err                               *ingest.Error
	// listing holds only a complete listing from the current cycle.
	listing map[string]ConversationInfo
	// Exclusions never erase complete-listing provenance. Only the two absence
	// codes also withdraw membership evidence for the rest of this cycle.
	excluded  map[string]string
	withdrawn map[string]bool
}

func credentialState(s ingest.CredentialState) bool {
	return s == ingest.CredentialStateAuth || s == ingest.CredentialStateMissingScope || s == ingest.CredentialStateTenantMismatch
}

// UseTenantBinder installs the runner's instance-scoped durable binding.
func (c *Connector) UseTenantBinder(bind func(context.Context, string) (string, error)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bind = bind
}

// CredentialReports returns a detached, configuration-ordered snapshot.
func (c *Connector) CredentialReports() []ingest.CredentialReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ingest.CredentialReport, 0, len(c.readers))
	for _, r := range c.readers {
		id := r.identity
		if !r.bound || r.state == ingest.CredentialStateTenantMismatch {
			id = ""
		}
		state := r.state
		// Usable Readers report live holds and limits observed this cycle.
		// Do not cache this in r.state: an inherited hold can expire mid-cycle.
		if r.usable && (r.limited || r.client.held()) {
			state = ingest.CredentialStateRateLimited
		}
		out = append(out, ingest.CredentialReport{Credential: r.key, State: state,
			NativePosterID: id, DuplicateOf: r.duplicateOf, NeededScope: r.neededScope})
	}
	return out
}

func (c *Connector) startReaders(ctx context.Context, newCycle, retryTransient bool) error {
	c.mu.Lock()
	c.failure = nil
	c.mu.Unlock()
	previousDuplicates := make(map[*reader]bool)
	for _, r := range c.readers {
		c.mu.Lock()
		previousDuplicates[r] = r.state == ingest.CredentialStateDuplicate
		if newCycle {
			r.listing = nil
			r.limited = false
			r.excluded = nil
			r.withdrawn = nil
		}
		state, attempted, lastAttempt, usable := r.state, r.attempted, r.lastAttempt, r.usable
		c.mu.Unlock()
		// Transients last until a new cycle or a later failed-reauth retry
		// boundary. An immediate Reauthenticate must not revive them.
		if !newCycle && !retryTransient && attempted && !usable && !credentialState(state) && state != ingest.CredentialStateDuplicate {
			continue
		}
		if credentialState(state) && attempted && c.clock.Now().Before(lastAttempt.Add(ingest.AuthRetryInterval)) {
			continue
		}
		c.activateReader(ctx, r)
	}
	c.mu.Lock()
	seen := map[string]string{}
	for _, r := range c.readers {
		if !r.usable {
			continue
		}
		if first, ok := seen[r.identity]; ok {
			r.state, r.duplicateOf, r.usable = ingest.CredentialStateDuplicate, first, false
		} else {
			seen[r.identity] = r.key
			c.admitReaderLocked(r, previousDuplicates[r])
		}
	}
	c.mu.Unlock()
	return c.ensureUsable(ctx)
}

// admitReaderLocked records only a selected, Tenant-accepted owner, never a
// Reader merely activated for duplicate selection. c.mu must be held. A new
// owner waits a full window from admission without changing per-key history,
// even if the previous owner's sends are old or absent.
func (c *Connector) admitReaderLocked(r *reader, promoted bool) {
	previous, known := c.lastOwnerByIdentity[r.identity]
	if !known && len(c.lastOwnerByIdentity) == len(c.readers) {
		remembered := make(map[string]bool, len(c.readers))
		for _, other := range c.readers {
			remembered[other.identity] = true
		}
		// The admitted identity is remembered but absent from the full map,
		// so at least one old entry is no longer remembered by any Reader.
		for identity := range c.lastOwnerByIdentity {
			if !remembered[identity] {
				delete(c.lastOwnerByIdentity, identity)
				c.ownerHistoryIncomplete = true
				break
			}
		}
	}
	if promoted || (known && previous != r.key) || (!known && c.ownerHistoryIncomplete) {
		r.client.pacer.deferStart()
	}
	c.lastOwnerByIdentity[r.identity] = r.key
}

// activateReader reuses accepted tokens and binds successful authentication.
// Callers decide retry timing and final owner admission; temporary usability
// here neither promotes a duplicate nor overwrites ownership history.
func (c *Connector) activateReader(ctx context.Context, r *reader) {
	if credentialState(r.state) || !r.client.Authenticated() {
		c.mu.Lock()
		r.attempted = true
		r.lastAttempt = c.clock.Now()
		c.mu.Unlock()
		identity, err := r.client.Authenticate(ctx)
		if err != nil {
			c.failReader(r, err)
			return
		}
		c.mu.Lock()
		changed := r.identity != "" && r.identity != identity
		r.identity, r.bound = identity, false
		c.mu.Unlock()
		if changed {
			r.client.pacer.deferStart()
		}
	}
	c.mu.Lock()
	bound, bind := r.bound, c.bind
	c.mu.Unlock()
	if !bound {
		if bind == nil {
			c.failReader(r, &ingest.Error{Class: ingest.ClassInternal, Detail: "Reader Tenant binding is unavailable"})
			return
		}
		tenant, err := bind(ctx, r.client.TeamID())
		if err != nil {
			c.failReader(r, &ingest.Error{Class: ingest.ClassInternal, Detail: "Reader Tenant binding failed"})
			return
		}
		if tenant != r.client.TeamID() {
			c.mu.Lock()
			r.state, r.usable, r.bound = ingest.CredentialStateTenantMismatch, false, false
			r.duplicateOf, r.neededScope = "", ""
			r.err = &ingest.Error{Class: ingest.ClassAuth, Detail: fmt.Sprintf("secrets-file key %q: workspace does not match the instance Tenant", r.key)}
			c.mu.Unlock()
			return
		}
	}
	c.mu.Lock()
	r.bound, r.usable, r.state, r.err = true, true, ingest.CredentialStateOK, nil
	r.duplicateOf, r.neededScope = "", ""
	c.mu.Unlock()
}

// failReader records a Reader-wide failure. It never copies arbitrary causes
// from providers or binding callbacks; clients already return fixed details.
// Remembered identity and ownership survive failure, including loss of every
// usable Reader, so a later recovery cannot skip a handoff wait.
func (c *Connector) failReader(r *reader, err error) {
	var e *ingest.Error
	if !errors.As(err, &e) {
		e = &ingest.Error{Class: ingest.ClassInternal, Detail: "Reader request failed"}
	}
	state := ingest.CredentialState(e.Class)
	if !state.Valid() {
		state = ingest.CredentialStateInternal
	}
	var api *APIError
	needed := ""
	if errors.As(err, &api) && api.Code == "missing_scope" {
		state, needed = ingest.CredentialStateMissingScope, api.NeededScope
	}
	c.mu.Lock()
	r.state, r.err, r.usable = state, e, false
	r.neededScope, r.duplicateOf = needed, ""
	c.mu.Unlock()
}

// allFailedLocked chooses one failure in configuration order and latches it.
// An authentication hold is recoverable, so it never latches a failure.
func (c *Connector) allFailedLocked() error {
	if c.failure != nil {
		return c.failure
	}
	for _, r := range c.readers {
		if r.usable || r.state == ingest.CredentialStateRateLimited {
			return nil
		}
	}
	var first, transient *reader
	for _, r := range c.readers {
		if r.state == ingest.CredentialStateDuplicate {
			continue
		}
		if first == nil {
			first = r
		}
		if !credentialState(r.state) && transient == nil {
			transient = r
		}
	}
	chosen, class := first, ingest.ClassAuth
	if transient != nil {
		chosen, class = transient, ingest.ErrorClass(transient.state)
	}
	detail := "no usable Reader"
	if chosen != nil && chosen.err != nil {
		detail = chosen.err.Detail
	}
	c.failure = &ingest.Error{Class: class, Detail: detail}
	return c.failure
}

// ensureUsable is the common instance recovery path, including mid-call loss
// of the last usable Reader. Only auth holds wait here, never method pacing.
func (c *Connector) ensureUsable(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: "Reader recovery: cancelled", Err: err}
		}
		c.mu.Lock()
		failure := c.allFailedLocked()
		usable := false
		var held *reader
		var earliest time.Time
		for _, r := range c.readers {
			usable = usable || r.usable
			if !r.usable && r.state == ingest.CredentialStateRateLimited {
				until := r.client.HoldUntil(MethodAuthTest)
				if held == nil || until.Before(earliest) {
					held, earliest = r, until
				}
			}
		}
		c.mu.Unlock()
		if failure != nil {
			return failure
		}
		if usable {
			return nil
		}
		if err := c.waitHold(ctx, MethodAuthTest, earliest); err != nil {
			return err
		}
		c.activateReader(ctx, held)
		c.mu.Lock()
		if held.usable {
			// No Reader was usable before this recovery. Existing duplicates
			// remain unavailable until a cycle or reauthentication boundary.
			c.admitReaderLocked(held, false)
		}
		c.mu.Unlock()
	}
}

func (c *Connector) waitHold(ctx context.Context, method string, until time.Time) error {
	if delay := until.Sub(c.clock.Now()); delay > 0 {
		c.clock.Sleep(ctx, delay)
	}
	if err := ctx.Err(); err != nil {
		return &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: method + ": cancelled", Err: err}
	}
	return nil
}

// readerOutcome records only allowed failover outcomes. A terminal answer
// remains local to the step, except that discovery failures fail that Reader.
func (c *Connector) readerOutcome(r *reader, method, subject string, err error, discovery bool) bool {
	if err == nil {
		return false
	}
	if ingest.ClassOf(err) == ingest.ClassRateLimited {
		return true
	}
	if discovery || ingest.ClassOf(err) == ingest.ClassAuth {
		c.failReader(r, err)
		return true
	}
	if method != MethodConversationsHistory && method != MethodConversationsReplies && method != MethodConversationsMembers {
		return false
	}
	var api *APIError
	if !errors.As(err, &api) {
		return false
	}
	switch api.Code {
	case "channel_not_found", "not_in_channel", "access_denied", "channel_is_limited_access", "method_not_supported_for_channel_type", "ekm_access_denied", "team_access_not_granted":
		c.mu.Lock()
		if r.excluded == nil {
			r.excluded = map[string]string{}
		}
		r.excluded[subject] = api.Code
		if api.Code == "channel_not_found" || api.Code == "not_in_channel" {
			if r.withdrawn == nil {
				r.withdrawn = map[string]bool{}
			}
			r.withdrawn[subject] = true
		}
		c.mu.Unlock()
		return true
	}
	return false
}
