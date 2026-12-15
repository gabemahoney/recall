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
		out = append(out, ingest.CredentialReport{Credential: r.key, State: r.state,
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
		// A duplicate keeps its accepted token, but can lose or regain priority
		// at this boundary. Transient failures reuse an accepted token too.
		if credentialState(state) || !r.client.Authenticated() {
			c.mu.Lock()
			r.attempted = true
			r.lastAttempt = c.clock.Now()
			c.mu.Unlock()
			identity, err := r.client.Authenticate(ctx)
			if err != nil {
				c.failReader(r, err)
				continue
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
				continue
			}
			tenant, err := bind(ctx, r.client.TeamID())
			if err != nil {
				c.failReader(r, &ingest.Error{Class: ingest.ClassInternal, Detail: "Reader Tenant binding failed"})
				continue
			}
			if tenant != r.client.TeamID() {
				c.mu.Lock()
				r.state, r.usable, r.bound = ingest.CredentialStateTenantMismatch, false, false
				r.duplicateOf, r.neededScope = "", ""
				r.err = &ingest.Error{Class: ingest.ClassAuth, Detail: fmt.Sprintf("secrets-file key %q: workspace does not match the instance Tenant", r.key)}
				c.mu.Unlock()
				continue
			}
		}
		c.mu.Lock()
		r.bound, r.usable, r.state, r.err = true, true, ingest.CredentialStateOK, nil
		r.duplicateOf, r.neededScope = "", ""
		if r.limited {
			r.state = ingest.CredentialStateRateLimited
		}
		c.mu.Unlock()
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
			if previousDuplicates[r] {
				r.client.pacer.deferStart()
			}
		}
	}
	err := c.allFailedLocked()
	c.mu.Unlock()
	return err
}

// failReader records a Reader-wide failure. It never copies arbitrary causes
// from providers or binding callbacks; clients already return fixed details.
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
// A rate-limited authentication remains unusable until the next boundary;
// this Task retains the client's synchronous wait/retry behavior.
func (c *Connector) allFailedLocked() error {
	if c.failure != nil {
		return c.failure
	}
	for _, r := range c.readers {
		if r.usable {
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

// readerError applies the staged failure rule. Only authentication failures
// from conversation/lookup calls fail a Reader; discovery fails it on any error.
func (c *Connector) readerError(r *reader, err error, discovery bool) error {
	if err == nil {
		return nil
	}
	failed := discovery || ingest.ClassOf(err) == ingest.ClassAuth
	if failed {
		c.failReader(r, err)
	}
	c.mu.Lock()
	all := c.allFailedLocked()
	c.mu.Unlock()
	if all != nil {
		return all
	}
	if failed {
		return &ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: "chosen Reader is unavailable"}
	}
	return err
}
