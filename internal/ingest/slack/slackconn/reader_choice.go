package slackconn

// Reader selection is deterministic over public subject IDs and Reader keys.

import (
	"context"
	"errors"
	"hash/fnv"
	"net/url"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

func readerRank(subject, key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(subject)) // hash writes never fail
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}

// rankedReadersLocked orders eligible Readers. Stable sort
// makes configuration order the tie breaker, independent of map iteration.
func (c *Connector) rankedReadersLocked(subject string, conversation bool) []*reader {
	var out []*reader
	for _, r := range c.readers {
		if !r.usable {
			continue
		}
		if conversation {
			if r.excluded[subject] != "" || r.withdrawn[subject] {
				continue
			}
			if _, ok := r.listing[subject]; !ok {
				continue
			}
		}
		out = append(out, r)
	}
	sort.SliceStable(out, func(i, j int) bool { return readerRank(subject, out[i].key) > readerRank(subject, out[j].key) })
	return out
}

// retryReader is private to conversation exchanges. Lookup failures never
// carry it, so an author lookup cannot restart a conversation page chain.
type retryReader struct{ err error }

func (e *retryReader) Error() string { return e.err.Error() }
func (e *retryReader) Unwrap() error { return e.err }

// conversationRoute holds one invocation's current Reader across exchanges.
// Each exchange owns all token-relative cursors and resets them on replacement.
type conversationRoute struct {
	subject string
	current *reader
}

func (c *Connector) exchange(ctx context.Context, route *conversationRoute, method string, run func(*reader) error) error {
	tried := map[*reader]bool{}
	for {
		r, err := c.selectReader(ctx, route.subject, true, method, route.current, tried, false)
		if err != nil {
			return err
		}
		route.current = r
		err = run(r)
		var retry *retryReader
		if !errors.As(err, &retry) {
			return err
		}
		tried[r] = true
	}
}

func (c *Connector) callReader(ctx context.Context, r *reader, method string, params url.Values, out any) error {
	if err := c.ensureUsable(ctx); err != nil {
		return err
	}
	subject := params.Get("channel")
	c.mu.Lock()
	usable := r.usable && r.excluded[subject] == "" && !r.withdrawn[subject]
	c.mu.Unlock()
	if !usable {
		return &retryReader{&ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: "chosen Reader is unavailable"}}
	}
	err := r.client.Call(ctx, method, params, out)
	if c.readerOutcome(r, method, subject, err, false) {
		return &retryReader{err}
	}
	return err
}

// selectReader applies method holds after the one subject ranking. preferred
// retains a Fetch invocation's Reader until it becomes ineligible. tried only
// spans one exchange, so an immediate-expiry limit still visits peers first.
// waitHolds is reserved for instance-wide lookup work.
func (c *Connector) selectReader(ctx context.Context, subject string, conversation bool, method string, preferred *reader, tried map[*reader]bool, waitHolds bool) (*reader, error) {
	for {
		if err := c.ensureUsable(ctx); err != nil {
			return nil, err
		}
		c.mu.Lock()
		ranked := c.rankedReadersLocked(subject, conversation)
		// Retain the complete-listing population when classifying exhaustion:
		// an excluded or failed member plus held peers is not holds alone.
		listed := 0
		if conversation {
			for _, r := range c.readers {
				if _, ok := r.listing[subject]; ok {
					listed++
				}
			}
		}
		c.mu.Unlock()
		var chosen *reader
		var earliest time.Time
		haveDeadline := false
		for _, r := range ranked {
			until := r.client.HoldUntil(method)
			if !until.IsZero() || tried[r] {
				if until.IsZero() {
					until = c.clock.Now()
				}
				if !haveDeadline || until.Before(earliest) {
					earliest = until
					haveDeadline = true
				}
				continue
			}
			if chosen == nil || r == preferred {
				chosen = r
			}
		}
		if chosen != nil {
			return chosen, nil
		}
		if len(ranked) == 0 || listed > len(ranked) {
			return nil, &ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: "no eligible Reader for the conversation"}
		}
		if !waitHolds {
			return nil, rateLimitedError(method, max(0, earliest.Sub(c.clock.Now())))
		}
		if err := c.waitHold(ctx, method, earliest); err != nil {
			return nil, err
		}
		clear(tried)
	}
}
