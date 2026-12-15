package slackconn

// Reader selection is deterministic over public subject IDs and Reader keys.

import (
	"context"
	"hash/fnv"
	"net/url"
	"sort"

	"github.com/gabemahoney/recall/internal/ingest"
)

func readerRank(subject, key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(subject)) // hash writes never fail
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}

// rankedReadersLocked retains the full order for future failover. Stable sort
// makes configuration order the tie breaker, independent of map iteration.
func (c *Connector) rankedReadersLocked(subject string, conversation bool) []*reader {
	var out []*reader
	for _, r := range c.readers {
		if !r.usable {
			continue
		}
		if conversation {
			if _, ok := r.listing[subject]; !ok {
				continue
			}
		}
		out = append(out, r)
	}
	sort.SliceStable(out, func(i, j int) bool { return readerRank(subject, out[i].key) > readerRank(subject, out[j].key) })
	return out
}

func (c *Connector) chooseReader(subject string, conversation bool) (*reader, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.allFailedLocked(); err != nil {
		return nil, err
	}
	eligible := c.rankedReadersLocked(subject, conversation)
	if len(eligible) == 0 {
		return nil, &ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: "no eligible Reader for the conversation"}
	}
	return eligible[0], nil
}

func (c *Connector) callReader(ctx context.Context, r *reader, method string, params url.Values, out any) error {
	c.mu.Lock()
	err := c.allFailedLocked()
	usable := r.usable
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if !usable {
		return &ingest.Error{Class: ingest.ClassConversationUnavailable, Detail: "chosen Reader is unavailable"}
	}
	return c.readerError(r, r.client.Call(ctx, method, params, out), false)
}
