package core

// Posters on query hits.
//
// Every envelope a query returns carries `posters`: one entry per
// distinct author of its constituents that is a known poster, in order
// of first appearance among the constituents, each with its poster ID,
// the distinct author names recorded at ingest on this envelope's
// constituents by that poster (constituent order) and the poster's
// current name (null when unknown). The constituents are all delivered
// ones, matched and context alike, so a chunk envelope (which carries no
// author) lists the posters of its whole conversation span.
//
// # Where it runs
//
// attachHitPosters is unexported and runs exactly once per returned
// result list, after visibility filtering and after page slicing: at the
// end of the single-shot Query (over the final list it returns) and in
// QueryPage over the sliced page only (QueryPage calls queryEnvelopes,
// which runs the gates and runQueryPipeline without attaching posters,
// so the widened retrieval list is never read for posters). It covers
// every envelope shape uniformly (singletons, chunk folds, both direct
// chunk legs) and every mode, because it works on the assembled
// envelopes, not inside any leg.
//
// # Visibility
//
// Only the visibility-filtered query path reaches it, and it takes that
// path's store restriction: the per-item read (store.ItemAuthorsAtIngest)
// applies it, so an item outside the caller's visible set contributes
// nothing even if it somehow reached an envelope. The poster read
// (store.PosterCurrentNames) reads open poster records only.
//
// # Cost
//
// Two batched reads per result list, each one query over the whole set
// (every constituent of every envelope; then every distinct author),
// never one per envelope. An empty list, or a list with no authors,
// issues fewer or none.
//
// # Additivity
//
// An envelope with no known-poster author keeps Posters nil, so its JSON
// has no `posters` key and is byte-identical to the envelope before the posters
// field existed.
// Open mode has no poster records: only connector ingest creates them
// (InsertConnectorItem, ApplyConnectorEdit, the membership snapshot),
// and a configured connector sets the latch, ending open mode. Legacy
// Slack authors are native IDs without an `instance:` prefix, so legacy
// envelopes in a connector deployment never match a poster ID either.
// Both outputs are therefore unchanged. Author is untouched.

import (
	"context"
	"fmt"
	"slices"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// attachHitPosters sets Posters on every envelope of envs in place.
// restr is the restriction of the caller's visibility decision, the same
// one the query that produced envs ran under.
func attachHitPosters(ctx context.Context, s *store.Store, envs []coretype.Envelope, restr store.ConversationRestriction) error {
	if len(envs) == 0 {
		return nil
	}
	n := 0
	for i := range envs {
		n += len(envs[i].Constituents)
	}
	ids := make([]int64, 0, n)
	seenID := make(map[int64]struct{}, n)
	for i := range envs {
		for _, c := range envs[i].Constituents {
			if _, dup := seenID[c.ItemID]; dup {
				continue
			}
			seenID[c.ItemID] = struct{}{}
			ids = append(ids, c.ItemID)
		}
	}
	items, err := s.ItemAuthorsAtIngest(ctx, ids, restr)
	if err != nil {
		return fmt.Errorf("core: hit posters: %w", err)
	}

	authors := make([]string, 0)
	seenAuthor := make(map[string]struct{})
	for _, id := range ids {
		a := items[id].Author
		if a == "" {
			continue
		}
		if _, dup := seenAuthor[a]; dup {
			continue
		}
		seenAuthor[a] = struct{}{}
		authors = append(authors, a)
	}
	known, err := s.PosterCurrentNames(ctx, authors)
	if err != nil {
		return fmt.Errorf("core: hit posters: %w", err)
	}
	if len(known) == 0 {
		return nil
	}

	for i := range envs {
		envs[i].Posters = envelopePosters(envs[i].Constituents, items, known)
	}
	return nil
}

// envelopePosters builds one envelope's Posters from its constituents in
// constituent order: an entry per distinct known-poster author at its
// first appearance, accumulating that author's distinct recorded names
// at ingest. Nil when no constituent author is a known poster.
func envelopePosters(cs []coretype.Constituent, items map[int64]store.ItemAuthorAtIngest, known map[string]string) []coretype.HitPoster {
	var (
		out   []coretype.HitPoster
		index map[string]int
	)
	for _, c := range cs {
		it, ok := items[c.ItemID]
		if !ok || it.Author == "" {
			continue
		}
		current, isPoster := known[it.Author]
		if !isPoster {
			continue
		}
		j, seen := index[it.Author]
		if !seen {
			if index == nil {
				index = make(map[string]int)
			}
			j = len(out)
			index[it.Author] = j
			out = append(out, coretype.HitPoster{
				PosterID:      it.Author,
				NamesAtIngest: make([]string, 0, 1),
				CurrentName:   optionalName(current),
			})
		}
		if it.NameAtIngest != "" && !slices.Contains(out[j].NamesAtIngest, it.NameAtIngest) {
			out[j].NamesAtIngest = append(out[j].NamesAtIngest, it.NameAtIngest)
		}
	}
	return out
}
