package core

// Filter is the one conjunctive filter model shared across every query
// surface (SR-5.2). Later query modes (E2–E4 text, E6 recency, ...)
// receive the SAME Filter; extending it means adding a field here, not
// inventing a parallel type per mode.
//
// # Semantics (per t3.o7w.ad.pz.9t / SR-1.6)
//
//   - First-class dimensions (source, scope, after, before, author)
//     push down to the store's filtered listing.
//   - Key predicates take two shapes, discriminated by KV.ValueSet
//     (C1 decision, /tmp/tag-filter-consult.md; SR-5.2):
//     an equality pair (ValueSet=true) matches when EITHER the item's
//     metadata blob carries key K with value V OR any of the item's
//     annotations carries (Key=K, Value=V); a bare key (ValueSet=false)
//     matches when the key is PRESENT on either side, any value, any
//     annotation kind (any-value key-exists). The empty-value pair
//     (K, "", ValueSet=true) is strict empty-string equality — a
//     narrow subset of the bare form. Both shapes evaluate through ONE
//     shared function (matchesPair); SR-1.6's "by construction" is
//     satisfied because there is exactly one code path, evaluated in
//     Go over the store's ListItems(WithAnnotations:true) result.
//   - Metadata values are compared by their textual form; a JSON list
//     is compared as one formatted value, except under the
//     mentioned-poster-IDs key (coretype.MetaMentions), where an
//     equality pair matches when any element equals the value
//     (SR-4.5). Annotation values are always compared exactly.
//   - AND-composition across all dimensions.
//   - An unknown key (or a key/value pair no item carries) yields an
//     empty result, never an error.
//
// # Validation
//
//   - Malformed timestamps are rejected by callers before construction
//     (the CLI's --after / --before parse RFC3339 so the offending flag
//     can be named); NewFilter accepts already-parsed time.Time.
//   - An empty pair key is rejected at construction.
//   - After > Before is NOT an error — the deliberate documented choice
//     is "valid filter, trivially empty result" (least-committal;
//     lets callers safely combine ranges without special-casing).

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// KV is one key predicate in the metadata∪annotations predicate set.
// ValueSet discriminates the two grammar shapes (SR-5.2 / C1): when
// true the predicate is strict equality against Value (including the
// empty string — the CLI's `k=` form); when false the predicate is
// any-value key-exists (the CLI's bare `k` form) and Value is ignored.
type KV struct {
	Key      string
	Value    string
	ValueSet bool
}

// FilterSpec is the raw input the CLI (and any other binding) feeds
// into NewFilter. Timestamps are already parsed to time.Time so the
// binding can name the offending flag in its error message.
type FilterSpec struct {
	Source string
	Scope  string
	Author string
	After  time.Time
	Before time.Time
	Pairs  []KV
}

// Filter is a validated filter. Its zero value matches nothing useful;
// construct via NewFilter. Fields are unexported so the validation
// invariants (no empty pair keys; the trivial-empty flag) can't be
// bypassed by a caller assembling a Filter literal.
type Filter struct {
	source, scope, author string
	after, before         time.Time
	pairs                 []KV

	// trivialEmpty is set when After > Before. Query short-circuits to
	// an empty result without opening any transaction.
	trivialEmpty bool
}

// NewFilter validates spec and returns a Filter. See package comment
// for the validation rules.
func NewFilter(spec FilterSpec) (Filter, error) {
	f := Filter{
		source: spec.Source,
		scope:  spec.Scope,
		author: spec.Author,
		after:  spec.After,
		before: spec.Before,
	}

	for _, p := range spec.Pairs {
		if p.Key == "" {
			return Filter{}, fmt.Errorf("filter: empty pair key")
		}
		f.pairs = append(f.pairs, p)
	}

	if !spec.After.IsZero() && !spec.Before.IsZero() && spec.After.After(spec.Before) {
		// Documented choice: valid filter with a trivially-empty result.
		// Callers relying on "compose two range narrows" get intuitive
		// behavior; the alternative (an error) would force every caller
		// to pre-check ordering.
		f.trivialEmpty = true
	}

	return f, nil
}

// TrivialEmpty reports whether this filter's construction implied an
// empty result set without querying (After > Before).
func (f Filter) TrivialEmpty() bool { return f.trivialEmpty }

// Spec reconstructs the FilterSpec this Filter was built from. Used by
// the pagination codec (E5) so a cursor's normalized-query blob can
// round-trip through JSON without depending on Filter's unexported
// fields. The reconstruction is lossless: NewFilter(f.Spec()) yields a
// Filter equivalent to f.
func (f Filter) Spec() FilterSpec {
	pairs := make([]KV, 0, len(f.pairs))
	pairs = append(pairs, f.pairs...)
	return FilterSpec{
		Source: f.source,
		Scope:  f.scope,
		Author: f.author,
		After:  f.after,
		Before: f.before,
		Pairs:  pairs,
	}
}

// HasPairs reports whether the filter carries any key/value predicates.
// Used by Query to decide whether the annotation-join is needed.
func (f Filter) HasPairs() bool { return len(f.pairs) > 0 }

// hasTimeRange reports whether either the After or Before bound was
// supplied. Used by the SR-5.3 decay stage as the "explicit time range
// already constrains the time dimension" no-op guard. Unexported —
// consumed only from within package core (Query's decay callsite);
// exported access to the bounds goes through Spec() where it already is.
func (f Filter) hasTimeRange() bool {
	return !f.after.IsZero() || !f.before.IsZero()
}

// matchesItem is the single evaluation path for the pair predicates.
// SR-1.6: metadata-attached and annotation-attached pairs share this
// function; there is no second evaluation site.
func (f Filter) matchesItem(it coretype.Item) bool {
	if len(f.pairs) == 0 {
		return true
	}
	// Parse metadata JSON once per item. A malformed blob is treated
	// as "no metadata pairs" — unknown key semantics extend to
	// corrupt metadata: no error, just no match through that side.
	var meta map[string]any
	if it.MetadataJSON != "" {
		_ = json.Unmarshal([]byte(it.MetadataJSON), &meta)
	}
	for _, p := range f.pairs {
		if !matchesPair(meta, it.Annotations, p) {
			return false
		}
	}
	return true
}

// admitsItem reports whether ONE item passes EVERY active filter
// dimension at once: the first-class predicates (source, scope, after,
// before, author) AND every pair predicate. It exists for the direct
// chunk retrieval legs (query_chunk.go), whose hits are chunks, not
// pre-filtered items: their store calls narrow the candidate chunks,
// but only this per-constituent check decides WHICH constituents of a
// retrieved chunk passed, i.e. its MatchedConstituents and whether it is
// suppressed (see chunkify.go's "# Admission (SR-5.2)").
//
// The first-class checks mirror store.whereClause exactly — equality on
// source/scope/author (an absent optional field never equals a
// non-empty filter value, as SQL NULL never does) and inclusive time
// bounds compared at Unix-second granularity, the resolution the store
// persists and binds. The pair predicates go through matchesItem, so
// SR-1.6's single pair-evaluation site is preserved; the caller must
// supply items with Annotations populated whenever HasPairs() is true.
func (f Filter) admitsItem(it coretype.Item) bool {
	if f.source != "" && it.Source != f.source {
		return false
	}
	if f.scope != "" && it.Scope != f.scope {
		return false
	}
	if !f.after.IsZero() && it.Timestamp.Unix() < f.after.Unix() {
		return false
	}
	if !f.before.IsZero() && it.Timestamp.Unix() > f.before.Unix() {
		return false
	}
	if f.author != "" && it.Author != f.author {
		return false
	}
	return f.matchesItem(it)
}

// matchesPair evaluates ONE key predicate against BOTH the parsed
// metadata and the annotation slice through one code path. Extending
// the predicate grammar (later Epics) means adding a case here — no
// fan-out across surfaces.
//
// Two shapes (C1): ValueSet=false is any-value key-exists — key
// present in metadata (any value) or on any annotation row (any kind,
// any value, so a tag's empty value and a --set k=v row both match).
// ValueSet=true is strict equality as before, except that a metadata
// list under the mentions key matches element-wise (metaValueMatches).
func matchesPair(meta map[string]any, anns []coretype.Annotation, p KV) bool {
	if meta != nil {
		if raw, ok := meta[p.Key]; ok {
			if !p.ValueSet || metaValueMatches(p.Key, raw, p.Value) {
				return true
			}
		}
	}
	for _, a := range anns {
		if a.Key != p.Key {
			continue
		}
		if !p.ValueSet || a.Value == p.Value {
			return true
		}
	}
	return false
}

// metaValueMatches is the equality-pair test of one metadata value.
// Under the mentioned-poster-IDs key (coretype.MetaMentions, SR-4.5) a
// JSON list matches when ANY element equals want (each element through
// metaValueEquals), so `--filter mentions=work:U0EXAMPLE01` selects the
// items mentioning that poster. That is the only key with element
// matching: every other key, and a non-list value under the mentions
// key, goes through metaValueEquals exactly as before, so a list under
// any other key still matches only its formatted form (SR-17).
func metaValueMatches(key string, raw any, want string) bool {
	if key == coretype.MetaMentions {
		if list, ok := raw.([]any); ok {
			for _, el := range list {
				if metaValueEquals(el, want) {
					return true
				}
			}
			return false
		}
	}
	return metaValueEquals(raw, want)
}

// metaValueEquals coerces JSON scalar values to the string form the
// filter expresses. Booleans and numbers are matched by their canonical
// textual form so a metadata blob {"public": true} matches
// --filter public=true without forcing callers to know the JSON type.
func metaValueEquals(raw any, want string) bool {
	switch v := raw.(type) {
	case string:
		return v == want
	case bool:
		if v {
			return want == "true"
		}
		return want == "false"
	case float64:
		// json.Unmarshal decodes numbers into float64. Compare via
		// %v so integer-valued numbers round-trip as "42" not "42.000000".
		return fmt.Sprintf("%v", v) == want
	case nil:
		return want == ""
	default:
		return fmt.Sprintf("%v", v) == want
	}
}
