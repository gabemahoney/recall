package store

// Store-level conversation restriction (SR-12.1, SR-12.4).
//
// Visibility is decided in core (core.Visibility) and enforced here, in
// store query construction, so a restricted caller's invisible rows never
// enter a candidate population, a ranking, a LIMIT or a count. The store
// cannot import core (core imports store), so it carries its own value,
// ConversationRestriction, and core maps its decision onto it through one
// conversion (core.Visibility.StoreRestriction).

import (
	"encoding/json"
)

// ConversationKey names one conversation by the (source, scope) pair its
// rows carry. For connector items that is the instance name and the
// conversation's native ID (the two halves of a conversation reference);
// for legacy and corpus items it is their existing source and scope.
type ConversationKey struct {
	Source string
	Scope  string
}

// ConversationRestriction limits a store read to the rows of a set of
// conversations.
//
// Invariant, held by every primitive that accepts the value:
//
//   - The zero value means unrestricted. Non-caller paths (the workers, gap
//     repair, backfill, propagate, ingest, the upgrade engine) and test
//     setup calls that never set it therefore read exactly what they read
//     before the restriction existed. Unrestricted adds no SQL text and no
//     bind parameter, so the SQL is identical to the SQL issued without it.
//   - Restricted-ness is recorded explicitly (RestrictToConversations) and
//     never inferred from the set's length. A restricted value with an
//     empty set matches nothing on every primitive; it never means "no
//     restriction".
//   - A key with an empty scope matches nothing: an item with no scope
//     belongs to no conversation. Rows whose scope is NULL never match a
//     restricted value.
//   - Core never relies on the zero value. Every store call on a core read
//     path passes the value core.Visibility.StoreRestriction produced, and
//     the open decision converts to unrestricted through the explicit
//     Unrestricted constructor, not by omission.
type ConversationRestriction struct {
	restricted bool
	keys       []ConversationKey
}

// Unrestricted returns the restriction that admits every row. It is the
// zero value, named so a caller that means "no restriction" says so.
func Unrestricted() ConversationRestriction {
	return ConversationRestriction{}
}

// RestrictToConversations returns a restriction admitting only rows whose
// (source, scope) is one of keys. An empty or nil keys admits nothing.
// Keys with an empty scope are dropped (they match nothing), and keys is
// copied, so the caller's slice can change afterwards without effect.
func RestrictToConversations(keys []ConversationKey) ConversationRestriction {
	kept := make([]ConversationKey, 0, len(keys))
	for _, k := range keys {
		if k.Scope == "" {
			continue
		}
		kept = append(kept, k)
	}
	return ConversationRestriction{restricted: true, keys: kept}
}

// IsRestricted reports whether r limits rows to a conversation set
// (possibly empty). False means unrestricted.
func (r ConversationRestriction) IsRestricted() bool { return r.restricted }

// sqlPredicate is the one SQL construction of the restriction, shared by
// item rows and chunk rows. sourceCol and scopeCol name the row's source
// and scope columns (qualified as the caller's statement needs).
//
// Unrestricted returns ("", nil): no SQL text and no bind parameter, so
// the caller's statement is unchanged. Restricted returns a row-value IN
// over the key set, bound as ONE JSON-array parameter unnested by
// json_each, so a set of any size stays within SQLite's bind-parameter
// limit. The same predicate serves every set size, including the empty
// set, which json_each unnests to no row, so the IN matches nothing. A
// NULL scope makes the row value NULL, so an unscoped row never matches.
// The (source, scope) row value lets the planner probe the
// (source, scope, ...) indexes on items and chunks.
func (r ConversationRestriction) sqlPredicate(sourceCol, scopeCol string) (string, []any) {
	if !r.restricted {
		return "", nil
	}
	pairs := make([][2]string, len(r.keys))
	for i, k := range r.keys {
		pairs[i] = [2]string{k.Source, k.Scope}
	}
	// Marshalling a [][2]string cannot fail.
	b, _ := json.Marshal(pairs)
	return "(" + sourceCol + ", " + scopeCol + ") IN (SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(?))",
		[]any{string(b)}
}
