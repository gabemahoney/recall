package store

// The owner record and its two lexical indexes (SR-2.2, SR-2.3;
// Resolution 15; migration 015).
//
// Owner scoping is structural: every Topic statement takes the owner's
// internal number (resolved from the identity by lookupTopicOwner, the one
// owner-record lookup) and applies it in the same statement as any match,
// count or LIMIT. The number is never exposed and names the owner's two
// FTS5 indexes (topicIndexTables, the one place that builds the names),
// created in the transaction that creates the owner record and never
// dropped while it exists.
//
// The record layout, the isolation rules and the two indexes' contents are
// in docs/architecture/topics.md, section "Storage and isolation".

import (
	"context"
	"fmt"
	"strconv"
)

// topicIndexTokenizer is the FTS5 tokenizer of both per-owner indexes.
const topicIndexTokenizer = "unicode61 remove_diacritics 2"

// topicIndexNames are the names of one owner's two FTS5 tables.
type topicIndexNames struct {
	// Value is the value index, keyed by value number.
	Value string
	// Key is the key index, keyed by Topic.
	Key string
}

// topicIndexTables derives both index names from the internal owner
// number alone. It is the only site that builds them.
func topicIndexTables(ownerID int64) topicIndexNames {
	n := strconv.FormatInt(ownerID, 10)
	return topicIndexNames{Value: "topic_value_fts_" + n, Key: "topic_key_fts_" + n}
}

// getOrCreateTopicOwner returns owner's record, creating it, with both
// of its FTS5 indexes, when the owner has none. created reports a
// creation. The lookup is the one by identity (lookupTopicOwner); every
// statement here applies the owner itself.
func (t *topicTx) getOrCreateTopicOwner(ctx context.Context, owner string) (rec topicOwnerRecord, created bool, err error) {
	rec, found, err := lookupTopicOwner(ctx, t, owner)
	if err != nil || found {
		return rec, false, err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtInsert,
		`INSERT INTO topic_owners (owner) VALUES (?)`, owner); err != nil {
		return topicOwnerRecord{}, false, fmt.Errorf("create owner record: %w", err)
	}
	names := topicIndexTables(t.lastInsertID)
	for _, name := range []string{names.Value, names.Key} {
		if _, err := t.execBookkeeping(ctx, TopicBookOwnerIndex, TopicStmtInsert,
			`CREATE VIRTUAL TABLE `+name+` USING fts5(text, tokenize = '`+topicIndexTokenizer+`')`); err != nil {
			return topicOwnerRecord{}, false, fmt.Errorf("create owner index: %w", err)
		}
	}
	rec, found, err = lookupTopicOwner(ctx, t, owner)
	if err != nil {
		return topicOwnerRecord{}, false, err
	}
	if !found {
		return topicOwnerRecord{}, false, fmt.Errorf("owner record missing after creation")
	}
	return rec, true, nil
}
