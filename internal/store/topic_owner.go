package store

// The owner record and its two lexical indexes (SR-2.2, SR-2.3;
// Resolution 15; migration 015).
//
// # Storage and isolation
//
// An owner is a caller identity with a record in topic_owners. Owner
// scoping is structural: every Topic statement takes the owner (its
// internal number, resolved from the identity by lookupTopicOwner, the
// one owner-record lookup by identity) and applies it in the same
// statement as any match, count or LIMIT. The internal owner number is
// never exposed: it appears in no response, cursor or error, and it is
// what names the owner's indexes. No error text holds the owner
// identity, which is only ever bound as a statement argument. None of
// the cross-owner reads SR-2.3 allows is in this file.
//
// # The two per-owner indexes
//
// bm25 statistics are table-wide, so each owner has its own value index
// and its own key index, both FTS5 tables with the tokenizer
// "unicode61 remove_diacritics 2", the tokenizer of search_fts
// (001_initial.sql). They are created in the transaction that creates
// the owner record, so an owner record never exists without them and a
// rolled-back creation leaves neither. They are named only from the
// internal owner number (topicIndexTables, the one place that builds the
// names, so no name carries owner identity and no statement builds one
// itself), are never shared between owners, and are never dropped while
// the owner record exists: no code path drops one.
//
// Layout (the indexes hold content, as search_fts does, so a row is
// deleted by its rowid):
//   - the value index has one row per stored value (live, staged and not
//     yet purged alike), its rowid the value number and its single text
//     column the value's bytes;
//   - the key index has one row per live Topic, its rowid the Topic's
//     internal number and its single text column the key document: the
//     Topic's keys in key order, in written form, separated by U+000A.
//
// Two handles creating the same owner concurrently serialize on the write
// lock; the second finds the record and creates nothing, so there is one
// record and one pair of indexes. Writing index rows belongs to the
// writers that store values and change keys.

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
