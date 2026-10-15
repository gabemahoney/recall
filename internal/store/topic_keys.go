package store

// The one home of a Topic's key writes: key rows, the key document and the
// key version (SR-2.1, SR-2.2, SR-3.3, SR-5.6, SR-5.7, SR-10.6; migration 015's
// key-place rule). The add (topic_add.go), the delete (topic_remove.go) and the
// merge (topic_merge.go), alias add and alias remove below write keys only
// through this file, so key order, the document format and the version rule
// each have one spelling.
//
// # Key rows and key order
//
// A Topic's keys are its topic_keys rows in ascending place; the key at place
// 0 is the display key. A Topic's first key takes place 0; an alias add
// appends its keys at the Topic's highest place plus 1, plus 2 and so on, in
// call order (appendTopicKeys). Removing keys deletes their rows in one set
// statement (deleteTopicKeysByID); when place 0 was among them, the remaining
// key with the lowest place is then set to place 0, one row, place 0 being
// free (promoteTopicDisplayKey). Places may have gaps, and nothing here
// renumbers a key, so no statement can meet a transient UNIQUE (topic_id,
// place) failure.
//
// Key rows and key documents are bookkeeping: they do not count against the
// row budget, which counts value, value-index and vector rows only. The
// storage usage counts every live Topic's key bytes (the written forms' bytes,
// no separators); the key size (topicKeySize), which the embedding bound
// reads, adds one separator byte per key after the first.
//
// # The key document
//
// A Topic's row in its owner's key index (topic_key_fts_<owner>; rowid = the
// Topic's id) holds the keys' written forms in key order, joined by "\n"
// (topicKeyDocument, the only spelling): the display key alone for a new
// Topic. A key change rewrites it whole from the Topic's key rows as they stand
// after the change (rewriteTopicKeyDocument), so it never drifts from them.
//
// # The key version
//
// A Topic's key version comes from the one counter (takeTopicKeyVersion): at
// creation, and again in every visible commit that changes its keys (alias
// add of at least one new key, alias remove of at least one key, or merge).
// A unique index over live Topics' versions means every key change takes a fresh
// value. A call that changes no key changes neither the version nor the
// document. applyTopicKeyChange is the one function of a key change's
// version, document and usage.
//
// # Alias add and alias remove
//
// AddTopicAliases and RemoveTopicAliases are single visible commits, each
// through RetryTopicWrite as every Topic write is, so while another write of
// the owner holds the lease they wait for it. Neither creates an owner
// record or a Topic: an owner or key that resolves to nothing gives Found
// false with nothing written. Each reads the Topic's key rows (at most 2,668
// rows, the keys one Topic can hold). Alias add reads, besides, the folded
// forms its aliases name, at most TopicInlineAliasKeys (1,000), by the
// UNIQUE (owner_id, folded) index in one statement, and the Topic's largest
// live value within TopicValueReadBound index entries. An alias add naming
// more distinct folded keys than that, or whose largest-live-value read would
// pass the bound, changes nothing and returns ErrTopicMustStage: the one
// signal of the alias add's staged path (core's single routing point; the
// staged alias add itself is in topic_keys_staged.go). Alias remove compares
// its named keys with the Topic's key rows in memory, so it never stages.
// Errors wrap the database's error with a fixed prefix and never hold a key or
// owner byte.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// TopicInlineAliasKeys is the most distinct folded keys a single-transaction
// alias add names (SR-8.2): its lookups are one statement of at most this many
// index probes. An alias add naming more is staged.
const TopicInlineAliasKeys = 1000

// The key writes' and reads' statements, named so plan tests run the
// production text. Every statement names the owner it acts on.
const (
	// readTopicKeySizeSQL reads the key bytes and key count of one Topic
	// through topic_keys' UNIQUE (topic_id, place) index (args: topic,
	// owner); at most 2,668 rows.
	readTopicKeySizeSQL = `SELECT COALESCE(SUM(key_bytes), 0), COUNT(*) FROM topic_keys WHERE topic_id = ? AND owner_id = ?`
	// readTopicKeyRowsSQL reads a Topic's key rows in key order through the
	// same index (args: topic, owner); at most 2,668 rows.
	readTopicKeyRowsSQL = `
		SELECT key_id, written, folded, key_bytes, place
		FROM topic_keys WHERE topic_id = ? AND owner_id = ? ORDER BY place`
	// lookupTopicKeysByFoldedSQL finds the owner's key rows of a set of folded
	// forms, one probe of UNIQUE (owner_id, folded) per form (args: owner, JSON
	// array of at most TopicInlineAliasKeys folded forms): each form's key
	// row's Topic.
	lookupTopicKeysByFoldedSQL = `
		SELECT folded, topic_id FROM topic_keys
		WHERE owner_id = ? AND folded IN (SELECT value FROM json_each(?))`
	// insertTopicKeysHeadSQL starts the one multi-row key insert; one
	// "(?, ?, ?, ?, ?, ?)" group per key follows (args per group: topic, owner,
	// written, folded, place, key bytes).
	insertTopicKeysHeadSQL = `INSERT INTO topic_keys (topic_id, owner_id, written, folded, place, key_bytes) VALUES `
	// deleteTopicKeysByIDSQL deletes a set of a Topic's key rows by primary
	// key (args: topic, owner, JSON array of key ids).
	deleteTopicKeysByIDSQL = `
		DELETE FROM topic_keys
		WHERE topic_id = ? AND owner_id = ? AND key_id IN (SELECT value FROM json_each(?))`
	// deleteStagedTopicKeysSQL frees the keys of a Topic that is still
	// staged (args: topic, owner, topic, owner).
	deleteStagedTopicKeysSQL = `
		DELETE FROM topic_keys WHERE topic_id = ? AND owner_id = ?
		AND EXISTS (SELECT 1 FROM topics WHERE topic_id = ? AND owner_id = ? AND state = 'staged')`
	// promoteTopicDisplayKeySQL sets one key row to place 0 (args: key id,
	// topic, owner), after the display key's row was deleted.
	promoteTopicDisplayKeySQL = `UPDATE topic_keys SET place = 0 WHERE key_id = ? AND topic_id = ? AND owner_id = ?`
	// deleteTopicKeysSQL deletes every key row of a Topic (args: topic,
	// owner).
	deleteTopicKeysSQL = `DELETE FROM topic_keys WHERE topic_id = ? AND owner_id = ?`
	// takeTopicKeyVersionSQL and readTopicKeyVersionSQL take and read the
	// one key-version counter (SR-10.6).
	takeTopicKeyVersionSQL = `UPDATE topic_key_version_counter SET last_value = last_value + 1 WHERE id = 1`
	readTopicKeyVersionSQL = `SELECT last_value FROM topic_key_version_counter WHERE id = 1`
	// setTopicKeyVersionSQL gives a live Topic its new key version (args:
	// version, topic, owner).
	setTopicKeyVersionSQL = `UPDATE topics SET key_version = ? WHERE topic_id = ? AND owner_id = ? AND ` + topicLiveCond
	// updateOwnerKeyBytesSQL changes the owner's storage usage by a key
	// change's key bytes (args: bytes, negative for a removal; owner).
	updateOwnerKeyBytesSQL = `UPDATE topic_owners SET bytes_used = bytes_used + ? WHERE owner_id = ?`
)

// insertTopicKeyDocumentSQL is the key-document insert into the owner's key
// index named by names (args: topic, document).
func insertTopicKeyDocumentSQL(names topicIndexNames) string {
	return `INSERT INTO ` + names.Key + ` (rowid, text) VALUES (?, ?)`
}

// updateTopicKeyDocumentSQL rewrites a Topic's key-document row in the key
// index named by names, by rowid (args: document, topic).
func updateTopicKeyDocumentSQL(names topicIndexNames) string {
	return `UPDATE ` + names.Key + ` SET text = ? WHERE rowid = ?`
}

// deleteTopicKeyDocumentSQL deletes a Topic's key-document row from the
// owner's key index named by names, by rowid (args: topic).
func deleteTopicKeyDocumentSQL(names topicIndexNames) string {
	return `DELETE FROM ` + names.Key + ` WHERE rowid = ?`
}

// topicKeySize is a Topic's key size (SR-3.5) from its keys' bytes and key
// count: the bytes plus one per key after the first.
func topicKeySize(keyBytes, keys int64) int64 { return keyBytes + max(keys-1, 0) }

// topicKeyDocument is the one spelling of a key document: the keys' written
// forms in key order, joined by a line feed.
func topicKeyDocument(written []string) string { return strings.Join(written, "\n") }

// topicKeyRow is one key row as read.
type topicKeyRow struct {
	ID      int64
	Written string
	Folded  string
	Bytes   int64
	Place   int64
}

// readTopicKeyRows reads a Topic's key rows in key order (at most 2,668).
// Errors are unprefixed for the caller to wrap.
func readTopicKeyRows(ctx context.Context, q rowQueryer, topicID, ownerID int64) ([]topicKeyRow, error) {
	rows, err := q.QueryContext(ctx, readTopicKeyRowsSQL, topicID, ownerID)
	if err != nil {
		return nil, fmt.Errorf("key rows: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []topicKeyRow
	for rows.Next() {
		var k topicKeyRow
		if err := rows.Scan(&k.ID, &k.Written, &k.Folded, &k.Bytes, &k.Place); err != nil {
			return nil, fmt.Errorf("key rows: scan: %w", err)
		}
		out = append(out, k)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("key rows: %w", err)
	}
	return out, nil
}

// topicKeyRowsSize is the key size of a Topic's key rows.
func topicKeyRowsSize(rows []topicKeyRow) int64 {
	var b int64
	for _, k := range rows {
		b += k.Bytes
	}
	return topicKeySize(b, int64(len(rows)))
}

// topicKeyRowsWritten is the written forms of key rows, in order.
func topicKeyRowsWritten(rows []topicKeyRow) []string {
	w := make([]string, len(rows))
	for i, k := range rows {
		w[i] = k.Written
	}
	return w
}

// takeTopicKeyVersion draws a fresh key version from the one counter, in t.
func (t *topicTx) takeTopicKeyVersion(ctx context.Context) (int64, error) {
	if _, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, takeTopicKeyVersionSQL); err != nil {
		return 0, fmt.Errorf("take key version: %w", err)
	}
	var version int64
	if err := t.QueryRowContext(ctx, readTopicKeyVersionSQL).Scan(&version); err != nil {
		return 0, fmt.Errorf("read key version: %w", err)
	}
	return version, nil
}

// appendTopicKeys writes keys as the Topic's key rows at places first, first +
// 1 and so on, in order, in one statement (at most TopicInlineAliasKeys; a
// created Topic's one key takes first 0).
func (t *topicTx) appendTopicKeys(ctx context.Context, topicID, ownerID, first int64, keys []TopicAddKey) error {
	var q strings.Builder
	q.WriteString(insertTopicKeysHeadSQL)
	args := make([]any, 0, len(keys)*6)
	for i, k := range keys {
		if i > 0 {
			q.WriteString(", ")
		}
		q.WriteString("(?, ?, ?, ?, ?, ?)")
		args = append(args, topicID, ownerID, k.Written, k.Folded, first+int64(i), len(k.Written))
	}
	if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtInsert, q.String(), args...); err != nil {
		return fmt.Errorf("insert key rows: %w", err)
	}
	return nil
}

// writeTopicKeyDocument inserts a created Topic's key-document row from its
// keys' written forms in key order.
func (t *topicTx) writeTopicKeyDocument(ctx context.Context, names topicIndexNames, topicID int64, written []string) error {
	if _, err := t.execKeyIndex(ctx, TopicStmtInsert, insertTopicKeyDocumentSQL(names),
		topicID, topicKeyDocument(written)); err != nil {
		return fmt.Errorf("write key document: %w", err)
	}
	return nil
}

// rewriteTopicKeyDocument replaces a Topic's key-document row by the keys'
// written forms in key order.
func (t *topicTx) rewriteTopicKeyDocument(ctx context.Context, names topicIndexNames, topicID int64, written []string) error {
	n, err := t.execKeyIndex(ctx, TopicStmtUpdate, updateTopicKeyDocumentSQL(names), topicKeyDocument(written), topicID)
	if err != nil {
		return fmt.Errorf("rewrite key document: %w", err)
	}
	if n != 1 {
		return errors.New("rewrite key document: the topic has no key document")
	}
	return nil
}

// mergeTopicKeys appends the source's keys without changing their written
// forms or relative order, rewrites the survivor's document and removes the
// source's. The caller sets the returned fresh version with its Topic counts.
func (t *topicTx) mergeTopicKeys(ctx context.Context, ownerID, intoID, fromID int64,
	into, from []topicKeyRow) (int64, error) {
	first := into[len(into)-1].Place + 1
	if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtUpdate,
		`UPDATE topic_keys SET topic_id = ?, place = place + ? WHERE owner_id = ? AND topic_id = ?`,
		intoID, first, ownerID, fromID); err != nil {
		return 0, err
	}
	names := topicIndexTables(ownerID)
	written := append(topicKeyRowsWritten(into), topicKeyRowsWritten(from)...)
	if err := t.rewriteTopicKeyDocument(ctx, names, intoID, written); err != nil {
		return 0, err
	}
	if _, err := t.execKeyIndex(ctx, TopicStmtDelete, deleteTopicKeyDocumentSQL(names), fromID); err != nil {
		return 0, err
	}
	return t.takeTopicKeyVersion(ctx)
}

// deleteAllTopicKeys deletes every key row of a Topic and its key-document
// row (the Topic's deletion).
func (t *topicTx) deleteAllTopicKeys(ctx context.Context, names topicIndexNames, topicID, ownerID int64) error {
	if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtDelete, deleteTopicKeysSQL, topicID, ownerID); err != nil {
		return fmt.Errorf("delete topic keys: %w", err)
	}
	if _, err := t.execKeyIndex(ctx, TopicStmtDelete, deleteTopicKeyDocumentSQL(names), topicID); err != nil {
		return fmt.Errorf("delete key document: %w", err)
	}
	return nil
}

// deleteStagedTopicKeys frees the key rows of a Topic that is still staged
// (lease abandonment); a Topic in any other state keeps its keys.
func (t *topicTx) deleteStagedTopicKeys(ctx context.Context, topicID, ownerID int64) error {
	_, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtDelete,
		deleteStagedTopicKeysSQL, topicID, ownerID, topicID, ownerID)
	return err
}

// deleteTopicKeysByID deletes the key rows with the given ids, in one
// statement, and promotes the lowest remaining place to the display key when
// the display key (place 0) was among them: remaining holds the Topic's key
// rows that stay, in key order.
func (t *topicTx) deleteTopicKeysByID(ctx context.Context, topicID, ownerID int64, ids []int64,
	displayDeleted bool, remaining []topicKeyRow) error {
	arg, err := topicNumbersJSON(ids)
	if err != nil {
		return err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtDelete, deleteTopicKeysByIDSQL, topicID, ownerID, arg); err != nil {
		return fmt.Errorf("delete key rows: %w", err)
	}
	if displayDeleted && len(remaining) > 0 {
		if _, err := t.execBookkeeping(ctx, TopicBookKey, TopicStmtUpdate, promoteTopicDisplayKeySQL,
			remaining[0].ID, topicID, ownerID); err != nil {
			return fmt.Errorf("promote display key: %w", err)
		}
	}
	return nil
}

// applyTopicKeyChange is the part of a visible key change after its key rows
// changed: the Topic's fresh key version, its key document rewritten from the
// written forms of its keys now (in key order), and the owner's storage usage
// moved by bytes (the added keys' bytes, or the removed keys' bytes negated).
func (t *topicTx) applyTopicKeyChange(ctx context.Context, names topicIndexNames, ownerID, topicID int64,
	written []string, bytes int64) error {
	version, err := t.takeTopicKeyVersion(ctx)
	if err != nil {
		return err
	}
	if n, err := t.execBookkeeping(ctx, TopicBookTopic, TopicStmtUpdate, setTopicKeyVersionSQL,
		version, topicID, ownerID); err != nil {
		return fmt.Errorf("set key version: %w", err)
	} else if n != 1 {
		return errors.New("set key version: topic is not live")
	}
	if err := t.rewriteTopicKeyDocument(ctx, names, topicID, written); err != nil {
		return err
	}
	if _, err := t.execBookkeeping(ctx, TopicBookOwner, TopicStmtUpdate, updateOwnerKeyBytesSQL, bytes, ownerID); err != nil {
		return fmt.Errorf("update owner usage: %w", err)
	}
	return nil
}

// ErrTopicAliasRemoveLastKey: the alias remove would leave the Topic with no
// keys. The transaction rolled back and changed nothing.
var ErrTopicAliasRemoveLastKey = errors.New("topic alias remove would remove every key of the topic")

// ErrTopicAliasAddRefused: the check function refused the alias add. The
// transaction rolled back and changed nothing.
var ErrTopicAliasAddRefused = errors.New("topic alias add refused by its checks")

// errTopicAliasInvalid: a malformed request (a programmer error).
var errTopicAliasInvalid = errors.New("topic alias: invalid request")

// TopicAliasClass is what an alias add's alias is to the Topic and the owner.
type TopicAliasClass int

// The classes of an alias, by its folded form.
const (
	// TopicAliasFree: no key of the owner has the folded form, so the alias
	// would be added.
	TopicAliasFree TopicAliasClass = iota
	// TopicAliasOwnKey: already a key of the Topic being changed.
	TopicAliasOwnKey
	// TopicAliasOtherTopic: already a key of another Topic of the owner (a
	// conflict).
	TopicAliasOtherTopic
)

// TopicAliasAddRequest is one single-transaction alias add. Aliases are
// distinct by folded form, in first-occurrence order (each in the written form
// of its first occurrence), and at least one.
type TopicAliasAddRequest struct {
	Owner     string
	FoldedKey string
	Aliases   []TopicAddKey
}

// TopicAliasAddFacts is what core's check needs, read inside the visible
// commit.
type TopicAliasAddFacts struct {
	// Class[i] is Aliases[i]'s class.
	Class []TopicAliasClass
	// KeySize is the key size (SR-3.5) the Topic has now.
	KeySize int64
	// LargestValue is the Topic's largest live value's bytes, read only when at
	// least one alias is free (the bound is checked only then); 0 otherwise.
	LargestValue int64
	// Usage is the owner's usage counters as this transaction sees them.
	Usage TopicUsage
}

// TopicAliasAddCheck is core's check, run inside the visible commit on the
// facts above. It returns true to proceed; false rolls the transaction back
// and AddTopicAliases returns ErrTopicAliasAddRefused. The caller keeps the
// reason in its own state.
type TopicAliasAddCheck func(TopicAliasAddFacts) (proceed bool)

// TopicAliasAddResult is what a committed alias add reports.
type TopicAliasAddResult struct {
	// Found is false when no live Topic of the owner has the key; nothing was
	// written and Class is nil.
	Found bool
	// Class[i] is Aliases[i]'s class; the TopicAliasFree ones were added.
	Class []TopicAliasClass
	// Tx is the transaction's record (SR-8.5).
	Tx TopicTxStats
}

// AddTopicAliases is the single-transaction alias add (see the file
// comment). It returns ErrTopicMustStage for more than TopicInlineAliasKeys
// aliases (before any transaction) or a read bound the commit's reads would
// pass (nothing changed), ErrTopicAliasAddRefused when check refuses, and
// otherwise a wrapped database error. On every error nothing is visible; the
// record of the transaction, when one ran, is returned beside the error.
func (s *Store) AddTopicAliases(ctx context.Context, req TopicAliasAddRequest, check TopicAliasAddCheck) (TopicAliasAddResult, error) {
	if err := validateTopicAliasAddRequest(req); err != nil {
		return TopicAliasAddResult{}, err
	}
	if len(req.Aliases) > TopicInlineAliasKeys {
		return TopicAliasAddResult{}, ErrTopicMustStage
	}
	var res TopicAliasAddResult
	var stats TopicTxStats
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			var err error
			res, err = s.addTopicAliasesTx(ctx, t, req, check)
			return err
		})
		return err
	})
	if err != nil {
		return TopicAliasAddResult{Tx: stats}, err
	}
	res.Tx = stats
	return res, nil
}

// validateTopicAliasAddRequest refuses a request no core caller can build.
func validateTopicAliasAddRequest(req TopicAliasAddRequest) error {
	if req.Owner == "" || req.FoldedKey == "" || len(req.Aliases) == 0 {
		return fmt.Errorf("%w: owner, key and at least one alias are required", errTopicAliasInvalid)
	}
	seen := make(map[string]struct{}, len(req.Aliases))
	for _, a := range req.Aliases {
		if a.Written == "" || a.Folded == "" {
			return fmt.Errorf("%w: an alias is empty", errTopicAliasInvalid)
		}
		if _, dup := seen[a.Folded]; dup {
			return fmt.Errorf("%w: aliases must be distinct by folded form", errTopicAliasInvalid)
		}
		seen[a.Folded] = struct{}{}
	}
	return nil
}

// addTopicAliasesTx is the alias add's visible commit.
func (s *Store) addTopicAliasesTx(ctx context.Context, t *topicTx, req TopicAliasAddRequest, check TopicAliasAddCheck) (TopicAliasAddResult, error) {
	owner, topicID, _, _, found, err := s.resolveTopicForWrite(ctx, t, req.Owner, req.FoldedKey)
	if err != nil || !found {
		return TopicAliasAddResult{}, err
	}
	keyRows, err := readTopicKeyRows(ctx, t, topicID, owner.OwnerID)
	if err != nil {
		return TopicAliasAddResult{}, err
	}

	// Classify each alias by one folded-form lookup of the owner's keys.
	folded := make([]string, len(req.Aliases))
	for i, a := range req.Aliases {
		folded[i] = a.Folded
	}
	arg, err := json.Marshal(folded)
	if err != nil {
		return TopicAliasAddResult{}, fmt.Errorf("encode folded keys: %w", err)
	}
	owners, err := lookupTopicKeyOwners(ctx, t, owner.OwnerID, string(arg))
	if err != nil {
		return TopicAliasAddResult{}, err
	}
	class := make([]TopicAliasClass, len(req.Aliases))
	var free []TopicAddKey
	var freeBytes int64
	for i, a := range req.Aliases {
		switch id, ok := owners[a.Folded]; {
		case !ok:
			class[i] = TopicAliasFree
			free = append(free, a)
			freeBytes += int64(len(a.Written))
		case id == topicID:
			class[i] = TopicAliasOwnKey
		default:
			class[i] = TopicAliasOtherTopic
		}
	}

	facts := TopicAliasAddFacts{Class: class, KeySize: topicKeyRowsSize(keyRows), Usage: owner.Usage}
	if len(free) > 0 {
		facts.LargestValue, err = largestLiveTopicValue(ctx, t, &t.reads, owner.OwnerID, topicID)
		if errors.Is(err, ErrTopicReadBound) {
			return TopicAliasAddResult{}, ErrTopicMustStage
		}
		if err != nil {
			return TopicAliasAddResult{}, err
		}
	}
	if check != nil && !check(facts) {
		return TopicAliasAddResult{}, ErrTopicAliasAddRefused
	}
	res := TopicAliasAddResult{Found: true, Class: class}
	if len(free) == 0 {
		return res, nil // no key changes: nothing to write
	}

	first := int64(0)
	if n := len(keyRows); n > 0 {
		first = keyRows[n-1].Place + 1
	}
	if err := t.appendTopicKeys(ctx, topicID, owner.OwnerID, first, free); err != nil {
		return TopicAliasAddResult{}, err
	}
	written := topicKeyRowsWritten(keyRows)
	for _, a := range free {
		written = append(written, a.Written)
	}
	if err := t.applyTopicKeyChange(ctx, topicIndexTables(owner.OwnerID), owner.OwnerID, topicID, written, freeBytes); err != nil {
		return TopicAliasAddResult{}, err
	}
	return res, nil
}

// lookupTopicKeyOwners reads, for each folded form in the JSON array foldedJSON
// (at most TopicInlineAliasKeys), the Topic of the owner's key row having it:
// the forms no key has are absent from the result.
func lookupTopicKeyOwners(ctx context.Context, q rowQueryer, ownerID int64, foldedJSON string) (map[string]int64, error) {
	rows, err := q.QueryContext(ctx, lookupTopicKeysByFoldedSQL, ownerID, foldedJSON)
	if err != nil {
		return nil, fmt.Errorf("key lookup: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var f string
		var id int64
		if err := rows.Scan(&f, &id); err != nil {
			return nil, fmt.Errorf("key lookup: scan: %w", err)
		}
		out[f] = id
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("key lookup: %w", err)
	}
	return out, nil
}

// TopicAliasRemoveRequest is one single-transaction alias remove. Keys are
// distinct folded forms (any number, at least one); the store compares them
// with the Topic's key rows in memory.
type TopicAliasRemoveRequest struct {
	Owner     string
	FoldedKey string
	Keys      []string
}

// TopicAliasRemoveResult is what a committed alias remove reports.
type TopicAliasRemoveResult struct {
	// Found is false when no live Topic of the owner has the key; nothing was
	// written and Removed is all false.
	Found bool
	// Removed[i] reports that Keys[i] was a key of the Topic and is removed.
	Removed []bool
	// Tx is the transaction's record (SR-8.5).
	Tx TopicTxStats
}

// RemoveTopicAliases is the single-transaction alias remove (see the file
// comment). It returns ErrTopicAliasRemoveLastKey when the keys named would
// leave the Topic with none (nothing changed), and otherwise a wrapped
// database error. On every error nothing is visible; the record of the
// transaction, when one ran, is returned beside the error.
func (s *Store) RemoveTopicAliases(ctx context.Context, req TopicAliasRemoveRequest) (TopicAliasRemoveResult, error) {
	if req.Owner == "" || req.FoldedKey == "" || len(req.Keys) == 0 {
		return TopicAliasRemoveResult{}, fmt.Errorf("%w: owner, key and at least one key are required", errTopicAliasInvalid)
	}
	var res TopicAliasRemoveResult
	var stats TopicTxStats
	err := s.RetryTopicWrite(ctx, req.Owner, func() error {
		var err error
		stats, err = s.runTopicTx(ctx, TopicTxVisibleCommit, func(t *topicTx) error {
			var err error
			res, err = s.removeTopicAliasesTx(ctx, t, req)
			return err
		})
		return err
	})
	if err != nil {
		return TopicAliasRemoveResult{Tx: stats}, err
	}
	res.Tx = stats
	return res, nil
}

// removeTopicAliasesTx is the alias remove's visible commit.
func (s *Store) removeTopicAliasesTx(ctx context.Context, t *topicTx, req TopicAliasRemoveRequest) (TopicAliasRemoveResult, error) {
	res := TopicAliasRemoveResult{Removed: make([]bool, len(req.Keys))}
	owner, topicID, _, _, found, err := s.resolveTopicForWrite(ctx, t, req.Owner, req.FoldedKey)
	if err != nil || !found {
		return res, err
	}
	res.Found = true
	keyRows, err := readTopicKeyRows(ctx, t, topicID, owner.OwnerID)
	if err != nil {
		return TopicAliasRemoveResult{}, err
	}

	// Compare the named keys with the Topic's keys in memory.
	named := make(map[string]int, len(req.Keys))
	for i, k := range req.Keys {
		named[k] = i
	}
	var ids []int64
	var removedBytes int64
	var remaining []topicKeyRow
	displayDeleted := false
	for _, k := range keyRows {
		i, ok := named[k.Folded]
		if !ok {
			remaining = append(remaining, k)
			continue
		}
		res.Removed[i] = true
		ids = append(ids, k.ID)
		removedBytes += k.Bytes
		displayDeleted = displayDeleted || k.Place == 0
	}
	if len(ids) == 0 {
		return res, nil // no key changes: nothing to write
	}
	if len(remaining) == 0 {
		return TopicAliasRemoveResult{}, ErrTopicAliasRemoveLastKey
	}
	if err := t.deleteTopicKeysByID(ctx, topicID, owner.OwnerID, ids, displayDeleted, remaining); err != nil {
		return TopicAliasRemoveResult{}, err
	}
	if err := t.applyTopicKeyChange(ctx, topicIndexTables(owner.OwnerID), owner.OwnerID, topicID,
		topicKeyRowsWritten(remaining), -removedBytes); err != nil {
		return TopicAliasRemoveResult{}, err
	}
	return res, nil
}
