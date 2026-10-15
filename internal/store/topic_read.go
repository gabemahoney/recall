package store

// Topic reads: one owner's usage, and the get, list and owners page reads
// (SR-1.5, SR-2.3, SR-5.9, SR-7.2 tier 2; migration 015). Design:
// docs/architecture/topics.md, the "Reads and Topic cursors" section.
//
// # Concern
//
// This file holds the Topic store's reads: one owner's usage (the Topic,
// value and byte usage counters its owner record (topic_owners) holds,
// which change only in visible commits (015's header), so usage is read
// from the record alone, never recomputed from Topics or values), then the
// get, list and owners page reads, at the end of the file. The write paths
// live in their own files.
//
// # Owner scoping
//
// Every statement here but one takes the owner and applies it in the
// statement itself (SR-2.3). The owner record is found by identity through
// topic_owners' UNIQUE (owner) index (sqlite_autoindex_topic_owners_1,
// the "owner record by identity" access path of schema_plan_test.go),
// so those statements read no other owner's row. The one exception is
// topicOwnersSQL, the owners listing SR-2.3 sanctions: it is the one
// cross-owner read, and reads the owner table through its partial index.
// lookupTopicOwner is the one owner-record lookup by identity: every
// Topic path that resolves an owner record by identity uses it.
//
// An owner with no owner record reads as an owner with no Topics (all
// zero), and a read never creates the record. No error text holds the
// owner value: the owner is only ever bound as a statement argument.
//
// # Snapshots
//
// Every read is taken in one read-only transaction, so one read snapshot
// (the read_snapshot.go idiom): the figures a result reports are from
// one database state, and a later read appended here joins the same
// transaction.
//
// # The read-only form and its version rule
//
// ReadTopicUsage serves the CLI, which reads without opening the
// database for writing, creating it or migrating it (SR-1.1). It opens
// the existing database read-only through withReadOnlyDB (readonly.go).
// A missing database, or one whose user_version is below
// topicSchemaVersion (15, where 015 creates the owner table), reads as
// an owner with no Topics: all zero, no error, nothing created and the
// file's bytes and user_version left as they were. An existing database
// that cannot be opened or read is an error, which the caller reports
// as tier 2 (SR-7.2).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
)

// topicSchemaVersion is the user_version at which the Topic tables
// exist (015). A database below it has no owner records, so every owner
// reads as one with no Topics.
const topicSchemaVersion = 15

// TopicUsage is one owner's usage counters (SR-5.9's usage figures; the
// limits are configuration, not store data). An owner with no owner
// record has the zero value.
type TopicUsage struct {
	// TopicsUsed is the owner's live Topics.
	TopicsUsed int64
	// ValuesUsed is the owner's live values.
	ValuesUsed int64
	// BytesUsed is the owner's storage bytes: its live values' bytes plus
	// every key of every live Topic (SR-3.5).
	BytesUsed int64
}

// topicOwnerRecord is one owner record (topic_owners) as the owner-record
// lookup reads it. OwnerID is internal and never leaves the store.
type topicOwnerRecord struct {
	OwnerID        int64
	Usage          TopicUsage
	TopicCounter   int64
	LeaseStageID   sql.NullInt64
	LeaseExpiresMs sql.NullInt64
	AwaitingPurge  int64
}

// lookupTopicOwnerSQL is the "owner record by identity" access path
// (schema_plan_test.go): one row through topic_owners' UNIQUE (owner)
// index.
const lookupTopicOwnerSQL = `
	SELECT owner_id, topics_used, values_used, bytes_used, topic_counter,
	       lease_stage_id, lease_expires_ms, awaiting_purge
	FROM topic_owners WHERE owner = ?`

// lookupTopicOwner reads owner's record over q, the one owner-record
// lookup by identity. found is false, with no error, when owner has no
// record. Errors are unprefixed for the caller to wrap and never hold
// the owner value.
func lookupTopicOwner(ctx context.Context, q rowQueryer, owner string) (rec topicOwnerRecord, found bool, err error) {
	err = q.QueryRowContext(ctx, lookupTopicOwnerSQL, owner).Scan(
		&rec.OwnerID, &rec.Usage.TopicsUsed, &rec.Usage.ValuesUsed, &rec.Usage.BytesUsed,
		&rec.TopicCounter, &rec.LeaseStageID, &rec.LeaseExpiresMs, &rec.AwaitingPurge)
	if errors.Is(err, sql.ErrNoRows) {
		return topicOwnerRecord{}, false, nil
	}
	if err != nil {
		return topicOwnerRecord{}, false, fmt.Errorf("owner record: %w", err)
	}
	return rec, true, nil
}

// readTopicUsage reads owner's usage on db in one read-only transaction
// (one read snapshot). Errors are unprefixed for the caller to wrap.
func readTopicUsage(ctx context.Context, db *sql.DB, owner string) (TopicUsage, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return TopicUsage{}, fmt.Errorf("begin read tx: %w", err)
	}
	// Read-only: rollback is the terminator whatever the outcome.
	defer func() { _ = tx.Rollback() }()

	rec, _, err := lookupTopicOwner(ctx, tx, owner)
	if err != nil {
		return TopicUsage{}, err
	}
	return rec.Usage, nil
}

// TopicUsage returns owner's usage counters over the open store, read in
// one snapshot. An owner with no owner record reads as all zero; nothing
// is written.
func (s *Store) TopicUsage(ctx context.Context, owner string) (TopicUsage, error) {
	u, err := readTopicUsage(ctx, s.db, owner)
	if err != nil {
		return TopicUsage{}, fmt.Errorf("store.TopicUsage: %w", err)
	}
	return u, nil
}

// ReadTopicUsage is TopicUsage over the database of stateDir, opened
// read-only (withReadOnlyDB): no migration runs and nothing is created.
// A missing database, or one whose schema predates the Topic tables
// (user_version below 15), reads as all zero with no error. Any other
// failure to open or read the database is an error.
func ReadTopicUsage(ctx context.Context, stateDir, owner string) (TopicUsage, error) {
	var u TopicUsage
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		var err error
		u, err = readTopicUsage(ctx, db, owner)
		return err
	})
	if err != nil {
		return TopicUsage{}, fmt.Errorf("store.ReadTopicUsage: %w", err)
	}
	return u, nil
}

// The get, list and owners page reads (SR-1.5, SR-2.3, SR-2.5, SR-5.9,
// SR-9.5; Resolutions 37 and 46). Design: docs/architecture/topics.md.
//
// # One snapshot per page
//
// Each read runs in exactly one read-only transaction (readTopicGet,
// readTopicList, readTopicOwners) and returns everything its page needs
// from it: the Topic's display key, aliases and values; the list rows and
// the owner's usage; the owner rows. Reads take no lease and never wait for
// one: a staged write's rows are simply not live until its publish
// (SR-8.3).
//
// # Liveness and owner scoping
//
// Every statement except the owners read decides liveness through
// topic_live.go's shared forms (topicLiveSQL for Topics, topicValueLiveSQL
// for values), so staged, removed, collapsed and deleted rows never appear.
// The owners read is the exception: it decides liveness from the owner
// record's live-Topic counter (topics_used > 0, changed only in visible
// commits) through Epic 3's partial index topic_owners_with_topics, and
// reads no Topic row. Every statement except the owners read names the owner (the internal owner number found by
// lookupTopicOwner, which never leaves the store) in the same statement as
// its match, order and LIMIT. An owner with no record reads as an owner
// with no Topics.
//
// # Keysets
//
// Strictly after a position, never an offset, so a chain neither repeats
// nor skips what is present throughout it:
//
//   - get: the Topic by owner-local number (topics UNIQUE (owner_id,
//     topic_number)) or by folded key (topic_keys UNIQUE (owner_id,
//     folded)), then its values by position (topic_values UNIQUE
//     (topic_id, position)). The visible position of a value is its
//     stored position plus its stored Topic's merge offset; with no merge
//     the two are equal. A read through an outstanding merge reads each
//     stored source through topicGetValuesSQL, seeking before adding its
//     offset, then merges the short streams by visible position. The
//     keyset contract (visible position, strictly after) stays unchanged.
//   - list: the display key's folded form (topic_keys_display, a partial
//     index on place = 0), bytewise, which is code-point order.
//   - owners: owner identity bytewise (topic_owners_with_topics, a partial
//     index on topics_used > 0: owners with at least one live Topic).
//
// # The limit and the extra row
//
// Each read takes a limit and reads one row more than it, to report whether
// items remain after the page. A limit of zero reads nothing back but still
// reports whether any item remains after the position (core needs that when
// a budget is already spent). The extra row is added saturating, so a limit
// computed from the largest signed 64-bit budget never overflows.
//
// No result carries a value number, a row ID or the owner number. Errors are
// unprefixed for the caller to wrap and never hold the owner, a key or a
// value.

// The page reads' statements, named so plan tests run the production text.
const (
	// findLiveTopicByNumberSQL resolves an owner-local Topic number to a
	// live Topic through topics' UNIQUE (owner_id, topic_number) index
	// (args: owner, number). Liveness is the shared topicLiveSQL.
	findLiveTopicByNumberSQL = `
		SELECT tp.topic_id, tp.topic_number FROM topics tp
		WHERE tp.owner_id = ? AND tp.topic_number = ? AND ` + topicLiveSQL

	// findLiveTopicNumberByKeySQL resolves a folded key to a live Topic of
	// the owner through topic_keys' UNIQUE (owner_id, folded) index (args:
	// owner, folded), with its owner-local number.
	findLiveTopicNumberByKeySQL = `
		SELECT tp.topic_id, tp.topic_number
		FROM topic_keys k JOIN topics tp ON tp.topic_id = k.topic_id AND tp.owner_id = k.owner_id
		WHERE k.owner_id = ? AND k.folded = ? AND ` + topicLiveSQL

	// readTopicKeysSQL reads a Topic's keys in written form, in key order
	// (the display key first) through topic_keys' UNIQUE (topic_id, place)
	// index (args: topic, owner); at most 2,668 rows.
	readTopicKeysSQL = `SELECT written FROM topic_keys WHERE topic_id = ? AND owner_id = ? ORDER BY place`

	// topicGetValuesSQL reads a Topic's live values strictly after a
	// position, in position order, through topic_values' UNIQUE (topic_id,
	// position) index (args: owner, topic, after position, limit). The
	// value's liveness is the shared topicValueLiveSQL, whose tp is the
	// value's stored Topic (see the merge note above).
	topicGetValuesSQL = `
		SELECT v.position, v.bytes
		FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id AND tp.owner_id = v.owner_id
		WHERE v.owner_id = ? AND v.topic_id = ? AND v.position > ? AND ` + topicValueLiveSQL + `
		ORDER BY v.position LIMIT ?`

	// topicListSQL reads an owner's live Topics by folded display key
	// strictly after a key, through the partial index topic_keys_display
	// (args: owner, after folded key, limit): the display key's folded
	// and written forms, the Topic, and its live value count from the
	// Topic record's counter.
	topicListSQL = `
		SELECT k.folded, k.written, tp.topic_id, tp.live_values
		FROM topic_keys k JOIN topics tp ON tp.topic_id = k.topic_id AND tp.owner_id = k.owner_id
		WHERE k.owner_id = ? AND k.place = 0 AND k.folded > ? AND ` + topicLiveSQL + `
		ORDER BY k.folded LIMIT ?`

	// topicListAliasesSQL reads a Topic's aliases (every key after the
	// display key) in key order (args: topic, owner).
	topicListAliasesSQL = `SELECT written FROM topic_keys WHERE topic_id = ? AND owner_id = ? AND place > 0 ORDER BY place`

	// topicOwnersSQL reads the owners with at least one live Topic by
	// identity strictly after one, through the partial index
	// topic_owners_with_topics (args: after owner, limit). The only
	// cross-owner statement.
	topicOwnersSQL = `
		SELECT owner, topics_used, values_used, bytes_used FROM topic_owners
		WHERE topics_used > 0 AND owner > ? ORDER BY owner LIMIT ?`
)

// pageFetch is the number of rows to read for a page of limit rows: one
// more, to learn whether more remain, saturating. A negative limit reads
// as zero.
func pageFetch(limit int64) int64 {
	if limit < 0 {
		limit = 0
	}
	if limit < math.MaxInt64 {
		limit++
	}
	return limit
}

// TopicGetQuery is a get read: one owner's Topic, by folded key or, when
// ByNumber, by owner-local number, and its live values strictly after a
// position.
type TopicGetQuery struct {
	Owner string
	// FoldedKey names the Topic when ByNumber is false.
	FoldedKey string
	// ByNumber selects the Topic by TopicNumber instead.
	ByNumber    bool
	TopicNumber int64
	// AfterPosition: only values at a greater position are read; -1 reads
	// from the first.
	AfterPosition int64
	// Limit is the most values to return; zero returns none but still
	// reports whether any follow the position.
	Limit int64
}

// TopicGetValue is one live value of a get page: its position, which only
// the cursor uses, and its exact bytes.
type TopicGetValue struct {
	Position int64
	Bytes    []byte
}

// TopicGetPage is a get read's answer. Found is false for a key or number
// that names no live Topic of the owner; nothing else is set then.
type TopicGetPage struct {
	Found       bool
	TopicNumber int64
	// DisplayKey and Aliases are the Topic's keys in written form, in key
	// order, as of this snapshot.
	DisplayKey string
	Aliases    []string
	Values     []TopicGetValue
	// More reports that live values remain after the last returned (or
	// after AfterPosition, for a zero limit).
	More bool
}

// TopicListQuery is a list read: an owner's live Topics strictly after a
// folded display key ("" reads from the first).
type TopicListQuery struct {
	Owner    string
	AfterKey string
	Limit    int64
}

// TopicListRow is one Topic of a list page.
type TopicListRow struct {
	// FoldedKey is the display key's folded form, the keyset position.
	FoldedKey  string
	DisplayKey string
	Aliases    []string
	// Values is the Topic's live value count, from its record's counter.
	Values int64
}

// TopicListPage is a list read's answer: the rows, whether more follow, and
// the owner's usage counters from the same snapshot (zero for an unknown
// owner).
type TopicListPage struct {
	Topics []TopicListRow
	More   bool
	Usage  TopicUsage
}

// TopicOwnersQuery is an owners read: owners with a live Topic, by identity
// strictly after one ("" reads from the first).
type TopicOwnersQuery struct {
	AfterOwner string
	Limit      int64
}

// TopicOwnerRow is one owner of an owners page: its identity and usage.
type TopicOwnerRow struct {
	Owner string
	Usage TopicUsage
}

// TopicOwnersPage is an owners read's answer.
type TopicOwnersPage struct {
	Owners []TopicOwnerRow
	More   bool
}

// beginTopicRead begins the one read-only transaction of a page read.
func beginTopicRead(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin read tx: %w", err)
	}
	return tx, nil
}

// readTopicKeys reads a Topic's keys in key order: the display key, then
// the aliases.
func readTopicKeys(ctx context.Context, tx *sql.Tx, topicID, ownerID int64) (display string, aliases []string, err error) {
	rows, err := tx.QueryContext(ctx, readTopicKeysSQL, topicID, ownerID)
	if err != nil {
		return "", nil, fmt.Errorf("topic keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	aliases = []string{}
	first := true
	for rows.Next() {
		var w string
		if err := rows.Scan(&w); err != nil {
			return "", nil, fmt.Errorf("topic keys: %w", err)
		}
		if first {
			display, first = w, false
			continue
		}
		aliases = append(aliases, w)
	}
	if err := rows.Err(); err != nil {
		return "", nil, fmt.Errorf("topic keys: %w", err)
	}
	return display, aliases, nil
}

// readTopicGet answers q on db in one read snapshot.
func readTopicGet(ctx context.Context, db *sql.DB, q TopicGetQuery) (TopicGetPage, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicGetPage{}, err
	}
	defer func() { _ = tx.Rollback() }()

	rec, found, err := lookupTopicOwner(ctx, tx, q.Owner)
	if err != nil || !found {
		return TopicGetPage{}, err
	}
	var topicID, number int64
	if q.ByNumber {
		err = tx.QueryRowContext(ctx, findLiveTopicByNumberSQL, rec.OwnerID, q.TopicNumber).Scan(&topicID, &number)
	} else {
		err = tx.QueryRowContext(ctx, findLiveTopicNumberByKeySQL, rec.OwnerID, q.FoldedKey).Scan(&topicID, &number)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return TopicGetPage{}, nil
	}
	if err != nil {
		return TopicGetPage{}, fmt.Errorf("find topic: %w", err)
	}
	page := TopicGetPage{Found: true, TopicNumber: number, Values: []TopicGetValue{}}
	if page.DisplayKey, page.Aliases, err = readTopicKeys(ctx, tx, topicID, rec.OwnerID); err != nil {
		return TopicGetPage{}, err
	}

	sources, err := topicValueSources(ctx, tx, rec.OwnerID, topicID)
	if err != nil {
		return TopicGetPage{}, err
	}
	for _, source := range sources {
		// Seek in stored-position order before adding the constant offset.
		// Every source contributes at most one page plus its extra row;
		// merging those short streams preserves the visible-position keyset.
		rows, err := tx.QueryContext(ctx, topicGetValuesSQL, rec.OwnerID, source.topicID, q.AfterPosition-source.offset, pageFetch(q.Limit))
		if err != nil {
			return TopicGetPage{}, fmt.Errorf("topic values: %w", err)
		}
		for rows.Next() {
			var v TopicGetValue
			if err := rows.Scan(&v.Position, &v.Bytes); err != nil {
				_ = rows.Close()
				return TopicGetPage{}, fmt.Errorf("topic values: %w", err)
			}
			v.Position += source.offset
			page.Values = append(page.Values, v)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return TopicGetPage{}, fmt.Errorf("topic values: %w", err)
		}
		if err := rows.Close(); err != nil {
			return TopicGetPage{}, err
		}
	}
	slices.SortFunc(page.Values, func(a, b TopicGetValue) int {
		if a.Position < b.Position {
			return -1
		}
		if a.Position > b.Position {
			return 1
		}
		return 0
	})
	if int64(len(page.Values)) > max(q.Limit, 0) {
		page.More = true
		page.Values = page.Values[:max(q.Limit, 0)]
	}
	return page, nil
}

// readTopicList answers q on db in one read snapshot.
func readTopicList(ctx context.Context, db *sql.DB, q TopicListQuery) (TopicListPage, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicListPage{}, err
	}
	defer func() { _ = tx.Rollback() }()

	page := TopicListPage{Topics: []TopicListRow{}}
	rec, found, err := lookupTopicOwner(ctx, tx, q.Owner)
	if err != nil || !found {
		return page, err
	}
	page.Usage = rec.Usage

	type listed struct {
		row TopicListRow
		id  int64
	}
	var got []listed
	rows, err := tx.QueryContext(ctx, topicListSQL, rec.OwnerID, q.AfterKey, pageFetch(q.Limit))
	if err != nil {
		return TopicListPage{}, fmt.Errorf("topic list: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var l listed
		if err := rows.Scan(&l.row.FoldedKey, &l.row.DisplayKey, &l.id, &l.row.Values); err != nil {
			return TopicListPage{}, fmt.Errorf("topic list: %w", err)
		}
		got = append(got, l)
	}
	if err := rows.Err(); err != nil {
		return TopicListPage{}, fmt.Errorf("topic list: %w", err)
	}
	_ = rows.Close()
	if int64(len(got)) > max(q.Limit, 0) {
		page.More = true
		got = got[:max(q.Limit, 0)]
	}
	for _, l := range got {
		l.row.Aliases = []string{}
		arows, err := tx.QueryContext(ctx, topicListAliasesSQL, l.id, rec.OwnerID)
		if err != nil {
			return TopicListPage{}, fmt.Errorf("topic aliases: %w", err)
		}
		for arows.Next() {
			var a string
			if err := arows.Scan(&a); err != nil {
				_ = arows.Close()
				return TopicListPage{}, fmt.Errorf("topic aliases: %w", err)
			}
			l.row.Aliases = append(l.row.Aliases, a)
		}
		err = arows.Err()
		_ = arows.Close()
		if err != nil {
			return TopicListPage{}, fmt.Errorf("topic aliases: %w", err)
		}
		page.Topics = append(page.Topics, l.row)
	}
	return page, nil
}

// readTopicOwners answers q on db in one read snapshot.
func readTopicOwners(ctx context.Context, db *sql.DB, q TopicOwnersQuery) (TopicOwnersPage, error) {
	tx, err := beginTopicRead(ctx, db)
	if err != nil {
		return TopicOwnersPage{}, err
	}
	defer func() { _ = tx.Rollback() }()

	page := TopicOwnersPage{Owners: []TopicOwnerRow{}}
	rows, err := tx.QueryContext(ctx, topicOwnersSQL, q.AfterOwner, pageFetch(q.Limit))
	if err != nil {
		return TopicOwnersPage{}, fmt.Errorf("topic owners: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var r TopicOwnerRow
		if err := rows.Scan(&r.Owner, &r.Usage.TopicsUsed, &r.Usage.ValuesUsed, &r.Usage.BytesUsed); err != nil {
			return TopicOwnersPage{}, fmt.Errorf("topic owners: %w", err)
		}
		page.Owners = append(page.Owners, r)
	}
	if err := rows.Err(); err != nil {
		return TopicOwnersPage{}, fmt.Errorf("topic owners: %w", err)
	}
	if int64(len(page.Owners)) > max(q.Limit, 0) {
		page.More = true
		page.Owners = page.Owners[:max(q.Limit, 0)]
	}
	return page, nil
}

// ReadTopicGet answers a get read over the open store, in one snapshot.
func (s *Store) ReadTopicGet(ctx context.Context, q TopicGetQuery) (TopicGetPage, error) {
	p, err := readTopicGet(ctx, s.db, q)
	if err != nil {
		return TopicGetPage{}, fmt.Errorf("store.ReadTopicGet: %w", err)
	}
	return p, nil
}

// ReadTopicList answers a list read over the open store, in one snapshot.
func (s *Store) ReadTopicList(ctx context.Context, q TopicListQuery) (TopicListPage, error) {
	p, err := readTopicList(ctx, s.db, q)
	if err != nil {
		return TopicListPage{}, fmt.Errorf("store.ReadTopicList: %w", err)
	}
	return p, nil
}

// ReadTopicOwners answers an owners read over the open store, in one snapshot.
func (s *Store) ReadTopicOwners(ctx context.Context, q TopicOwnersQuery) (TopicOwnersPage, error) {
	p, err := readTopicOwners(ctx, s.db, q)
	if err != nil {
		return TopicOwnersPage{}, fmt.Errorf("store.ReadTopicOwners: %w", err)
	}
	return p, nil
}

// ReadTopicGetStateDir is ReadTopicGet over the database of stateDir, opened
// read-only like ReadTopicUsage: a missing database, or one that predates
// the Topic tables, reads as no Topic.
func ReadTopicGetStateDir(ctx context.Context, stateDir string, q TopicGetQuery) (TopicGetPage, error) {
	var p TopicGetPage
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) {
		p, err = readTopicGet(ctx, db, q)
		return err
	})
	if err != nil {
		return TopicGetPage{}, fmt.Errorf("store.ReadTopicGetStateDir: %w", err)
	}
	return p, nil
}

// ReadTopicListStateDir is ReadTopicList over the database of stateDir, as
// ReadTopicGetStateDir: a missing or pre-Topic database reads as no Topics
// and zero usage.
func ReadTopicListStateDir(ctx context.Context, stateDir string, q TopicListQuery) (TopicListPage, error) {
	p := TopicListPage{Topics: []TopicListRow{}}
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) {
		p, err = readTopicList(ctx, db, q)
		return err
	})
	if err != nil {
		return TopicListPage{}, fmt.Errorf("store.ReadTopicListStateDir: %w", err)
	}
	return p, nil
}

// ReadTopicOwnersStateDir is ReadTopicOwners over the database of stateDir,
// as ReadTopicGetStateDir: a missing or pre-Topic database reads as no owners.
func ReadTopicOwnersStateDir(ctx context.Context, stateDir string, q TopicOwnersQuery) (TopicOwnersPage, error) {
	p := TopicOwnersPage{Owners: []TopicOwnerRow{}}
	err := readTopicStateDir(ctx, stateDir, func(ctx context.Context, db *sql.DB) (err error) {
		p, err = readTopicOwners(ctx, db, q)
		return err
	})
	if err != nil {
		return TopicOwnersPage{}, fmt.Errorf("store.ReadTopicOwnersStateDir: %w", err)
	}
	return p, nil
}

// readTopicStateDir runs fn on the read-only database of stateDir when it
// exists and has the Topic tables; otherwise fn is not called.
func readTopicStateDir(ctx context.Context, stateDir string, fn func(ctx context.Context, db *sql.DB) error) error {
	_, err := withReadOnlyDB(ctx, stateDir, func(ctx context.Context, db *sql.DB, version int) error {
		if version < topicSchemaVersion {
			return nil
		}
		return fn(ctx, db)
	})
	return err
}
