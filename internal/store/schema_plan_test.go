package store

// ---------------------------------------------------------------------
// Access-path plans for the Topic store and the per-kind pending queue —
// the "every access path has its index" guard.
//
// Here: the plan-assertion helper (assertTopicPlan) every package store
// test of a Topic statement uses; one EXPLAIN QUERY PLAN case per access
// path the Topic operations query (topicPlanCases), each run on a store
// opened by Open, migrated and holding cs015Seed's rows, with no
// statistics tables (recall never runs ANALYZE, so plans are checked as
// recall runs them); a plan check of every foreign key 015 and 016
// declare whose parent rows a Topic path deletes; and the helper shown
// rejecting each kind of bad plan. Not here: which indexes 015 creates
// and their shapes (TestSchema015_FreshMigrate), or what any query
// returns (the Topic store's own tests).
//
// The access-path table of record is topicPlanCases: each case names its
// path, its canonical statement, the indexes its plan must use and the
// feature that queries it. Owner-scoped statements carry the owner in
// the same statement; the allowed cross-owner paths (worker
// selection, the phase-end check, clean-up, the expired-lease sweep, the
// passes, admin's owners and totals) do not. Three statement rules are
// part of the canonical statements, the first two from 015's header:
//   - an owner-scoped statement that reaches value rows through the
//     owner's Topics joins them with CROSS JOIN, Topics first; without
//     it SQLite drives the join from the cross-owner
//     topic_values_by_model;
//   - the awaiting-re-embedding tier writes its position sort term as
//     +v.position, so SQLite keeps topic_values_by_topic_model;
//   - a pass's range-batched write puts a unary plus on its model filter
//     (+vector_model IN (...)), so SQLite reads the batch's value-number
//     range; without statistics it otherwise reads the whole index range
//     of each listed model through topic_values_by_model, every batch.
//
// The one ordered path allowed a temporary B-tree is the awaiting-re-
// embedding tier: no single index both skips already-embedded values
// and returns awaiting values in position order ("awaiting" is relative
// to each Topic's own key version), so it sorts each Topic's awaiting
// values (SQLite 3.47: USE TEMP B-TREE FOR LAST TERM OF ORDER BY, or USE
// TEMP B-TREE FOR ORDER BY for one Topic).
// ---------------------------------------------------------------------

import (
	"context"
	"database/sql"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// The temporary B-tree lines the awaiting-re-embedding tier may show.
const (
	planSortLastTerm = "USE TEMP B-TREE FOR LAST TERM OF ORDER BY" // across live Topics
	planSortOneTopic = "USE TEMP B-TREE FOR ORDER BY"              // within one Topic
)

// topicPlanWant is what a Topic access path's plan must show.
type topicPlanWant struct {
	// endpoint names a table whose MIN/MAX uses its rowid endpoint. SQLite
	// reports SEARCH <table> without a USING clause; require that exact plan.
	endpoint string
	// uses lists every index the plan must use: an index name, or an
	// index name followed by the constraint SQLite prints for it, such as
	// "topic_values_by_hash (topic_id=? AND hash=?)". A rowid lookup is
	// "INTEGER PRIMARY KEY (rowid=?)".
	uses []string
	// ordered marks a path read in index order, whose plan may show no
	// temporary B-tree but sort.
	ordered bool
	// sort is the one temporary B-tree line an ordered path may show
	// (planSortLastTerm or planSortOneTopic, the awaiting-re-embedding
	// tier only); "" allows none.
	sort string
}

// topicPlanTables are the tables 015 and 016 create that a plan reads
// as rows; topic_vectors (vec0) is read through its own module.
var topicPlanTables = []string{
	cs015Owners, cs015Topics, cs015Keys, cs015Values, cs015Stages,
	cs015State, cs015Spacing, cs015KeyVersions, cs016Table,
}

// topicPlanNotAlias are the words that may follow a table name in a
// statement without being its alias.
var topicPlanNotAlias = []string{
	"AS", "CROSS", "DEFAULT", "EXCEPT", "GROUP", "HAVING", "INDEXED", "INNER", "INTERSECT",
	"JOIN", "LEFT", "LIMIT", "NATURAL", "NOT", "ON", "ORDER", "RETURNING", "SET", "UNION",
	"USING", "VALUES", "WHERE", "WINDOW",
}

// topicPlanObjects returns the names a plan uses for the Topic tables
// stmt reads: each table's own name and every alias stmt gives it.
func topicPlanObjects(stmt string) []string {
	objects := slices.Clone(topicPlanTables)
	re := regexp.MustCompile(`(?i)\b(` + strings.Join(topicPlanTables, "|") + `)\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*)`)
	for _, m := range re.FindAllStringSubmatch(stmt, -1) {
		if !slices.Contains(topicPlanNotAlias, strings.ToUpper(m[2])) {
			objects = append(objects, m[2])
		}
	}
	return objects
}

// topicPlan returns the EXPLAIN QUERY PLAN detail lines of stmt, run
// with the placeholder value 1 bound to each ?, in plan order.
func topicPlan(t *testing.T, db *sql.DB, stmt string) []string {
	t.Helper()
	var plan []string
	for _, node := range topicPlanNodes(t, db, stmt) {
		plan = append(plan, node.detail)
	}
	return plan
}

// These are the statements ClaimPending and CountPending execute, on the
// shipped SQLite through Open. Exact plans exclude both a global ready-queue
// walk and a temporary sort; counts must read only the covering kind range.
func TestPendingPlan_KindAccessPaths(t *testing.T) {
	db := openSchemaStore(t).DB()
	claim, _ := claimPendingSQL(coretype.PendingEditPropagate, nil)
	excluded, _ := claimPendingSQL(coretype.PendingDeletePropagate, []int64{2, 5})
	for _, tc := range []struct {
		name, stmt, want string
	}{
		{"claim", claim, "SEARCH pending_work USING INDEX pending_work_kind_ready (kind=? AND status=?)"},
		{"claim_with_exclusions", excluded, "SEARCH pending_work USING INDEX pending_work_kind_ready (kind=? AND status=?)"},
		{"count_by_status", countPendingSQL, "SEARCH pending_work USING COVERING INDEX pending_work_kind_ready (kind=?)"},
		{"semantic_catch_up_count", semanticCatchUpWorkCountSQL, "SEARCH pending_work USING COVERING INDEX pending_work_kind_ready (kind=? AND status=?)"},
		{"semantic_catch_up_max", semanticCatchUpWorkMaxSQL, "SEARCH pending_work"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := topicPlan(t, db, tc.stmt); !slices.Equal(got, []string{tc.want}) {
				t.Fatalf("pending access plan = %v, want [%s]", got, tc.want)
			}
		})
	}
}

type topicPlanNode struct {
	parent int
	detail string
}

func topicPlanNodes(t *testing.T, db *sql.DB, stmt string) []topicPlanNode {
	t.Helper()
	// SQLite numbered parameters can recur; only their highest index is bound.
	count := 0
	for _, match := range regexp.MustCompile(`\?([0-9]*)`).FindAllStringSubmatch(stmt, -1) {
		if match[1] == "" {
			count++
			continue
		}
		index := 0
		for _, digit := range match[1] {
			index = index*10 + int(digit-'0')
		}
		if index > count {
			count = index
		}
	}
	args := make([]any, count)
	for i := range args {
		args[i] = 1
	}
	rows, err := db.QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+stmt, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN %s: %v", stmt, err)
	}
	defer rows.Close()
	var plan []topicPlanNode
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatalf("scan plan row: %v", err)
		}
		plan = append(plan, topicPlanNode{parent, detail})
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("plan rows of %s: %v", stmt, err)
	}
	return plan
}

// planIndexUse returns what a SCAN or SEARCH plan line reads through,
// "" when it names no index: the index name and constraint, without
// SQLite's COVERING and INDEX words, or "INTEGER PRIMARY KEY (...)".
func planIndexUse(line string) string {
	_, use, ok := strings.Cut(line, " USING ")
	if !ok {
		return ""
	}
	use = strings.TrimPrefix(use, "COVERING ")
	return strings.TrimPrefix(use, "INDEX ")
}

// topicPlanPartial reports whether the named index is partial.
func topicPlanPartial(t *testing.T, db *sql.DB, index string) bool {
	t.Helper()
	var src sql.NullString
	err := db.QueryRowContext(context.Background(),
		`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?`, index).Scan(&src)
	if err != nil && err != sql.ErrNoRows {
		t.Fatalf("sqlite_master entry of index %s: %v", index, err)
	}
	return strings.Contains(strings.Join(strings.Fields(src.String), " "), " WHERE ")
}

// topicPlanProblems returns stmt's plan and every way it breaks the
// access-path rules for want: a Topic table read without an index (a
// bare SCAN, or an automatic index, which SQLite builds by reading the
// table); every real topic_values SCAN, including partial/covering indexes;
// a read of a whole non-partial metadata index, except the outermost
// loop of an ORDER BY... LIMIT statement read in index order (no
// temporary B-tree); a temporary B-tree other than want.sort on an
// ordered path; and an index of want.uses the plan does not use.
func topicPlanProblems(t *testing.T, db *sql.DB, stmt string, want topicPlanWant) (plan, problems []string) {
	t.Helper()
	if want.endpoint != "" {
		plan = topicPlan(t, db, stmt)
		if !slices.Equal(plan, []string{"SEARCH " + want.endpoint}) {
			problems = append(problems, "expected only a primary-key endpoint SEARCH")
		}
		return plan, problems
	}
	nodes := topicPlanNodes(t, db, stmt)
	coroutineConsumers := make(map[topicPlanNode]int)
	for _, node := range nodes {
		plan = append(plan, node.detail)
		if strings.HasPrefix(node.detail, "CO-ROUTINE ") {
			coroutineConsumers[node]++
		}
	}
	objects := topicPlanObjects(stmt)
	valueObjects := []string{cs015Values}
	for _, m := range regexp.MustCompile(`(?i)\btopic_values\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*)`).FindAllStringSubmatch(stmt, -1) {
		if !slices.Contains(topicPlanNotAlias, strings.ToUpper(m[1])) {
			valueObjects = append(valueObjects, m[1])
		}
	}
	upper := strings.ToUpper(strings.Join(strings.Fields(stmt), " "))
	sorts := slices.ContainsFunc(plan, func(l string) bool { return strings.HasPrefix(l, "USE TEMP B-TREE") })
	limitBound := strings.Contains(upper, " ORDER BY ") && strings.Contains(upper, " LIMIT ") && !sorts
	firstLoop := true
	for _, node := range nodes {
		line := node.detail
		if strings.HasPrefix(line, "USE TEMP B-TREE") {
			if want.ordered && line != want.sort {
				problems = append(problems, "temporary B-tree on an ordered path: "+line)
			}
			continue
		}
		f := strings.Fields(line)
		if len(f) < 2 || (f[0] != "SCAN" && f[0] != "SEARCH") {
			continue
		}
		outermost := firstLoop
		firstLoop = false
		if !slices.Contains(objects, f[1]) {
			continue
		}
		// A coroutine is a derived row stream, not a Topic table. Its
		// consumer shares its parent scope; a real table scan inside the
		// coroutine has a different parent even when its alias is reused.
		consumer := topicPlanNode{node.parent, "CO-ROUTINE " + f[1]}
		if line == "SCAN "+f[1] && coroutineConsumers[consumer] > 0 {
			coroutineConsumers[consumer]--
			continue
		}
		use := planIndexUse(line)
		switch {
		case use == "":
			problems = append(problems, "reads Topic table "+f[1]+" without an index: "+line)
		case strings.HasPrefix(use, "AUTOMATIC "):
			problems = append(problems, "reads Topic table "+f[1]+" whole to build an automatic index: "+line)
		case f[0] == "SCAN" && slices.Contains(valueObjects, f[1]):
			problems = append(problems, "scans Topic value table "+f[1]+": "+line)
		case f[0] == "SCAN":
			index, _, _ := strings.Cut(use, " ")
			if !topicPlanPartial(t, db, index) && !(outermost && limitBound) {
				problems = append(problems, "reads the whole non-partial index "+index+" without an in-order LIMIT: "+line)
			}
		}
	}
	for _, u := range want.uses {
		if !slices.ContainsFunc(plan, func(line string) bool {
			use := planIndexUse(line)
			return use == u || strings.HasPrefix(use, u+" (")
		}) {
			problems = append(problems, "does not use "+u)
		}
	}
	return plan, problems
}

// assertTopicPlan fails t, naming path and printing the statement and
// its whole plan, unless stmt's plan on db uses every index want names,
// reads no Topic table without an index, requires SEARCH for every value
// table access, reads no whole non-partial metadata
// index (but an in-order read bounded by the statement's LIMIT) and, on
// an ordered path, shows no temporary B-tree but want.sort.
//
// A change that adds a statement on one of the access paths in
// topicPlanCases asserts its plan from a package store test with
//
//	assertTopicPlan(t, cs015SeededStore(t), "<path>", stmt, topicPlanWant{
//		uses: []string{"<index> (<constraint>)"}, ordered: true})
//
// (a package store_test test reaches it through an export shim it
// adds). Migrations 015 and 016 are never edited once merged: a path
// that needs an index they lack gets a new forward migration with the
// next free number, documented with its rationale, and a new case here.
func assertTopicPlan(t *testing.T, db *sql.DB, path, stmt string, want topicPlanWant) {
	t.Helper()
	plan, problems := topicPlanProblems(t, db, stmt, want)
	if len(problems) > 0 {
		t.Errorf("access path %q:\n  %s\nstatement: %s\nplan:\n  %s",
			path, strings.Join(problems, "\n  "), stmt, strings.Join(plan, "\n  "))
	}
}

// topicPlanCase is one access path: its name, the feature that
// queries it, its canonical statement and what its plan must show.
type topicPlanCase struct {
	path string
	role string
	stmt string
	want topicPlanWant
}

// topicPlanCases is the access-path table of record: every path the
// Topic operations query, sub-paths counted separately.
var topicPlanCases = []topicPlanCase{
	{"semantic Catch-Up: capped stored outstanding values", "semantic Catch-Up", semanticCatchUpValueCountSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid<?)", "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true}},
	{"semantic Catch-Up: stored value endpoint", "semantic Catch-Up", semanticCatchUpValueMaxSQL,
		topicPlanWant{endpoint: cs015Values}},
	{"staged merge: source position continuation", "Topic merge", readTopicMergeSourceAfterSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_values_1 (topic_id=? AND position>?)"}, ordered: true}},
	{"staged merge: collision bucket continuation", "Topic merge", readTopicMergeHashAfterSQL,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=? AND hash=? AND rowid>?)"}, ordered: true}},
	{"staged merge: persisted deltas by stage number", "Topic merge", recordMergeStageDeltasSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged merge: collapse marks by value number set", "Topic merge", markTopicValuesCollapsedByStageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},

	{"merge: outstanding moves on either live Topic", "Topic merge", readTopicMergeMovesSQL,
		topicPlanWant{uses: []string{"topics_by_merged_into"}}},
	{"merge: bounded stored source entries", "Topic merge", readTopicMergeSourceSQL,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"merge: get keyset on each stored source", "Topic merge", topicGetValuesSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_values_1 (topic_id=? AND position>?)"}, ordered: true}},
	// Owner records, stages and leases.
	{"owner record by identity", "owner records",
		`SELECT owner_id, topics_used, values_used, bytes_used, topic_counter, lease_stage_id, lease_expires_ms, awaiting_purge
		 FROM topic_owners WHERE owner = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_owners_1 (owner=?)"}}},
	{"owner record by owner number", "Topic store and leases",
		`SELECT owner, lease_stage_id, lease_expires_ms FROM topic_owners WHERE owner_id = ?`,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"owners keyset (admin: owners with a live Topic, by identity)", "Topic reads",
		`SELECT owner FROM topic_owners WHERE topics_used > 0 AND owner > ? ORDER BY owner LIMIT ?`,
		topicPlanWant{uses: []string{"topic_owners_with_topics (owner>?)"}, ordered: true}},
	{"expired-lease sweep (expiry passed, or more than two lease periods ahead)", "Topic cleanup",
		`SELECT owner_id, lease_stage_id FROM topic_owners
		 WHERE lease_expires_ms IS NOT NULL AND (lease_expires_ms <= ? OR lease_expires_ms > ?)`,
		topicPlanWant{uses: []string{
			"topic_owners_by_lease_expiry (lease_expires_ms<?)", "topic_owners_by_lease_expiry (lease_expires_ms>?)"}}},
	{"an owner's stages by state", "Topic store and leases",
		`SELECT stage_id, kind, topic_id, from_topic_id FROM topic_stages WHERE owner_id = ? AND state = ?`,
		topicPlanWant{uses: []string{"topic_stages_by_owner_state (owner_id=? AND state=?)"}}},

	// Topics.
	{"get keyset: the Topic by owner and owner-local number", "Topic reads",
		`SELECT topic_id, state, merged_into, merge_offset, key_version, position_counter FROM topics
		 WHERE owner_id = ? AND topic_number = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=? AND topic_number=?)"}}},
	{"merged-into lookup: merges awaiting their move into a Topic", "Topic merge",
		`SELECT topic_id, merge_offset, position_counter FROM topics WHERE owner_id = ? AND merged_into = ?`,
		topicPlanWant{uses: []string{"topics_by_merged_into (merged_into=?)"}}},
	{"merged-into lookup: a merge awaiting its move out of a Topic", "Topic merge",
		`SELECT merged_into, merge_offset FROM topics WHERE owner_id = ? AND topic_id = ? AND state = 'merged'`,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},

	// Keys.
	{"folded-key lookup", "Topic add",
		`SELECT topic_id, place FROM topic_keys WHERE owner_id = ? AND folded = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)"}}},
	{"a Topic's keys in key order", "Topic reads",
		`SELECT written, folded, place, key_bytes FROM topic_keys WHERE owner_id = ? AND topic_id = ? ORDER BY place`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}, ordered: true}},
	{"a Topic's keys in key order: display-key promotion (alias remove)", "Topic aliases",
		`UPDATE topic_keys SET place = 0
		 WHERE key_id = (SELECT key_id FROM topic_keys WHERE owner_id = ? AND topic_id = ? ORDER BY place LIMIT 1)`,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)", "sqlite_autoindex_topic_keys_2 (topic_id=?)"}, ordered: true}},
	{"a Topic's keys in key order: a merge's key move", "Topic merge",
		`UPDATE topic_keys SET topic_id = ?, place = place + ? WHERE owner_id = ? AND topic_id = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}}},
	{"list keyset (an owner's live Topics by folded display key)", "Topic reads",
		`SELECT k.written, t.topic_number FROM topic_keys k JOIN topics t ON t.topic_id = k.topic_id
		 WHERE k.owner_id = ? AND k.place = 0 AND k.folded > ? AND t.state = 'live' ORDER BY k.folded LIMIT ?`,
		topicPlanWant{uses: []string{"topic_keys_display (owner_id=? AND folded>?)", "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true}},

	// Value lookups and keysets.
	{"get keyset: positions within a stored Topic", "Topic reads",
		`SELECT bytes, position FROM topic_values WHERE owner_id = ? AND topic_id = ? AND position > ? ORDER BY position LIMIT ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_values_1 (topic_id=? AND position>?)"}, ordered: true}},
	{"get keyset: positions within a Topic merged into it, move outstanding", "Topic merge",
		`SELECT v.position + s.merge_offset, v.bytes FROM topics s CROSS JOIN topic_values v ON v.topic_id = s.topic_id
		 WHERE s.owner_id = ? AND s.topic_id = ? AND s.merged_into = ? AND v.position > ? ORDER BY v.position LIMIT ?`,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)", "sqlite_autoindex_topic_values_1 (topic_id=? AND position>?)"}, ordered: true}},
	{"by-bytes lookup (stored Topic, hash)", "Topic store and leases",
		`SELECT value_number, bytes FROM topic_values WHERE owner_id = ? AND topic_id = ? AND hash = ?`,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=? AND hash=?)"}}},
	{"largest live value (stored Topic, byte length, from the largest down)", "Topic aliases",
		`SELECT value_number, byte_length, staged_by, removed, removed_by, collapsed, collapsed_by FROM topic_values
		 WHERE owner_id = ? AND topic_id = ? ORDER BY byte_length DESC LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_length (topic_id=?)"}, ordered: true}},

	// Topic embed worker selection (cross-owner).
	{"worker selection: pending values with no vector, oldest first", "embedding selection",
		`SELECT value_number, topic_id FROM topic_values
		 WHERE vector_model IS NULL AND first_outcome_phase IS NULL AND failed = 0 ORDER BY value_number LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase=?)"}, ordered: true}},
	{"worker selection: pending values on a listed (abandoned upgrade's) model, per first-outcome group oldest first (groups merged in code)", "embedding worker",
		`SELECT value_number, topic_id FROM topic_values
		 WHERE vector_model = ? AND first_outcome_phase = ? AND failed = 0 ORDER BY value_number LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase=?)"}, ordered: true}},
	{"worker selection: pending values on a listed model, the next first-outcome group", "embedding worker",
		`SELECT min(first_outcome_phase) FROM topic_values WHERE vector_model = ? AND first_outcome_phase > ?`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase>?)"}}},
	{"worker selection: awaiting re-embedding, live Topics in key-version order, then position", "embedding selection",
		`SELECT v.value_number, v.topic_id, v.position FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.state = 'live' AND v.vector_model = ? AND v.vector_key_version < t.key_version
		   AND v.failed = 0 AND v.removed = 0 AND v.collapsed = 0 AND v.staged_by IS NULL
		 ORDER BY t.key_version, +v.position LIMIT ?`,
		topicPlanWant{uses: []string{"topics_live_by_key_version",
			"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)"},
			ordered: true, sort: planSortLastTerm}},
	{"worker selection: awaiting re-embedding, the next live Topic in key-version order, through an outstanding merge", "embedding selection",
		`SELECT t.topic_id, t.key_version FROM topics t
		 WHERE t.state = 'live' AND t.key_version > ?
		   AND EXISTS (SELECT 1 FROM topics s CROSS JOIN topic_values v ON v.topic_id = s.topic_id
		     WHERE (s.topic_id = t.topic_id OR s.merged_into = t.topic_id)
		       AND v.vector_model = ? AND v.vector_key_version < t.key_version
		       AND v.failed = 0 AND v.removed = 0 AND v.collapsed = 0)
		 ORDER BY t.key_version LIMIT 1`,
		topicPlanWant{uses: []string{"topics_live_by_key_version (key_version>?)",
			"INTEGER PRIMARY KEY (rowid=?)", "topics_by_merged_into (merged_into=?)",
			"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)"},
			ordered: true}},
	{"worker selection: awaiting re-embedding within one live Topic, through an outstanding merge", "embedding selection",
		`SELECT v.value_number, v.position + coalesce(s.merge_offset, 0) AS p
		 FROM topics t CROSS JOIN topics s CROSS JOIN topic_values v
		 WHERE t.topic_id = ? AND t.state = 'live' AND (s.topic_id = t.topic_id OR s.merged_into = t.topic_id)
		   AND v.topic_id = s.topic_id AND v.vector_model = ? AND v.vector_key_version < t.key_version
		   AND v.failed = 0 AND v.removed = 0 AND v.collapsed = 0
		 ORDER BY p LIMIT ?`,
		topicPlanWant{uses: []string{"topics_by_merged_into (merged_into=?)",
			"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)"},
			ordered: true, sort: planSortOneTopic}},
	{"worker selection: failed values by retry due time", "embedding selection",
		`SELECT value_number FROM topic_values WHERE failed = 1 AND retry_due_ms <= ? ORDER BY retry_due_ms LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_failed_by_state (failed=? AND retry_due_ms<?)"}, ordered: true}},

	// The Topic re-embed phase (cross-owner).
	{"phase-end check: backlog members without a new-model vector", "Topic re-embedding",
		`SELECT 1 FROM topic_values
		 WHERE (vector_model IS NULL OR vector_model < ? OR vector_model > ?) AND first_outcome_phase < ? AND failed = 0 LIMIT 1`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase<?)",
			"topic_values_by_model (vector_model<?)", "topic_values_by_model (vector_model>?)"}}},
	{"phase-end check: failed values whose latest attempt is below the phase", "Topic re-embedding",
		`SELECT 1 FROM topic_values WHERE failed = 1 AND latest_attempt_phase < ? LIMIT 1`,
		topicPlanWant{uses: []string{"topic_values_failed_by_phase (failed=? AND latest_attempt_phase<?)"}}},
	{"backlog batch: backlog members in the backlog state", "Topic re-embedding",
		`SELECT value_number, topic_id FROM topic_values
		 WHERE (vector_model IS NULL OR vector_model < ? OR vector_model > ?) AND first_outcome_phase < ? AND failed = 0 LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase<?)",
			"topic_values_by_model (vector_model<?)", "topic_values_by_model (vector_model>?)"}}},
	{"backlog batch: failed backlog members by retry due time", "Topic re-embedding",
		`SELECT value_number, topic_id FROM topic_values
		 WHERE failed = 1 AND retry_due_ms <= ? AND first_outcome_phase < ? ORDER BY retry_due_ms LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_failed_by_state (failed=? AND retry_due_ms<?)"}, ordered: true}},
	{"admin phase figure: re-embedded", "Topic re-embedding",
		`SELECT count(*) FROM topic_values WHERE vector_model = ? AND first_outcome_phase < ? AND failed = 0`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase<?)"}}},
	{"admin phase figure: awaiting the phase", "Topic re-embedding",
		`SELECT count(*) FROM topic_values
		 WHERE (vector_model IS NULL OR vector_model < ? OR vector_model > ?) AND first_outcome_phase < ? AND failed = 0`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase<?)",
			"topic_values_by_model (vector_model<?)", "topic_values_by_model (vector_model>?)"}}},

	// Status figures: an owner's, then admin's cross-owner totals.
	{"owner figure: not yet searchable (also semantic pages' count across Topics)", "Topic status",
		`SELECT count(*) FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.owner_id = ? AND t.state = 'live' AND (v.vector_model IS NULL OR v.vector_model < ? OR v.vector_model > ?)`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=?)", "topic_values_by_topic_model (topic_id=?)"}}},
	{"owner figure: awaiting re-embedding", "Topic status",
		`SELECT count(*) FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.owner_id = ? AND t.state = 'live' AND v.vector_model = ? AND v.vector_key_version < t.key_version AND v.failed = 0`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=?)",
			"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)"}}},
	{"admin total: pending, values with no vector", "Topic status",
		`SELECT count(*) FROM topic_values WHERE vector_model IS NULL AND first_outcome_phase IS NULL AND failed = 0`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase=?)"}}},
	{"admin total: pending, values on a listed model", "embedding worker",
		`SELECT count(*) FROM topic_values WHERE vector_model = ? AND failed = 0`,
		topicPlanWant{uses: []string{"topic_values_by_model (vector_model=?)"}}},
	{"admin total: failed", "Topic status",
		`SELECT count(*) FROM topic_values WHERE failed = 1`,
		topicPlanWant{uses: []string{"topic_values_failed_by_state (failed=?)"}}},
	{"admin total: awaiting re-embedding", "Topic status",
		`SELECT count(*) FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.state = 'live' AND v.vector_model = ? AND v.vector_key_version < t.key_version AND v.failed = 0`,
		topicPlanWant{uses: []string{"topics_live_by_key_version",
			"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)"}}},

	// Semantic candidates.
	{"semantic candidates across an owner's Topics", "Topic vectors",
		`SELECT v.value_number FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.owner_id = ? AND t.state = 'live' AND v.vector_model = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=?)", "topic_values_by_topic_model (topic_id=? AND vector_model=?)"}}},
	{"semantic candidates within one Topic", "Topic vectors",
		`SELECT v.value_number FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.owner_id = ? AND t.topic_number = ? AND v.vector_model = ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=? AND topic_number=?)",
			"topic_values_by_topic_model (topic_id=? AND vector_model=?)"}}},
	{"not-yet-searchable count within one Topic", "Topic vectors",
		`SELECT count(*) FROM topics t CROSS JOIN topic_values v ON v.topic_id = t.topic_id
		 WHERE t.owner_id = ? AND t.topic_number = ? AND (v.vector_model IS NULL OR v.vector_model < ? OR v.vector_model > ?)`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=? AND topic_number=?)", "topic_values_by_topic_model (topic_id=?)"}}},

	// Clean-up candidates (cross-owner).
	{"clean-up: removed-marked values", "Topic cleanup",
		`SELECT value_number, owner_id, topic_id FROM topic_values WHERE removed = 1 LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_removed_by_state (removed=?)"}}},
	{"clean-up: collapsed-marked values", "Topic merge",
		`SELECT value_number, owner_id, topic_id FROM topic_values WHERE collapsed = 1 LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_collapsed_by_state (collapsed=?)"}}},
	{"clean-up: values and marks by staging stage", "Topic cleanup",
		`SELECT value_number FROM topic_values WHERE staged_by = ? LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_staging_stage (staged_by=?)"}}},
	{"clean-up: marks by removing stage", "Topic cleanup",
		`SELECT value_number FROM topic_values WHERE removed_by = ? LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_removing_stage (removed_by=?)"}}},
	{"clean-up: values and marks by collapsing stage", "Topic merge",
		`SELECT value_number FROM topic_values WHERE collapsed_by = ? LIMIT ?`,
		topicPlanWant{uses: []string{"topic_values_by_collapsing_stage (collapsed_by=?)"}}},
	{"clean-up: deleted Topics with rows left", "Topic cleanup",
		`SELECT t.topic_id FROM topics t
		 WHERE t.state = 'deleted' AND EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = t.topic_id) LIMIT ?`,
		topicPlanWant{uses: []string{"topics_deleted"}}},
	{"clean-up: merged-away Topics with rows left", "Topic merge",
		`SELECT t.topic_id, t.merged_into, t.merge_offset FROM topics t
		 WHERE t.merged_into IS NOT NULL AND EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = t.topic_id) LIMIT ?`,
		topicPlanWant{uses: []string{"topics_by_merged_into"}}},
	{"clean-up: values by stored Topic (deletes and moves)", "Topic cleanup",
		`SELECT value_number, position FROM topic_values WHERE topic_id = ? ORDER BY position LIMIT ?`,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_values_1 (topic_id=?)"}, ordered: true}},
	{"clean-up: deleted Topics left describing nothing", "Topic cleanup",
		`SELECT t.topic_id FROM topics t WHERE t.state = 'deleted'
		   AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topics m WHERE m.merged_into = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_keys k WHERE k.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_stages f WHERE f.from_topic_id = t.topic_id) LIMIT ?`,
		topicPlanWant{uses: []string{"topics_deleted", "topics_by_merged_into (merged_into=?)",
			"sqlite_autoindex_topic_keys_2 (topic_id=?)", "topic_stages_by_topic (topic_id=?)",
			"topic_stages_by_from_topic (from_topic_id=?)"}}},
	{"clean-up: merged-away Topics left describing nothing", "Topic merge",
		`SELECT t.topic_id FROM topics t WHERE t.merged_into IS NOT NULL
		   AND NOT EXISTS (SELECT 1 FROM topic_values v WHERE v.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_keys k WHERE k.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_stages s WHERE s.topic_id = t.topic_id)
		   AND NOT EXISTS (SELECT 1 FROM topic_stages f WHERE f.from_topic_id = t.topic_id) LIMIT ?`,
		topicPlanWant{uses: []string{"topics_by_merged_into", "sqlite_autoindex_topic_keys_2 (topic_id=?)",
			"topic_stages_by_topic (topic_id=?)", "topic_stages_by_from_topic (from_topic_id=?)"}}},
	{"clean-up: finished stages", "Topic cleanup",
		`SELECT stage_id, state, kind FROM topic_stages WHERE state <> 'staging' LIMIT ?`,
		topicPlanWant{uses: []string{"topic_stages_finished"}}},

	// The passes (cross-owner), in value-number order from their progress.
	{"vector-deletion pass", "vector maintenance",
		selectTopicPassValuesSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid>?)"}, ordered: true}},
	{"vector-deletion pass: a batch's clearing of listed models' vector records", "vector maintenance",
		clearTopicPassRecordsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"stale-vector pass", "vector maintenance",
		selectTopicPassValuesSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid>?)"}, ordered: true}},
}

// TestTopicPlan_AccessPaths runs every access path's canonical statement
// on a migrated store holding cs015Seed's rows and asserts its plan.
func TestTopicPlan_AccessPaths(t *testing.T) {
	db := cs015SeededStore(t)
	seen := map[string]bool{}
	for _, tc := range topicPlanCases {
		if seen[tc.path] || tc.role == "" || (len(tc.want.uses) == 0 && tc.want.endpoint == "") {
			t.Fatalf("access path %q: duplicate, or no feature role or index", tc.path)
		}
		seen[tc.path] = true
		t.Run(tc.path, func(t *testing.T) {
			assertTopicPlan(t, db, tc.path, tc.stmt, tc.want)
		})
	}
}

// TestTopicPlan_ForeignKeyLookups covers every foreign key 015 and 016
// declare (read from the schema, so none can be missed) whose parent
// rows a Topic path deletes: a lookup of the child table by its
// referencing columns uses an index and reads no row it does not need.
// References to the owner record and to query_log are exempt (owner
// records and query_log rows are never deleted, as 015's and 016's
// headers state).
func TestTopicPlan_ForeignKeyLookups(t *testing.T) {
	before := csTableNames(t, rawOpenMigratedTo(t, t.TempDir(), cs015Version-1))
	var created []string
	for _, tbl := range csTableNames(t, rawOpenMigratedTo(t, t.TempDir(), cs016Version)) {
		if !slices.Contains(before, tbl) {
			created = append(created, tbl)
		}
	}
	db := cs015SeededStore(t)
	exempt := map[string]bool{cs015Owners: false, "query_log": false}
	checked := 0
	for _, child := range created {
		cols := map[int64][]string{} // foreign key id -> its referencing columns
		parents := map[int64]string{}
		for _, r := range csDumpRows(t, db, `SELECT id, "table", "from" FROM pragma_foreign_key_list('`+child+`') ORDER BY id, seq`) {
			id := r[0].(int64)
			parents[id] = r[1].(string)
			cols[id] = append(cols[id], r[2].(string))
		}
		for id, parent := range parents {
			if _, ok := exempt[parent]; ok {
				exempt[parent] = true
				continue
			}
			checked++
			var conds []string
			for _, c := range cols[id] {
				conds = append(conds, c+" = ?")
			}
			name := child + "(" + strings.Join(cols[id], ", ") + ") -> " + parent
			t.Run(name, func(t *testing.T) {
				stmt := "SELECT 1 FROM " + child + " WHERE " + strings.Join(conds, " AND ")
				plan := topicPlan(t, db, stmt)
				for _, line := range plan {
					if f := strings.Fields(line); len(f) > 1 && f[1] == child && f[0] != "SEARCH" {
						t.Errorf("foreign key %s: the child lookup reads %s without an equality on an index: %s\nstatement: %s\nplan:\n  %s",
							name, child, line, stmt, strings.Join(plan, "\n  "))
					}
				}
				if !slices.ContainsFunc(plan, func(line string) bool {
					return strings.HasPrefix(line, "SEARCH "+child+" USING ") && strings.Contains(line, "("+cols[id][0]+"=?")
				}) {
					t.Errorf("foreign key %s: the child lookup uses no index on %s\nstatement: %s\nplan:\n  %s",
						name, cols[id][0], stmt, strings.Join(plan, "\n  "))
				}
			})
		}
	}
	if checked == 0 {
		t.Fatalf("no foreign key of the tables 015 and 016 create (%v) was checked", created)
	}
	for parent, found := range exempt {
		if !found {
			t.Errorf("no foreign key references exempt parent %s: the exemption is stale", parent)
		}
	}
}

// TestTopicPlan_HelperRejectsBadPlans shows the helper failing on each
// kind of bad plan, and passing the one whole-index read it allows: an
// in-order read bounded by the statement's LIMIT.
func TestTopicPlan_HelperRejectsBadPlans(t *testing.T) {
	db := cs015SeededStore(t)
	dropped := cs015SeededStore(t)
	csExec(t, dropped, `DROP INDEX topic_values_by_hash`)
	byBytes := topicPlanCases[slices.IndexFunc(topicPlanCases, func(c topicPlanCase) bool {
		return strings.HasPrefix(c.path, "by-bytes lookup")
	})]
	oneTopicAwaiting := topicPlanCases[slices.IndexFunc(topicPlanCases, func(c topicPlanCase) bool {
		return strings.HasPrefix(c.path, "worker selection: awaiting re-embedding within one live Topic")
	})]
	for _, tc := range []struct {
		name string
		db   *sql.DB
		stmt string
		want topicPlanWant
		// problem is a fragment of the one problem expected; "" expects none.
		problem string
	}{
		{"expected index dropped", dropped, byBytes.stmt, byBytes.want, "does not use topic_values_by_hash"},
		{"Topic table read without an index", db,
			`SELECT value_number FROM topic_values WHERE bytes = ?`, topicPlanWant{}, "without an index"},
		{"aliased Topic table read without an index", db,
			`SELECT v.value_number FROM topics t CROSS JOIN topic_values v WHERE t.topic_id = ? AND v.bytes = ?`,
			topicPlanWant{}, "reads Topic table v without an index"},
		{"table scan inside a coroutine reusing its alias", db,
			`SELECT v.value_number FROM (SELECT v.value_number FROM topic_values v NOT INDEXED LIMIT ?) v CROSS JOIN topics tp ON tp.topic_id = v.value_number`,
			topicPlanWant{}, "reads Topic table v without an index"},
		{"table scan beside a coroutine reusing its alias", db,
			`SELECT count(*) FROM (SELECT v.value_number FROM topic_values v WHERE v.value_number = ? LIMIT ?) v CROSS JOIN topic_values v NOT INDEXED`,
			topicPlanWant{}, "reads Topic table v without an index"},
		{"indexed coroutine reusing its table alias", db, selectTopicPurgeValuesSQL,
			topicPlanWant{}, ""},
		{"whole non-partial index read", db,
			`SELECT count(*) FROM topic_values`, topicPlanWant{}, "scans Topic value table topic_values"},
		{"sparse partial value index scan", db,
			`SELECT value_number FROM topic_values INDEXED BY topic_values_failed_by_owner WHERE failed = 1`,
			topicPlanWant{}, "scans Topic value table topic_values"},
		{"aliased sparse partial value index scan", db,
			`SELECT v.value_number FROM topic_values v INDEXED BY topic_values_failed_by_owner WHERE failed = 1`,
			topicPlanWant{}, "scans Topic value table v"},
		{"ordered limited value index scan", db,
			`SELECT value_number FROM topic_values ORDER BY value_number LIMIT ?`,
			topicPlanWant{ordered: true}, "without an index"},
		{"whole non-partial index read in order without a LIMIT", db,
			`SELECT owner FROM topic_owners ORDER BY owner`, topicPlanWant{ordered: true}, "reads the whole non-partial index"},
		{"whole non-partial index read in order, bounded by LIMIT", db,
			`SELECT owner FROM topic_owners ORDER BY owner LIMIT ?`, topicPlanWant{ordered: true}, ""},
		{"temporary B-tree on an ordered path", db,
			`SELECT value_number FROM topic_values INDEXED BY topic_values_by_topic_model WHERE topic_id = ? ORDER BY retry_due_ms LIMIT ?`,
			topicPlanWant{ordered: true}, "temporary B-tree on an ordered path: " + planSortOneTopic},
		{"temporary B-tree other than the one allowed", db, oneTopicAwaiting.stmt,
			topicPlanWant{uses: oneTopicAwaiting.want.uses, ordered: true, sort: planSortLastTerm},
			"temporary B-tree on an ordered path: " + planSortOneTopic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, problems := topicPlanProblems(t, tc.db, tc.stmt, tc.want)
			switch {
			case tc.problem == "" && len(problems) != 0:
				t.Errorf("problems %q, want none\nstatement: %s\nplan:\n  %s", problems, tc.stmt, strings.Join(plan, "\n  "))
			case tc.problem != "" && (len(problems) != 1 || !strings.Contains(problems[0], tc.problem)):
				t.Errorf("problems %q, want exactly one containing %q\nstatement: %s\nplan:\n  %s",
					problems, tc.problem, tc.stmt, strings.Join(plan, "\n  "))
			}
		})
	}
}

// TestTopicPlan_PurgeCandidateStream checks the production purge statement:
// every stored-table branch is indexed and the bounded candidate relation is
// consumed as a coroutine, without an eager UNION distinct or materialization.
func TestTopicPlan_PurgeCandidateStream(t *testing.T) {
	db := cs015SeededStore(t)
	assertTopicPlan(t, db, "purge candidate stream", selectTopicPurgeValuesSQL, topicPlanWant{
		uses: []string{"topics_deleted (owner_id=?)", "topic_values_removed_by_state (removed=? AND owner_id=?)",
			"topic_values_collapsed_by_state (collapsed=? AND owner_id=?)", "topic_values_by_length (topic_id=?)",
			"topic_stages_by_owner_state (owner_id=? AND state=?)",
			"topic_values_by_removing_stage (removed_by=?)", "topic_values_by_staging_stage (staged_by=?)"}})
	plan := topicPlan(t, db, selectTopicPurgeValuesSQL)
	if !slices.Contains(plan, "CO-ROUTINE v") {
		t.Fatalf("purge candidates are not streamed through a coroutine: %v", plan)
	}
	for _, line := range plan {
		if strings.HasPrefix(line, "MATERIALIZE ") || strings.Contains(line, "TEMP B-TREE") ||
			(strings.HasPrefix(line, "UNION") && line != "UNION ALL") {
			t.Errorf("purge eagerly accumulates candidates: %s", line)
		}
	}
}

// The Topic store's own statements (topic_lookup.go,
// topic_owner.go, topic_seed.go), each asserted with assertTopicPlan on
// the same seeded store as topicPlanCases. Every statement is the
// store's own constant, so a change to one is checked here.
var topicStorePlanCases = []topicPlanCase{
	{"by-bytes lookup (stored Topic, hash): the store's statement", "Topic store and leases", lookupByBytesSQL,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=? AND hash=?)"}}},
	{"owner record by identity: the store's statement", "Topic store and leases", lookupTopicOwnerSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_owners_1 (owner=?)"}}},
	{"seed: the live Topic of an owner's folded key", "Topic store and leases", seedFindTopicSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"seed: recording a batch of vectors on value rows", "Topic store and leases", seedRecordVectorsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"seed: the ownership count of a batch of value numbers", "Topic store and leases", seedCountOwnedValuesSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"seed: a Topic's counters", "Topic store and leases", seedUpdateTopicCountsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"seed: an owner's usage", "Topic store and leases", seedUpdateOwnerUsageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},

	// The single-transaction add (topic_add.go, topic_live.go).
	{"add: the live Topic of an owner's folded key", "Topic add", findLiveTopicByKeySQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"add: a Topic's key size", "Topic add", readTopicKeySizeSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}}},
	{"add: advance an existing Topic", "Topic add", advanceTopicForAddSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"add: advance the owner's counters and usage", "Topic add", updateOwnerForAddSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"add: a stage's state, for a value's liveness", "Topic add", readTopicStageStateSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},

	// The staged add (topic_add.go). Inserts read no Topic table, so
	// the Topic, the staged value rows and the stage have no plan case.
	{"staged add: take an existing Topic's positions", "Topic add", advanceTopicPositionsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: take the created Topic's number", "Topic add", bumpOwnerTopicCounterSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: record the stage's deltas", "Topic add", recordStageDeltasSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: read the stage's deltas at publish", "Topic add", readStageDeltasSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: publish the stage", "Topic add", publishStageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: publish a created Topic", "Topic add", publishCreatedTopicSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: publish an existing Topic's counts", "Topic add", publishExistingTopicSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged add: publish the owner's usage", "Topic add", publishOwnerUsageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},

	// The owner lease and stage statements (topic_lease.go). Each applies
	// the owner's internal number in the statement. Inserting a stage reads
	// no Topic table, so it has no plan case.
	{"lease: an owner's lease by owner number", "Topic store and leases", readOwnerLeaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"lease: confirm (the holder's stage and the owner's lease)", "Topic store and leases", confirmTopicLeaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"lease: take (set the holder and expiry)", "Topic store and leases", setTopicLeaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"lease: renew", "Topic store and leases", renewTopicLeaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"lease: clear", "Topic store and leases", clearTopicLeaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"stage: by stage number (abandonment reads it)", "Topic store and leases", readLeaseStageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"stage: record abandoned", "Topic store and leases", abandonTopicStageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"abandoned add: delete the staged Topic's key rows", "Topic store and leases", deleteStagedTopicKeysSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"abandoned add: record the staged Topic deleted", "Topic store and leases", deleteStagedTopicSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	// The page reads (topic_read.go): the production statements,
	// each owner-scoped but the owners keyset (the one cross-owner read).
	{"read: a live Topic by owner-local number", "Topic reads", findLiveTopicByNumberSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topics_1 (owner_id=? AND topic_number=?)"}}},
	{"read: a live Topic by folded key", "Topic reads", findLiveTopicNumberByKeySQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"read: a Topic's keys in key order", "Topic reads", readTopicKeysSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}, ordered: true}},
	{"read: a Topic's live values after a position", "Topic reads", topicGetValuesSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_values_1 (topic_id=? AND position>?)"}, ordered: true}},
	{"read: an owner's live Topics after a folded display key", "Topic reads", topicListSQL,
		topicPlanWant{uses: []string{"topic_keys_display (owner_id=? AND folded>?)"}, ordered: true}},
	{"read: a listed Topic's aliases", "Topic reads", topicListAliasesSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=? AND place>?)"}, ordered: true}},
	{"read: owners with a live Topic after an identity", "Topic reads", topicOwnersSQL,
		topicPlanWant{uses: []string{"topic_owners_with_topics (owner>?)"}, ordered: true}},
	// The owner status counts (topic_status.go), from the owner's
	// covering indexes and the sparse partial ones, never value rows one by
	// one. Admin's totals are TestTopicPlan_AdminStatusCountsFromIndexes.
	{"status: an owner's not-yet-searchable and awaiting figures", "Topic status", topicOwnerStatusSQL,
		topicPlanWant{uses: []string{
			"sqlite_autoindex_topics_1", "topic_values_removed_by_state (removed=? AND owner_id=?)", "topic_values_collapsed_by_state (collapsed=? AND owner_id=?)",
			"topic_stages_by_owner_state (owner_id=? AND state=?)", "topic_values_by_staging_stage (staged_by=?)",
			"topics_deleted (owner_id=?)"}}},
	// The remove and delete (topic_remove.go, topic_purge.go,
	// topic_embedstate.go): the production statements. The two index
	// deletes are asserted in TestTopicPlan_RemoveIndexDeletesAreRowidWrites.
	{"remove: the live Topic of an owner's folded key, for a write", "Topic cleanup", findLiveTopicForWriteSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"delete: the stored values of a Topic, up to a limit", "Topic cleanup", readTopicStoredValuesSQL,
		topicPlanWant{uses: []string{"topic_values_by_length (topic_id=?)"}}},
	{"delete: a Topic's key rows", "Topic cleanup", deleteTopicKeysSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}}},
	// The single-transaction alias add and remove (topic_keys.go,
	// topic_lookup.go): the production statements. The one multi-row key
	// insert reads no Topic table, so it has no plan case.
	{"alias: the largest live value of a Topic, bounded", "Topic aliases", largestLiveValueSQL,
		topicPlanWant{uses: []string{"topic_values_by_length (topic_id=?)"}, ordered: true}},
	// The staged alias add's continuation of that walk: the
	// rest of the cursor's own length, then the shorter lengths, each one
	// in-order range of the same index with no sort.
	{"staged alias add: the rest of the cursor's length in the largest-value walk", "staged alias writes", largestLiveSameLengthSQL,
		topicPlanWant{uses: []string{"topic_values_by_length (topic_id=? AND byte_length=? AND rowid<?)"}, ordered: true}},
	{"staged alias add: the shorter lengths in the largest-value walk", "staged alias writes", largestLiveShorterSQL,
		topicPlanWant{uses: []string{"topic_values_by_length (topic_id=? AND byte_length<?)"}, ordered: true}},
	{"alias: a Topic's key rows in key order", "Topic aliases", readTopicKeyRowsSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}, ordered: true}},
	{"alias add: the Topics of a set of folded keys", "Topic aliases", lookupTopicKeysByFoldedSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_1 (owner_id=? AND folded=?)"}}},
	{"alias remove: delete key rows by id", "Topic aliases", deleteTopicKeysByIDSQL,
		topicPlanWant{uses: []string{"sqlite_autoindex_topic_keys_2 (topic_id=?)"}}},
	{"alias remove: promote the display key", "Topic aliases", promoteTopicDisplayKeySQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"alias: take the key version", "Topic aliases", takeTopicKeyVersionSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"alias: read the key version", "Topic aliases", readTopicKeyVersionSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"alias: give the Topic its key version", "Topic aliases", setTopicKeyVersionSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"alias: change the owner's key bytes", "Topic aliases", updateOwnerKeyBytesSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"delete: record the Topic deleted", "Topic cleanup", recordTopicDeletedSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"delete: free the owner's usage", "Topic cleanup", freeOwnerUsageForDeleteSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"remove: mark values removed by number", "Topic cleanup", markTopicValuesRemovedSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged remove: mark values removed by a stage", "Topic cleanup", markTopicValuesRemovedByStageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"staged remove: a Topic's live count after the publish's deltas", "Topic cleanup", readTopicLiveCountsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"remove: lower a Topic's counts", "Topic cleanup", lowerTopicCountsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"remove: lower the owner's usage", "Topic cleanup", lowerOwnerUsageSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"purge: delete value rows by number", "Topic cleanup", deleteTopicValueRowsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	// Clean-up discovery and batches, and the sweep (topic_purge.go,
	// topic_lease.go): the production statements, so a change to one is
	// planned here.
	{"sweep: owners with an expired lease", "Topic cleanup", findExpiredTopicLeasesSQL,
		topicPlanWant{uses: []string{
			"topic_owners_by_lease_expiry (lease_expires_ms<?)", "topic_owners_by_lease_expiry (lease_expires_ms>?)"}}},
	{"clean-up discovery: merge moves", "Topic merge", findTopicMovesSQL,
		topicPlanWant{uses: []string{"topics_by_merged_into", "topic_values_by_hash (topic_id=?)"}}},
	{"clean-up batch: bounded merge move candidates", "Topic merge", readTopicCleanupMoveSQL,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"clean-up batch: rediscover a stale move seed", "Topic merge", findTopicCleanupMoveSeedSQL,
		topicPlanWant{uses: []string{"topic_values_by_hash (topic_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}}},
	{"clean-up discovery: abandoned merge marks", "Topic merge", findTopicMergeMarksSQL,
		topicPlanWant{uses: []string{"topic_stages_finished", "topic_values_by_collapsing_stage (collapsed_by=?)"}}},
	{"clean-up batch: bounded merge mark candidates", "Topic merge", selectTopicMergeMarksSQL,
		topicPlanWant{uses: []string{"topic_stages_by_owner_state (owner_id=? AND state=?)", "topic_values_by_collapsing_stage (collapsed_by=?)"}}},
	{"clean-up batch: clear abandoned merge marks", "Topic merge", clearTopicMergeMarksSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"clean-up discovery: empty merged Topics", "Topic merge", findTopicMergedTopicsSQL,
		topicPlanWant{uses: []string{"topics_by_merged_into", "topic_stages_by_from_topic (from_topic_id=?)", "topic_stages_by_topic (topic_id=?)"}}},
	{"clean-up batch: delete empty merged Topics", "Topic merge", deleteTopicMergedTopicsSQL,
		topicPlanWant{uses: []string{"topics_by_merged_into", "sqlite_autoindex_topics_1 (owner_id=?)"}}},
	{"clean-up discovery: values to purge", "Topic cleanup", findTopicPurgeSQL,
		topicPlanWant{uses: []string{"topics_deleted", "topic_values_removed_by_state (removed=?)",
			"topic_values_by_removing_stage (removed_by=?)", "topic_values_by_staging_stage (staged_by=?)"}}},
	{"clean-up discovery: abandoned remove stages' marks", "Topic cleanup", findTopicRemoveMarksSQL,
		topicPlanWant{uses: []string{"topic_values_by_removing_stage (removed_by=?)"}}},
	{"clean-up discovery: published add stages' references", "Topic cleanup", findTopicStageRefsSQL,
		topicPlanWant{uses: []string{"topic_values_by_staging_stage (staged_by=?)"}}},
	{"clean-up discovery: finished unreferenced stages", "Topic cleanup", findTopicStagesSQL,
		topicPlanWant{uses: []string{"topic_stages_finished"}}},
	{"clean-up discovery: deleted Topics describing nothing", "Topic cleanup", findTopicTopicsSQL,
		topicPlanWant{uses: []string{"topics_deleted", "sqlite_autoindex_topic_keys_2 (topic_id=?)",
			"topic_stages_by_topic (topic_id=?)", "topic_stages_by_from_topic (from_topic_id=?)"}}},
	{"clean-up batch: select an owner's values to purge", "Topic cleanup", selectTopicPurgeValuesSQL,
		topicPlanWant{uses: []string{"topics_deleted (owner_id=?)", "topic_values_removed_by_state (removed=? AND owner_id=?)",
			"topic_stages_by_owner_state (owner_id=? AND state=?)",
			"topic_values_by_removing_stage (removed_by=?)", "topic_values_by_staging_stage (staged_by=?)"}}},
	{"clean-up batch: clear an owner's abandoned remove marks", "Topic cleanup", clearTopicRemoveMarksSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"clean-up batch: bounded remove mark candidates", "Topic cleanup", selectTopicRemoveMarksSQL,
		topicPlanWant{uses: []string{"topic_stages_by_owner_state (owner_id=? AND state=?)", "topic_values_by_removing_stage (removed_by=?)"}}},
	{"clean-up batch: clear an owner's published stage references", "Topic cleanup", clearTopicStageRefsSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"clean-up batch: bounded stage reference candidates", "Topic cleanup", selectTopicStageRefsSQL,
		topicPlanWant{uses: []string{"topic_stages_by_owner_state (owner_id=? AND state=?)", "topic_values_by_staging_stage (staged_by=?)"}}},
	{"clean-up batch: delete an owner's finished stages", "Topic cleanup", deleteTopicStagesSQL,
		topicPlanWant{uses: []string{"topic_stages_by_owner_state (owner_id=?)", "topic_values_by_staging_stage (staged_by=?)",
			"topic_values_by_removing_stage (removed_by=?)", "topic_owners_by_lease_stage (lease_stage_id=?)"}}},
	{"clean-up batch: delete an owner's deleted Topics", "Topic cleanup", deleteTopicTopicsSQL,
		topicPlanWant{uses: []string{"topics_deleted (owner_id=?)", "topic_stages_by_topic (topic_id=?)",
			"sqlite_autoindex_topic_keys_2 (topic_id=?)"}}},
	{"model upgrade: the embedding state record", "model upgrade", readTopicEmbeddingStateSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	{"model upgrade: conditional phase start", "embedding worker", startTopicReembedPhaseSQL,
		topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	// Test support (a read-only reader of testkit/topic_state.go, never a
	// production path): any unexpired lease, by the sweep's expiry index.
	{"test support: any unexpired lease", "Topic store and leases", anyUnexpiredTopicLeaseSQL,
		topicPlanWant{uses: []string{"topic_owners_by_lease_expiry (lease_expires_ms>? AND lease_expires_ms<?)"}}},
}

// TestTopicPlan_StageReadersAreAcceptedTestSupportScans pins, honestly, the
// plans of the two test-support stage readers (topic_lease.go), which read
// the stage table whole: every stage's record, and any stage in staging (no
// index leads with state alone; the covering scan of the owner-and-state
// index is the cheapest read). They are test support, called only through
// testkit/topic_state.go on test databases, which clean-up keeps small, and
// never a production path, so the scan is accepted here rather than given an
// index. The case fails if the plan stops being a scan of the stage table,
// so a change to either statement or to the stage indexes is noticed.
func TestTopicPlan_StageReadersAreAcceptedTestSupportScans(t *testing.T) {
	db := cs015SeededStore(t)
	for name, stmt := range map[string]string{
		"every stage record":   readTopicStagesSQL,
		"any stage in staging": anyStagingTopicStageSQL,
	} {
		t.Run(name, func(t *testing.T) {
			plan := topicPlan(t, db, stmt)
			if !slices.ContainsFunc(plan, func(l string) bool { return strings.HasPrefix(l, "SCAN "+cs015Stages) }) {
				t.Errorf("access path %q: plan %q is no scan of %s; revisit the accepted test-support scan", name, plan, cs015Stages)
			}
		})
	}
}

// TestTopicPlan_TopicStoreStatements asserts the plan of every statement
// the Topic store runs on a Topic table.
func TestTopicPlan_TopicStoreStatements(t *testing.T) {
	db := cs015SeededStore(t)
	for _, tc := range topicStorePlanCases {
		t.Run(tc.path, func(t *testing.T) {
			assertTopicPlan(t, db, tc.path, tc.stmt, tc.want)
		})
	}
}

// vec0 prints a primary-key equality delete as one point lookup ("INDEX
// 1:") and every other predicate as a whole-table scan ("INDEX 0:"),
// which at Topic scale reads every vector (the documented vec0 deletion cost at Topic
// scale). The point-delete form is asserted from that plan line, and
// the key-set and partition-filter forms are shown to scan, so the
// assertion would notice a change in vec0's printing or in the form.
func TestTopicPlan_VectorPointDelete(t *testing.T) {
	db := cs015SeededStore(t)
	vecPlan := func(stmt string) string {
		plan := topicPlan(t, db, stmt)
		if len(plan) != 1 || !strings.HasPrefix(plan[0], "SCAN topic_vectors VIRTUAL TABLE INDEX ") {
			t.Fatalf("plan of %s = %q, want one vec0 line", stmt, plan)
		}
		return strings.TrimPrefix(plan[0], "SCAN topic_vectors VIRTUAL TABLE INDEX ")
	}
	if got := vecPlan(deleteTopicVectorSQL); !strings.HasPrefix(got, "1:") {
		t.Errorf("access path %q: the delete by derived key plans INDEX %s, want vec0's point lookup (INDEX 1:...)", "vector delete by primary key", got)
	}
	for name, stmt := range map[string]string{
		"key-set delete":          `DELETE FROM topic_vectors WHERE vector_key IN (?, ?)`,
		"partition-filter delete": `DELETE FROM topic_vectors WHERE owner = ? AND model_id = ?`,
	} {
		if got := vecPlan(stmt); !strings.HasPrefix(got, "0:") {
			t.Errorf("%s plans INDEX %s, want vec0's whole-table scan (INDEX 0:...)", name, got)
		}
	}
}

// The near-cap admission probe must use vec0's derived-key lookup.
// The generic Topic plan helper handles ordinary SQLite tables; vec0
// announces its access strategy through its virtual-table index number.
func TestTopicPlan_PassVectorPointProbe(t *testing.T) {
	db := cs015SeededStore(t)
	plan := topicPlan(t, db, topicVectorExistsSQL)
	var probes []string
	for _, line := range plan {
		if strings.HasPrefix(line, "SCAN topic_vectors ") {
			probes = append(probes, line)
		}
	}
	if len(probes) != 1 || !strings.HasPrefix(probes[0], "SCAN topic_vectors VIRTUAL TABLE INDEX 1:") {
		t.Fatalf("vector-maintenance admission probe lacks primary-key access: %v", plan)
	}
}

// Large sparse lists must retain the indexed key range and test requested
// membership inside that range, without a probe for every absent model.
func TestTopicPlan_PassExistingKeysUsesOrderedRange(t *testing.T) {
	db := cs015SeededStore(t)
	_, _, rowids, _ := topicVectorShadowTables()
	plan := topicPlan(t, db, topicPassExistingKeysSQL())
	var ranges int
	for _, line := range plan {
		if strings.HasPrefix(line, "SEARCH "+rowids+" USING COVERING INDEX ") && strings.HasSuffix(line, "(id>? AND id<?)") {
			ranges++
		}
		if strings.HasPrefix(line, "SCAN "+rowids) || strings.Contains(line, "TEMP B-TREE") || strings.HasPrefix(line, "MATERIALIZE ") {
			t.Fatalf("pass key range materialized, sorted or scanned: %v", plan)
		}
	}
	if ranges != 1 {
		t.Fatalf("pass key admission lacks one ordered ID range: %v", plan)
	}
}

// This test-only whole-population diagnostic may scan value metadata, but
// each physical-vector existence check must seek the pinned mapping's ID index.
func TestTopicPlan_MissingVectorDiagnostic(t *testing.T) {
	db := cs015SeededStore(t)
	plan := topicPlan(t, db, testOnlyTopicMissingVectorCountSQL())
	for _, line := range plan {
		if strings.HasPrefix(line, "SEARCH r USING COVERING INDEX ") && strings.HasSuffix(line, "(id=?)") {
			return
		}
	}
	t.Fatalf("missing-vector diagnostic lacks indexed ID lookup: %v", plan)
}

// TestTopicPlan_AdminStatusCountsFromIndexes asserts the plan of admin's
// status totals (topicAdminStatusSQL), the one cross-owner count.
// Missing-model totals use disjoint covering model seeks. Only the owners'
// identity set may scan its covering index; every real value access must seek.
func TestTopicPlan_AdminStatusCountsFromIndexes(t *testing.T) {
	db := cs015SeededStore(t)
	want := topicPlanWant{uses: []string{
		"topic_values_failed_by_state (failed=?)", "topic_values_removed_by_state (removed=?)", "topic_values_collapsed_by_state (collapsed=?)",
		"topic_stages_by_owner_state", "topic_values_by_staging_stage (staged_by=?)",
		"topics_deleted", "topics_by_merged_into", "topic_values_by_model (vector_model=?)",
		"topic_values_by_model (vector_model<?)", "topic_values_by_model (vector_model>?)"}}
	plan, problems := topicPlanProblems(t, db, topicAdminStatusSQL, want)
	accepted := []string{
		"reads the whole non-partial index sqlite_autoindex_topic_owners_1 without an in-order LIMIT: SCAN o USING COVERING INDEX sqlite_autoindex_topic_owners_1",
	}
	var rest []string
	for _, p := range problems {
		if !slices.Contains(accepted, p) {
			rest = append(rest, p)
		}
	}
	if len(rest) > 0 {
		t.Errorf("access path %q:\n  %s\nplan:\n  %s", "admin status totals", strings.Join(rest, "\n  "), strings.Join(plan, "\n  "))
	}
	for _, a := range accepted {
		if !slices.Contains(problems, a) {
			t.Errorf("the accepted covering scan %q is gone from the plan; revisit the acceptance\nplan:\n  %s", a, strings.Join(plan, "\n  "))
		}
	}
}

// TestTopicPlan_RemoveIndexDeletesAreRowidWrites: the remove's and delete's
// two deletes on an owner's FTS5 indexes (topic_remove.go, topic_purge.go)
// are rowid deletes, never a scan of an index's documents: the plan names
// the virtual table's rowid lookup. The index tables exist only once an owner
// does, so the statements run on an opened store with one owner record.
func TestTopicPlan_RemoveIndexDeletesAreRowidWrites(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const owner = "plan-owner"
	key := TopicSeedKey{Written: "Plan Key", Folded: "plan key"}
	if _, err := s.TestOnlySeedTopicValues(context.Background(), TopicSeed{
		Owner: owner, Keys: []TopicSeedKey{key}, Values: []TopicSeedValue{{Bytes: []byte("a value")}}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	rec, found, err := s.LookupTopicOwner(context.Background(), owner)
	if err != nil || !found {
		t.Fatalf("owner record: found %v, err %v", found, err)
	}
	names := topicIndexTables(rec.OwnerID)
	for name, stmt := range map[string]string{
		"delete the key document of a Topic":      deleteTopicKeyDocumentSQL(names),
		"delete value-index rows by value number": deleteTopicValueIndexSQL(names),
	} {
		t.Run(name, func(t *testing.T) {
			plan := topicPlan(t, s.DB(), stmt)
			if !slices.ContainsFunc(plan, func(l string) bool {
				return strings.Contains(l, "VIRTUAL TABLE INDEX") && strings.HasSuffix(l, ":=")
			}) {
				t.Errorf("access path %q: plan %q is not an indexed rowid lookup of the FTS5 table", name, plan)
			}
		})
	}
}

// topicLexicalPlanStmt is the lexical read of one owner's indexes with each
// numbered placeholder (?1... ?12) written as a plain ?, which is how
// topicPlan binds them (every ? to the value 1). The statement binds the
// phrases (?2 as JSON, ?4 as a query) loosely: only the plan is read.
func topicLexicalPlanStmt(names topicIndexNames) string {
	return regexp.MustCompile(`\?\d+`).ReplaceAllString(topicLexicalSQL(names), "?")
}

// TestTopicPlan_LexicalRead asserts the plan of the Topic lexical read
// (topicLexicalSQL, the statement readTopicLexical runs) on an owner's two
// FTS5 indexes. The statement ranks, so it may sort (a temporary B-tree for
// the ORDER BY) and read the two score CTEs through automatic indexes
// SQLite builds on the materialized rows (the correlated scalar subqueries
// of the ranking); both are accepted. What it must not do is read a Topic
// table without an index: every read of topic_values, topics and topic_keys
// is a SEARCH by index or primary key. And each score CTE (vscore, kscore)
// must be MATERIALIZED, computed once per statement: a per-candidate bm25()
// is quadratic in the matches.
func TestTopicPlan_LexicalRead(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	const owner = "plan-owner"
	if _, err := s.TestOnlySeedTopicValues(context.Background(), TopicSeed{
		Owner: owner, Keys: []TopicSeedKey{{Written: "Plan Key", Folded: "plan key"}},
		Values: []TopicSeedValue{{Bytes: []byte("a value")}}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	rec, found, err := s.LookupTopicOwner(context.Background(), owner)
	if err != nil || !found {
		t.Fatalf("owner record: found %v, err %v", found, err)
	}
	stmt := topicLexicalPlanStmt(topicIndexTables(rec.OwnerID))
	plan := topicPlan(t, s.DB(), stmt)

	// The ranking sort is accepted, as is an automatic index on a CTE's
	// materialized rows (topicPlanProblems refuses an automatic index, a
	// bare SCAN or a whole-index read only on a Topic table).
	want := topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}
	_, problems := topicPlanProblems(t, s.DB(), stmt, want)
	if len(problems) > 0 {
		t.Errorf("access path %q:\n  %s\nplan:\n  %s", "lexical read", strings.Join(problems, "\n  "), strings.Join(plan, "\n  "))
	}

	// topic_values (v), topics (tp) and topic_keys (k) are each read by a
	// SEARCH through an index or the primary key, never a SCAN.
	for alias, table := range map[string]string{"v": cs015Values, "tp": cs015Topics, "k": cs015Keys} {
		if !slices.ContainsFunc(plan, func(l string) bool {
			return strings.HasPrefix(l, "SEARCH "+alias+" USING ") && !strings.Contains(l, "AUTOMATIC")
		}) {
			t.Errorf("no indexed SEARCH of %s (alias %s) in the plan:\n  %s", table, alias, strings.Join(plan, "\n  "))
		}
		if slices.ContainsFunc(plan, func(l string) bool { return strings.HasPrefix(l, "SCAN "+alias+" ") }) {
			t.Errorf("the plan scans %s (alias %s):\n  %s", table, alias, strings.Join(plan, "\n  "))
		}
	}

	// The score CTEs are materialized, once each.
	for _, cte := range []string{"vscore", "kscore"} {
		n := 0
		for _, line := range plan {
			if strings.HasPrefix(line, "MATERIALIZE "+cte) {
				n++
			}
		}
		if n != 1 {
			t.Errorf("score CTE %s is materialized %d times in the plan, want once:\n  %s", cte, n, strings.Join(plan, "\n  "))
		}
	}
}

// Record the statement the production scope dispatch actually executes. This
// keeps the regression effective if scoped SQL exists but is not selected.
type topicLexicalPlanQueryer struct {
	*sql.DB
	statement string
}

func (q *topicLexicalPlanQueryer) QueryContext(ctx context.Context, stmt string, args ...any) (*sql.Rows, error) {
	q.statement = stmt
	return q.DB.QueryContext(ctx, stmt, args...)
}

// both matching and scoring must seek the scoped FTS rowid range;
// an owner-wide MATCH followed by a Topic filter misses the latency target.
func TestTopicPlan_LexicalScopedRead(t *testing.T) {
	s := openSchemaStore(t)
	const owner = "plan-owner"
	if _, err := s.TestOnlySeedTopicValues(t.Context(), TopicSeed{
		Owner: owner, Keys: []TopicSeedKey{{Written: "Plan Key", Folded: "plan key"}},
		Values: []TopicSeedValue{{Bytes: []byte("a value")}},
	}); err != nil {
		t.Fatal(err)
	}
	rec, found, err := s.LookupTopicOwner(t.Context(), owner)
	if err != nil || !found {
		t.Fatalf("owner found=%t: %v", found, err)
	}
	names := topicIndexTables(rec.OwnerID)
	for _, anyWord := range []bool{false, true} {
		t.Run(fmt.Sprintf("any=%t", anyWord), func(t *testing.T) {
			capture := &topicLexicalPlanQueryer{DB: s.DB()}
			page, err := readTopicLexicalOn(t.Context(), capture, TopicLexicalQuery{
				Owner: owner, FoldedKey: "plan key", Text: "value", Any: anyWord, Depth: 10, Take: 10,
			}, []string{"value"})
			if err != nil || len(page.Hits) != 1 {
				t.Fatalf("scoped read hits=%d: %v", len(page.Hits), err)
			}
			plan := topicPlan(t, s.DB(), capture.statement)
			t.Logf("scoped lexical plan:\n%s", strings.Join(plan, "\n"))
			for _, index := range []struct {
				name, suffix string
				count        int
			}{{names.Value, ":M1><", 2}, {names.Key, ":=M1", 2}} {
				n := 0
				for _, line := range plan {
					if strings.HasPrefix(line, "SCAN "+index.name+" VIRTUAL TABLE INDEX ") {
						n++
						if !strings.HasSuffix(line, index.suffix) {
							t.Errorf("FTS seek lost: %s; want suffix %s", line, index.suffix)
						}
					}
				}
				if n != index.count {
					t.Errorf("%s has %d FTS cursors, want %d (one scoring pass)", index.name, n, index.count)
				}
			}
			for _, cte := range []string{"scoped_values", "vscore", "kscore"} {
				n := 0
				for _, line := range plan {
					if line == "MATERIALIZE "+cte {
						n++
					}
				}
				if n != 1 {
					t.Errorf("%s materialized %d times, want once", cte, n)
				}
			}
			if !slices.Contains(plan, "SEARCH v USING INTEGER PRIMARY KEY (rowid=?)") {
				t.Error("ranking no longer seeks each candidate value by primary key")
			}
			membershipSeeks := 0
			for _, line := range plan {
				if strings.HasPrefix(line, "SEARCH scoped_values USING ") && strings.HasSuffix(line, "(vn=?)") {
					membershipSeeks++
				}
			}
			if membershipSeeks != 2 {
				t.Errorf("exact scope membership has %d seeks, want one for matching and one for scoring", membershipSeeks)
			}
			_, problems := topicPlanProblems(t, s.DB(), capture.statement, topicPlanWant{uses: []string{
				"topic_values_by_length (topic_id=?)", "topics_by_merged_into (merged_into=?)", "INTEGER PRIMARY KEY (rowid=?)",
			}})
			if len(problems) != 0 {
				t.Errorf("scoped access paths: %v", problems)
			}
		})
	}
}

// capture production's across-Topics dispatch. The ordinary value
// branch must use one combined MATCH, with no word-by-value expansion and
// grouping. Only key-assisted candidates may enumerate indexed stored sources;
// ranking must start from candidates and point-seek each value.
func TestTopicPlan_LexicalAcrossRead(t *testing.T) {
	s := openSchemaStore(t)
	const owner = "plan-owner"
	if _, err := s.TestOnlySeedTopicValues(t.Context(), TopicSeed{
		Owner: owner, Keys: []TopicSeedKey{{Written: "Plan Key", Folded: "plan key"}},
		Values: []TopicSeedValue{{Bytes: []byte("a value")}},
	}); err != nil {
		t.Fatal(err)
	}
	rec, found, err := s.LookupTopicOwner(t.Context(), owner)
	if err != nil || !found {
		t.Fatalf("owner found=%t: %v", found, err)
	}
	names := topicIndexTables(rec.OwnerID)
	for _, anyWord := range []bool{false, true} {
		t.Run(fmt.Sprintf("any=%t", anyWord), func(t *testing.T) {
			capture := &topicLexicalPlanQueryer{DB: s.DB()}
			page, err := readTopicLexicalOn(t.Context(), capture, TopicLexicalQuery{
				Owner: owner, AllTopics: true, Text: "value plan", Any: anyWord, Depth: 10, Take: 10,
			}, []string{"value", "plan"})
			if err != nil || len(page.Hits) != 1 {
				t.Fatalf("across read hits=%d: %v", len(page.Hits), err)
			}
			plan := topicPlan(t, s.DB(), capture.statement)
			t.Logf("across lexical plan:\n%s", strings.Join(plan, "\n"))
			if slices.Contains(plan, "CO-ROUTINE hits") || slices.Contains(plan, "MATERIALIZE hits") {
				t.Error("per-word hit expansion returned")
			}
			for _, cte := range []string{"cand", "key_words", "key_queries", "key_values", "key_ranges", "vscore", "kscore"} {
				count := 0
				for _, line := range plan {
					if line == "MATERIALIZE "+cte {
						count++
					}
				}
				if count != 1 {
					t.Errorf("%s materialized %d times, want once", cte, count)
				}
			}
			valueMatch, valueRange, keyMatch := 0, 0, 0
			for _, line := range plan {
				if strings.HasPrefix(line, "SCAN "+names.Value+" VIRTUAL TABLE INDEX ") {
					if strings.HasSuffix(line, ":M1><") {
						valueRange++
					} else if strings.HasSuffix(line, ":M1") {
						valueMatch++
					} else {
						t.Errorf("unexpected value FTS access: %s", line)
					}
				}
				if strings.HasPrefix(line, "SCAN "+names.Key+" VIRTUAL TABLE INDEX ") && strings.HasSuffix(line, ":M1") {
					keyMatch++
				}
			}
			if valueMatch != 2 || valueRange != 1 || keyMatch != 2 {
				t.Errorf("FTS cursors: combined/scoring=%d key-assisted-range=%d key=%d; want 2/1/2", valueMatch, valueRange, keyMatch)
			}
			if !slices.Contains(plan, "SEARCH v USING INTEGER PRIMARY KEY (rowid=?)") {
				t.Error("ranking lost candidate primary-key seeks")
			}
			_, problems := topicPlanProblems(t, s.DB(), capture.statement, topicPlanWant{uses: []string{"topic_values_by_length (topic_id=?)", "topics_by_merged_into (merged_into=?)", "INTEGER PRIMARY KEY (rowid=?)"}})
			if len(problems) != 0 {
				t.Errorf("across access paths: %v", problems)
			}
		})
	}
}

// when no owner key matches, capture production's actual direct value
// cursor. Merely retaining an unused fast SQL builder must not satisfy this pin.
func TestTopicPlan_LexicalAcrossValueOnlyRead(t *testing.T) {
	s := openSchemaStore(t)
	const owner = "plan-owner"
	if _, err := s.TestOnlySeedTopicValues(t.Context(), TopicSeed{
		Owner: owner, Keys: []TopicSeedKey{{Written: "Plan Key", Folded: "plan key"}},
		Values: []TopicSeedValue{{Bytes: []byte("a value")}},
	}); err != nil {
		t.Fatal(err)
	}
	rec, found, err := s.LookupTopicOwner(t.Context(), owner)
	if err != nil || !found {
		t.Fatalf("owner found=%t: %v", found, err)
	}
	names := topicIndexTables(rec.OwnerID)
	for _, anyWord := range []bool{false, true} {
		t.Run(fmt.Sprintf("any=%t", anyWord), func(t *testing.T) {
			capture := &topicLexicalPlanQueryer{DB: s.DB()}
			page, err := readTopicLexicalOn(t.Context(), capture, TopicLexicalQuery{
				Owner: owner, AllTopics: true, Text: "a value", Any: anyWord, Depth: 10, Take: 10,
			}, []string{"a", "value"})
			if err != nil || len(page.Hits) != 1 {
				t.Fatalf("value-only read hits=%d: %v", len(page.Hits), err)
			}
			if capture.statement != topicLexicalValueOnlySQL(names) {
				t.Fatal("production did not dispatch direct value scoring")
			}
			plan := topicPlan(t, s.DB(), capture.statement)
			t.Logf("across value-only lexical plan:\n%s", strings.Join(plan, "\n"))
			valueCursors := 0
			for _, line := range plan {
				if strings.HasPrefix(line, "SCAN "+names.Value+" VIRTUAL TABLE INDEX ") {
					valueCursors++
					if !strings.HasSuffix(line, ":M1") {
						t.Errorf("lost combined value MATCH: %s", line)
					}
				}
				for _, cte := range []string{"cand", "hits", "vscore", "kscore"} {
					if line == "MATERIALIZE "+cte || line == "CO-ROUTINE "+cte {
						t.Errorf("direct cursor materializes intermediate %s", cte)
					}
				}
			}
			if valueCursors != 1 {
				t.Errorf("value FTS cursors=%d, want one combined matching/scoring pass", valueCursors)
			}
			_, problems := topicPlanProblems(t, s.DB(), capture.statement, topicPlanWant{uses: []string{
				"INTEGER PRIMARY KEY (rowid=?)", "sqlite_autoindex_topic_keys_2 (topic_id=? AND place=?)",
			}})
			if len(problems) != 0 {
				t.Errorf("value-only access paths: %v", problems)
			}
		})
	}
}

// Cleanup candidates must stream the bounded raw read, just like purge.
func TestTopicPlan_MergeCleanupCandidateStreams(t *testing.T) {
	db := cs015SeededStore(t)
	for name, stmt := range map[string]string{"moves": readTopicCleanupMoveSQL, "marks": selectTopicMergeMarksSQL, "remove marks": selectTopicRemoveMarksSQL, "stage refs": selectTopicStageRefsSQL} {
		t.Run(name, func(t *testing.T) {
			assertTopicPlan(t, db, name, stmt, topicPlanWant{})
			plan := topicPlan(t, db, stmt)
			// SQLite may flatten the bounded read into a streamed compound
			// query instead of representing it as a coroutine.
			if !slices.Contains(plan, "CO-ROUTINE v") && !slices.Contains(plan, "COMPOUND QUERY") {
				t.Fatalf("candidates not streamed: %v", plan)
			}
			for _, line := range plan {
				if strings.HasPrefix(line, "MATERIALIZE ") || strings.Contains(line, "TEMP B-TREE") || (strings.HasPrefix(line, "UNION") && line != "UNION ALL") {
					t.Errorf("eager candidates: %s", line)
				}
			}
		})
	}
}

func TestTopicPlan_WorkerSelectionAndOutcomes(t *testing.T) {
	s := openSchemaStore(t)
	db := s.DB()
	cs015Seed(t, db)
	for _, tc := range []struct {
		name, sql string
		want      topicPlanWant
	}{
		{"owner enumeration", selectTopicEmbedOwnerSQL, topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid>?)"}, ordered: true}},
		{"disjoint noncurrent and failed owner ranges", selectTopicEmbedValuesSQL, topicPlanWant{uses: []string{"topic_values_nonfailed_by_owner_model (owner_id=? AND vector_model=?)", "topic_values_nonfailed_by_owner_model (owner_id=? AND vector_model<?)", "topic_values_nonfailed_by_owner_model (owner_id=? AND vector_model>?)", "topic_values_failed_by_owner (owner_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true}},
		{"narrow nonfailed awaiting range", selectTopicEmbedAwaitingSQL, topicPlanWant{uses: []string{"topic_values_nonfailed_by_topic_model (topic_id=? AND vector_model=? AND vector_key_version<?)", "sqlite_autoindex_topics_1 (owner_id=?)"}, ordered: true}},
		{"backlog null-model prefix", selectTopicEmbedBacklogSQL, topicPlanWant{uses: []string{"topic_values_nonfailed_by_owner_model_outcome (owner_id=? AND vector_model=?)", "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true}},
		{"phase check owner stream", checkTopicReembedOwnerSQL, topicPlanWant{uses: []string{"topic_values_by_owner_number (owner_id=?)", "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true}},
		{"guarded phase end", endTopicReembedPhaseSQL, topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
		{"guarded outcome", readTopicEmbedOutcomeSQL, topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
		{"mixed set update", writeTopicEmbedOutcomesSQL, topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertTopicPlan(t, db, tc.name, tc.sql, tc.want)
			if tc.sql == selectTopicEmbedValuesSQL || tc.sql == selectTopicEmbedAwaitingSQL {
				for _, line := range topicPlan(t, db, tc.sql) {
					if strings.HasPrefix(line, "MATERIALIZE ") {
						t.Fatalf("unbounded selection materialization: %s", line)
					}
				}
			}
		})
	}
}

// Exercise the range shapes against the pinned WASM SQLite used in production.
// Facts and joins come from the production statement constants; suffixes cover
// the model-discovery and exact-tuple continuation paths as well as prefixes.
func TestTopicPlan_UpgradeEmbedRanges(t *testing.T) {
	db := cs015SeededStore(t)
	for _, facts := range []struct{ name, sql string }{
		{"priority", topicEmbedRangeFactsSQL},
		{"backlog", topicEmbedBacklogFactsSQL},
	} {
		for _, tail := range []string{
			`v.vector_model IS NULL`,
			`v.vector_model < ?`,
			`v.vector_model > ?`,
			`v.vector_model < ? AND v.vector_model > ?`,
			`v.vector_model IS NULL AND v.first_outcome_phase IS NULL`,
			`v.vector_model IS NULL AND v.first_outcome_phase >= ?`,
			`v.vector_model = ? AND v.first_outcome_phase IS NULL AND v.value_number > ?`,
			`v.vector_model = ? AND v.first_outcome_phase >= ?`,
			`v.vector_model = ? AND v.first_outcome_phase = ? AND v.value_number > ?`,
			`v.vector_model = ? AND v.first_outcome_phase > ?`,
		} {
			t.Run(facts.name+"/"+tail, func(t *testing.T) {
				stmt := facts.sql + topicEmbedOutcomeIndex + topicEmbedRangeJoinsSQL + ` WHERE v.owner_id = ? AND v.failed = 0 AND ` + tail + topicEmbedRangeOrderSQL
				assertTopicPlan(t, db, tail, stmt, topicPlanWant{uses: []string{topicEmbedOutcomeIndex, "INTEGER PRIMARY KEY (rowid=?)"}, ordered: true})
				for _, line := range topicPlan(t, db, stmt) {
					if strings.HasPrefix(line, "SCAN v ") || strings.Contains(line, "TEMP B-TREE") || strings.HasPrefix(line, "MATERIALIZE ") {
						t.Fatalf("range lost indexed streaming: %v", topicPlan(t, db, stmt))
					}
				}
			})
		}
	}
}

// Phase progress uses indexed model/outcome aggregates and sparse corrections,
// never a table walk or vec0. The only broad scan is the owners identity set.
func TestTopicPlan_AdminReembedPhaseCountsFromIndexes(t *testing.T) {
	db := cs015SeededStore(t)
	want := topicPlanWant{uses: []string{"topic_values_by_model (vector_model=? AND first_outcome_phase<?)", "topic_values_failed_by_state (failed=?)", "topic_values_removed_by_state (removed=?)", "topic_values_collapsed_by_state (collapsed=?)", "topic_stages_by_owner_state", "topic_values_by_staging_stage (staged_by=?)", "topics_deleted", "topics_by_merged_into"}}
	plan, problems := topicPlanProblems(t, db, topicAdminReembedPhaseSQL, want)
	accepted := "reads the whole non-partial index sqlite_autoindex_topic_owners_1 without an in-order LIMIT: SCAN o USING COVERING INDEX sqlite_autoindex_topic_owners_1"
	for _, p := range problems {
		if p != accepted {
			t.Errorf("phase access: %s\nplan:\n%s", p, strings.Join(plan, "\n"))
		}
	}
	if !slices.Contains(problems, accepted) {
		t.Fatalf("owners covering scan changed; revisit allowance: %v", plan)
	}
}

// Vector-space plans use the same statements as production, including the
// batch-only guard/deletes and shared owner/spacing/vector constants. Only the
// three chunk-record scans are accepted exceptions; blob and mapping accesses
// must remain indexed points, with blobs using their real row id.
func TestTopicPlan_VectorSpaceProductionStatements(t *testing.T) {
	t.Parallel()
	db := cs015SeededStore(t)
	statements := topicVectorSpaceStatements()
	_, chunks, rowids, blobs := topicVectorShadowTables()
	point := topicPlanWant{uses: []string{"INTEGER PRIMARY KEY (rowid=?)"}}
	chunkScan := []string{"SCAN " + chunks}
	for _, tc := range []struct {
		name, sql string
		want      topicPlanWant
		exact     []string
		vecDelete bool
	}{
		{name: "partition anchor", sql: statements.anchor, want: point},
		{name: "accepted per-partition chunk-record scan", sql: statements.partitionChunks, exact: chunkScan},
		{name: "accepted owner-restricted chunk-record scan", sql: statements.ownerChunks, exact: chunkScan},
		{name: "accepted discovery chunk-record scan", sql: statements.allChunks, exact: chunkScan},
		{name: "table-highest guard", sql: statements.highestChunk, exact: []string{"SEARCH " + chunks}},
		{name: "source slot row ids", sql: statements.sourceRowids, want: point},
		{name: "real blob row id", sql: statements.sourceBlob, want: point},
		{name: "source key mapping", sql: statements.sourceMapping, want: point},
		{name: "optional owner lookup", sql: lookupTopicOwnerSQL, want: topicPlanWant{uses: []string{"sqlite_autoindex_topic_owners_1 (owner=?)"}}},
		{name: "live Topic slot value numbers", sql: topicVectorSlotValuesSQL, want: topicPlanWant{uses: []string{"topic_values_by_length (topic_id=?)"}}},
		{name: "spacing singleton read", sql: readBatchSpacingSQL, want: point},
		{name: "spacing singleton update", sql: writeBatchSpacingSQL, want: point},
		{name: "chunk row deletion", sql: statements.deleteChunk, want: point},
		{name: "real blob row deletion", sql: statements.deleteBlob, want: point},
		{name: "reused vector point delete", sql: deleteTopicVectorSQL, vecDelete: true},
		{name: "reused vector insert", sql: insertTopicVectorSQL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertTopicPlan(t, db, tc.name, tc.sql, tc.want)
			plan := topicPlan(t, db, tc.sql)
			if tc.exact != nil {
				if !slices.Equal(plan, tc.exact) {
					t.Fatalf("chunk metadata exception or rowid min/max optimization changed: got %v, want %v", plan, tc.exact)
				}
				return
			}
			for _, line := range plan {
				for _, table := range []string{rowids, blobs, chunks} {
					if strings.HasPrefix(line, "SCAN "+table) {
						t.Fatalf("%s must not scan shadow table: %v", tc.name, plan)
					}
				}
			}
			if tc.vecDelete && (len(plan) != 1 || !strings.HasPrefix(plan[0], "SCAN topic_vectors VIRTUAL TABLE INDEX 1:")) {
				t.Fatalf("compaction delete lost vec0 point form: %v", plan)
			}
		})
	}
}

// Compare every canonical ordering with the schema before key-change indexes.
// A matching name alone is insufficient: an added scan or ORDER BY sort is a
// regression even if a different branch still uses the expected index.
func TestTopicPlan_SeekRepairPreservesOrderByPlans(t *testing.T) {
	dir := t.TempDir()
	baseline := rawOpenMigratedTo(t, dir, 17)
	t.Cleanup(func() { _ = baseline.Close() })
	cs015Seed(t, baseline)
	repaired := cs015SeededStore(t)
	orderSorts := func(plan []string) []string {
		return slices.DeleteFunc(slices.Clone(plan), func(line string) bool {
			return !strings.HasPrefix(line, "USE TEMP B-TREE") || !strings.Contains(line, "ORDER BY")
		})
	}
	for _, tc := range topicPlanCases {
		t.Run(tc.path, func(t *testing.T) {
			before, after := topicPlan(t, baseline, tc.stmt), topicPlan(t, repaired, tc.stmt)
			if !slices.Equal(orderSorts(before), orderSorts(after)) {
				t.Fatalf("ORDER BY plan changed: before=%v after=%v", before, after)
			}
			t.Logf("before017: %s\nafter019: %s", strings.Join(before, " | "), strings.Join(after, " | "))
		})
	}
	for name, stmt := range map[string]string{
		"ordinary": selectTopicEmbedValuesSQL, "awaiting": selectTopicEmbedAwaitingSQL,
		"backlog": selectTopicEmbedBacklogSQL, "phase check": checkTopicReembedOwnerSQL,
		"owner status": topicOwnerStatusSQL, "admin status": topicAdminStatusSQL,
		"admin phase": topicAdminReembedPhaseSQL,
	} {
		t.Run(name, func(t *testing.T) {
			plan := topicPlan(t, repaired, stmt)
			if got := orderSorts(plan); len(got) != 0 {
				t.Fatalf("new production ORDER BY sort: %v", plan)
			}
			_, problems := topicPlanProblems(t, repaired, stmt, topicPlanWant{})
			for _, problem := range problems {
				if strings.Contains(problem, "Topic value table") || strings.Contains(problem, "Topic table v ") || strings.Contains(problem, "Topic table topic_values ") {
					t.Errorf("value access: %s", problem)
				}
			}
			t.Logf("production019: %s", strings.Join(plan, " | "))
		})
	}
}

// A sparse match set must remain a seek when most stored metadata is current.
// Seed metadata only: vectors, embedding backends and release timings are outside
// this plan/VM regression. Reuse the schema fixture's two owners and live Topics.
func TestTopicPlan_SparseSeekVMWorkAtOwnerCap(t *testing.T) {
	db := cs015SeededStore(t)
	for _, pair := range [][2]int{{cs015OwnerA, cs015TopicLive}, {cs015OwnerB, cs015TopicOther}} {
		csExec(t, db, `WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<?)
   INSERT INTO topic_values(owner_id,topic_id,position,bytes,byte_length,hash,vector_model,vector_key_version,first_outcome_phase)
   SELECT ?,?,x+100,x'78',1,x,?,1,0 FROM n`, config.DefaultTopicsMaxValues, pair[0], pair[1], cs015Model)
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, tc := range topicPlanCases {
		if !strings.HasPrefix(tc.path, "phase-end check:") &&
			!strings.HasPrefix(tc.path, "backlog batch:") &&
			tc.path != "admin phase figure: awaiting the phase" &&
			tc.path != "admin total: failed" &&
			!strings.HasPrefix(tc.path, "clean-up: removed-marked") &&
			!strings.HasPrefix(tc.path, "clean-up: collapsed-marked") &&
			tc.path != "worker selection: failed values by retry due time" {
			continue
		}
		t.Run(tc.path, func(t *testing.T) {
			assertTopicPlan(t, db, tc.path, tc.stmt, tc.want)
			err := conn.Raw(func(raw any) error {
				stmt, _, err := raw.(sqlite3driver.Conn).Raw().Prepare(tc.stmt)
				if err != nil {
					return err
				}
				defer stmt.Close()
				for i := 1; i <= strings.Count(tc.stmt, "?"); i++ {
					if strings.Contains(tc.stmt, "vector_model <") && i <= 2 {
						err = stmt.BindText(i, cs015Model)
					} else {
						err = stmt.BindInt64(i, cs015Due)
					}
					if err != nil {
						return err
					}
				}
				for stmt.Step() {
				}
				scans := stmt.Status(sqlite3.STMTSTATUS_FULLSCAN_STEP, false)
				sorts := stmt.Status(sqlite3.STMTSTATUS_SORT, false)
				if scans != 0 || sorts != 0 {
					t.Errorf("fullscan_steps=%d sorts=%d; want zero", scans, sorts)
				}
				t.Logf("metadata rows=%d plus schema fixture; fullscan_steps=%d sorts=%d", 2*config.DefaultTopicsMaxValues, scans, sorts)
				return stmt.Err()
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// ---------------------------------------------------------------------
// Cutover Purge statements (connector_purge.go)
// ---------------------------------------------------------------------

// purgePlanStatements returns every statement connector_purge.go spells,
// read from the source file so the plan cases pin the statements the purge
// runs, not copies that could drift: each string literal that is a SELECT
// or DELETE, but the fmt templates (holding a %) of the upgrade record's
// reads, which are availability's. prepared lists those passed to
// PrepareContext.
func purgePlanStatements(t *testing.T) (stmts, prepared []string) {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "connector_purge.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse connector_purge.go: %v", err)
	}
	sqlOf := func(n ast.Node) (string, bool) {
		lit, ok := n.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(lit.Value)
		if err != nil {
			t.Fatalf("literal at %s: %v", fset.Position(lit.Pos()), err)
		}
		verb, _, _ := strings.Cut(strings.TrimSpace(s), " ")
		return s, (verb == "SELECT" || verb == "DELETE") && !strings.Contains(s, "%")
	}
	ast.Inspect(f, func(n ast.Node) bool {
		if s, ok := sqlOf(n); ok {
			stmts = append(stmts, s)
		}
		if call, ok := n.(*ast.CallExpr); ok && len(call.Args) == 2 {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "PrepareContext" {
				if s, ok := sqlOf(call.Args[1]); ok {
					prepared = append(prepared, s)
				}
			}
		}
		return true
	})
	return stmts, prepared
}

// purgePlanProblems returns every way plan reads a table other than by its
// key or an index, the foreign-key checks of its deletes included: a
// whole-table scan, an automatic index or a temporary B-tree, an FTS read
// other than by rowid, a vec0 read other than its point lookup. json_each,
// the id lists' reader, is the one table scanned; a subquery's rows are
// read as they are made.
func purgePlanProblems(plan []string) []string {
	var problems []string
	for _, line := range plan {
		f := strings.Fields(line)
		switch {
		case strings.Contains(line, "AUTOMATIC") || strings.HasPrefix(line, "USE TEMP B-TREE"):
			problems = append(problems, "builds a temporary structure: "+line)
		case len(f) < 2 || f[0] != "SCAN" || f[1] == "CONSTANT" || strings.HasPrefix(f[1], "(subquery-"):
		case !strings.Contains(line, " VIRTUAL TABLE INDEX "):
			problems = append(problems, "scans a table: "+line)
		case f[1] == "search_fts" && !strings.HasSuffix(line, ":="):
			problems = append(problems, "reads the FTS index other than by rowid: "+line)
		case f[1] == "embeddings" && !strings.Contains(line, " INDEX 1:"):
			problems = append(problems, "reads vec0 other than by its point lookup: "+line)
		}
	}
	return problems
}

// purgeConversationFKScans are the only table scans a purge statement may
// make: the foreign-key checks of the conversation record's delete, on the
// two purge tables that reference conversations(ref). Migration 022, which
// may not change, indexes them only by (instance, conversation_ref), but
// they hold only conversations of instances whose purge is pending or
// running, so the purge itself bounds the scans; the release hold test
// measures them.
var purgeConversationFKScans = []string{
	"scans a table: SCAN connector_purge_conversations",
	"scans a table: SCAN connector_purge_population",
}

// TestPurgePlan_Statements checks the plan of every statement a Cutover
// Purge batch runs, on the shipped SQLite through Open, with no statistics:
// none reads a table whole, but for the conversation record's foreign-key
// checks (purgeConversationFKScans); the conversation's chunks and items are
// selected through their (source, scope) index, items newest first in index
// order; a legacy upgrade's row keys are one id range per entry; each tail
// drains through its conversation index; the FTS rows of items and chunks
// go in one statement; and the vector deletes are one prepared statement of
// vec0's point form, not a partition or key-set delete.
func TestPurgePlan_Statements(t *testing.T) {
	db := openSchemaStore(t).DB()
	stmts, prepared := purgePlanStatements(t)
	plans := map[string][]string{}
	for _, stmt := range stmts {
		plans[stmt] = topicPlan(t, db, stmt)
		problems := purgePlanProblems(plans[stmt])
		if strings.HasPrefix(strings.Join(strings.Fields(stmt), " "), "DELETE FROM conversations ") {
			problems = slices.DeleteFunc(problems, func(p string) bool { return slices.Contains(purgeConversationFKScans, p) })
		}
		if len(problems) > 0 {
			t.Errorf("%s\nstatement: %s\nplan:\n  %s", strings.Join(problems, "\n"), stmt, strings.Join(plans[stmt], "\n  "))
		}
	}
	uses := func(name, stmt, table, constraint string) {
		t.Helper()
		plan, ok := plans[stmt]
		if !ok {
			t.Fatalf("%s: connector_purge.go does not spell the statement", name)
		}
		if !slices.ContainsFunc(plan, func(l string) bool {
			return strings.HasPrefix(l, "SEARCH "+table+" USING ") && strings.HasSuffix(l, constraint)
		}) {
			t.Errorf("%s: plan does not search %s by %s:\n  %s", name, table, constraint, strings.Join(plan, "\n  "))
		}
	}
	uses("chunk selection", purgeChunkIDsSQL, "chunks", "(source=? AND scope=?)")
	uses("item selection", purgeItemsSQL, "i", "(source=? AND scope=?)")
	uses("item annotation count", purgeItemsSQL, "a", "(item_id=?)")
	uses("item connector row", purgeItemsSQL, "ci", "(rowid=?)")
	uses("row keys of a legacy upgrade's entries", purgeRowKeysSQL, "r", "(id>? AND id<?)")
	for _, tail := range purgeTails {
		uses(string(tail.table)+" tail", tail.del, string(tail.table), "(conversation_ref=?)")
	}
	var fts, vectors []string
	for _, stmt := range stmts {
		switch norm := strings.Join(strings.Fields(stmt), " "); {
		case strings.HasPrefix(norm, "DELETE FROM search_fts "):
			fts = append(fts, stmt)
		case strings.HasPrefix(norm, "DELETE FROM embeddings "):
			vectors = append(vectors, stmt)
		}
	}
	if len(fts) != 1 {
		t.Errorf("%d FTS delete statements, want one for items and chunks: %q", len(fts), fts)
	}
	if len(vectors) != 1 || !slices.Equal(prepared, vectors) {
		t.Errorf("vector deletes %q, prepared statements %q: want one, prepared", vectors, prepared)
	}
}
