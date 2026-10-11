package store

// Scope: the one liveness definition for Topic values (topic_live.go;
// SR-2.5): its two forms, the set form (topicValueLiveSQL, a predicate for
// statements that filter rows) and the row form (topicValueLive, one
// by-bytes match), stated equal over every combination of the facts the
// rule depends on and equal to an independent statement of the rule.
//
// Package store, because both forms are unexported. Owners and values are
// the schema-local placeholders of schema_test.go (package store tests
// cannot import testkit).
//
// Not here: the add's use of the row form (topics_test.go,
// TestTopicAdd_LivenessDecidesPresence).

import (
	"context"
	"database/sql"
	"testing"
)

// tlStage is a stage state, or none.
type tlStage struct {
	name  string
	state string // "" for no stage
}

var tlStages = []tlStage{{"no stage", ""}, {"a staging stage", "staging"}, {"a published stage", "published"}, {"an abandoned stage", "abandoned"}}

// tlMark is a removed or collapsed mark: unmarked, marked with no stage (a
// visible commit's), or marked by a stage in one of its states.
type tlMark struct {
	name  string
	set   bool
	stage string // "" for no stage
}

var tlMarks = []tlMark{
	{"unmarked", false, ""},
	{"marked by no stage", true, ""},
	{"marked by a staging stage", true, "staging"},
	{"marked by a published stage", true, "published"},
	{"marked by an abandoned stage", true, "abandoned"},
}

// tlTopic is a stored Topic's situation: its own state and, when merged,
// the state of the Topic it merged into.
type tlTopic struct {
	name   string
	state  string
	into   string // state of the into-Topic, "" when not merged
	isLive bool   // the independent statement
}

var tlTopics = []tlTopic{
	{"live", "live", "", true},
	{"staged", "staged", "", false},
	{"deleted", "deleted", "", false},
	{"merged into a live Topic", "merged", "live", true},
	{"merged into a deleted Topic", "merged", "deleted", false},
}

// tlLive is the rule, restated independently of the store's two forms.
func tlLive(staged tlStage, removed, collapsed tlMark, topic tlTopic) bool {
	inForce := func(m tlMark) bool { // a mark counts when it is a visible commit's or its stage is published
		return m.set && (m.stage == "" || m.stage == "published")
	}
	return (staged.state == "" || staged.state == "published") && !inForce(removed) && !inForce(collapsed) && topic.isLive
}

// TestTopicLive_BothFormsStateTheRule: over every combination of the
// staging stage's state, the removed mark, the collapsed mark and the stored
// Topic's situation, the set form selects exactly the rows the row form
// calls live, and both equal the rule stated independently here; and the
// combinations include live and not-live rows of each cause.
func TestTopicLive_BothFormsStateTheRule(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	db := s.DB()
	ctx := context.Background()
	csExec(t, db, `INSERT INTO topic_owners (owner_id, owner) VALUES (?, ?)`, cs015OwnerA, cs015Owner)

	// One stage per state.
	stageID := map[string]int64{}
	for _, state := range []string{"staging", "published", "abandoned"} {
		res := csExec(t, db, `INSERT INTO topic_stages (owner_id, kind, state) VALUES (?, 'add', ?)`, cs015OwnerA, state)
		id, _ := res.LastInsertId()
		stageID[state] = id
	}
	by := func(state string) sql.NullInt64 {
		if state == "" {
			return sql.NullInt64{}
		}
		return sql.NullInt64{Int64: stageID[state], Valid: true}
	}

	// One Topic per situation (an into-Topic first for each merged one).
	topicID := map[string]int64{}
	next := int64(0)
	addTopic := func(state string, into sql.NullInt64) int64 {
		next++
		var merged, offset any
		if into.Valid {
			merged, offset = into.Int64, 0
		}
		res := csExec(t, db, `INSERT INTO topics (owner_id, topic_number, state, merged_into, merge_offset, key_version)
			VALUES (?, ?, ?, ?, ?, ?)`, cs015OwnerA, next, state, merged, offset, next)
		id, _ := res.LastInsertId()
		return id
	}
	for _, tp := range tlTopics {
		var into sql.NullInt64
		if tp.into != "" {
			into = sql.NullInt64{Int64: addTopic(tp.into, sql.NullInt64{}), Valid: true}
		}
		topicID[tp.name] = addTopic(tp.state, into)
	}

	// One value per combination.
	type row struct {
		number int64
		want   bool
		match  topicValueMatch
		live   bool // the stored Topic is live or merged into a live one
	}
	var rows []row
	position := map[int64]int64{}
	for _, tp := range tlTopics {
		for _, staged := range tlStages {
			for _, removed := range tlMarks {
				for _, collapsed := range tlMarks {
					id := topicID[tp.name]
					pos := position[id]
					position[id]++
					var removedBy, collapsedBy any
					if removed.stage != "" {
						removedBy = stageID[removed.stage]
					}
					if collapsed.stage != "" {
						collapsedBy = stageID[collapsed.stage]
					}
					var stagedBy any
					if staged.state != "" {
						stagedBy = stageID[staged.state]
					}
					res := csExec(t, db, `INSERT INTO topic_values (owner_id, topic_id, position, bytes, byte_length, hash,
							staged_by, removed, removed_by, collapsed, collapsed_by) VALUES (?, ?, ?, x'61', 1, 0, ?, ?, ?, ?, ?)`,
						cs015OwnerA, id, pos, stagedBy, removed.set, removedBy, collapsed.set, collapsedBy)
					n, _ := res.LastInsertId()
					rows = append(rows, row{
						number: n, want: tlLive(staged, removed, collapsed, tp), live: tp.isLive,
						match: topicValueMatch{
							ValueNumber: n, TopicID: id, Position: pos, StagedBy: by(staged.state),
							Removed: removed.set, RemovedBy: by(removed.stage), Collapsed: collapsed.set, CollapsedBy: by(collapsed.stage),
						},
					})
				}
			}
		}
	}

	// The set form's answer.
	setLive := map[int64]bool{}
	q, err := db.QueryContext(ctx, `SELECT v.value_number FROM topic_values v JOIN topics tp ON tp.topic_id = v.topic_id
		WHERE v.owner_id = ? AND `+topicValueLiveSQL, cs015OwnerA)
	if err != nil {
		t.Fatalf("set form: %v", err)
	}
	for q.Next() {
		var n int64
		if err := q.Scan(&n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		setLive[n] = true
	}
	if err := q.Err(); err != nil {
		t.Fatalf("set form: %v", err)
	}
	_ = q.Close()

	var liveRows, deadRows int
	for _, r := range rows {
		got, err := topicValueLive(ctx, db, cs015OwnerA, r.match, r.live)
		if err != nil {
			t.Fatalf("row form of value %d: %v", r.number, err)
		}
		if got != r.want || setLive[r.number] != r.want {
			t.Errorf("value %d (%+v, topic live %v): row form %v, set form %v, rule %v", r.number, r.match, r.live, got, setLive[r.number], r.want)
		}
		if r.want {
			liveRows++
		} else {
			deadRows++
		}
	}
	if want := len(tlTopics) * len(tlStages) * len(tlMarks) * len(tlMarks); len(rows) != want || liveRows == 0 || deadRows == 0 {
		t.Errorf("premise: %d rows (want %d), %d live, %d not live: the combinations must cover both", len(rows), want, liveRows, deadRows)
	}
}
