package core

// Scope: the two facts of the value-input accumulator that cannot be reached
// from outside the package: the total saturates at the largest int64 instead
// of wrapping (no feed could write 2^63 bytes), and past the per-call limit
// nothing is retained, so memory stays bounded however many items follow.
// The behaviour through the exported surface is topics_input_test.go's.
//
// Package core, so no testkit (which imports core): it feeds placeholder
// bytes built from the package's own constants.

import (
	"bytes"
	"testing"
)

// TestTopicValueInputInternal_TotalSaturates: a total within a write of the
// largest int64 stays there for every later byte, and the call stays over the
// limit.
func TestTopicValueInputInternal_TotalSaturates(t *testing.T) {
	a := &TopicValueInput{total: maxInt64 - 2}
	a.AddItem(bytes.Repeat([]byte{'x'}, 5))
	if a.Total() != maxInt64 || !a.OverLimit() {
		t.Fatalf("total %d, over %v; want the largest int64 and over the limit", a.Total(), a.OverLimit())
	}
	a.AddItem(bytes.Repeat([]byte{'x'}, 5))
	if a.Total() != maxInt64 || a.Count() != 2 {
		t.Errorf("total %d, count %d after a further item; want it held at the largest int64 and counted", a.Total(), a.Count())
	}
	b := &TopicValueInput{total: maxInt64}
	b.AddItem([]byte{'x'})
	if b.Total() != maxInt64 {
		t.Errorf("total %d from the largest int64, want it held", b.Total())
	}
}

// TestTopicValueInputInternal_NothingRetainedPastTheLimit: once the total
// passes the limit the retained items and the item in progress are dropped,
// and no later item (whole or in chunks) is held or recorded.
func TestTopicValueInputInternal_NothingRetainedPastTheLimit(t *testing.T) {
	a := &TopicValueInput{}
	a.AddItem(bytes.Repeat([]byte{'x'}, TopicPerCallLimit))
	if a.over || len(a.items) != 1 {
		t.Fatalf("premise: over %v, items %d at the limit; want retained", a.over, len(a.items))
	}
	a.BeginItem()
	a.Write([]byte{'x'})
	if !a.over || a.items != nil || a.cur != nil {
		t.Fatalf("over %v, items %v, current %v after passing the limit; want all dropped", a.over, a.items, a.cur)
	}
	a.EndItem()
	for i := 0; i < 1000; i++ {
		a.AddItem([]byte{'x'})
		a.BeginItem()
		a.Write([]byte{'x'})
		a.Write([]byte{'x'})
		a.EndItem()
	}
	if a.items != nil || a.cur != nil || len(a.curUTF8.carry) != 0 {
		t.Errorf("items %v, current %v, carry %v after 2000 later items; want nothing held", a.items, a.cur, a.curUTF8.carry)
	}
	if want := int64(TopicPerCallLimit + 1 + 3000); a.Total() != want || a.Count() != 2002 {
		t.Errorf("total %d, count %d, want %d and 2002", a.Total(), a.Count(), want)
	}
}
