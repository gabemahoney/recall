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
	"github.com/gabemahoney/recall/internal/topickey"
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

// Alias logging must never recover discarded text. Feed small reusable chunks
// through the exact boundary, then continue validation after retention stops.
func TestTopicValueInputInternal_AliasLoggingKeepsBoundedRetention(t *testing.T) {
	a := NewTopicAliasInput()
	chunk := bytes.Repeat([]byte{'x'}, TopicPerCallLimit/64)
	a.BeginItem()
	for a.Total() < TopicPerCallLimit {
		a.Write(chunk)
		held := len(a.cur)
		for _, item := range a.items {
			held += len(item)
		}
		if held > TopicPerCallLimit {
			t.Fatalf("retained %d bytes beyond the bound", held)
		}
	}
	a.EndItem()
	if a.OverLimit() || len(a.items) != 1 || len(a.items[0]) != TopicPerCallLimit {
		t.Fatal("boundary input was not retained exactly")
	}
	a.BeginItem()
	a.Write([]byte{'x'})
	a.EndItem()
	if !a.OverLimit() || a.cur != nil || a.items != nil {
		t.Fatal("crossing boundary retained alias payload")
	}
	// A validation error after the boundary must still take tier 5 precedence.
	a.BeginItem()
	a.Write([]byte{0xff})
	a.EndItem()
	if a.Failure() == nil || a.Failure().Error() != TopicAliasError(2, topickey.RuleInvalidUTF8).Error() || a.Count() != 3 || a.Total() != TopicPerCallLimit+2 {
		t.Fatal("counting or validation stopped with retention")
	}
	for _, req := range []any{
		TopicAliasAddRequest{Aliases: a, AliasesSupplied: true},
		TopicAliasRemoveRequest{Aliases: a, AliasesSupplied: true},
	} {
		call := &topicQueryCall{}
		call.capture(req)
		if !call.aliasesOverLimit || call.params.Aliases != nil {
			t.Fatal("logging copied discarded aliases")
		}
		if a.cur != nil || a.items != nil {
			t.Fatal("logging restored discarded payload")
		}
	}
}

func TestTopicValueInputInternal_CountOverflowDropsAliasLogging(t *testing.T) {
	a := NewTopicAliasInput()
	for range TopicPerCallItemLimit {
		a.AddItem([]byte{'x'})
	}
	if len(a.items) != TopicPerCallItemLimit {
		t.Fatal("exact boundary discarded")
	}
	a.BeginItem()
	if a.items != nil || a.cur != nil {
		t.Fatal("item overflow retained old or current input")
	}
	a.Write([]byte{'x'})
	a.EndItem()
	for _, req := range []any{TopicAliasAddRequest{Aliases: a, AliasesSupplied: true}, TopicAliasRemoveRequest{Aliases: a, AliasesSupplied: true}} {
		call := &topicQueryCall{}
		call.capture(req)
		if !call.aliasesOverLimit || call.params.Aliases != nil {
			t.Fatal("logging recovered discarded over-count aliases")
		}
	}
}
