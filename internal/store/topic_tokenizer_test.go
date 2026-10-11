package store

// The Topic query-word tokenizer's resilience (topic_lexical.go,
// topicTokenizer): its in-memory database lives on one pooled connection that
// database/sql may discard, and every call re-creates the probe tables, so a
// lost connection heals. In package store because it reaches the tokenizer's
// own handle; the lexical read's behaviour is topic_lexical_test.go.

import (
	"context"
	"slices"
	"testing"
)

func TestTopicTokenizerHealsALostConnection(t *testing.T) {
	ctx := context.Background()
	words := []string{"alpha", "...", "beta"}
	want := []string{"alpha", "beta"}
	got, err := topicWordTokenizer.tokenWords(ctx, words)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("tokenWords = %q, %v, want %q", got, err, want)
	}

	// Drop the pool's idle connection, and with it the in-memory database and
	// its tables: the next call gets a fresh, empty ":memory:".
	topicWordTokenizer.mu.Lock()
	before := topicWordTokenizer.db.Stats().MaxIdleClosed
	topicWordTokenizer.db.SetMaxIdleConns(0)
	topicWordTokenizer.db.SetMaxIdleConns(2)
	closed := topicWordTokenizer.db.Stats().MaxIdleClosed - before
	topicWordTokenizer.mu.Unlock()
	if closed != 1 {
		t.Fatalf("dropping the idle connection closed %d connections, want 1: the test no longer loses the in-memory database", closed)
	}

	for i := 0; i < 3; i++ {
		got, err = topicWordTokenizer.tokenWords(ctx, words)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("tokenWords after losing the connection (call %d) = %q, %v, want %q", i, got, err, want)
		}
	}

	// A cancelled caller does not harm it either: the call runs detached.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err = topicWordTokenizer.tokenWords(cancelled, words); err != nil || !slices.Equal(got, want) {
		t.Fatalf("tokenWords with a cancelled context = %q, %v, want %q", got, err, want)
	}
	if got, err = topicWordTokenizer.tokenWords(ctx, words); err != nil || !slices.Equal(got, want) {
		t.Fatalf("tokenWords after a cancelled call = %q, %v, want %q", got, err, want)
	}
}
