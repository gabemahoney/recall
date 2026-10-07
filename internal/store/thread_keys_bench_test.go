package store

// BenchmarkThreadKeyHasReply measures ThreadKeyHasReply, the lookup the
// connector message path makes for every new message that names no
// thread root (thread_keys.go), as the conversation grows. It is the
// before/after measurement of migration 011's thread-key index. Plain
// `go test` does not run benchmarks; run it with
//
//	go test -run '^$' -bench BenchmarkThreadKeyHasReply ./internal/store/
//
// Each size N stores N connector items in one (source, scope), one
// second apart. Every fifth item is a reply carrying the thread key of
// the first item of its block of 50; the others carry only the
// conversation kind, as an unthreaded connector item does. "absent"
// asks for a key no item carries; "present" asks for the key of the
// oldest block, carried only by the oldest items, so a scan of the
// conversation in time order (newest first) reaches it last.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// Bench data: a generic instance name and a scope of no fixture.
const (
	benchSource = "work"
	benchScope  = "CBENCHSCOPE"
)

// benchMessageID is item i's native message ID, in the shape of a
// Slack ts.
func benchMessageID(i int) string { return fmt.Sprintf("1700%06d.000100", i) }

func BenchmarkThreadKeyHasReply(b *testing.B) {
	for _, n := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchThreadKeyStore(b, n)
			ctx := context.Background()
			cases := []struct {
				name string
				key  string
				want bool
			}{
				{"absent", "absent", false},
				{"present", benchMessageID(0), true},
			}
			for _, c := range cases {
				b.Run(c.name, func(b *testing.B) {
					for i := 0; i < b.N; i++ {
						got, err := s.ThreadKeyHasReply(ctx, benchSource, benchScope, c.key)
						if err != nil {
							b.Fatalf("ThreadKeyHasReply: %v", err)
						}
						if got != c.want {
							b.Fatalf("ThreadKeyHasReply(%q) = %v, want %v", c.key, got, c.want)
						}
					}
				})
			}
		})
	}
}

// benchThreadKeyStore opens a store holding n connector items in one
// (source, scope), written in one transaction through the item insert
// the connector path uses (items row and FTS row).
func benchThreadKeyStore(b *testing.B, n int) *Store {
	b.Helper()
	s, err := Open(b.TempDir())
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	base := time.Unix(1_700_000_000, 0).UTC()
	for i := 0; i < n; i++ {
		meta := map[string]string{coretype.MetaConversationKind: "public_channel"}
		if i%5 == 0 {
			meta[coretype.MetaThreadKey] = benchMessageID(i - i%50)
		}
		raw, err := json.Marshal(meta)
		if err != nil {
			b.Fatalf("marshal metadata: %v", err)
		}
		id := benchMessageID(i)
		if _, err := s.insertItemTx(ctx, tx, coretype.Item{
			Source:       benchSource,
			ExternalID:   benchScope + ":" + id,
			Scope:        benchScope,
			Timestamp:    base.Add(time.Duration(i) * time.Second),
			Author:       benchSource + ":bench",
			Text:         "bench message " + id,
			MetadataJSON: string(raw),
		}); err != nil {
			b.Fatalf("insert item %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("commit: %v", err)
	}
	return s
}
