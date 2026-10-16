package testkit

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
)

func TestTopicStartupDataSnapshot_EmbeddingAndBusinessMutations(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(t, s)
	owner := TopicUsageBotOne.Owner
	SeedTopicMergeValues(t, s, owner, TopicStoreBulkValues(TopicEmbedSingle), nil)
	before := ReadTopicStartupDataSnapshot(t, s)
	exactBefore := ReadTopicDataSnapshot(t, s)
	e := TopicSemanticEmbedder(t)
	if err := s.RecordTopicModelAtNormalStart(context.Background(), fake.ModelID); err != nil {
		t.Fatal(err)
	}
	if got := SeedTopicVectors(t, s, owner, e, nil); got != TopicEmbedSingle {
		t.Fatalf("embedded %d values; want %d", got, TopicEmbedSingle)
	}
	if after := ReadTopicStartupDataSnapshot(t, s); !reflect.DeepEqual(after, before) {
		t.Fatal("embedding changed the startup business snapshot")
	}
	if after := ReadTopicDataSnapshot(t, s); reflect.DeepEqual(after, exactBefore) {
		t.Fatal("exact lifecycle snapshot lost embedding outcomes or vectors")
	}

	// Change content without changing its length, then restore it. The
	// startup comparison must retain exact bytes, not merely usage totals.
	values := TopicStoreBulkValues(TopicEmbedSingle)
	changed := append([]byte(nil), values[0]...)
	changed[0]++
	if _, err := s.DB().Exec("UPDATE topic_values SET bytes = ?", changed); err != nil {
		t.Fatal(err)
	}
	if after := ReadTopicStartupDataSnapshot(t, s); reflect.DeepEqual(after, before) {
		t.Fatal("startup snapshot missed changed value bytes")
	}
	if _, err := s.DB().Exec("UPDATE topic_values SET bytes = ?", values[0]); err != nil {
		t.Fatal(err)
	}
	if after := ReadTopicStartupDataSnapshot(t, s); !reflect.DeepEqual(after, before) {
		t.Fatal("restoring value bytes did not restore business snapshot")
	}
	for _, table := range []string{"topic_key_fts", "topic_value_fts"} {
		t.Run(table, func(t *testing.T) {
			var ownerID int64
			if err := s.DB().QueryRow("SELECT owner_id FROM topic_owners WHERE owner = ?", owner).Scan(&ownerID); err != nil {
				t.Fatal(err)
			}
			name := fmt.Sprintf("%s_%d", table, ownerID)
			var rowID int64
			var text string
			if err := s.DB().QueryRow("SELECT rowid, text FROM "+name+" LIMIT 1").Scan(&rowID, &text); err != nil {
				t.Fatal(err)
			}
			if _, err := s.DB().Exec("UPDATE "+name+" SET text = ? WHERE rowid = ?", TopicAddValueSecond, rowID); err != nil {
				t.Fatal(err)
			}
			if after := ReadTopicStartupDataSnapshot(t, s); reflect.DeepEqual(after, before) {
				t.Fatal("startup snapshot missed changed per-owner index")
			}
			if _, err := s.DB().Exec("UPDATE "+name+" SET text = ? WHERE rowid = ?", text, rowID); err != nil {
				t.Fatal(err)
			}
		})
	}
}
