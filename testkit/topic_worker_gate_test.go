package testkit

import (
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
)

func TestTopicReleaseWorkerGateCorrelation(t *testing.T) {
	for _, tc := range []struct {
		name string
		want int
	}{
		{"worker replacement", 2}, {"final valid worker", 1}, {"query in gate", -1}, {"final query in gate", -1}, {"wrong outcome count", -1}, {"missing vector insert", -1}, {"unfinished final batch", -1}, {"final write beyond boundary", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := gateSelfWork(1, 1, 1, 2), gateSelfWork(2, 5, 5, 6)
			a.Inputs, b.Inputs = 1, 1
			rec := gateSelfRecord(nil, a, b)
			tx := func(completed int) store.TopicTxStats {
				return store.TopicTxStats{Kind: store.TopicTxWorker, Committed: true, Began: gateSelfAt(completed).Add(time.Millisecond), Ended: gateSelfAt(completed).Add(2 * time.Millisecond), Statements: []store.TopicStmt{
					{Table: store.TopicTableValues, Kind: store.TopicStmtUpdate, Rows: 1},
					{Table: store.TopicTableVectors, Kind: store.TopicStmtDelete, Form: store.TopicVectorPointDelete, Rows: 1},
					{Table: store.TopicTableVectors, Kind: store.TopicStmtInsert, Form: store.TopicVectorInsert, Rows: 1},
				}}
			}
			txs := []store.TopicTxStats{tx(2), tx(6)}
			switch tc.name {
			case "final valid worker":
				rec.Batches = rec.Batches[:1]
				txs = txs[:1]
			case "query in gate":
				query := gateSelfWork(2, 3, 3, 4)
				query.Inputs = 1
				b.Seq = 3
				rec.Batches = []embedgate.BatchRecord{a, query, b}
			case "final query in gate":
				txs = txs[:1]
			case "wrong outcome count":
				txs[0].Statements[0].Rows++
			case "missing vector insert":
				txs[0].Statements = txs[0].Statements[:2]
			case "unfinished final batch":
				rec.Batches[1].Completed = time.Time{}
			case "final write beyond boundary":
				txs[1].Ended = gateSelfAt(9)
			}
			matched, err := CheckTopicReleaseWorkerGate(rec, txs, gateSelfAt(1), gateSelfAt(8))
			if tc.want >= 0 {
				if err != nil || matched != tc.want {
					t.Fatalf("matched=%d want=%d err=%v", matched, tc.want, err)
				}
			} else if err == nil {
				t.Fatal("invalid worker correlation accepted")
			}
		})
	}
}
