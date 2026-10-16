package testkit

import (
	"fmt"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"time"
)

// CheckTopicReleaseWorkerGate matches complete Topic inputs to their subsequent
// worker outcome/vector INSERT counts; query batches have no such writes.
func CheckTopicReleaseWorkerGate(rec GateRecord, txs []store.TopicTxStats, start, end time.Time) (int, error) {
	matched := 0
	for i, batch := range rec.Batches {
		if batch.Side != embedgate.SideTopic || batch.Admitted.Before(start) || batch.Admitted.After(end) {
			continue
		}
		if batch.Completed.After(end) {
			return matched, fmt.Errorf("Topic batch %d completes beyond quiescence", batch.Seq)
		}
		if batch.Completed.IsZero() {
			return matched, fmt.Errorf("Topic batch %d is unfinished at quiescence", batch.Seq)
		}
		var next = end
		for _, later := range rec.Batches[i+1:] {
			if later.Side == embedgate.SideTopic && later.Admitted.Before(end) {
				next = later.Admitted
				break
			}
		}
		writes, inputs := 0, int64(0)
		for _, tx := range txs {
			if tx.Kind == store.TopicTxWorker && tx.Committed && !tx.Began.Before(batch.Completed) && !tx.Ended.After(next) {
				writes++
				inputs += tx.Rows(store.TopicTableValues)
				var inserted int64
				for _, stmt := range tx.Statements {
					if stmt.Table == store.TopicTableVectors && stmt.Form == store.TopicVectorInsert {
						inserted += stmt.Rows
					}
				}
				if tx.Rows(store.TopicTableValues) != inserted {
					return matched, fmt.Errorf("worker outcome/vector mismatch after batch %d: %+v", batch.Seq, tx)
				}
			}
		}
		if writes != 1 || inputs != int64(batch.Inputs) {
			return matched, fmt.Errorf("Topic batch %d inputs=%d has %d worker writes/%d outcomes; possible query embed in gate", batch.Seq, batch.Inputs, writes, inputs)
		}
		matched++
	}
	if matched == 0 {
		return matched, fmt.Errorf("no completed Topic gate batch correlated with worker outcomes")
	}
	return matched, nil
}
