package testkit

// The launchers' Topic transaction record. Every Topic process testkit launches, a serve and every CLI
// child of the same harness, runs with store.TopicTxLogEnvVar naming one
// test-owned file, so a transaction a child ran is recorded whichever
// process ran it. At the launching test's cleanup, after the processes it
// started have been stopped, the merged record is read and the test fails
// on any violation of the row budget, the vector cap, the inline vector
// limit, the point-delete form, the chunk rules or the 150 ms batch spacing
// (CheckTopicTxLimits and CheckTopicTxSpacing). Holds are recorded here;
// the served pass restart regression separately applies worker work bounds
// and a gross hold backstop through CheckTopicWorkerTxBounds.
//
// A launcher whose caller already sets the variable (an entry in the
// harness env, or the test process's own environment through
// LogTopicTxToFile) is left alone: that caller reads its own file.

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
)

// topicTxLogSet reports whether env, or the test process's own environment
// when env does not decide, sets the transaction log to a non-empty path.
func topicTxLogSet(env []string) bool {
	prefix := store.TopicTxLogEnvVar + "="
	set := os.Getenv(store.TopicTxLogEnvVar) != ""
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, prefix); ok {
			set = v != ""
		}
	}
	return set
}

// topicTxLogEntry returns the "RECALL_TOPIC_TX_LOG=<path>" entry for a
// launcher's env, naming a fresh file under tb's temporary directory, and
// registers the cleanup that checks it. Register the launcher's own stop
// (its Cleanup) after calling this, so the processes have exited when the
// file is read: cleanups run last in, first out.
func topicTxLogEntry(tb testing.TB) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "topic-tx.log")
	tb.Cleanup(func() { checkTopicTxLogFile(tb, path) })
	return store.TopicTxLogEnvVar + "=" + path
}

// checkTopicTxLogFile reads the record at path and fails tb on a violation.
// A file that does not exist means no process ran a Topic transaction.
func checkTopicTxLogFile(tb testing.TB, path string) {
	tb.Helper()
	recs, err := ReadTopicTxLog(path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		tb.Errorf("Topic transaction log of the launched processes: %v", err)
		return
	}
	if err := errors.Join(CheckTopicTxLimits(recs), CheckTopicTxSpacing(recs)); err != nil {
		tb.Errorf("Topic transaction log check of the launched processes: %v", err)
	}
}
