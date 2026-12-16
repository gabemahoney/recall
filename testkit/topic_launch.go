package testkit

// The launchers' Topic transaction record. Every Topic process testkit launches, a serve and every CLI
// child of the same harness, runs with store.TopicTxLogEnvVar naming one
// test-owned file, so a transaction a child ran is recorded whichever
// process ran it. At the launching test's cleanup, after the processes it
// started have been stopped, the merged record is read and the test fails
// on any violation of the row budget, the vector cap, the inline vector
// limit, the point-delete form, the chunk rules or the configured batch spacing
// (CheckTopicTxLimits and CheckTopicTxSpacing). Holds are recorded here;
// the served pass restart regression separately applies worker work bounds
// and a gross hold backstop through CheckTopicWorkerTxBounds.
//
// A launcher whose caller already sets the variable (an entry in the
// harness env, or the test process's own environment through
// LogTopicTxToFile) is left alone: that caller reads its own file.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
//
// spacing reads the launcher's explicit configuration at cleanup, so an
// override supplied after matrix construction is checked too. A matrix may
// change its spacing only before a committed batch has reached this log.
func topicTxLogEntry(tb testing.TB, spacing func() time.Duration) string {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "topic-tx.log")
	tb.Cleanup(func() { checkTopicTxLogFile(tb, path, spacing()) })
	return store.TopicTxLogEnvVar + "=" + path
}

// checkTopicTxLogFile reads the record at path and fails tb on a violation.
// A file that does not exist means no process ran a Topic transaction.
func checkTopicTxLogFile(tb testing.TB, path string, expected ...time.Duration) {
	tb.Helper()
	recs, err := ReadTopicTxLog(path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		tb.Errorf("Topic transaction log of the launched processes: %v", err)
		return
	}
	if err := errors.Join(CheckTopicTxLimits(recs), CheckTopicTxSpacing(recs, expected...)); err != nil {
		tb.Errorf("Topic transaction log check of the launched processes: %v", err)
	}
}

// TopicBatchSpacingForEnv is the effective interval in an explicit child
// environment: last entry wins, and absent or invalid keeps the production
// default. It never reads the ambient environment. Use it for an opted-in
// harness's explicit CheckTopicTxSpacing or CheckTopicTxUntagged calls too.
func TopicBatchSpacingForEnv(env []string) time.Duration {
	raw, _ := lastEnvValue(env, store.TopicBatchSpacingEnvVar)
	return store.ResolveTopicBatchSpacing(raw)
}

// checkTopicLogSpacingChange prevents the cleanup from applying a later,
// shorter expectation to earlier batches recorded under another interval.
func checkTopicLogSpacingChange(before, after []string) error {
	if TopicBatchSpacingForEnv(before) == TopicBatchSpacingForEnv(after) {
		return nil
	}
	path := TopicTxLogPath(before)
	if path == "" {
		return nil // An explicitly external log remains its caller's responsibility.
	}
	recs, err := ReadTopicTxLog(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read Topic log before changing spacing: %w", err)
	}
	for _, rec := range recs {
		if spaced(rec) {
			return errors.New("Topic batch spacing cannot change after a committed batch; configure it before the first Topic batch")
		}
	}
	return nil
}
