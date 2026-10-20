package testkit

import (
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// Physical merge batches currently delete at most 32 vectors (store's private
// topicVectorDeleteBatchLimit), even when the public row/vector caps allow more.
const topicLockMergeBatchValues = 32

const topicLockMergeCompletionBatches = (TopicLockMergeMany + topicLockMergeBatchValues - 1) / topicLockMergeBatchValues

// TopicLockMergeCompletionCallTimeout covers the earlier 24,999-row move the
// SR-16.2 follow-up merge must finish before its own visible commit. Allow one
// spacing interval and the full permitted hold per batch, double that for work
// outside the lock and competing writers, then add the ordinary call backstop
// for staging, publication and transport. This is no performance assertion;
// every original hold, spacing and workload check remains independent.
const TopicLockMergeCompletionCallTimeout = 2*time.Duration(topicLockMergeCompletionBatches)*(store.TopicBatchSpacing+store.TopicHoldLimit) + TopicSessionCallTimeout
