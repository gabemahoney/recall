package testkit

import (
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// Physical merge batches delete at most store.TopicVectorDeleteAllowance
// vectors, the store's operating allowance, even when the row budget and
// vector cap allow more.
const topicLockMergeBatchValues = store.TopicVectorDeleteAllowance

const topicLockMergeCompletionBatches = (TopicLockMergeMany + topicLockMergeBatchValues - 1) / topicLockMergeBatchValues

// TopicLockMergeCompletionCallTimeout covers the earlier 24,999-row move the
// follow-up merge must finish before its own visible commit. Allow one
// spacing interval and the full permitted hold per batch, double that for work
// outside the lock and competing writers, then add the ordinary call backstop
// for staging, publication and transport. This is no performance assertion;
// every original hold, spacing and workload check remains independent.
const TopicLockMergeCompletionCallTimeout = 2*time.Duration(topicLockMergeCompletionBatches)*(store.TopicBatchSpacing+store.TopicHoldLimit) + TopicSessionCallTimeout
