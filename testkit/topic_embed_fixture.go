package testkit

// Named populations, retry goldens and the approved real-time performance
// allowance for the Topic embedding store tests.

import "time"

// TopicEmbedPerformanceBound is the User-required performance regression's
// generous CI allowance (normally under one second). This explicit exception
// measures the real selection, never a fake Clock or fixture construction.
const TopicEmbedPerformanceBound = 10 * time.Second

const (
	TopicEmbedSmallPopulation = 8
	TopicEmbedSingle          = 1
	TopicEmbedPrefix          = 1001
	TopicEmbedMixedBatch      = 32
	// Three independently staged owners exceed the unchanged two-Topic
	// bookkeeping ceiling if an outcome batch abandons them together.
	TopicEmbedLeaseOwners = 3
)

// TopicEmbedRetryMinutes is the independently specified durable retry ladder.
var TopicEmbedRetryMinutes = []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute}
