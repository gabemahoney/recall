package core

// The Topic embedding bound and its fixed overhead (SR-4.4, SR-3.4).
//
// These two constants are the single source of truth for the bound. They
// are the same for every model and deployment: neither is configured, and
// neither is ever read from the embedder.
//
// internal/config cannot import this package (core imports config), so
// the topics.yaml loader keeps its own copy (config.TopicsEmbeddingBound,
// config.TopicsEmbeddingOverhead) for its cap-sum rule, and a test pins
// that copy equal to these.

// TopicEmbeddingBound is B: the most bytes a Topic value's bytes plus
// its Topic's key size plus TopicEmbeddingOverhead may total. It is the
// same for every model and deployment.
const TopicEmbeddingBound = 8000

// TopicEmbeddingOverhead is the fixed overhead, in bytes, counted with a
// value's bytes and its Topic's key size against TopicEmbeddingBound:
// the two line feeds that end a value's key block in its embedding text,
// plus room for the embedder's special tokens. It is the same for every
// model and deployment.
const TopicEmbeddingOverhead = 64
