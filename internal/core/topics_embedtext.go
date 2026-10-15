package core

import "strings"

// TopicMaxEmbeddingTextBytes is the maximum embedding text size of a value
// within TopicEmbeddingBound. The two terminating line feeds consume two
// bytes of TopicEmbeddingOverhead; the remainder covers special tokens.
const TopicMaxEmbeddingTextBytes = TopicEmbeddingBound - TopicEmbeddingOverhead + 2

// TopicEmbeddingText builds SR-3.4's embedding text: each written key, in key
// order, followed by U+000A, then one more U+000A, then the exact value bytes.
// Keys exclude Cc, so a line feed cannot be confused with part of a key.
// The size is the value's bytes plus the key size (including inter-key
// separators) plus two: the last key's line feed and the extra line feed
// consume two of the 64 overhead bytes; the other 62 cover special tokens.
// No trimming, normalization or validation is applied. The text depends only
// on the written keys in order and the value, never the owner. Every producer
// of Topic vectors uses this function.
func TopicEmbeddingText(keys []string, value string) string {
	var text strings.Builder
	for _, key := range keys {
		text.WriteString(key)
		text.WriteByte('\n')
	}
	text.WriteByte('\n')
	text.WriteString(value)
	return text.String()
}
