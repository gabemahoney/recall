package slackconn

// Scope: independent FNV-1a vectors and configuration-order ties at the
// existing ranking boundary. Routed requests are covered by conversations_test.

import (
	"slices"
	"testing"
)

func TestReaderRank_KnownFNV1aVectors(t *testing.T) {
	t.Parallel()
	// Evaluated separately using offset 14695981039346656037, prime
	// 1099511628211 and modulo 2^64 after each XOR/multiply byte step.
	for _, tc := range []struct {
		subject, key string
		want         uint64
	}{
		{"", "", 0xaf63bd4c8601b7df},
		{"abc", "reader-a", 0x4dc3a6a3da136f2c},
		{"abc", "reader-b", 0x4dc3a9a3da137445},
		{"ab", "c", 0xfd61c083ef200867},
		{"a", "bc", 0xab40f6820d40b523},
		{"é", "reader-a", 0x5aaab76153a9b8a6},
	} {
		if got := readerRank(tc.subject, tc.key); got != tc.want {
			t.Errorf("rank(%q, %q) = %016x; want %016x", tc.subject, tc.key, got, tc.want)
		}
	}
}

func TestReaderRank_EligibilityAndConfigurationOrderTies(t *testing.T) {
	t.Parallel()
	low := &reader{key: "reader-a", usable: true, listing: map[string]ConversationInfo{"abc": {ID: "abc"}}}
	high := &reader{key: "reader-b", usable: true, listing: map[string]ConversationInfo{"abc": {ID: "abc"}}}
	unlisted := &reader{key: "reader-b", usable: true}
	unusable := &reader{key: "reader-b", listing: map[string]ConversationInfo{"abc": {ID: "abc"}}}
	c := &Connector{readers: []*reader{low, unlisted, unusable, high}}
	if got := c.rankedReadersLocked("abc", true); !slices.Equal(got, []*reader{high, low}) {
		t.Error("conversation ranking did not filter unusable/unlisted Readers and select the highest score")
	}
	if got := c.rankedReadersLocked("abc", false); !slices.Equal(got, []*reader{unlisted, high, low}) {
		t.Error("directory ranking incorrectly required listing provenance or reordered a tie")
	}
	// Equal keys give controlled equal scores at this internal boundary;
	// duplicate keys are never passed through public configuration validation.
	for _, order := range [][]*reader{{unlisted, high}, {high, unlisted}} {
		c.readers = order
		if got := c.rankedReadersLocked("abc", false); !slices.Equal(got, order) {
			t.Error("equal-score Readers lost configuration order")
		}
	}
}
