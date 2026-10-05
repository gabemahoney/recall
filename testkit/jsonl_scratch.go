package testkit

// Scratch JSONL values for tests that build their own inputs around
// the fixture family: message IDs that no fixture uses, an exported
// message-record builder, and the testingester corpus's refusal line.
// The IDs share the fixture message-ID prefix, so the deny-set covers
// them.

import "fmt"

// JSONLTestingesterCorpusLineNumber is the line at which the connector
// refuses JSONLFixtureTestingesterCorpus: its first line, which is not
// a format v1 header.
const JSONLTestingesterCorpusLineNumber = 1

// JSONLScratchMessageID returns the n-th scratch message ID (n >= 1).
// No fixture or append script uses one.
func JSONLScratchMessageID(n int) string {
	return fmt.Sprintf("%s9%02d", jsonlMessagePrefix, n)
}

// JSONLMessage returns a message record with no thread root, mentions
// or author_name, stamped JSONLMessageTime(minute).
func JSONLMessage(conversationID, messageID, authorID string, minute int, text string) JSONLRecord {
	return jsonlMessage(conversationID, messageID, authorID, minute, text)
}
