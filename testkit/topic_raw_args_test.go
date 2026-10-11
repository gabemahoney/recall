package testkit

import (
	"encoding/json"
	"testing"
)

// The builders' output is worked out by hand: the exact bytes a Topic
// rejection row's raw_input holds are `{"name":"[redacted]",...}`.
func TestTopicRawArgsBuilders(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		got  string
		want string
	}{
		{"owner then unknown", string(TopicRawArgsOwnerThenUnknown("o1", "p2", "v3")), `{"owner":"o1","p2":"v3"}`},
		{"owner wrong type", string(TopicRawArgsOwnerWrongType()), `{"owner":7}`},
		{"redacted two names", TopicRedactedRawInput("owner", "p2"), `{"owner":"[redacted]","p2":"[redacted]"}`},
		{"redacted one name", TopicRedactedRawInput("owner"), `{"owner":"[redacted]"}`},
		{"redacted non-object", TopicRedactedRawInputNonObject(), `"[redacted]"`},
		{"add key and values", string(TopicRawArgsAdd("k1", []string{"a", "b"})), `{"key":"k1","values":["a","b"]}`},
		{"add an empty array", string(TopicRawArgsAdd("k1", []string{})), `{"key":"k1","values":[]}`},
		{"add no values", string(TopicRawArgsAdd("k1", nil)), `{"key":"k1"}`},
	} {
		if c.got != c.want {
			t.Errorf("%s: got %s; want %s", c.name, c.got, c.want)
		}
	}
	for _, raw := range []json.RawMessage{TopicRawArgsOwnerThenUnknown("o1", "p2", "v3"), TopicRawArgsOwnerWrongType()} {
		if !json.Valid(raw) {
			t.Errorf("%s is not valid JSON", raw)
		}
	}
}
