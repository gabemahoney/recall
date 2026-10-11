package testkit

// Helpers for the acceptance tests of Topic remove and delete over raw MCP
// arguments (Epic 8, Task t2.f43.6i.3j; PRD KV-8, KV-10). They sit apart from
// topic_accept_values.go so they are only this lane's.
//
//   - TopicRawRemoveCLIRequests and TopicRawDeleteCLIRequests: the CLI request
//     equivalent to each TopicRawRemoveCases and TopicRawDeleteCases payload,
//     with the bytes the payload decodes to written out by hand. Remove's are
//     add's with the operation changed; delete's carry the key alone.

// TopicRawRemoveCLIRequests maps the Name of each TopicRawRemoveCases entry to
// the CLI remove request whose argv holds the bytes the payload decodes to.
func TopicRawRemoveCLIRequests() map[string]TopicRequest {
	out := map[string]TopicRequest{}
	for name, req := range TopicRawAddCLIRequests() {
		req.Op = TopicOpRemove
		out[name] = req
	}
	return out
}

// TopicRawDeleteCLIRequests maps the Name of each TopicRawDeleteCases entry to
// the CLI delete request whose argv holds the key the payload decodes to.
func TopicRawDeleteCLIRequests() map[string]TopicRequest {
	adds := TopicRawAddCLIRequests()
	del := func(key string) TopicRequest { return TopicRequest{Op: TopicOpDelete, Key: TopicKeyArg(key)} }
	return map[string]TopicRequest{
		"valid escapes in the key":         del("a\"\\/bé\U0001F600"),
		"invalid bytes in the key":         del(*adds["invalid bytes in the key"].Key),
		"a lone high surrogate in the key": del(*adds["a lone high surrogate in the key"].Key),
		"a lone low surrogate in the key":  del(*adds["a lone low surrogate in the key"].Key),
	}
}
