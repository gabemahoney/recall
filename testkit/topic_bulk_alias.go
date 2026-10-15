package testkit

// The held CLI call's result (Epic 10, Task t2.f43.fz.mb; SR-8.3, SR-17.5):
// StartTopicCLI starts a staged write the test holds and can kill; Result is
// the other way out, for a hold the test releases, so the call's own result
// can be compared with the other surface's. A separate file, so no other
// lane's helper changes.

import (
	"strings"
	"testing"
	"time"
)

// Result waits up to TopicBulkProcessWait for the child to exit and returns
// what a one-shot run of req (the request the child was started with) returns:
// the stdout bytes, the stderr text with the trailing newline cut, the exit
// code and, on success, the decoded result. It fails tb when the child is still
// running at the deadline or the output does not decode.
func (p *TopicCLIProc) Result(tb testing.TB, req TopicRequest) TopicResult {
	tb.Helper()
	select {
	case <-p.done:
	case <-time.After(TopicBulkProcessWait):
		tb.Fatalf("testkit.TopicCLIProc.Result: the child had not exited within %s", TopicBulkProcessWait)
	}
	res := TopicResult{
		Surface:   StatusSurfaceCLI,
		Op:        req.Op,
		Output:    p.stdout.Bytes(),
		ErrorText: strings.TrimSuffix(p.caller.redact(p.stderr.String()), "\n"),
		ExitCode:  p.cmd.ProcessState.ExitCode(),
	}
	if res.ExitCode != 0 {
		return res
	}
	if err := p.caller.redactErr(decodeTopicOutput(&res)); err != nil {
		tb.Fatalf("testkit.TopicCLIProc.Result: %v", err)
	}
	return res
}
