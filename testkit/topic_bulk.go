package testkit

// Helpers of the staged-add acceptance tests across processes
// (test/acceptance/topics_bulk_test.go; SR-8.3, SR-7.5, SR-17.5). One file,
// so no other lane's helper changes.
//
//   - Names and figures: TopicBulkLongLeasePeriod (a lease period no wait
//     in a test outlasts) and TopicBulkKilledLeasePeriod (one a test waits
//     out), TopicBulkBatches, TopicBulkValues,
//     TopicOutcomes, TopicBulkAdd with TopicBulkUsage, and TopicTxLogPath.
//   - A held CLI add: StartTopicCLI starts `recall topic add` as a child the
//     test can SIGKILL while its stage is held (TopicCLIProc.Kill), under the
//     launchers' environment discipline and CheckSidecarEnv.
//   - A held MCP add: StartTopicMCPCall runs the add on a session without
//     waiting; WaitTopicCall collects it. DialTopicDroppable gives a
//     session over Streamable HTTP whose TCP connections the test can drop
//     (reset) mid-call, the real dropped connection of SR-8.3.
//   - WaitTopicStageAbandoned polls until a stage is abandoned and no
//     lease is unexpired.
//
// Every wait polls and has a deadline.

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	// TopicBulkLongLeasePeriod is a lease period long enough that waiting
	// for an expiry would pass any wait of these tests
	// (TopicPauseWaitDeadline): a lease gone within one is released, not
	// expired.
	TopicBulkLongLeasePeriod = 10 * time.Minute
	// TopicBulkKilledLeasePeriod is the period of a lease its holder's death
	// leaves behind: short enough to wait out, long enough to be seen
	// unexpired right after the kill. A whole number of milliseconds divisible
	// by TopicStoreLeaseIntervalDivisor.
	TopicBulkKilledLeasePeriod = 3 * time.Second
	// TopicBulkProcessWait bounds a started process's exit and a started
	// call's result.
	TopicBulkProcessWait = 60 * time.Second
)

// TopicBulkBatches is how many staging batches an add of n distinct values
// writes: the values go in batches of TopicStoreAtThreshold.
func TopicBulkBatches(n int) int {
	return (n + TopicStoreAtThreshold - 1) / TopicStoreAtThreshold
}

// TopicBulkValues builds count pairwise distinct values; two different
// variants never share a value, so adds of different variants never meet
// (variant 0 is TopicStoreBulkValues).
func TopicBulkValues(count, variant int) [][]byte {
	return TopicStoreValues(count, TopicStoreBulkValueSize+variant)
}

// TopicOutcomes returns n copies of outcome (a core.TopicOutcome* constant).
func TopicOutcomes(outcome string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = outcome
	}
	return out
}

// TopicBulkAdd is one Topic's key and the distinct values stored under it.
type TopicBulkAdd struct {
	Key    string
	Values [][]byte
}

// TopicBulkUsage is the usage an owner reads when each of adds created its
// own Topic and stored its values: one Topic per add, every value, and the
// bytes of every value and key, against caps' limits.
func TopicBulkUsage(caps TopicsCaps, adds ...TopicBulkAdd) core.TopicUsageResult {
	u := core.TopicUsageResult{
		TopicsUsed: int64(len(adds)), TopicsLimit: caps.MaxTopics,
		ValuesLimit: caps.MaxValues, BytesLimit: caps.MaxStorageBytes,
	}
	for _, a := range adds {
		u.BytesUsed += int64(len(a.Key))
		for _, v := range a.Values {
			u.ValuesUsed++
			u.BytesUsed += int64(len(v))
		}
	}
	return u
}

// TopicTxLogPath is the path env names as the Topic transaction record
// (store.TopicTxLogEnvVar); the last entry wins. It is empty when env names
// none.
func TopicTxLogPath(env []string) string {
	path := ""
	prefix := store.TopicTxLogEnvVar + "="
	for _, kv := range env {
		if v, ok := strings.CutPrefix(kv, prefix); ok {
			path = v
		}
	}
	return path
}

// ---------------------------------------------------------------------
// A CLI add the test can kill
// ---------------------------------------------------------------------

// TopicCLIProc is a started `recall topic add` child.
type TopicCLIProc struct {
	cmd    *exec.Cmd
	stdout bytes.Buffer
	stderr bytes.Buffer
	done   chan struct{}
	err    error
	caller SurfaceCaller
}

// StartTopicCLI starts req as a `recall topic <op> --json` child against h
// declaring caller and returns without waiting: env entries (the pause seam
// and a lease period: TopicPauseEnv) are added to the harness's own
// environment for this child only. The child's input is its arguments or, in
// TopicInputStdin mode, standard input; a file is refused. The final
// environment is checked with CheckSidecarEnv. The child is killed at tb's
// cleanup if it is still running, and with ctx.
func StartTopicCLI(ctx context.Context, tb testing.TB, h *ServeHarness, req TopicRequest, caller SurfaceCaller, env []string) *TopicCLIProc {
	tb.Helper()
	if h == nil {
		tb.Fatalf("testkit.StartTopicCLI: nil harness")
	}
	in := topicInputOf(req)
	if in.Mode == TopicInputFile {
		tb.Fatalf("testkit.StartTopicCLI: file input is not supported")
	}
	args, err := TopicCLIArgsFile(h.StateDir, req, true, "")
	if err != nil {
		tb.Fatalf("testkit.StartTopicCLI: %v", err)
	}
	cmd, err := cliCommand(ctx, h, withCallerArgs(args, caller), caller)
	if err != nil {
		tb.Fatalf("testkit.StartTopicCLI: %v", caller.redactErr(err))
	}
	cmd.Env = append(cmd.Env, env...)
	RequireSidecarEnv(tb, cmd.Env)
	p := &TopicCLIProc{cmd: cmd, done: make(chan struct{}), caller: caller}
	cmd.Stdout = &p.stdout
	cmd.Stderr = &p.stderr
	if in.Mode == TopicInputStdin {
		cmd.Stdin = bytes.NewReader(TopicInputContent(req))
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		tb.Fatalf("testkit.StartTopicCLI: start: %v", caller.redactErr(err))
	}
	go func() {
		p.err = cmd.Wait()
		close(p.done)
	}()
	tb.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-p.done
	})
	return p
}

// Kill sends SIGKILL and waits for the child to be reaped, so the child is
// gone, holding no lock, when it returns. It fails tb when the child had
// already exited.
func (p *TopicCLIProc) Kill(tb testing.TB) {
	tb.Helper()
	select {
	case <-p.done:
		tb.Fatalf("testkit.TopicCLIProc.Kill: the child had already exited (%v)\n--- stderr ---\n%s", p.err, p.caller.redact(p.stderr.String()))
	default:
	}
	if err := p.cmd.Process.Kill(); err != nil {
		tb.Fatalf("testkit.TopicCLIProc.Kill: %v", err)
	}
	select {
	case <-p.done:
	case <-time.After(TopicBulkProcessWait):
		tb.Fatalf("testkit.TopicCLIProc.Kill: the child was not reaped within %s", TopicBulkProcessWait)
	}
}

// Exited reports whether the child has exited.
func (p *TopicCLIProc) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// ---------------------------------------------------------------------
// An MCP add the test can drop
// ---------------------------------------------------------------------

// TopicCallOutcome is what a started MCP call returned.
type TopicCallOutcome struct {
	Result            TopicResult
	StructuredContent any
	// Err is the call's transport error: the call did not return a result.
	Err error
}

// StartTopicMCPCall calls req's tool on session in the background and
// returns a channel that receives the outcome once. ctx bounds the call.
func StartTopicMCPCall(ctx context.Context, session *sdk.ClientSession, req TopicRequest) <-chan TopicCallOutcome {
	out := make(chan TopicCallOutcome, 1)
	args, err := topicMCPWireArgs(req)
	var o TopicOperation
	if err == nil {
		o, err = TopicOperationFor(req.Op)
	}
	if err != nil {
		out <- TopicCallOutcome{Err: err}
		return out
	}
	go func() {
		callRes, err := session.CallTool(ctx, &sdk.CallToolParams{Name: o.Tool, Arguments: args})
		if err != nil {
			out <- TopicCallOutcome{Err: err}
			return
		}
		text := mcpTextOf(callRes)
		res := TopicResult{Surface: StatusSurfaceMCP, Op: req.Op, IsError: callRes.IsError}
		if callRes.IsError {
			res.ErrorText = text
			out <- TopicCallOutcome{Result: res}
			return
		}
		res.Output = []byte(text)
		out <- TopicCallOutcome{Result: res, Err: decodeTopicOutput(&res), StructuredContent: callRes.StructuredContent}
	}()
	return out
}

// WaitTopicCall waits up to TopicBulkProcessWait for the outcome of a
// started call and fails tb on the deadline.
func WaitTopicCall(tb testing.TB, ch <-chan TopicCallOutcome) TopicCallOutcome {
	tb.Helper()
	select {
	case out := <-ch:
		return out
	case <-time.After(TopicBulkProcessWait):
		tb.Fatalf("testkit.WaitTopicCall: no outcome within %s", TopicBulkProcessWait)
		return TopicCallOutcome{}
	}
}

// TopicDroppableSession is an MCP session over Streamable HTTP whose TCP
// connections to serve the test can reset.
type TopicDroppableSession struct {
	// Session is the live session; closed at tb's cleanup.
	Session *sdk.ClientSession

	mu    sync.Mutex
	conns []net.Conn
}

// DialTopicDroppable opens a session on h's loopback Streamable HTTP
// transport sending caller's header, over a transport that records its
// connections.
func DialTopicDroppable(ctx context.Context, tb testing.TB, h *ServeHarness, caller SurfaceCaller) *TopicDroppableSession {
	tb.Helper()
	d := &TopicDroppableSession{}
	var dialer net.Dialer
	tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dialer.DialContext(ctx, network, addr)
		if err == nil {
			d.mu.Lock()
			d.conns = append(d.conns, c)
			d.mu.Unlock()
		}
		return c, err
	}}
	session, err := dialMCP(ctx, h.MCPURL, &http.Client{Transport: &callerRoundTripper{base: tr, caller: caller}})
	if err != nil {
		tb.Fatalf("testkit.DialTopicDroppable: %v", err)
	}
	d.Session = session
	tb.Cleanup(func() {
		_ = session.Close()
		tr.CloseIdleConnections()
	})
	return d
}

// Drop resets every TCP connection the session opened, as a client whose
// network went away would: the HTTP request in flight ends without a
// response. It returns how many connections it reset.
func (d *TopicDroppableSession) Drop() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetLinger(0)
		}
		_ = c.Close()
	}
	n := len(d.conns)
	d.conns = nil
	return n
}

// ---------------------------------------------------------------------
// Waiting on the stage and the lease
// ---------------------------------------------------------------------

// WaitTopicStageAbandoned polls until stateDir's database has no stage in
// staging, at least one abandoned stage and no unexpired lease as of the wall
// clock under period, up to TopicPauseWaitDeadline. With period far above
// the deadline (TopicBulkLongLeasePeriod), a lease gone by then was
// released, not expired.
func WaitTopicStageAbandoned(tb testing.TB, stateDir string, period time.Duration) {
	tb.Helper()
	WaitTopicCondition(tb, "a stage abandoned and no unexpired lease", func() (bool, string) {
		stages := TopicStageStates(tb, stateDir)
		abandoned, staging := 0, 0
		for _, s := range stages {
			switch s.State {
			case store.TopicStageAbandoned:
				abandoned++
			case store.TopicStageStaging:
				staging++
			}
		}
		leased := TopicLeaseUnexpired(tb, stateDir, time.Now(), period)
		return abandoned > 0 && staging == 0 && !leased,
			fmt.Sprintf("%d stage(s): %d abandoned, %d staging; unexpired lease: %v", len(stages), abandoned, staging, leased)
	})
}
