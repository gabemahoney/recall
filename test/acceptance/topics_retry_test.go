package acceptance

// Each case makes exactly one client call to the real stdio bridge. Serve is
// killed only after its selected mutation boundary is independently observed.
// The proxy holds the broken connection until the same-state restart is ready;
// it neither replays a request nor manufactures a successful write.
import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicsRetry_SixWritesBeforeAndAfterCommit(t *testing.T) {
	for _, tc := range testkit.TopicRetryCases() {
		for _, phase := range []string{topicwritecontrol.BeforeCommit, topicwritecontrol.AfterCommit} {
			t.Run(string(tc.Op)+"/"+phase, func(t *testing.T) {
				t.Parallel()
				runTopicRetry(t, tc, tc, phase, nil)
			})
		}
	}
}

func TestTopicsRetry_InterveningChangesUseCurrentState(t *testing.T) {
	for _, tc := range testkit.TopicRetryInterveningCases() {
		t.Run(string(tc.Initial.Op), func(t *testing.T) {
			t.Parallel()
			runTopicRetry(t, tc.Initial, tc.Final, topicwritecontrol.AfterCommit, tc.Changes)
		})
	}
}
func runTopicRetry(t *testing.T, tc, final testkit.TopicRetryCase, phase string, changes []testkit.TopicRequest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), topicsBulkTimeout)
	defer cancel()
	control := testkit.NewTopicWriteControl(t)
	d := startUnseededTopicDeployment(t, nil, control.Env())
	bot := d.Caller(testkit.RosterBotFresh)
	for _, req := range tc.Setup {
		r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, req, bot)
		if r.Rejected() {
			t.Fatalf("retry setup: %+v", r)
		}
	}
	before := testkit.ReadTopicRetrySnapshot(t, d.StateDir, testkit.RosterBotFresh.Poster)
	port := d.Serve.MCPPort
	proxy := startRecordingProxy(t, d.Serve.MCPURL)
	bridge := spawnBridgeDeclaring(t, d.StateDir, proxy.port(t), declareLiteral(testkit.RosterBotFresh.Poster))
	usage, _ := testkit.TopicOperationFor(testkit.TopicOpUsage)
	callTool(t, bridge.Session, usage.Tool, map[string]any{}) // attach before the observed call
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	proxy.mu.Lock()
	proxy.failureRelease = release
	proxy.mu.Unlock()
	control.Arm(t, tc.Op, 1, phase)
	call := testkit.StartTopicMCPCall(ctx, bridge.Session, tc.Request)
	ack := control.Wait(t, tc.Op, 1, phase)
	t.Logf("observed operation=%s attempt=%d phase=%s boundary=%s", ack.Operation, ack.Attempt, ack.Phase, ack.Boundary)
	observed := testkit.ReadTopicRetrySnapshot(t, d.StateDir, testkit.RosterBotFresh.Poster)
	if phase == topicwritecontrol.BeforeCommit {
		if !reflect.DeepEqual(observed, before) {
			t.Fatal("precommit mutation visible")
		}
	} else {
		tc.CheckFinal(t, observed)
		if reflect.DeepEqual(observed, before) {
			t.Fatal("postcommit case performed no mutation")
		}
	}
	testkit.Kill(t, d.Serve)
	d.Serve = nil
	restarted, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: d.StateDir, Env: d.Env, MCPPort: port})
	if err != nil {
		t.Fatal(err)
	}
	d.Serve = restarted
	for _, req := range changes {
		if r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, req, bot); r.Rejected() {
			t.Fatalf("intervening change: %+v", r)
		}
	}
	once.Do(func() { close(release) })
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil || out.Result.Rejected() {
		t.Fatalf("single bridge call: %+v %v", out.Result, out.Err)
	}
	expected, err := core.EncodeTopicResult(final.Want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Result.Output, expected) {
		t.Fatalf("result %s; want %s", out.Result.Output, expected)
	}
	assertJSONEqual(t, "stdio structured result", out.StructuredContent, final.Want)
	final.CheckFinal(t, testkit.ReadTopicRetrySnapshot(t, d.StateDir, testkit.RosterBotFresh.Poster))
	op, _ := testkit.TopicOperationFor(tc.Op)
	var attempts []upstreamRequest
	for _, r := range proxy.requests() {
		if r.Tool == op.Tool {
			attempts = append(attempts, r)
		}
	}
	if len(attempts) != 2 {
		t.Fatalf("one bridge call sent %d upstream attempts; want exactly 2", len(attempts))
	}
	raw := testkit.TopicRawArgsOf(tc.Request)
	for _, r := range attempts {
		if !slices.Equal(r.Principal, []string{testkit.RosterBotFresh.Poster}) {
			t.Fatalf("caller changed: %+v", r.Principal)
		}
		var got, want any
		if json.Unmarshal(r.Arguments, &got) != nil || json.Unmarshal(raw, &want) != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("retry arguments %s; want %s", r.Arguments, raw)
		}
	}
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	d.Stop(t)
	testkit.CheckTopicConsistency(t, d.StateDir)
}

func TestTopicsRetry_ExhaustionDoesNotImplyRollback(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), topicsBulkTimeout)
	defer cancel()
	tc := testkit.TopicRetryCases()[0]
	control := testkit.NewTopicWriteControl(t)
	d := startUnseededTopicDeployment(t, nil, control.Env())
	bot := kvBot(d)
	for _, req := range tc.Setup {
		if r := d.TopicOn(t, ctx, testkit.StatusSurfaceMCP, req, bot); r.Rejected() {
			t.Fatal(r)
		}
	}
	port := d.Serve.MCPPort
	proxy := startRecordingProxy(t, d.Serve.MCPURL)
	bridge := spawnBridgeDeclaring(t, d.StateDir, proxy.port(t), declareLiteral(testkit.RosterBotFresh.Poster))
	usage, _ := testkit.TopicOperationFor(testkit.TopicOpUsage)
	callTool(t, bridge.Session, usage.Tool, map[string]any{})
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var once [2]sync.Once
	t.Cleanup(func() {
		for i := range gates {
			once[i].Do(func() { close(gates[i]) })
		}
	})
	proxy.mu.Lock()
	proxy.failureRelease = gates[0]
	proxy.mu.Unlock()
	control.Arm(t, tc.Op, 1, topicwritecontrol.AfterCommit)
	call := testkit.StartTopicMCPCall(ctx, bridge.Session, tc.Request)
	for i := range 2 {
		control.Wait(t, tc.Op, i+1, topicwritecontrol.AfterCommit)
		tc.CheckFinal(t, testkit.ReadTopicRetrySnapshot(t, d.StateDir, testkit.RosterBotFresh.Poster))
		testkit.Kill(t, d.Serve)
		d.Serve = nil
		if i == 0 {
			control.Arm(t, tc.Op, 2, topicwritecontrol.AfterCommit)
			h, err := testkit.StartServe(t, testkit.ServeOptions{StateDir: d.StateDir, Env: d.Env, MCPPort: port})
			if err != nil {
				t.Fatal(err)
			}
			d.Serve = h
			proxy.mu.Lock()
			proxy.failureRelease = gates[1]
			proxy.mu.Unlock()
		}
		once[i].Do(func() { close(gates[i]) })
	}
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil || !out.Result.Rejected() || !strings.HasPrefix(out.Result.ErrorText, bridgeUnavailableText) {
		t.Fatalf("exhausted call %+v %v", out.Result, out.Err)
	}
	op, _ := testkit.TopicOperationFor(tc.Op)
	n := 0
	for _, r := range proxy.requests() {
		if r.Tool == op.Tool {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("exhaustion sent %d calls; want 2", n)
	}
	tc.CheckFinal(t, testkit.ReadTopicRetrySnapshot(t, d.StateDir, testkit.RosterBotFresh.Poster))
}
