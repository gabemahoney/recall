package mcp

// Serve's request-body check on the Streamable HTTP transport (SR-14.5,
// SR-15.2, SR-17.5, Resolution 33, PRD CE-6). Every test here but one starts
// serve's real MCP surface (New on port 0 over loopback, through Start and
// Shutdown) and talks to it over HTTP, so the check is exercised exactly as
// serve mounts it in front of the go-sdk handler. The id-extraction table
// drives CheckRequestSize in process, where a body far over the limit costs
// no network transfer and the bytes the check reads can be counted.
//
// Covered:
//
//   - A body at the limit (declared or chunked) and one byte under it reach
//     the go-sdk handler intact and are answered by it, never with a 413.
//   - A body one byte over the limit (declared with and without
//     "Expect: 100-continue", or chunked) and one far over it (declared, with
//     Expect) get HTTP 413 with a JSON content type and a JSON-RPC 2.0
//     error: the go-sdk's Invalid Request code, the exported refusal text as
//     the message, and the request's own id where the check reads it (null
//     for a body declared over the limit with Expect, of which nothing is
//     read). The SDK's own plain-text 413 never appears.
//   - Which id the refusal carries: a string or number id that is the first
//     top-level "id" member of a single object, echoed verbatim when it lies
//     whole within the bytes read; null for every other body (no id, a null,
//     boolean, object or array id, a batch, a non-object, garbage, a
//     differently cased or nested "id", a syntax error before the id, a
//     number that reaches the end of the bytes read, an id past the prefix
//     read of a body declared over the limit). The check reads nothing of a
//     body declared over the limit with Expect, at most idPrefixBytes of one
//     declared over it without, and at most the limit plus one byte
//     otherwise; it never runs the wrapped handler.
//   - A refused body writes no invocation-log row: the test's recording
//     RecordRejection is never called for it. Every body sent here is a
//     tools/call of the nullary recall_status whose one argument, the
//     padding, is a property its schema forbids, so the schema boundary
//     records an mcp_schema row carrying the verbatim arguments whenever the
//     body reaches the SDK. That row is how a body within the limit is
//     proved to arrive intact (every padding byte), and each refused body's
//     very arguments are delivered to the same server in process, bypassing
//     only the HTTP check, to prove they would have recorded a row: the
//     no-row assertion fails if a refused body ever got through.
//   - Serving continues after a refusal: the same server and session answer
//     a following ordinary request normally.
//   - A real go-sdk client (the SDK's default protocol revision) that makes
//     an oversized call gets an error carrying the refusal text, not a bare
//     transport failure, and keeps its session for the next call (CE-6).
//   - Traffic the check must leave alone: requests without a body (the
//     standalone stream GET and the closing DELETE), and a client session
//     that initializes, calls a tool and closes, under both the SDK's
//     default protocol revision and a legacy one.
//
// Every size is derived from MaxRequestBytes (and idPrefixBytes); the file
// spells no size or limit, and builds every body with encoding/json. Over
// HTTP, a body far over the limit declares its length and sends
// "Expect: 100-continue", so the client sends none of it and the refusal
// arrives without a race against the server closing the connection. A body
// over the limit without Expect is sent only one byte over, the size a
// go-sdk client's oversized call has: the server answers after reading
// idPrefixBytes and closes the connection, and the client, still uploading
// the rest, must read the 413 before that close resets the connection; the
// smaller the remainder, the less it can race. A chunked client likewise
// keeps sending after the server stops reading at the limit plus one byte,
// so no chunked body over HTTP is far over the limit.
//
// Covered elsewhere: the SRD's figures (the 16 MiB limit, the refusal text,
// the 128 MiB response floor) are pinned once against the exported
// constants in testkit/mcp_sizes_test.go; the `recall mcp-stdio` bridge's
// own size check, refusal and per-revision labelling are tested in
// cmd/recall (mcpstdio_test.go, mcpstdio_protocol_test.go).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
)

const (
	// transportWait is the wall-clock backstop for every wait in this file:
	// readiness, each HTTP exchange, shutdown and the 100-continue wait.
	transportWait = time.Minute

	// transportTool is the tool every tools/call here names: the nullary
	// recall_status, whose schema forbids every property. A call carrying
	// the padding argument is therefore a schema rejection, answered with a
	// tool-error result, and the schema boundary records an mcp_schema row
	// carrying the call's verbatim raw arguments: the observable proof that
	// a body reached the SDK, and how intact it arrived. (An unknown-tool
	// row would not do: it records no argument bytes.)
	transportTool = statusToolName

	// transportPadKey is the one argument of each raw call; its value is the
	// padding that brings the body to the size under test. recall_status's
	// schema declares no such property.
	transportPadKey = "pad"

	// transportPadByte fills the padding. It encodes as one byte inside a
	// JSON string, so the padding length maps one to one onto body size.
	transportPadByte = 'a'

	// transportLegacyRevision is a protocol revision older than the SDK's
	// default; raw requests run over a session negotiated on it, which has
	// a session ID and needs no per-request standard headers.
	transportLegacyRevision = "2025-11-25"

	// sdkPlainTooLargeText is the start of the go-sdk's own plain-text 413
	// ("request body exceeds <n> bytes", mcp/streamable.go), which serve's
	// refusal replaces and must never contain.
	sdkPlainTooLargeText = "request body exceeds"

	// HTTP header names and values the raw requests carry. The go-sdk's
	// header-name constants are unexported.
	headerSessionID       = "Mcp-Session-Id"
	headerProtocolVersion = "Mcp-Protocol-Version"
	mediaJSON             = "application/json"
	mediaEventStream      = "text/event-stream"
)

// bodyFraming is how a raw request carries its body.
type bodyFraming int

const (
	// framingDeclared sends a Content-Length with Expect: 100-continue.
	framingDeclared bodyFraming = iota
	// framingDeclaredNoExpect sends a Content-Length and no Expect, as a
	// go-sdk client does.
	framingDeclaredNoExpect
	// framingChunked sends Transfer-Encoding: chunked and no length.
	framingChunked
)

func (f bodyFraming) String() string {
	switch f {
	case framingDeclaredNoExpect:
		return "declared length, no Expect"
	case framingChunked:
		return "chunked"
	}
	return "declared length, Expect: 100-continue"
}

// maxRead is the most of a body over the limit that the check may read
// under this framing: none of a body declared over the limit with Expect,
// idPrefixBytes of one declared over it without, and the limit plus one
// byte of a chunked one.
func (f bodyFraming) maxRead() int64 {
	switch f {
	case framingDeclaredNoExpect:
		return idPrefixBytes
	case framingChunked:
		return MaxRequestBytes + 1
	}
	return 0
}

// transportRecorder is the recording RecordRejection installed in each
// test's Deps. Rows arrive on serve's goroutines, so it is guarded.
type transportRecorder struct {
	mu   sync.Mutex
	rows []rejectionRecord
}

func (r *transportRecorder) record(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows = append(r.rows, rejectionRecord{
		class:     class,
		attempted: attempted,
		rawArgs:   append(json.RawMessage(nil), rawArgs...),
		errText:   errText,
	})
}

func (r *transportRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.rows)
}

func (r *transportRecorder) last() rejectionRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rows[len(r.rows)-1]
}

// transportRig is one running serve MCP surface plus an HTTP client and a
// legacy-revision session the raw requests run over.
type transportRig struct {
	srv       *Server
	url       string
	client    *http.Client
	rec       *transportRecorder
	sessionID string
	revision  string
	nextID    atomic.Int64
}

// startTransportRig starts serve's MCP surface on a loopback ephemeral
// port with invariantDeps' benign closures and a recording
// RecordRejection, and opens the session raw requests use. Everything is
// shut down at cleanup.
func startTransportRig(t *testing.T) *transportRig {
	t.Helper()
	rec := &transportRecorder{}
	deps := (&invariantDeps{}).deps()
	deps.RecordRejection = rec.record
	srv := New(0, deps)

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx, ready) }()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("Start returned before readiness: %v", err)
	case <-time.After(transportWait):
		cancel()
		t.Fatalf("serve's MCP surface not ready within %s", transportWait)
	}
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), transportWait)
		defer shutdownCancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Start returned %v after Shutdown, want nil", err)
			}
		case <-time.After(transportWait):
			t.Errorf("Start did not return within %s of Shutdown", transportWait)
		}
	})

	httpTransport := http.DefaultTransport.(*http.Transport).Clone()
	httpTransport.ExpectContinueTimeout = transportWait
	t.Cleanup(httpTransport.CloseIdleConnections)

	rig := &transportRig{
		srv:    srv,
		url:    "http://" + srv.Addr() + "/",
		client: &http.Client{Transport: httpTransport},
		rec:    rec,
	}
	session := rig.openSession(t, transportLegacyRevision, false)
	rig.sessionID = session.ID()
	if rig.sessionID == "" {
		t.Fatalf("legacy-revision session has no session ID")
	}
	rig.revision = session.InitializeResult().ProtocolVersion
	return rig
}

// openSession connects an SDK client to the rig's server under revision
// (empty means the SDK's default) and closes it at cleanup unless the test
// closes it first. standaloneSSE controls the client's standalone GET
// stream.
func (r *transportRig) openSession(t *testing.T, revision string, standaloneSSE bool) *sdk.ClientSession {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), transportWait)
	defer cancel()
	client := sdk.NewClient(&sdk.Implementation{Name: "transport-test", Version: "v0.0.1"}, nil)
	session, err := client.Connect(ctx, &sdk.StreamableClientTransport{
		Endpoint:             r.url,
		HTTPClient:           r.client,
		DisableStandaloneSSE: !standaloneSSE,
	}, &sdk.ClientSessionOptions{ProtocolVersion: revision})
	if err != nil {
		t.Fatalf("connect (revision %q): %v", revision, err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// sizedCall is a body of exactly size bytes: prefix, padLen padding bytes,
// suffix. The rig's calls are tools/calls for transportTool with request
// id id; padMessage's bodies have no id field set.
type sizedCall struct {
	id     int64
	size   int64
	padLen int64
	prefix []byte
	suffix []byte
}

// paddedParams is the params of every tools/call here: transportTool with
// padLen bytes of padding as its one argument.
func paddedParams(padLen int64) *sdk.CallToolParams {
	return &sdk.CallToolParams{
		Name:      transportTool,
		Arguments: map[string]any{transportPadKey: strings.Repeat(string(rune(transportPadByte)), int(padLen))},
	}
}

// encodeCall returns the wire encoding of a tools/call for transportTool
// with the given id and padLen bytes of padding.
func encodeCall(t *testing.T, id int64, padLen int) []byte {
	t.Helper()
	params, err := json.Marshal(paddedParams(int64(padLen)))
	if err != nil {
		t.Fatalf("marshal call params: %v", err)
	}
	rid, err := jsonrpc.MakeID(float64(id))
	if err != nil {
		t.Fatalf("make request id: %v", err)
	}
	msg, err := jsonrpc.EncodeMessage(&jsonrpc.Request{ID: rid, Method: methodCallTool, Params: params})
	if err != nil {
		t.Fatalf("encode call: %v", err)
	}
	return msg
}

// newCall builds a call of exactly size bytes with a fresh request id.
func (r *transportRig) newCall(t *testing.T, size int64) sizedCall {
	t.Helper()
	return r.buildCall(t, func(int64) int64 { return size })
}

// smallestCall is an ordinary small request: a call with no padding.
func (r *transportRig) smallestCall(t *testing.T) sizedCall {
	t.Helper()
	return r.buildCall(t, func(smallest int64) int64 { return smallest })
}

// buildCall builds a call with a fresh request id whose size sizeOf picks
// from the call's smallest encoding.
func (r *transportRig) buildCall(t *testing.T, sizeOf func(smallest int64) int64) sizedCall {
	t.Helper()
	id := r.nextID.Add(1)
	call := padMessage(t, func(padLen int) []byte { return encodeCall(t, id, padLen) },
		func(unpadded []byte) int64 { return sizeOf(int64(len(unpadded))) })
	call.id = id
	return call
}

// padMessage lays out a body whose encoding with padLen padding bytes is
// encode(padLen), at the size sizeOf picks from the encoding with none.
// The padding position is where the encodings with no and with one padding
// byte first differ, so the body is produced lazily and never held whole.
func padMessage(t *testing.T, encode func(padLen int) []byte, sizeOf func(unpadded []byte) int64) sizedCall {
	t.Helper()
	empty := encode(0)
	one := encode(1)
	at := 0
	for at < len(empty) && empty[at] == one[at] {
		at++
	}
	size := sizeOf(empty)
	padLen := size - int64(len(empty))
	if padLen < 0 {
		t.Fatalf("a body cannot be %d bytes: its smallest encoding is %d", size, len(empty))
	}
	return sizedCall{size: size, padLen: padLen, prefix: empty[:at], suffix: empty[at:]}
}

func (c sizedCall) body() io.Reader {
	return io.MultiReader(bytes.NewReader(c.prefix), io.LimitReader(padSource{}, c.padLen), bytes.NewReader(c.suffix))
}

// padSource yields transportPadByte forever.
type padSource struct{}

func (padSource) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = transportPadByte
	}
	return len(p), nil
}

// transportReply is one HTTP answer, read in full.
type transportReply struct {
	status      int
	contentType string
	body        []byte
}

// post sends call over the rig's session with the given framing.
func (r *transportRig) post(t *testing.T, call sizedCall, framing bodyFraming) transportReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), transportWait)
	defer cancel()
	req := newPost(t, r.url, call.body(), call.size, framing).WithContext(ctx)
	req.Header.Set(headerSessionID, r.sessionID)
	req.Header.Set(headerProtocolVersion, r.revision)
	return r.do(t, req)
}

// newPost builds a POST to url carrying body, size bytes, with the given
// framing and the content headers an MCP request carries.
func newPost(t *testing.T, url string, body io.Reader, size int64, framing bodyFraming) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		t.Fatalf("build POST: %v", err)
	}
	req.Body = io.NopCloser(body)
	switch framing {
	case framingDeclared:
		req.ContentLength = size
		req.Header.Set("Expect", "100-continue")
	case framingDeclaredNoExpect:
		req.ContentLength = size
	case framingChunked:
		req.ContentLength = -1
		req.TransferEncoding = []string{"chunked"}
	}
	req.Header.Set("Content-Type", mediaJSON)
	req.Header.Set("Accept", mediaJSON+", "+mediaEventStream)
	return req
}

func (r *transportRig) do(t *testing.T, req *http.Request) transportReply {
	t.Helper()
	resp, err := r.client.Do(req)
	if err != nil {
		t.Fatalf("%s: %v", req.Method, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s: read response: %v", req.Method, err)
	}
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return transportReply{status: resp.StatusCode, contentType: mediaType, body: body}
}

// assertAnsweredBySDK asserts that call reached the go-sdk handler intact:
// the reply is the SDK's own answer to it (a tool-error result for the
// forbidden padding argument, carried on an event stream, never a 413), and
// the schema boundary recorded exactly one row whose raw arguments carry
// every padding byte sent.
func (r *transportRig) assertAnsweredBySDK(t *testing.T, call sizedCall, reply transportReply, rowsBefore int) {
	t.Helper()
	if reply.status == http.StatusRequestEntityTooLarge {
		t.Fatalf("a %d-byte body (limit %d) was refused with 413: %.200s", call.size, MaxRequestBytes, reply.body)
	}
	if reply.status != http.StatusOK || reply.contentType != mediaEventStream {
		t.Fatalf("a %d-byte body: status %d, content type %q, want %d and %q; body %.200s",
			call.size, reply.status, reply.contentType, http.StatusOK, mediaEventStream, reply.body)
	}
	resp := sdkResponseFor(t, reply.body, call.id)
	if resp.Error != nil {
		t.Fatalf("the SDK answered a %d-byte body with a JSON-RPC error, want a tool-error result: %v", call.size, resp.Error)
	}
	var res sdk.CallToolResult
	if err := json.Unmarshal(resp.Result, &res); err != nil {
		t.Fatalf("the SDK's answer is not a tool result: %v", err)
	}
	if !res.IsError {
		t.Fatalf("the SDK accepted %q with argument %q, want a schema rejection", transportTool, transportPadKey)
	}
	r.assertPaddedRow(t, rowsBefore, call.padLen)
}

// assertPaddedRow asserts that exactly one row was recorded since there
// were rowsBefore, and that it is transportTool's schema rejection whose
// raw arguments decode strictly to the padding argument alone, padLen
// intact padding bytes.
func (r *transportRig) assertPaddedRow(t *testing.T, rowsBefore int, padLen int64) {
	t.Helper()
	if got := r.rec.count(); got != rowsBefore+1 {
		t.Fatalf("rows after a call with %d padding bytes: %d, want %d (the call did not reach the schema boundary once)", padLen, got, rowsBefore+1)
	}
	row := r.rec.last()
	if row.class != core.RejectionMCPSchema {
		t.Fatalf("recorded class %q, want %q", row.class, core.RejectionMCPSchema)
	}
	if row.attempted != transportTool {
		t.Fatalf("recorded attempted tool %q, want %q", row.attempted, transportTool)
	}
	var args map[string]string
	if err := json.Unmarshal(row.rawArgs, &args); err != nil {
		t.Fatalf("the SDK saw arguments that do not decode (body cut short?): %v", err)
	}
	pad, ok := args[transportPadKey]
	if !ok || len(args) != 1 {
		t.Fatalf("the SDK saw %d argument(s), want only %q", len(args), transportPadKey)
	}
	if int64(len(pad)) != padLen || strings.Trim(pad, string(rune(transportPadByte))) != "" {
		t.Fatalf("the SDK saw %d padding bytes, want %d intact ones", len(pad), padLen)
	}
}

// assertRecordsIfDelivered is the leak control for a refused call: it
// delivers the call's very arguments to the rig's own SDK server over an
// in-process pipe, bypassing only the HTTP size check, and asserts the
// schema boundary records them as a row. So a refused body that reached the
// SDK would have recorded one, and the no-row assertion would see it. The
// pipe's transports lift the SDK's own frame cap (a negative
// MaxLineLength), which would otherwise drop a frame over the limit.
func (r *transportRig) assertRecordsIfDelivered(t *testing.T, call sizedCall) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), transportWait)
	defer cancel()
	toServer, fromClient := io.Pipe()
	toClient, fromServer := io.Pipe()
	serverTransport := &sdk.IOTransport{Reader: toServer, Writer: fromServer, MaxLineLength: -1}
	clientTransport := &sdk.IOTransport{Reader: toClient, Writer: fromClient, MaxLineLength: -1}
	serverSession, err := r.srv.sdk.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connect the rig's SDK server in process: %v", err)
	}
	defer serverSession.Close()
	client := sdk.NewClient(&sdk.Implementation{Name: "transport-test", Version: "v0.0.1"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connect an in-process client: %v", err)
	}
	defer session.Close()

	before := r.rec.count()
	res, err := session.CallTool(ctx, paddedParams(call.padLen))
	if err != nil {
		t.Fatalf("in-process delivery of a refused call's arguments: %v", err)
	}
	if !res.IsError {
		t.Fatalf("in process, the SDK accepted %q with argument %q, want a schema rejection", transportTool, transportPadKey)
	}
	r.assertPaddedRow(t, before, call.padLen)
}

// sdkResponseFor decodes the event stream body and returns the JSON-RPC
// response to the request with id.
func sdkResponseFor(t *testing.T, body []byte, id int64) *jsonrpc.Response {
	t.Helper()
	wantID, err := jsonrpc.MakeID(float64(id))
	if err != nil {
		t.Fatalf("make request id: %v", err)
	}
	for _, event := range strings.Split(strings.ReplaceAll(string(body), "\r\n", "\n"), "\n\n") {
		var data []string
		for _, line := range strings.Split(event, "\n") {
			if rest, ok := strings.CutPrefix(line, "data:"); ok {
				data = append(data, strings.TrimPrefix(rest, " "))
			}
		}
		if len(data) == 0 {
			continue
		}
		msg, err := jsonrpc.DecodeMessage([]byte(strings.Join(data, "\n")))
		if err != nil {
			t.Fatalf("decode SDK event: %v", err)
		}
		if resp, ok := msg.(*jsonrpc.Response); ok && resp.ID == wantID {
			return resp
		}
	}
	t.Fatalf("no JSON-RPC response with id %d in the SDK's reply: %.200s", id, body)
	return nil
}

// refusalReply is the shape serve's 413 body must decode into, field for
// field: unknown fields fail the decode.
type refusalReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   *jsonrpc.Error  `json:"error"`
	Result  json.RawMessage `json:"result"`
}

// assertRefused asserts serve's oversized-request refusal: HTTP 413, a JSON
// content type, no trace of the SDK's plain-text 413, and a JSON-RPC 2.0
// error response with the Invalid Request code, the exported refusal text
// and wantID, byte for byte, as the id (nil for a null id).
func assertRefused(t *testing.T, size int64, reply transportReply, wantID json.RawMessage) {
	t.Helper()
	if strings.Contains(string(reply.body), sdkPlainTooLargeText) {
		t.Fatalf("a %d-byte body got the SDK's plain-text 413: %.200s", size, reply.body)
	}
	if reply.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("a %d-byte body (limit %d): status %d, want %d; body %.200s",
			size, MaxRequestBytes, reply.status, http.StatusRequestEntityTooLarge, reply.body)
	}
	if reply.contentType != mediaJSON {
		t.Fatalf("refusal content type %q, want %q", reply.contentType, mediaJSON)
	}

	dec := json.NewDecoder(bytes.NewReader(reply.body))
	dec.DisallowUnknownFields()
	var got refusalReply
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("refusal body is not a JSON-RPC error response: %v; body %.200s", err, reply.body)
	}
	if got.JSONRPC != wireVersionTag(t) {
		t.Errorf("refusal jsonrpc %q, want %q", got.JSONRPC, wireVersionTag(t))
	}
	if wantID == nil {
		wantID = jsonOf(t, nil)
	}
	if !bytes.Equal(got.ID, wantID) {
		t.Errorf("refusal id %s, want %s", got.ID, wantID)
	}
	if got.Result != nil {
		t.Errorf("refusal carries a result: %s", got.Result)
	}
	if got.Error == nil {
		t.Fatalf("refusal carries no error object: %s", reply.body)
	}
	if got.Error.Code != jsonrpc.CodeInvalidRequest {
		t.Errorf("refusal error code %d, want %d (Invalid Request)", got.Error.Code, jsonrpc.CodeInvalidRequest)
	}
	if got.Error.Message != RequestTooLargeText {
		t.Errorf("refusal message %q, want %q", got.Error.Message, RequestTooLargeText)
	}
	if got.Error.Data != nil {
		t.Errorf("refusal error carries data: %s", got.Error.Data)
	}
}

// wireVersionTag is the JSON-RPC version tag the go-sdk writes, read off a
// message it encodes.
func wireVersionTag(t *testing.T) string {
	t.Helper()
	var msg struct {
		JSONRPC string `json:"jsonrpc"`
	}
	if err := json.Unmarshal(encodeCall(t, 1, 0), &msg); err != nil {
		t.Fatalf("decode an SDK-encoded message: %v", err)
	}
	return msg.JSONRPC
}

// jsonOf is v's encoding/json encoding.
func jsonOf(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %T: %v", v, err)
	}
	return b
}

// member is one member of an object encodeObject writes.
type member struct {
	name  string
	value any
}

// rawToken is a member value encodeObject writes as is, unencoded: how a
// body gets an invalid token in an otherwise well-formed object.
type rawToken []byte

// encodeObject encodes a JSON object of exactly members, in order, each
// name and value encoded by encoding/json (a rawToken value is written as
// is). Unlike a struct or map, it can put the id anywhere and spell its
// name in any case.
func encodeObject(t *testing.T, members ...member) json.RawMessage {
	t.Helper()
	var b bytes.Buffer
	b.WriteByte('{')
	for i, m := range members {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(jsonOf(t, m.name))
		b.WriteByte(':')
		if raw, ok := m.value.(rawToken); ok {
			b.Write(raw)
		} else {
			b.Write(jsonOf(t, m.value))
		}
	}
	b.WriteByte('}')
	return b.Bytes()
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func TestTransport_BodyWithinLimitReachesSDKIntact(t *testing.T) {
	rig := startTransportRig(t)
	cases := []struct {
		name    string
		size    int64
		framing bodyFraming
	}{
		{"one byte under the limit, declared length", MaxRequestBytes - 1, framingDeclared},
		{"exactly the limit, declared length", MaxRequestBytes, framingDeclared},
		{"exactly the limit, chunked", MaxRequestBytes, framingChunked},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			call := rig.newCall(t, tc.size)
			before := rig.rec.count()
			reply := rig.post(t, call, tc.framing)
			rig.assertAnsweredBySDK(t, call, reply, before)
		})
	}
}

func TestTransport_BodyOverLimitRefusedWithJSONRPCError(t *testing.T) {
	rig := startTransportRig(t)
	cases := []struct {
		name    string
		size    int64
		framing bodyFraming
		// echoID is whether the refusal carries the call's id; it is null
		// when the check reads none of the body.
		echoID bool
	}{
		{"one byte over the limit, declared length with Expect", MaxRequestBytes + 1, framingDeclared, false},
		{"one byte over the limit, declared length without Expect", MaxRequestBytes + 1, framingDeclaredNoExpect, true},
		{"one byte over the limit, chunked", MaxRequestBytes + 1, framingChunked, true},
		{"far over the limit, declared length with Expect", 4 * MaxRequestBytes, framingDeclared, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := rig.rec.count()
			call := rig.newCall(t, tc.size)
			var wantID json.RawMessage
			if tc.echoID {
				wantID = jsonOf(t, call.id)
			}
			reply := rig.post(t, call, tc.framing)
			assertRefused(t, tc.size, reply, wantID)
			if got := rig.rec.count(); got != before {
				t.Fatalf("a refused %d-byte body wrote %d invocation-log row(s), want none", tc.size, got-before)
			}

			// Serving continues: the same server and session answer an
			// ordinary request after the refusal.
			next := rig.smallestCall(t)
			rig.assertAnsweredBySDK(t, next, rig.post(t, next, framingDeclared), before)

			// The no-row assertion above would have caught a leak: the
			// refused call's arguments record a row once they reach the SDK.
			rig.assertRecordsIfDelivered(t, call)
		})
	}
}

// TestTransport_RefusalEchoesOnlyAnUnambiguousID drives CheckRequestSize in
// process over bodies over the limit, each built to place or hide an id, and
// checks the id the refusal carries, how much of the body the check read and
// that the wrapped handler never ran. Bodies are far over the limit unless a
// case places its id at the end of the bytes read, so every body is cut off
// where the check stops reading.
func TestTransport_RefusalEchoesOnlyAnUnambiguousID(t *testing.T) {
	pad := string(rune(transportPadByte))
	jsonrpcMember := member{"jsonrpc", wireVersionTag(t)}
	methodMember := member{"method", methodCallTool}
	idMember := func(v any) member { return member{"id", v} }
	// params is a tools/call's params member: the tool name, nested, then
	// arguments whose one value is padding.
	params := func(padding string, nested ...member) member {
		ms := append([]member{{"name", transportTool}}, nested...)
		ms = append(ms, member{"arguments", encodeObject(t, member{transportPadKey, padding})})
		return member{"params", encodeObject(t, ms...)}
	}
	// idFirst is a tools/call in the go-sdk's member order: the id ahead
	// of params and their padding.
	idFirst := func(id any) func(string) []byte {
		return func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, idMember(id), methodMember, params(padding))
		}
	}
	// idLast puts the id after params and their padding.
	idLast := func(id any) func(string) []byte {
		return func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, methodMember, params(padding), idMember(id))
		}
	}
	// idAfter puts the id after params carrying fixed padding, and the
	// padding after the id.
	idAfter := func(fixed string, id any) func(string) []byte {
		return func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, methodMember, params(fixed), idMember(id), member{transportPadKey, padding})
		}
	}
	// endAt sizes a body so that token, its last occurrence in the body and
	// after the padding, ends after bytes before the end of the bytes a
	// chunked read takes (the limit plus one byte).
	endAt := func(token []byte, after int64) func([]byte) int64 {
		return func(unpadded []byte) int64 {
			end := int64(bytes.LastIndex(unpadded, token) + len(token))
			return int64(len(unpadded)) + MaxRequestBytes + 1 - after - end
		}
	}
	farOver := func([]byte) int64 { return 2 * MaxRequestBytes }

	const numberID = 123456789
	exponentID := json.Number("-12.50e3")
	stringID := "say \"hi\" \\ <b>\té"
	cases := []struct {
		name    string
		body    func(padding string) []byte
		sizeOf  func(unpadded []byte) int64 // nil: far over the limit
		framing bodyFraming
		expect  string          // replaces the framing's Expect header if set
		wantID  json.RawMessage // nil: null
	}{
		{name: "number id", body: idFirst(numberID), framing: framingChunked, wantID: jsonOf(t, numberID)},
		{name: "number id in exponent form, echoed verbatim", body: idFirst(exponentID), framing: framingChunked, wantID: jsonOf(t, exponentID)},
		{name: "string id with escapes, echoed verbatim", body: idFirst(stringID), framing: framingChunked, wantID: jsonOf(t, stringID)},
		{name: "no id", body: func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, methodMember, params(padding))
		}, framing: framingChunked},
		{name: "null id", body: idFirst(nil), framing: framingChunked},
		{name: "boolean id", body: idFirst(true), framing: framingChunked},
		{name: "object id", body: idFirst(map[string]int{"n": numberID}), framing: framingChunked},
		{name: "array id", body: idFirst([]int{numberID}), framing: framingChunked},
		{name: "batch array", body: func(padding string) []byte {
			return jsonOf(t, []json.RawMessage{idFirst(numberID)(padding)})
		}, framing: framingChunked},
		{name: "a JSON string, not an object", body: func(padding string) []byte { return jsonOf(t, padding) }, framing: framingChunked},
		{name: "garbage", body: func(padding string) []byte { return []byte(padding) }, framing: framingChunked},
		{name: "member named ID, not id", body: func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, member{"ID", numberID}, methodMember, params(padding))
		}, framing: framingChunked},
		{name: "id nested in params only", body: func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, methodMember, params(padding, idMember(numberID)))
		}, framing: framingChunked},
		{name: "syntax error before the id", body: func(padding string) []byte {
			return encodeObject(t, jsonrpcMember, member{"method", rawToken(methodCallTool)}, idMember(numberID), params(padding))
		}, framing: framingChunked},
		{name: "id after a large params member, within the bytes read",
			body: idAfter(strings.Repeat(pad, MaxRequestBytes/2), numberID), framing: framingChunked, wantID: jsonOf(t, numberID)},
		{name: "number id ending at the last byte read",
			body: idLast(numberID), sizeOf: endAt(jsonOf(t, numberID), 0), framing: framingChunked},
		{name: "number id followed by one more byte read",
			body: idLast(numberID), sizeOf: endAt(jsonOf(t, numberID), 1), framing: framingChunked, wantID: jsonOf(t, numberID)},
		{name: "string id whose closing quote is the last byte read",
			body: idLast(stringID), sizeOf: endAt(jsonOf(t, stringID), 0), framing: framingChunked, wantID: jsonOf(t, stringID)},
		{name: "declared over the limit with Expect: nothing read", body: idFirst(numberID), framing: framingDeclared},
		{name: "declared over the limit with Expect among other tokens, in another case",
			body: idFirst(numberID), framing: framingDeclared, expect: "x-other, 100-CONTINUE"},
		{name: "declared over the limit without Expect: id in the prefix read",
			body: idFirst(numberID), framing: framingDeclaredNoExpect, wantID: jsonOf(t, numberID)},
		{name: "declared over the limit without Expect: id past the prefix read",
			body: idAfter(strings.Repeat(pad, idPrefixBytes), numberID), framing: framingDeclaredNoExpect},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sizeOf := tc.sizeOf
			if sizeOf == nil {
				sizeOf = farOver
			}
			call := padMessage(t, func(padLen int) []byte { return tc.body(strings.Repeat(pad, padLen)) }, sizeOf)
			if call.size <= MaxRequestBytes {
				t.Fatalf("the body is %d bytes, not over the limit %d", call.size, MaxRequestBytes)
			}
			body := &countingReader{r: call.body()}
			req := newPost(t, "http://"+LoopbackHost+"/", body, call.size, tc.framing)
			if tc.expect != "" {
				req.Header.Set("Expect", tc.expect)
			}
			rec := httptest.NewRecorder()
			CheckRequestSize(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Errorf("the wrapped handler ran for a %d-byte body", call.size)
			})).ServeHTTP(rec, req)

			mediaType, _, _ := mime.ParseMediaType(rec.Header().Get("Content-Type"))
			assertRefused(t, call.size, transportReply{status: rec.Code, contentType: mediaType, body: rec.Body.Bytes()}, tc.wantID)
			if limit := tc.framing.maxRead(); body.n > limit {
				t.Errorf("the check read %d bytes of a %d-byte body (%s), want at most %d", body.n, call.size, tc.framing, limit)
			}
		})
	}
}

// TestTransport_SDKClientSurfacesRefusalAndKeepsSession pins PRD CE-6 for a
// real go-sdk client on the SDK's default protocol revision: an oversized
// call fails with serve's JSON-RPC refusal, which the client matches to the
// call by its id and surfaces with the limit named, not as a bare transport
// failure, and the same session then serves an ordinary call.
func TestTransport_SDKClientSurfacesRefusalAndKeepsSession(t *testing.T) {
	rig := startTransportRig(t)
	session := rig.openSession(t, "", false)
	before := rig.rec.count()

	ctx, cancel := context.WithTimeout(context.Background(), transportWait)
	defer cancel()
	_, err := session.CallTool(ctx, paddedParams(MaxRequestBytes))
	if err == nil {
		t.Fatalf("an oversized call succeeded, want serve's refusal")
	}
	if !strings.Contains(err.Error(), RequestTooLargeText) {
		t.Fatalf("oversized call error %q does not carry the refusal text %q", err, RequestTooLargeText)
	}
	var wireErr *jsonrpc.Error
	if !errors.As(err, &wireErr) || wireErr.Code != jsonrpc.CodeInvalidRequest || wireErr.Message != RequestTooLargeText {
		t.Fatalf("oversized call error %q is not serve's JSON-RPC error (code %d, message %q)", err, jsonrpc.CodeInvalidRequest, RequestTooLargeText)
	}
	if got := rig.rec.count(); got != before {
		t.Fatalf("the refused call wrote %d invocation-log row(s), want none", got-before)
	}

	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: StatusToolName})
	if err != nil {
		t.Fatalf("%s on the same session after the refusal: %v", StatusToolName, err)
	}
	if res.IsError {
		t.Fatalf("%s after the refusal answered with an error: %s", StatusToolName, textOfResult(res))
	}
}

// TestTransport_CheckLeavesOtherTrafficAlone is the regression case: the
// size check changes nothing for a client session that initializes, calls a
// tool and closes (under the SDK's default revision and a legacy one; the
// legacy session's client also holds the standalone GET stream), nor for
// requests without a body.
func TestTransport_CheckLeavesOtherTrafficAlone(t *testing.T) {
	rig := startTransportRig(t)

	for _, revision := range []string{"", transportLegacyRevision} {
		session := rig.openSession(t, revision, true)
		ctx, cancel := context.WithTimeout(context.Background(), transportWait)
		res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: StatusToolName})
		cancel()
		if err != nil {
			t.Fatalf("revision %q: %s: %v", revision, StatusToolName, err)
		}
		if res.IsError {
			t.Fatalf("revision %q: %s answered with an error: %s", revision, StatusToolName, textOfResult(res))
		}
		if err := session.Close(); err != nil {
			t.Fatalf("revision %q: close the session: %v", revision, err)
		}
	}

	// No body: the standalone stream GET opens, and the closing DELETE
	// ends the session.
	session := rig.openSession(t, transportLegacyRevision, false)
	noBody := func(method, accept string) transportReply {
		ctx, cancel := context.WithTimeout(context.Background(), transportWait)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, method, rig.url, nil)
		if err != nil {
			t.Fatalf("build %s: %v", method, err)
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		req.Header.Set(headerSessionID, session.ID())
		req.Header.Set(headerProtocolVersion, session.InitializeResult().ProtocolVersion)
		resp, err := rig.client.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		// The GET stream stays open; the status and headers are the answer.
		resp.Body.Close()
		mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		return transportReply{status: resp.StatusCode, contentType: mediaType}
	}
	if got := noBody(http.MethodGet, mediaEventStream); got.status != http.StatusOK || got.contentType != mediaEventStream {
		t.Fatalf("standalone GET: status %d, content type %q, want %d and %q", got.status, got.contentType, http.StatusOK, mediaEventStream)
	}
	if got := noBody(http.MethodDelete, ""); got.status != http.StatusNoContent {
		t.Fatalf("closing DELETE: status %d, want %d", got.status, http.StatusNoContent)
	}
}
