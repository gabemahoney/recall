package main

// Raw upstream capture framing, attempt isolation and SDK failure boundaries.
// Protocol-revision and integer-overflow coverage lives in mcpstdio_protocol_test.go.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type resultRoundTripper func(*http.Request) (*http.Response, error)

func (f resultRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type resultReadCloser struct {
	io.Reader
	close func() error
}

func (r resultReadCloser) Close() error { return r.close() }

// tapResult opens the production transport tap, including request-ID extraction.
func tapResult(t *testing.T, capture *upstreamResultCapture, contentType string, body io.ReadCloser) io.ReadCloser {
	t.Helper()
	const request = `{"jsonrpc":"2.0","id":9007199254740993,"method":"tools/call","params":{"name":"opaque","arguments":{}}}`
	ctx := context.WithValue(t.Context(), upstreamResultCaptureKey{}, capture)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid/mcp", strings.NewReader(request))
	if err != nil {
		t.Fatal(err)
	}
	tap := upstreamResultTransport{base: resultRoundTripper(func(r *http.Request) (*http.Response, error) {
		got, err := io.ReadAll(r.Body)
		if err != nil || string(got) != request {
			t.Errorf("request body changed: %q, %v", got, err)
		}
		if err := r.Body.Close(); err != nil {
			t.Error(err)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: body}, nil
	})}
	resp, err := tap.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.Body
}

func assertResultJSON(t *testing.T, result sdk.Result, want string) {
	t.Helper()
	if result == nil {
		t.Fatal("missing raw result")
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	decode := func(raw []byte) any {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var value any
		if err := d.Decode(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	if !reflect.DeepEqual(decode(raw), decode([]byte(want))) {
		t.Errorf("raw result changed:\n got %s\nwant %s", raw, want)
	}
}

func TestMCPStdio_ResultCaptureFraming(t *testing.T) {
	const result = `{"content":[],"structuredContent":{"n":9007199254740993},"extension":{"n":1e400}}`
	const response = `{"jsonrpc":"2.0","id":9007199254740993,"result":` + result + `}`
	// Adjacent integer IDs and the same digits as a string are distinct IDs.
	const ignored = "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{}}\r\n\r\n" +
		"data: {\"jsonrpc\":\"2.0\",\"id\":9007199254740992,\"result\":{}}\r\n\r\n" +
		"data: {\"jsonrpc\":\"2.0\",\"id\":\"9007199254740993\",\"result\":{}}\r\n\r\n" +
		"data: {\"jsonrpc\":\"2.0\",\"id\":9007199254740993,\"error\":{\"code\":-32602,\"message\":\"refused\"}}\r\n\r\n" +
		"event: other\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":9007199254740993,\"result\":{}}\r\n\r\n"
	for _, tc := range []struct{ name, contentType, wire string }{
		{"json", "application/json; charset=utf-8", response},
		{"sse", "text/event-stream", ignored + ": keepalive\r\nevent: message\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":9007199254740993,\r\ndata: \"result\":" + result + "}\r\n\r\n"},
		{"sse_final_event_at_eof", "text/event-stream", "data: " + response},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := new(upstreamResultCapture)
			closed := 0
			body := tapResult(t, capture, tc.contentType, resultReadCloser{
				Reader: iotest.DataErrReader(iotest.OneByteReader(strings.NewReader(tc.wire))),
				close:  func() error { closed++; return nil },
			})
			got, err := io.ReadAll(body)
			if closeErr := body.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil || string(got) != tc.wire || closed != 1 {
				t.Fatalf("body changed: bytes equal %v, read %v, closes %d", string(got) == tc.wire, err, closed)
			}
			raw, err := capture.finish()
			if err != nil {
				t.Fatal(err)
			}
			assertResultJSON(t, raw, result)
			if again, err := capture.finish(); again != nil || err != nil {
				t.Fatalf("completed capture reused: %v, %v", again, err)
			}
		})
	}
}

func TestMCPStdio_ResultCaptureRejectsFrames(t *testing.T) {
	const prefix = `{"jsonrpc":"2.0","id":9007199254740993,`
	for _, tc := range []struct {
		name, contentType, wire string
		wantError               bool
	}{
		{"notification", "application/json", `{"jsonrpc":"2.0","method":"notifications/progress","params":{}}`, false},
		{"other_id", "application/json", `{"jsonrpc":"2.0","id":9007199254740992,"result":{}}`, false},
		{"rpc_error", "application/json", prefix + `"error":{"code":-32602,"message":"refused"}}`, false},
		{"incomplete_json", "application/json", prefix, true},
		{"invalid_json", "application/json", prefix + `"result":{oops}}`, true},
		{"null_result", "application/json", prefix + `"result":null}`, true},
		{"array_result", "application/json", prefix + `"result":[]}`, true},
		{"invalid_metadata", "application/json", prefix + `"result":{"_meta":[]}}`, true},
		{"invalid_sse_line", "text/event-stream", "not-an-sse-field\n\n", true},
		{"incomplete_sse_json", "text/event-stream", "data: " + prefix, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := new(upstreamResultCapture)
			body := tapResult(t, capture, tc.contentType, io.NopCloser(strings.NewReader(tc.wire)))
			got, readErr := io.ReadAll(body)
			if err := body.Close(); err != nil {
				t.Fatal(err)
			}
			if readErr != nil || string(got) != tc.wire {
				t.Fatalf("tap altered rejected stream: %q, %v", got, readErr)
			}
			raw, err := capture.finish()
			if raw != nil || (err != nil) != tc.wantError {
				t.Fatalf("capture = %v, %v; want no result, error=%v", raw, err, tc.wantError)
			}
		})
	}
}

// paddingReader supplies a long frame without allocating a second copy of it.
type resultPaddingReader struct{}

func (resultPaddingReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

func TestMCPStdio_ResultCaptureEventLimit(t *testing.T) {
	capture := new(upstreamResultCapture)
	const success = "\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":9007199254740993,\"result\":{}}\n\n"
	reader := io.MultiReader(strings.NewReader(":"), io.LimitReader(resultPaddingReader{}, mcp.MaxResponseEventBytes), strings.NewReader(success))
	body := tapResult(t, capture, "text/event-stream", io.NopCloser(reader))
	n, err := io.Copy(io.Discard, body)
	if closeErr := body.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if want := int64(1 + mcp.MaxResponseEventBytes + len(success)); err != nil || n != want {
		t.Fatalf("oversized stream delivery = %d, %v; want %d unchanged bytes", n, err, want)
	}
	if raw, err := capture.finish(); raw != nil || err == nil || !strings.Contains(err.Error(), "response event limit") {
		t.Fatalf("oversized frame accepted: %v, %v", raw, err)
	}
}

func TestMCPStdio_ResultCaptureReadCloseAndLateReads(t *testing.T) {
	const response = `{"jsonrpc":"2.0","id":9007199254740993,"result":{"content":[],"extension":1e400}}`
	t.Run("read_and_close_errors", func(t *testing.T) {
		readFailure, closeFailure := errors.New("injected read failure"), errors.New("injected close failure")
		capture := new(upstreamResultCapture)
		closes := 0
		body := tapResult(t, capture, "application/json", resultReadCloser{
			Reader: iotest.DataErrReader(io.MultiReader(strings.NewReader(response), iotest.ErrReader(readFailure))),
			close:  func() error { closes++; return closeFailure },
		})
		got, err := io.ReadAll(body)
		if string(got) != response || !errors.Is(err, readFailure) {
			t.Fatalf("Read changed bytes/error: %q, %v", got, err)
		}
		if err := body.Close(); !errors.Is(err, closeFailure) || closes != 1 {
			t.Fatalf("Close not forwarded: %v, calls %d", err, closes)
		}
		if raw, err := capture.finish(); raw != nil || err == nil {
			t.Fatalf("read failure accepted: %v, %v", raw, err)
		}
	})
	t.Run("finished_attempt_ignores_late_bytes", func(t *testing.T) {
		old := new(upstreamResultCapture)
		body := tapResult(t, old, "application/json", io.NopCloser(strings.NewReader(response)))
		prefix := make([]byte, len(response)/2)
		if _, err := io.ReadFull(body, prefix); err != nil {
			t.Fatal(err)
		}
		if raw, err := old.finish(); raw != nil || err != nil {
			t.Fatalf("unfinished response supplied a result: %v, %v", raw, err)
		}
		// Even reuse of an ID after reconnect must not reuse an old result.
		next := new(upstreamResultCapture)
		nextBody := tapResult(t, next, "application/json", io.NopCloser(strings.NewReader(strings.Replace(response, "1e400", "9007199254740993", 1))))
		if _, err := io.Copy(io.Discard, body); err != nil {
			t.Fatal(err)
		}
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		if raw, err := old.finish(); raw != nil || err != nil {
			t.Fatalf("late read republished a finished result: %v, %v", raw, err)
		}
		if _, err := io.Copy(io.Discard, nextBody); err != nil {
			t.Fatal(err)
		}
		if err := nextBody.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := next.finish()
		if err != nil {
			t.Fatal(err)
		}
		assertResultJSON(t, raw, `{"content":[],"extension":9007199254740993}`)
	})
	t.Run("incomplete_sse_with_read_error", func(t *testing.T) {
		// A complete JSON value without the SSE event terminator is not a
		// completed event when the stream ends with a non-EOF error.
		wire := "data: " + response
		capture := new(upstreamResultCapture)
		body := tapResult(t, capture, "text/event-stream", io.NopCloser(
			iotest.DataErrReader(io.MultiReader(strings.NewReader(wire), iotest.ErrReader(io.ErrUnexpectedEOF))),
		))
		got, err := io.ReadAll(body)
		if closeErr := body.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		if string(got) != wire || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("Read changed bytes/error: %q, %v", got, err)
		}
		if raw, err := capture.finish(); raw != nil || err == nil {
			t.Fatalf("incomplete SSE event accepted: %v, %v", raw, err)
		}
	})
}

// resultUpstream reuses the resident's SDK session handling. The callback owns
// only synthetic tool responses and resumed streams; production owns dial/retry.
func resultUpstream(t *testing.T, respond func(http.ResponseWriter, *http.Request, *jsonrpc.Request)) *upstream {
	t.Helper()
	resident := startFakeResident(t)
	resident.up()
	resident.mu.Lock()
	original := resident.handler
	resident.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request *jsonrpc.Request
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			message, err := jsonrpc.DecodeMessage(body)
			if err != nil {
				t.Error(err)
				return
			}
			request, _ = message.(*jsonrpc.Request)
		}
		if request != nil && request.Method == "tools/call" || r.Method == http.MethodGet && r.Header.Get("Last-Event-ID") != "" {
			respond(w, r, request)
			return
		}
		original.ServeHTTP(w, r)
	})
	resident.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	up := newUpstream(ctx, loopbackMCPEndpoint(resident.port), "", io.Discard)
	t.Cleanup(func() { cancel(); up.stop() })
	waitBridge(t, "upstream session attachment", func() bool { return up.acquire(ctx) != nil })
	return up
}

func resultFrame(t *testing.T, id jsonrpc.ID, result string) string {
	t.Helper()
	raw, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: id, Result: json.RawMessage(result)})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func writeResultStream(t *testing.T, w http.ResponseWriter, contentType, wire string) {
	t.Helper()
	w.Header().Set("Content-Type", contentType)
	if _, err := io.WriteString(w, wire); err != nil {
		t.Error(err)
	}
	if contentType == "text/event-stream" {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	}
}

func waitResultSignal[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(time.Minute):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

// Serial: each case restores the default transport after its upstream stops.
// The SDK dispatches a completed event before observing a terminal read error.
func TestMCPStdio_ResultCaptureSSETailError(t *testing.T) {
	const payload = `{"content":[{"type":"text","text":"completed"}],"structuredContent":{"n":9007199254740993}}`
	for _, timing := range []string{"same_read", "next_read"} {
		t.Run(timing, func(t *testing.T) {
			base := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = base })
			http.DefaultTransport = resultRoundTripper(func(r *http.Request) (*http.Response, error) {
				resp, err := base.RoundTrip(r)
				if err != nil || r.Method != http.MethodPost || resp.Header.Get("Content-Type") != "text/event-stream" {
					return resp, err
				}
				wire, readErr := io.ReadAll(resp.Body)
				closeErr := resp.Body.Close()
				if readErr != nil {
					return nil, readErr
				}
				if closeErr != nil {
					return nil, closeErr
				}
				reader := io.MultiReader(bytes.NewReader(wire), iotest.ErrReader(io.ErrUnexpectedEOF))
				if timing == "same_read" {
					reader = iotest.DataErrReader(reader)
				}
				resp.Body = io.NopCloser(reader)
				return resp, nil
			})
			var calls atomic.Int64
			up := resultUpstream(t, func(w http.ResponseWriter, r *http.Request, req *jsonrpc.Request) {
				if req == nil {
					t.Error("unexpected SSE resumption")
					http.Error(w, "unexpected resumption", http.StatusBadRequest)
					return
				}
				calls.Add(1)
				writeResultStream(t, w, "text/event-stream", "data: "+resultFrame(t, req.ID, payload)+"\n\n")
			})
			for _, mode := range []string{"direct", "forwarded"} {
				t.Run(mode, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
					defer cancel()
					forwarded := new(forwardedToolResult)
					if mode == "forwarded" {
						ctx = context.WithValue(ctx, forwardedToolResultKey{}, forwarded)
					}
					before := calls.Load()
					result, err := up.callTool(ctx, "opaque", json.RawMessage(`{}`))
					if got := calls.Load() - before; got != 1 {
						t.Errorf("upstream executions = %d; want 1", got)
					}
					if err != nil || result == nil || result.IsError || resultText(result) != "completed" {
						t.Fatalf("completed SSE event rejected: result=%v, err=%v", result, err)
					}
					if mode == "forwarded" {
						assertResultJSON(t, forwarded.raw, payload)
					}
				})
			}
		})
	}
}

func TestMCPStdio_ResultCaptureConcurrentCalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	arrived := make(chan jsonrpc.ID, 2)
	release := []chan struct{}{make(chan struct{}), make(chan struct{})}
	var workers sync.WaitGroup
	// Cancellation also releases the HTTP handlers on every failure path.
	var calls atomic.Int64
	up := resultUpstream(t, func(w http.ResponseWriter, r *http.Request, req *jsonrpc.Request) {
		if req == nil {
			t.Error("unexpected SSE resumption for JSON response")
			http.Error(w, "unexpected resumption", http.StatusBadRequest)
			return
		}
		i := int(calls.Add(1)) - 1
		if i >= len(release) {
			t.Error("unexpected additional upstream call")
			return
		}
		arrived <- req.ID
		select {
		case <-release[i]:
		case <-ctx.Done():
			return
		}
		writeResultStream(t, w, "application/json", resultFrame(t, req.ID, fmt.Sprintf(`{"content":[],"value":900719925474099%d}`, i+2)))
	})
	type answer struct {
		raw *rawToolResult
		err error
	}
	start := func() <-chan answer {
		done := make(chan answer, 1)
		workers.Go(func() {
			forwarded := new(forwardedToolResult)
			_, err := up.callTool(context.WithValue(ctx, forwardedToolResultKey{}, forwarded), "opaque", json.RawMessage(`{}`))
			done <- answer{forwarded.raw, err}
		})
		return done
	}
	defer func() { cancel(); workers.Wait() }()
	first := start()
	firstID := waitResultSignal(t, arrived, "first upstream request")
	second := start()
	secondID := waitResultSignal(t, arrived, "overlapping upstream request")
	if firstID == secondID {
		t.Fatal("overlapping requests reused an ID")
	}
	close(release[1])
	b := waitResultSignal(t, second, "second call to finish before the first")
	close(release[0])
	a := waitResultSignal(t, first, "first call")
	if a.err != nil || b.err != nil {
		t.Fatalf("concurrent calls: %v, %v", a.err, b.err)
	}
	assertResultJSON(t, a.raw, `{"content":[],"value":9007199254740992}`)
	assertResultJSON(t, b.raw, `{"content":[],"value":9007199254740993}`)
	if calls.Load() != 2 {
		t.Fatalf("upstream calls = %d; want 2", calls.Load())
	}
}

func TestMCPStdio_ResultCaptureResumedFloatOverflow(t *testing.T) {
	const payload = `{"content":[],"structuredContent":{"overflow":1e400},"_meta":{"nested":{"n":9007199254740993}}}`
	// Establish that this fixture actually reaches the redundant SDK decoder's
	// numeric failure, rather than merely exercising ordinary raw forwarding.
	var typed sdk.CallToolResult
	var conversion *json.UnmarshalTypeError
	if err := json.Unmarshal([]byte(payload), &typed); !errors.As(err, &conversion) || conversion.Type == nil || conversion.Type.Kind() != reflect.Float64 {
		t.Fatalf("fixture did not cause SDK float conversion failure: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	tail, handlerDone := make(chan struct{}), make(chan struct{})
	defer close(tail)
	var calls, resumes atomic.Int64
	savedID := make(chan jsonrpc.ID, 1)
	up := resultUpstream(t, func(w http.ResponseWriter, r *http.Request, req *jsonrpc.Request) {
		if r.Method == http.MethodPost {
			if calls.Add(1) != 1 {
				t.Error("numeric conversion failure retried the tool")
				http.Error(w, "unexpected retry", http.StatusBadRequest)
				return
			}
			savedID <- req.ID
			// A priming event permits SDK resumption. The incomplete next
			// frame plus short body must be discarded by the resumed capture.
			wire := "id: captured-call\nretry: 1\n\ndata: {\"jsonrpc\":"
			w.Header().Set("Content-Length", strconv.Itoa(len(wire)+1))
			writeResultStream(t, w, "text/event-stream", wire)
			return
		}
		if resumes.Add(1) != 1 {
			t.Error("unexpected extra SSE resumption")
			http.Error(w, "unexpected resumption", http.StatusBadRequest)
			return
		}
		defer close(handlerDone)
		if got := r.Header.Get("Last-Event-ID"); got != "captured-call" {
			t.Errorf("Last-Event-ID = %q", got)
		}
		var id jsonrpc.ID
		select {
		case id = <-savedID:
		case <-ctx.Done():
			return
		}
		writeResultStream(t, w, "text/event-stream", "data: "+resultFrame(t, id, payload)+"\n\n")
		select {
		case <-tail:
		case <-ctx.Done():
		}
	})
	forwarded := new(forwardedToolResult)
	_, err := up.callTool(context.WithValue(ctx, forwardedToolResultKey{}, forwarded), "opaque", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	assertResultJSON(t, forwarded.raw, payload)
	select {
	case <-handlerDone:
		t.Fatal("stream ended before call completion; no open-tail proof")
	default:
	}
	if calls.Load() != 1 || resumes.Load() != 1 {
		t.Fatalf("upstream POSTs=%d resumed GETs=%d; want exactly one each", calls.Load(), resumes.Load())
	}
	cancel()
	waitResultSignal(t, handlerDone, "resumed stream handler shutdown")
}

func TestMCPStdio_ResultCaptureFailuresDoNotForward(t *testing.T) {
	const valid = `{"content":[],"structuredContent":{"n":9007199254740993}}`
	for _, failure := range []string{"rpc_error", "wrong_numeric_type", "truncated_body"} {
		t.Run(failure, func(t *testing.T) {
			var calls atomic.Int64
			up := resultUpstream(t, func(w http.ResponseWriter, r *http.Request, req *jsonrpc.Request) {
				if req == nil {
					t.Error("unexpected SSE resumption for JSON response")
					http.Error(w, "unexpected resumption", http.StatusBadRequest)
					return
				}
				n := calls.Add(1)
				wire := resultFrame(t, req.ID, valid)
				if n > 1 {
					switch failure {
					case "rpc_error":
						raw, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: req.ID, Error: &jsonrpc.Error{Code: -32602, Message: "refused"}})
						if err != nil {
							t.Error(err)
							return
						}
						wire = string(raw)
					case "wrong_numeric_type":
						wire = resultFrame(t, req.ID, `{"content":[{"type":"text","text":"opaque","annotations":{"priority":"1e400"}}]}`)
					case "truncated_body":
						w.Header().Set("Content-Length", strconv.Itoa(len(wire)+1))
					}
				}
				writeResultStream(t, w, "application/json", wire)
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			first := new(forwardedToolResult)
			if _, err := up.callTool(context.WithValue(ctx, forwardedToolResultKey{}, first), "opaque", json.RawMessage(`{}`)); err != nil {
				t.Fatal(err)
			}
			assertResultJSON(t, first.raw, valid)
			next := new(forwardedToolResult)
			result, err := up.callTool(context.WithValue(ctx, forwardedToolResultKey{}, next), "opaque", json.RawMessage(`{}`))
			if next.raw != nil {
				t.Fatal("failure forwarded a captured or stale success")
			}
			wantCalls := int64(2) // initial success, then one rejected call
			switch failure {
			case "rpc_error":
				var rpc *jsonrpc.Error
				if !errors.As(err, &rpc) || rpc.Code != -32602 || rpc.Message != "refused" || result != nil {
					t.Fatalf("served error changed: %v, %v", result, err)
				}
			default:
				wantCalls = 3 // initial success, failed call and exactly one retry
				if err != nil || result == nil || !result.IsError || !strings.HasPrefix(resultText(result), upstreamUnavailableText) {
					t.Fatalf("failure contract changed: %v, %v", result, err)
				}
			}
			if calls.Load() != wantCalls {
				t.Fatalf("upstream calls = %d; want %d", calls.Load(), wantCalls)
			}
		})
	}
}

// Serial: this test replaces the default HTTP transport and restores it after
// the upstream shuts down. JSON body Close runs after capture but before SDK
// delivery, so cancellation deterministically races with a captured success.
func TestMCPStdio_ResultCaptureCancellationWins(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	base := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = base })
	closed := make(chan bool, 1)
	http.DefaultTransport = resultRoundTripper(func(r *http.Request) (*http.Response, error) {
		resp, err := base.RoundTrip(r)
		capture, _ := r.Context().Value(upstreamResultCaptureKey{}).(*upstreamResultCapture)
		if err == nil && capture != nil && r.Method == http.MethodPost {
			body := resp.Body
			resp.Body = resultReadCloser{Reader: body, close: func() error {
				capture.mu.Lock()
				hasResult := capture.result != nil
				capture.mu.Unlock()
				cancel()
				closed <- hasResult
				return body.Close()
			}}
		}
		return resp, err
	})
	var calls atomic.Int64
	up := resultUpstream(t, func(w http.ResponseWriter, r *http.Request, req *jsonrpc.Request) {
		if req == nil {
			t.Error("unexpected SSE resumption for JSON response")
			http.Error(w, "unexpected resumption", http.StatusBadRequest)
			return
		}
		calls.Add(1)
		writeResultStream(t, w, "application/json", resultFrame(t, req.ID, `{"content":[],"structuredContent":{"n":1e400}}`))
	})
	forwarded := new(forwardedToolResult)
	result, err := up.callTool(context.WithValue(ctx, forwardedToolResultKey{}, forwarded), "opaque", json.RawMessage(`{}`))
	if !errors.Is(err, context.Canceled) || result != nil || forwarded.raw != nil {
		t.Fatalf("cancellation accepted a captured success: %v, %v, %v", result, forwarded.raw, err)
	}
	if !waitResultSignal(t, closed, "body Close after raw capture") {
		t.Fatal("cancellation did not exercise an already captured result")
	}
	if calls.Load() != 1 {
		t.Fatalf("cancelled call executed %d times; want 1", calls.Load())
	}
}
