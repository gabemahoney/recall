package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/mcp"
)

// rawToolResult keeps every payload field outside the SDK's typed decoder.
// In particular, CallToolResult.UnmarshalJSON in v1.8.0 turns numbers in
// structuredContent and metadata into float64. ResultBase supplies the SDK's
// private Result marker; our marshaler also preserves fields it doesn't know.
type rawToolResult struct {
	sdk.ResultBase
	fields      map[string]json.RawMessage
	metaChanged bool
}

func newRawToolResult(raw json.RawMessage) (*rawToolResult, error) {
	r := new(rawToolResult)
	if err := json.Unmarshal(raw, &r.fields); err != nil || r.fields == nil {
		return nil, errors.New("mcp-stdio: upstream tool result is not a JSON object")
	}
	if meta, ok := r.fields["_meta"]; ok {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(meta, &fields); err != nil {
			return nil, errors.New("mcp-stdio: upstream tool result has invalid metadata")
		}
		if fields != nil {
			r.Meta = make(sdk.Meta, len(fields))
			for key, value := range fields {
				r.Meta[key] = value
			}
		}
	}
	return r, nil
}

func (r *rawToolResult) SetMeta(meta map[string]any) {
	r.Meta = meta
	r.metaChanged = true
}

func (r *rawToolResult) MarshalJSON() ([]byte, error) {
	if r.metaChanged {
		meta, err := json.Marshal(r.Meta)
		if err != nil {
			return nil, err
		}
		r.fields["_meta"] = meta
	}
	return json.Marshal(r.fields)
}

func (r *rawToolResult) complete() {
	if _, present := r.fields["resultType"]; !present {
		r.fields["resultType"] = json.RawMessage(`"` + resultTypeComplete + `"`)
	}
}

// forwardedToolResult is owned only by the middleware/callTool goroutine.
// The separate capture below is shared with the SDK's HTTP reader and belongs
// to one attempt, including any SSE resumption of that same HTTP request.
type forwardedToolResult struct{ raw *rawToolResult }
type forwardedToolResultKey struct{}
type upstreamResultCaptureKey struct{}

type upstreamResultCapture struct {
	mu       sync.Mutex
	id       upstreamRequestID
	finished bool
	result   *rawToolResult
	err      error
	frame    []byte
	line     int // start of the current SSE line in frame
}

// finish releases the frame and result even if an SDK reader is still winding
// down after cancellation. Late reads cannot publish into this or a new attempt.
func (c *upstreamResultCapture) finish() (*rawToolResult, error) {
	if c == nil {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	result, err := c.result, c.err
	c.finished = true
	c.result, c.frame = nil, nil
	return result, err
}

// upstreamResultTransport only observes HTTP bytes. It neither replaces the
// SDK connection (which has a private session-update hook) nor sends requests.
type upstreamResultTransport struct{ base http.RoundTripper }

func (t upstreamResultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	capture, _ := req.Context().Value(upstreamResultCaptureKey{}).(*upstreamResultCapture)
	observe := false
	if capture != nil {
		switch req.Method {
		case http.MethodPost:
			id, err := toolCallRequestID(req)
			if err != nil {
				return nil, err
			}
			if id.IsValid() {
				capture.mu.Lock()
				capture.id = id
				capture.mu.Unlock()
				observe = true
			}
		case http.MethodGet:
			// The SDK resumes an interrupted call's SSE stream with the
			// original call context. Its standalone listener has no capture.
			observe = req.Header.Get("Last-Event-ID") != ""
		}
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil || !observe || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp, err
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || (mediaType != "application/json" && mediaType != "text/event-stream") {
		// The SDK diagnoses unsupported content types itself.
		return resp, nil
	}
	capture.mu.Lock()
	capture.frame, capture.line = nil, 0
	// A resumed stream is still the same call. Its successful reply can
	// supersede a read failure on the earlier HTTP body; the SDK decides
	// whether resumption is allowed after a transport/protocol failure.
	capture.err = nil
	capture.mu.Unlock()
	resp.Body = &upstreamResultBody{ReadCloser: resp.Body, capture: capture, sse: mediaType == "text/event-stream"}
	return resp, nil
}

// The SDK builds each POST from a bytes.Reader, so GetBody reads the same bytes
// without consuming or replacing its request body. Headers (including the
// principal) and tool arguments are never retained in the capture.
func toolCallRequestID(req *http.Request) (upstreamRequestID, error) {
	if req.GetBody == nil {
		return upstreamRequestID{}, errors.New("mcp-stdio: cannot inspect upstream request ID")
	}
	body, err := req.GetBody()
	if err != nil {
		return upstreamRequestID{}, errors.New("mcp-stdio: cannot read upstream request ID")
	}
	raw, readErr := io.ReadAll(io.LimitReader(body, mcp.MaxRequestBytes+1))
	closeErr := body.Close()
	if readErr != nil || closeErr != nil || len(raw) > mcp.MaxRequestBytes {
		return upstreamRequestID{}, errors.New("mcp-stdio: cannot read upstream request ID")
	}
	var request struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(raw, &request); err != nil {
		return upstreamRequestID{}, errors.New("mcp-stdio: cannot decode upstream request ID")
	}
	if request.Method != "tools/call" {
		return upstreamRequestID{}, nil
	}
	return rawRequestID(request.ID)
}

// Keep integer IDs exact too; the SDK's public MakeID accepts only float64
// numbers. The discriminator keeps the string "1" distinct from the number 1.
type upstreamRequestID struct {
	value  string
	quoted bool
}

func (id upstreamRequestID) IsValid() bool { return id.quoted || id.value != "" }

func rawRequestID(raw json.RawMessage) (upstreamRequestID, error) {
	if len(raw) != 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return upstreamRequestID{value: s, quoted: true}, nil
		}
	} else if n, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
		return upstreamRequestID{value: strconv.FormatInt(n, 10)}, nil
	}
	return upstreamRequestID{}, errors.New("mcp-stdio: invalid upstream response ID")
}

type upstreamResultBody struct {
	io.ReadCloser
	capture *upstreamResultCapture
	sse     bool
}

func (b *upstreamResultBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	// Publish the capture before the SDK sees the terminating bytes. No
	// parser goroutine, read-ahead, or wait for a live SSE stream's EOF.
	b.capture.observe(p[:n], err, b.sse)
	return n, err
}

func (c *upstreamResultCapture) fail(message string) {
	c.err = errors.New(message)
	c.result, c.frame = nil, nil
}

func (c *upstreamResultCapture) observe(p []byte, readErr error, sse bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.finished || c.err != nil || c.result != nil {
		return
	}
	// A read may complete an SSE event and return an error together. Like
	// the SDK's buffered scanner, publish that event before handling the
	// error. JSON still needs a successful whole-body read before decoding.
	for len(p) > 0 {
		n := len(p)
		if sse {
			if end := bytes.IndexByte(p, '\n'); end >= 0 {
				n = end + 1
			}
		}
		if n > mcp.MaxResponseEventBytes-len(c.frame) {
			c.fail("mcp-stdio: upstream tool result exceeds response event limit")
			return
		}
		c.frame = append(c.frame, p[:n]...)
		p = p[n:]
		if sse && c.frame[len(c.frame)-1] == '\n' {
			line := bytes.TrimRight(c.frame[c.line:], "\r\n")
			c.line = len(c.frame)
			if len(line) == 0 {
				c.event()
				c.frame, c.line = nil, 0
				if c.result != nil || c.err != nil {
					return
				}
			}
		}
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		c.fail("mcp-stdio: could not read upstream tool result")
		return
	}
	if errors.Is(readErr, io.EOF) {
		if sse {
			// Match the SDK's EOF handling of a final unterminated event.
			c.event()
		} else {
			c.message(c.frame)
		}
		c.frame, c.line = nil, 0
	}
}

// event observes the same line framing as go-sdk v1.8.0: LF/CRLF, comment
// lines, multiline data, and the last event name. Only message events carry
// JSON-RPC; a notification or a different response never becomes our result.
func (c *upstreamResultCapture) event() {
	var data []byte
	name := ""
	for lines := c.frame; len(lines) > 0; {
		line, rest, _ := bytes.Cut(lines, []byte{'\n'})
		lines = rest
		line = bytes.TrimRight(line, "\r")
		if len(line) == 0 {
			continue
		}
		key, value, found := bytes.Cut(line, []byte{':'})
		if !found {
			c.fail("mcp-stdio: malformed upstream SSE event")
			return
		}
		switch string(key) {
		case "event":
			name = string(bytes.TrimSpace(value))
		case "data":
			if data != nil {
				data = append(data, '\n')
			}
			data = append(data, bytes.TrimSpace(value)...)
		}
	}
	if len(data) != 0 && (name == "" || name == "message") {
		c.message(data)
	}
}

func (c *upstreamResultCapture) message(raw []byte) {
	var response struct {
		Version string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  json.RawMessage `json:"method"`
		Result  json.RawMessage `json:"result"`
		Error   json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(raw, &response); err != nil || response.Version != "2.0" {
		c.fail("mcp-stdio: malformed upstream JSON-RPC response")
		return
	}
	if response.Method != nil {
		return
	}
	id, err := rawRequestID(response.ID)
	if err != nil {
		c.fail("mcp-stdio: invalid upstream response ID")
		return
	}
	if id != c.id || response.Error != nil {
		return
	}
	c.result, c.err = newRawToolResult(response.Result)
}

// Only numeric conversion by the redundant typed decoder may be bypassed.
// Cancellation, JSON-RPC errors, and transport/protocol errors retain the
// existing callTool policy even if bytes were observed on the HTTP response.
func sdkNumberConversionError(err error) bool {
	var conversion *json.UnmarshalTypeError
	if !errors.As(err, &conversion) || conversion.Type == nil {
		return false
	}
	// The typed decoder also reads content.size and sampling input requests
	// into integers. Their representation limits must not reject raw results
	// either; classify numeric targets without depending on particular fields.
	switch conversion.Type.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Uintptr, reflect.Float32, reflect.Float64:
	default:
		return false
	}
	// The SDK's segmentio decoder quotes an input prefix in Value;
	// integer overflow and encoding/json use "number <token>" (possibly
	// followed by "overflows"). A prefix may truncate a long
	// number, so inspect its first byte, not ParseFloat of the prefix. The
	// captured response has already passed JSON syntax validation. A string,
	// object, or array supplied to a numeric field is still a protocol error.
	value := strings.TrimPrefix(conversion.Value, "number ")
	if strings.HasPrefix(value, `"`) {
		var unquoteErr error
		value, unquoteErr = strconv.Unquote(value)
		if unquoteErr != nil {
			return false
		}
	}
	return len(value) > 0 && (value[0] == '-' || value[0] >= '0' && value[0] <= '9')
}
