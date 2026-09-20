package rest

// Route registration for the loopback-only REST surface (SR-7.1,
// SR-7.2, E10 Task 3 subtask a9). Two routes land here:
//
//   - POST /v1/query    — thin binding over core.QueryPage; the
//                          response body IS the JSON encoding of the
//                          shared *core.Page envelope (SR-5.5 single
//                          serialization source), byte-identical to
//                          the CLI's --json output.
//   - POST /v1/annotate — thin binding over core.Annotate; the
//                          response body IS the JSON encoding of the
//                          verbatim core.AnnotateResult.
//
// Non-POST methods on either route are rejected with 405 + a JSON
// error body (never an empty body) so a stray GET during a probe or
// browser navigation sees the same wire contract as a validation
// failure. The Allow header names POST per RFC 7231 §6.5.5.
//
// Everything the mux handles here goes through methodPOST(), which
// short-circuits before decode so the handler layer never sees a
// non-POST request.
//
// # Import discipline
//
// This file imports only net/http + the local package. The routes it
// wires reach the store exclusively through the Deps closures the
// resident-process assembler (cmd/recall/serve.go::buildRESTDeps)
// builds; internal/rest imports zero of internal/store /
// internal/worker / internal/embed / internal/llm — see the file
// header on server.go for the audit rule.

import (
	"encoding/json"
	"net/http"
)

// Route paths. Exported so tests can assert against the same constants
// the registration uses; both routes live under /v1/ so a future major
// binding revision can coexist under /v2/ without breaking clients.
const (
	QueryPath    = "/v1/query"
	AnnotatePath = "/v1/annotate"
	StatusPath   = "/v1/status"
)

// registerRoutes attaches the query, annotate, and status handlers to
// mux. The two data-touching routes sit behind the POST-only guard;
// GET /v1/status uses methodGET so a stray POST (or a browser probe)
// gets the same 405-with-JSON body as the other routes see on a wrong
// verb. Called exactly once per Server, at Start.
func registerRoutes(mux *http.ServeMux, deps Deps) {
	mux.Handle(QueryPath, methodPOST(newQueryHandler(deps.Query)))
	mux.Handle(AnnotatePath, methodPOST(newAnnotateHandler(deps.Annotate)))
	mux.Handle(StatusPath, methodGET(newStatusHandler(deps.Status)))
}

// methodPOST wraps h so that any non-POST request returns 405 with a
// JSON error body naming the constraint. Allow: POST is set per RFC
// 7231 §6.5.5 so clients (and log-forensics tools) see the surface's
// method contract without having to consult docs.
func methodPOST(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed,
				"method not allowed; use POST")
			return
		}
		h.ServeHTTP(w, r)
	})
}

// methodGET is the read-only sibling of methodPOST for /v1/status. A
// non-GET verb gets 405 with Allow: GET so a stray POST from a probe
// or a curl-with-wrong-verb shows the operator the correct method
// without having to consult docs.
func methodGET(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSONError(w, http.StatusMethodNotAllowed,
				"method not allowed; use GET")
			return
		}
		h.ServeHTTP(w, r)
	})
}

// writeJSONError writes the shared error envelope. Every non-2xx
// response on this surface uses the same {"error": "..."} shape so a
// caller can decode failures with one struct regardless of which
// route it hit.
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// Encoding a two-field literal map yields deterministic key order
	// with a single field, so a manual buffer is unneeded here.
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// writeJSONRefusal writes the SR-8 query-refusal body: the byte-identical
// reason under "error" plus, when present, the SR-2.3 request id under a
// "request_id" SIBLING key in the same object. An empty id omits the
// sibling key entirely so the body stays byte-identical to the
// pre-feature refusal shape. The struct's json tags fix key order
// (error before request_id) and omitempty drops the id when empty — no
// manual buffer needed.
func writeJSONRefusal(w http.ResponseWriter, status int, reason, requestID string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error     string `json:"error"`
		RequestID string `json:"request_id,omitempty"`
	}{Error: reason, RequestID: requestID})
}
