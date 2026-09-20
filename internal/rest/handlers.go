package rest

// Handlers for POST /v1/query and POST /v1/annotate (SR-7.1, SR-7.2,
// E10 Task 3 subtask un). These are thin bindings over
// core.QueryPage and core.Annotate: decode JSON, mirror the CLI's
// surface validation (cursor-exclusivity, k / max_total / half-life
// bounds, RFC3339 timestamps, filter-entry key sanity, annotate
// discriminator + entries), call the injected closure, encode the
// shared core result verbatim (SR-5.5 single serialization source).
//
// # Error contract
//
//   - Malformed JSON (bad syntax, wrong type, EOF, unknown field via
//     DisallowUnknownFields) → 400 {"error": "..."}.
//   - Surface validation failures (cursor + fresh-parameter conflict
//     listing offenders; k <=0 or > MaxK; max_total <= 0;
//     half_life_days not positive-finite; bad RFC3339; empty filter
//     key; bad mode via core.UnknownModeError; cursor decode via
//     core.CursorError; annotate discriminator; empty tags+entries
//     via core.EmptyAnnotateError; invalid tag/key via
//     core.InvalidAnnotationInputError; item-not-found via
//     ErrItemNotFound-family) → 400 {"error": "..."}.
//   - Anything else from the core (store I/O, embedder outage, RNG
//     failure) → 500 {"error": "..."}.
//
// All responses set Content-Type: application/json. There is no
// authentication of any kind on this surface — the PRD forbids it
// in v1, and the loopback-only bind (see server.go) is the sole
// perimeter control.
//
// # Duplication with internal/mcp
//
// The validation and reshaping here mirror internal/mcp/server.go's
// arg validators closely. The two are the same surface constraints
// expressed in two different transports, and the E10 charter
// explicitly allows light duplication between them rather than
// pulling a shared helper into internal/core (which would drag
// surface-shaped strings into the core) or a new sibling package
// (which would exist to hold two functions).

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// InProcessQueryHandler returns the same http.Handler wired behind
// POST /v1/query, exposed for in-process invocation by testkit's
// SR-10.4 error_case runner (queryrunner.go). The runner dispatches
// hand-crafted JSON bodies against httptest.NewRecorder + this
// handler to prove the REST-tier runtime rejection contract
// (half_life_days, k, max_total) fires without spinning up a real
// listener. All validation semantics — including the CLI-parity
// wording of the error message — are inherited from newQueryHandler.
//
// Not for production; the only in-tree caller is testkit.
func InProcessQueryHandler(fn QueryFunc) http.Handler {
	return newQueryHandler(fn)
}

// newQueryHandler binds fn behind POST /v1/query. The handler assumes
// the method has already been checked by methodPOST().
func newQueryHandler(fn QueryFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req queryRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeJSONError(w, http.StatusBadRequest,
				"query: invalid JSON body: "+err.Error())
			return
		}

		// --cursor exclusivity (SR-5.4). Same field-name list as the
		// CLI's cursorConflictFlags and MCP's handleQuery — naming
		// the offender lets the caller drop exactly the wrong field
		// rather than reconstruct the prior fresh-query from memory.
		if req.Cursor != "" {
			var offenders []string
			if req.Text != "" {
				offenders = append(offenders, "text")
			}
			if req.Mode != "" {
				offenders = append(offenders, "mode")
			}
			if req.Source != "" {
				offenders = append(offenders, "source")
			}
			if req.Scope != "" {
				offenders = append(offenders, "scope")
			}
			if req.Author != "" {
				offenders = append(offenders, "author")
			}
			if req.After != "" {
				offenders = append(offenders, "after")
			}
			if req.Before != "" {
				offenders = append(offenders, "before")
			}
			if len(req.Filters) > 0 {
				offenders = append(offenders, "filters")
			}
			if req.K != nil {
				offenders = append(offenders, "k")
			}
			if req.MaxTotal != nil {
				offenders = append(offenders, "max_total")
			}
			if req.HalfLifeDays != nil {
				offenders = append(offenders, "half_life_days")
			}
			if req.Intent != "" {
				offenders = append(offenders, "intent")
			}
			if len(offenders) > 0 {
				writeJSONError(w, http.StatusBadRequest, fmt.Sprintf(
					"query: cursor is exclusive with fresh-query parameters; remove: %s",
					strings.Join(offenders, ", ")))
				return
			}
		}

		// Numeric-surface validation (SR-5.1 / SR-5.3). Mirrors CLI
		// rejects: an explicit non-positive value is a surface error;
		// absence delegates to the core's default.
		kHasValue := req.K != nil
		kVal := 0
		if kHasValue {
			kVal = *req.K
			if kVal <= 0 {
				writeJSONError(w, http.StatusBadRequest,
					fmt.Sprintf("query: k must be >= 1 (got %d)", kVal))
				return
			}
			if kVal > core.MaxK {
				writeJSONError(w, http.StatusBadRequest,
					fmt.Sprintf("query: k must be <= %d (got %d)", core.MaxK, kVal))
				return
			}
		}
		maxTotal := 0
		if req.MaxTotal != nil {
			maxTotal = *req.MaxTotal
			if maxTotal <= 0 {
				writeJSONError(w, http.StatusBadRequest,
					fmt.Sprintf("query: max_total must be >= 1 (got %d)", maxTotal))
				return
			}
		}
		halfLifeDays := 0.0
		if req.HalfLifeDays != nil {
			halfLifeDays = *req.HalfLifeDays
			switch {
			case math.IsNaN(halfLifeDays):
				writeJSONError(w, http.StatusBadRequest,
					"query: half_life_days must be a positive finite number (got NaN)")
				return
			case math.IsInf(halfLifeDays, 0):
				writeJSONError(w, http.StatusBadRequest,
					fmt.Sprintf("query: half_life_days must be a positive finite number (got %v)",
						halfLifeDays))
				return
			case halfLifeDays <= 0:
				writeJSONError(w, http.StatusBadRequest,
					fmt.Sprintf("query: half_life_days must be > 0 (got %v)", halfLifeDays))
				return
			}
		}

		afterT, err := parseRFC3339("after", req.After)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "query: "+err.Error())
			return
		}
		beforeT, err := parseRFC3339("before", req.Before)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "query: "+err.Error())
			return
		}

		pairs, perr := buildKVPairs(req.Filters)
		if perr != nil {
			writeJSONError(w, http.StatusBadRequest, "query: "+perr.Error())
			return
		}

		filter, ferr := core.NewFilter(core.FilterSpec{
			Source: req.Source,
			Scope:  req.Scope,
			Author: req.Author,
			After:  afterT,
			Before: beforeT,
			Pairs:  pairs,
		})
		if ferr != nil {
			writeJSONError(w, http.StatusBadRequest, "query: "+ferr.Error())
			return
		}

		page, qerr := fn(r.Context(), core.PageRequest{
			Filter:       filter,
			K:            kVal,
			KHasValue:    kHasValue,
			Text:         req.Text,
			Mode:         coretype.RetrievalMode(req.Mode),
			MaxTotal:     maxTotal,
			Cursor:       req.Cursor,
			HalfLifeDays: halfLifeDays,
			// Forwarded raw — trim and empty⇒NULL are the core's job.
			Intent: req.Intent,
		})
		if qerr != nil {
			// SR-8 query-refusal (SR-2.3): 503 with the byte-identical
			// reason plus a request_id SIBLING key next to "error" in the
			// same JSON object — the id is never embedded in the reason.
			// Empty id (refused continuation of a pre-feature cursor) →
			// sibling key omitted, body byte-identical to today. Detected
			// here so the typed error (carrying the id) is still in hand;
			// classifyQueryError handles only the non-refusal errors.
			var refusal *core.QueryRefusalError
			if errors.As(qerr, &refusal) {
				writeJSONRefusal(w, http.StatusServiceUnavailable, refusal.Reason, refusal.RequestID)
				return
			}
			status, msg := classifyQueryError(qerr)
			writeJSONError(w, status, msg)
			return
		}
		writeJSON(w, http.StatusOK, page)
	})
}

// newStatusHandler binds fn behind GET /v1/status. Per design decision
// D2 the status endpoint ALWAYS answers HTTP 200 with the shared
// availability.Status struct as the body — a down path is DATA, not an
// HTTP error. That's the whole point of the SR-8 status surface: an
// operator (or a monitoring probe) must be able to read the current
// path states even when both are down. The query-refusal shape (503 +
// reason string) lives on /v1/query; here we only render.
func newStatusHandler(fn StatusFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, fn(r.Context()))
	})
}

// newAnnotateHandler binds fn behind POST /v1/annotate. Same
// method-guard assumption as newQueryHandler.
func newAnnotateHandler(fn AnnotateFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req annotateRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeJSONError(w, http.StatusBadRequest,
				"annotate: invalid JSON body: "+err.Error())
			return
		}

		ref, rerr := buildItemRef(req)
		if rerr != nil {
			writeJSONError(w, http.StatusBadRequest, "annotate: "+rerr.Error())
			return
		}

		entries := make([]core.AnnotateEntry, 0, len(req.Entries))
		for _, e := range req.Entries {
			entries = append(entries, core.AnnotateEntry{Key: e.Key, Value: e.Value})
		}

		res, aerr := fn(r.Context(), core.AnnotateRequest{
			Ref:     ref,
			Tags:    append([]string(nil), req.Tags...),
			Entries: entries,
		})
		if aerr != nil {
			status, msg := classifyAnnotateError(aerr)
			writeJSONError(w, status, msg)
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
}

// decodeJSON decodes body into v with unknown-field rejection. The
// stricter posture matches the "accurate schemas" spirit the MCP
// surface enforces via additionalProperties=false: a typo in a
// request field name is a caller bug that we surface loudly rather
// than swallow.
func decodeJSON(body io.Reader, v interface{}) error {
	if body == nil {
		return errors.New("empty body")
	}
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	return nil
}

// writeJSON encodes v as JSON at status. Content-Type is set BEFORE
// WriteHeader — the Header map is frozen once WriteHeader runs.
func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// buildItemRef enforces the "exactly one form" contract that
// cmd/recall/annotate.go's parseAnnotateRef and mcp.buildItemRef pin:
// item_id XOR (source + external_id); neither and both are validation
// errors naming the conflict. A zero item_id (explicit) is rejected
// the same way the CLI rejects a non-positive positional argument.
func buildItemRef(req annotateRequest) (core.ItemRef, error) {
	haveID := req.ItemID != nil
	haveSource := req.Source != ""
	haveExternal := req.ExternalID != ""
	haveExternalForm := haveSource || haveExternal

	if haveID && haveExternalForm {
		return core.ItemRef{}, errors.New(
			"item reference: item_id and source/external_id are mutually exclusive; supply exactly one form")
	}
	if !haveID && !haveExternalForm {
		return core.ItemRef{}, errors.New(
			"item reference: supply either item_id or both source and external_id")
	}
	if haveID {
		id := *req.ItemID
		if id <= 0 {
			return core.ItemRef{}, fmt.Errorf("item reference: item_id %d: must be > 0", id)
		}
		return core.ItemRefByID(id), nil
	}
	if !haveSource || !haveExternal {
		return core.ItemRef{}, fmt.Errorf(
			"item reference: source and external_id must be supplied together (got source=%q, external_id=%q)",
			req.Source, req.ExternalID)
	}
	return core.ItemRefByExternal(req.Source, req.ExternalID), nil
}

// buildKVPairs converts wire filter entries into core.KV. The
// pointer-nil-ness of Value is the ValueSet discriminator: nil ⇒
// any-value key-exists (bare `--filter <key>` on the CLI); non-nil ⇒
// strict equality (including the empty-string form). An empty key is
// a validation error naming the entry position.
func buildKVPairs(in []queryFilterReq) ([]core.KV, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]core.KV, 0, len(in))
	for i, e := range in {
		if e.Key == "" {
			return nil, fmt.Errorf("filters[%d]: empty key", i)
		}
		kv := core.KV{Key: e.Key}
		if e.Value != nil {
			kv.Value = *e.Value
			kv.ValueSet = true
		}
		out = append(out, kv)
	}
	return out, nil
}

// parseRFC3339 is the REST equivalent of cmd/recall/query.go's
// parseTimeFlag / mcp.parseRFC3339. The name argument becomes the
// offending field signposted in the error message.
func parseRFC3339(name, raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s: not a valid RFC3339 timestamp: %w", name, err)
	}
	return t, nil
}

// classifyQueryError picks the HTTP status and human-facing message
// for a core.QueryPage failure. Typed errors (CursorError,
// UnknownModeError) surface as 400 with a prefix naming the offending
// field; anything else is a 500.
func classifyQueryError(err error) (int, string) {
	// SR-8 query-refusal (QueryRefusalError) is handled at the handler
	// call site in newQueryHandler, not here: the refusal carries a
	// request id emitted as a sibling key alongside the byte-identical
	// reason, so the write site needs the typed error in hand. This
	// function classifies only the remaining non-refusal query errors.
	var cerr *core.CursorError
	if errors.As(err, &cerr) {
		return http.StatusBadRequest, "query: cursor: " + cerr.Error()
	}
	var ume *core.UnknownModeError
	if errors.As(err, &ume) {
		return http.StatusBadRequest, fmt.Sprintf(
			"query: mode %q: not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)",
			string(ume.Mode))
	}
	return http.StatusInternalServerError, "query: " + err.Error()
}

// classifyAnnotateError picks the HTTP status and human-facing
// message for a core.Annotate failure. Typed input-validation errors
// and item-not-found variants are 400; anything else is a 500.
func classifyAnnotateError(err error) (int, string) {
	// SR-8 ingest-refusal gate (E15 D4): symmetric to the query-side
	// refusal above — REST answers 503 Service Unavailable with the
	// bare reason string as the message payload, matching the
	// byte-identical text every other surface renders. No "annotate:"
	// prefix so the reason CONSTANT is preserved verbatim.
	var iref *core.IngestRefusalError
	if errors.As(err, &iref) {
		return http.StatusServiceUnavailable, iref.Reason
	}
	var empty *core.EmptyAnnotateError
	if errors.As(err, &empty) {
		return http.StatusBadRequest, "annotate: at least one tag or entry is required"
	}
	var inv *core.InvalidAnnotationInputError
	if errors.As(err, &inv) {
		switch inv.Field {
		case "tag":
			return http.StatusBadRequest,
				fmt.Sprintf("annotate: tags[%d]: %s", inv.Index, inv.Reason)
		case "key":
			return http.StatusBadRequest,
				fmt.Sprintf("annotate: entries[%d]: key %s", inv.Index, inv.Reason)
		}
		return http.StatusBadRequest, "annotate: " + err.Error()
	}
	if errors.Is(err, core.ErrItemNotFound) {
		return http.StatusBadRequest, "annotate: " + err.Error()
	}
	if errors.Is(err, core.ErrInvalidItemRef) {
		return http.StatusBadRequest, "annotate: " + err.Error()
	}
	return http.StatusInternalServerError, "annotate: " + err.Error()
}
