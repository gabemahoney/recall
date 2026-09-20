package rest

// Request wire types + Deps for the loopback-only REST surface (SR-7.1,
// SR-7.2, E10 Task 3 subtask un). Two request shapes and no bespoke
// response types: the response body IS the JSON encoding of the
// shared core types (*core.Page for query, core.AnnotateResult for
// annotate). Per the ticket's stale-check, we do NOT invent a
// parallel results struct — SR-5.5 pins JSON tags on the core structs
// as the single serialization source.
//
// # Cursor lives in the body
//
// SR-7.2 pins the cursor as a body field on BOTH the request and the
// response (not a URL query param, not an Authorization header). The
// same opaque token the CLI (--cursor) and the MCP surface accept
// round-trips here verbatim.
//
// # Pointer discipline
//
// K, MaxTotal, and HalfLifeDays are pointers so json.Unmarshal
// preserves the "absent vs explicit" distinction the core needs to
// route k==0 / max_total==0 / half_life_days<=0 to validation
// rejects rather than silent defaults. Filter entries carry a
// *string Value so a bare `{"key": "..."}` (any-value key-exists,
// core.KV.ValueSet=false) round-trips distinctly from
// `{"key": "...", "value": ""}` (strict empty-string equality,
// ValueSet=true).

import (
	"context"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// QueryFunc is the core.QueryPage closure the resident-process
// assembler binds at construction. Shape mirrors mcp.QueryFunc —
// keeping the seam a function lets internal/rest stay free of
// internal/store; the store handle (and any query options like
// WithEmbedder) live inside the closure the caller builds.
type QueryFunc func(ctx context.Context, req core.PageRequest) (*core.Page, error)

// AnnotateFunc is the core.Annotate closure with the same shape
// discipline as QueryFunc; the store handle is captured inside the
// closure the assembler builds, not passed through this package.
type AnnotateFunc func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error)

// StatusFunc is the core.Status closure the resident-process
// assembler binds at construction. It fans out through the wired
// availability.Probes and returns the shared status struct. Kept as
// a function rather than a *availability.Probes reference so this
// package holds only ONE dependency shape (a closure) across all
// three routes — the assembler owns provider construction; the
// binding renders.
type StatusFunc func(ctx context.Context) availability.Status

// Deps is the dependency-injection bundle New receives. Every closure
// must be non-nil; New validates that so a mis-wired call surfaces at
// construction rather than mid-request.
type Deps struct {
	// Query invokes core.QueryPage against the assembled store +
	// (optional) embedder. Must not be nil.
	Query QueryFunc
	// Annotate invokes core.Annotate against the assembled store.
	// Must not be nil.
	Annotate AnnotateFunc
	// Status invokes core.Status against the assembled availability
	// provider. Must not be nil — a mis-wired serve that returned a
	// nil status closure would emit HTTP 200 with a defaulted "both
	// paths down" body and never surface the wiring bug.
	Status StatusFunc
}

// queryFilterReq is one entry of the request's filters[] array. Value
// is a *string so absence (bare-key any-value predicate,
// core.KV.ValueSet=false) is distinguishable on the wire from
// presence-with-empty-string (strict empty-string equality,
// ValueSet=true).
type queryFilterReq struct {
	Key   string  `json:"key"`
	Value *string `json:"value,omitempty"`
}

// queryRequest is the POST /v1/query body. RFC3339 timestamps travel
// as strings and are parsed at the binding so a bad value surfaces as
// a 400 naming the field. See handleQuery for the validation order.
type queryRequest struct {
	Text         string           `json:"text,omitempty"`
	Mode         string           `json:"mode,omitempty"`
	Source       string           `json:"source,omitempty"`
	Scope        string           `json:"scope,omitempty"`
	Author       string           `json:"author,omitempty"`
	After        string           `json:"after,omitempty"`
	Before       string           `json:"before,omitempty"`
	Filters      []queryFilterReq `json:"filters,omitempty"`
	HalfLifeDays *float64         `json:"half_life_days,omitempty"`
	K            *int             `json:"k,omitempty"`
	MaxTotal     *int             `json:"max_total,omitempty"`
	// Cursor is the opaque resume token from a prior page. Body-
	// carried per SR-7.2. When non-empty, it is exclusive with every
	// fresh-query parameter above.
	Cursor string `json:"cursor,omitempty"`
	// Intent is the SR-5.4 fresh-query diagnostic parameter (optional;
	// empty behaves as absent; diagnostic-log-only). It is forwarded
	// raw to core.PageRequest.Intent — trim and empty⇒NULL are the
	// core's job — and recorded ONLY in query_log.intent, with no
	// ranking effect. A non-empty value is exclusive with cursor like
	// every other fresh-query parameter.
	Intent string `json:"intent,omitempty"`
}

// annotateEntryReq is one entry of the annotate request's entries[]
// array. Value is a required (possibly empty) string — the empty
// string is a legitimate key-exists marker per SR-1.6, distinct from
// omission at the schema level (unknown-field rejection means the
// core sees exactly what the caller supplied).
type annotateEntryReq struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// annotateRequest is the POST /v1/annotate body. The item reference
// discriminator is item_id XOR (source + external_id); both-set and
// neither-set are 400s naming the conflict. ItemID is *int64 so 0
// (explicit, rejected) is distinct from absence.
type annotateRequest struct {
	ItemID     *int64             `json:"item_id,omitempty"`
	Source     string             `json:"source,omitempty"`
	ExternalID string             `json:"external_id,omitempty"`
	Tags       []string           `json:"tags,omitempty"`
	Entries    []annotateEntryReq `json:"entries,omitempty"`
}
