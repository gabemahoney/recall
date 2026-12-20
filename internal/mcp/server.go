package mcp

// Tool registration and thin handlers for the MCP surface. The tools land here:
//
//   - recall_query    — thin wrapper around core.QueryPage; the
//                       structured result is the same *core.Page JSON
//                       shape (`{results, has_more, more_beyond_budget,
//                       cursor}`) the CLI emits, so an MCP-speaking agent
//                       sees byte-identical page fields to a --json CLI
//                       caller.
//   - recall_annotate — thin wrapper around core.Annotate; the
//                       structured result is a verbatim
//                       core.AnnotateResult so the single
//                       serialization source (the JSON tags on the
//                       core type) covers all bindings.
//   - recall_status   — the shared availability.Status.
//   - recall_poster_list / recall_poster_get — thin wrappers around
//                       core.PosterList / core.PosterGet; the
//                       structured result is the shared *core.PosterPage
//                       / core.PosterRecord, byte-identical to
//                       `recall poster list|get --json`. Poster records
//                       are open: no identity argument, and the
//                       closures carry no gate.
//   - recall_poster_lookup — thin wrapper around core.PosterLookup
//                       under the same open-records rules; the
//                       structured result is the shared
//                       *core.PosterLookupPage, byte-identical to
//                       `recall poster lookup --json`.
//   - recall_poster_conversations / recall_conversation_members — thin
//                       wrappers around core.PosterConversations /
//                       core.ConversationMembers; the structured
//                       result is the shared *core.PosterConversationsPage
//                       / *core.ConversationMembersPage, byte-identical to
//                       `recall poster conversations --json` / `recall
//                       conversation members --json`. Membership is
//                       protected: the closures run core's caller gate
//                       per request; this package only passes the
//                       declaration through.
//   - recall_fetch — thin wrapper around core.Fetch, under the same caller
//                       gate; the shared *core.FetchResponse and its encoded
//                       text match `recall fetch --json`, newline included.
//
//   - recall_topic_usage — thin wrapper around core.TopicUsage (topics.go
//                       holds its schema, raw argument decoding, handler
//                       and rendering). The closure carries no
//                       availability or ingest gate.
//
//   - recall_topic_add — thin wrapper around core.TopicAdd (same file);
//                       its values decode raw and unrepaired and feed
//                       core's value accumulator.
//
//   - recall_topic_remove and recall_topic_delete — thin wrappers around
//                       core.TopicRemove and core.TopicDelete (same file);
//                       remove's values decode as add's do;
//   - recall_topic_alias_add and recall_topic_alias_remove — thin wrappers
//                       around core.TopicAliasAdd and core.TopicAliasRemove
//                       (same file); aliases decode as add's values do.
//   - recall_topic_merge — thin wrapper around core.TopicMerge (same file).
//
//   - recall_topic_search — thin wrapper around core.TopicSearch (same
//                       file), a read: text, key and mode decode raw and
//                       unrepaired. The closure resolves no embedder.
//
// # Binding discipline
//
// This file imports internal/core + internal/coretype + the
// modelcontextprotocol/go-sdk + stdlib. It never touches
// internal/store, internal/worker, internal/embed, or internal/llm.
// The store handle and embedder are delivered through Deps closures
// bound at construction by the resident-process assembler
// (cmd/recall/serve.go), so this package can validate arguments and
// call the core without knowing anything about how the store was
// opened or the embedder was resolved.
//
// # Argument validation mirrors the CLI
//
// Where the CLI's cobra layer catches surface errors (unknown --mode,
// cursor + fresh-query flag conflict, empty filter key, non-RFC3339
// timestamp, non-positive --k / --max-total / --half-life-days),
// this file reproduces the same rejects on the MCP boundary. Both
// bindings feed the same core.PageRequest / core.NewFilter, so the
// core would reject most of these too — but surfacing a named error
// at the boundary means an agent sees "cursor is exclusive with
// mode, k" rather than a generic decode complaint from the codec.
//
// # Caller declaration
//
// recall_query, recall_fetch, recall_annotate, recall_status and the two
// membership tools (recall_poster_conversations, recall_conversation_members) read
// the caller's declaration from the PrincipalHeader of the HTTP request
// carrying each call (callerFrom) and pass it to core (on the request, or
// to the status closure); core's caller classification is its only
// reader. No tool schema has an identity argument, the poster record
// tools (list, get, lookup) read no declaration, and no path in this
// package (handlers, the
// rejection recorder, the dispatch middleware, panic recovery) logs or
// records a request header.
//
// # No panic path
//
// Validation errors return a CallToolResult with IsError=true and a
// TextContent explaining what to fix (per SDK guidance — see
// CallToolResult.IsError doc: tool-execution errors go into Content
// with IsError=true, not as protocol-level errors, so the model can
// see them and self-correct). A panic inside a handler takes the same
// shape: recover.go turns it into a generic internal-error tool result.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// QueryFunc is the core.QueryPage closure the resident-process
// assembler binds at construction. Keeping the seam a function
// keeps this package free of internal/store — the store handle
// (and any query options like WithEmbedder) live inside the
// closure the caller builds.
type QueryFunc func(ctx context.Context, req core.PageRequest) (*core.Page, error)

// AnnotateFunc is the core.Annotate closure with the same shape
// discipline as QueryFunc: the store handle is captured inside the
// closure the assembler builds, not passed through this package.
type AnnotateFunc func(ctx context.Context, req core.AnnotateRequest) (core.AnnotateResult, error)

// StatusFunc is the core.Status closure the assembler binds. Kept as
// a closure rather than a *availability.Probes reference so this
// package holds one dependency shape across every tool — the
// assembler owns provider construction; the tool renders. caller is the
// declaration this request carried (callerFrom, the PrincipalHeader),
// passed through uninterpreted: the closure hands it to core, which
// scopes the status to the caller. This package does no
// scoping.
type StatusFunc func(ctx context.Context, caller core.CallerDeclaration) availability.Status

// PosterListFunc is the core.PosterList closure the assembler binds.
// Same seam discipline as QueryFunc: the store handle lives
// inside the closure. It takes no caller or visibility input — poster
// records are open — and the assembler binds it with no access,
// refusal or availability gate, no query-log capture and no request ID.
type PosterListFunc func(ctx context.Context, req core.PosterListRequest) (*core.PosterPage, error)

// PosterGetFunc is the core.PosterGet closure the assembler binds,
// under the same open-records rules as PosterListFunc.
type PosterGetFunc func(ctx context.Context, posterID string) (core.PosterRecord, error)

// PosterLookupFunc is the core.PosterLookup closure the assembler binds,
// under the same open-records rules as PosterListFunc.
type PosterLookupFunc func(ctx context.Context, req core.PosterLookupRequest) (*core.PosterLookupPage, error)

// PosterConversationsFunc is the core.PosterConversations closure the
// assembler binds. Membership is protected: req carries the
// request's caller declaration (callerFrom), passed through
// uninterpreted, and the closure hands core the deployment's gated
// decision, so core runs the caller gate per request. This
// package does no visibility.
type PosterConversationsFunc func(ctx context.Context, req core.PosterConversationsRequest) (*core.PosterConversationsPage, error)

// ConversationMembersFunc is the core.ConversationMembers closure the
// assembler binds, under the same caller-gate rules as
// PosterConversationsFunc.
type ConversationMembersFunc func(ctx context.Context, req core.ConversationMembersRequest) (*core.ConversationMembersPage, error)

// FetchFunc binds core.Fetch under the same per-request caller-gate rules as
// PosterConversationsFunc, without availability checks or query-log capture.
type FetchFunc func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error)

// RejectionRecorderFunc is the pre-core rejection-capture closure the
// resident-process assembler binds at construction. Same seam
// discipline as QueryFunc: a named function type kept free of
// internal/store — the store handle and capability are captured inside
// the serve-built closure, not passed through this package.
//
// The class parameter is core.RejectionClass so a single member serves
// every hook site: the dispatch middleware stamps RejectionMCPDispatch,
// and the later schema/handler hooks reuse this same
// member with RejectionMCPSchema / RejectionMCPHandler — no further Deps
// change. attempted is the tool name the caller named; errText is the
// tool-error message shown to the caller. rawArgs depends on the hook:
// the schema and handler hooks pass the caller's verbatim argument bytes
// (json.RawMessage so schemaValidator.validate and the handlers can pass
// the untouched payload), while the dispatch middleware passes none (nil)
// for an unknown tool name, so its row records the name only and core's
// invocation-log builder stores {}. A Topic tool is the
// exception to the verbatim rule: its schema hook passes the redacted
// row (property names, every value the placeholder; topics.go) and it
// has no handler hook.
//
// The signature carries NO timestamp and NO store handle by design: the
// serve-built closure stamps the time and the surface (surface=mcp) and
// captures the store/capability, and it SWALLOWS any write failure
// so internal/mcp never observes a logging error — recording is
// best-effort and off the request's critical path.
type RejectionRecorderFunc func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string)

// Deps is the dependency-injection bundle the assembler hands to
// [New]. Every closure must be non-nil; New validates that so a
// mis-wired call surfaces at construction rather than mid-request.
type Deps struct {
	// Query invokes core.QueryPage against the assembled store +
	// (optional) embedder. Must not be nil.
	Query QueryFunc
	// Annotate invokes core.Annotate against the assembled store.
	// Must not be nil.
	Annotate AnnotateFunc
	// Status invokes core.Status against the assembled availability
	// provider, scoped to the request's caller declaration. Must not be
	// nil.
	Status StatusFunc
	// PosterList invokes core.PosterList against the assembled store.
	// Must not be nil.
	PosterList PosterListFunc
	// PosterGet invokes core.PosterGet against the assembled store. Must
	// not be nil.
	PosterGet PosterGetFunc
	// PosterLookup invokes core.PosterLookup against the assembled
	// store. Must not be nil.
	PosterLookup PosterLookupFunc
	// PosterConversations invokes core.PosterConversations against the
	// assembled store under the deployment's caller gate. Must not be
	// nil.
	PosterConversations PosterConversationsFunc
	// ConversationMembers invokes core.ConversationMembers against the
	// assembled store under the deployment's caller gate. Must not be
	// nil.
	ConversationMembers ConversationMembersFunc
	// Fetch invokes core.Fetch against the assembled store under the
	// deployment's caller gate. Must not be nil.
	Fetch FetchFunc
	// TopicUsage invokes core.TopicUsage against the assembled store with
	// the start-time deployment and Topics config and only the database
	// probe: no availability or ingest gate. Must not be nil.
	TopicUsage TopicUsageFunc
	// TopicAdd invokes core.TopicAdd against the assembled store with the
	// start-time deployment and Topics config and only the database
	// probe: no availability or ingest gate. Must not be nil.
	TopicAdd TopicAddFunc
	// TopicRemove and TopicDelete invoke core.TopicRemove and
	// core.TopicDelete against the assembled store with the start-time
	// deployment and Topics config and only the database probe: no
	// availability or ingest gate. Must not be nil.
	TopicRemove TopicRemoveFunc
	TopicDelete TopicDeleteFunc
	// TopicGet, TopicList and TopicOwners invoke core.TopicGet,
	// core.TopicList and core.TopicOwners against the assembled store with
	// the start-time deployment and Topics config and only the database
	// probe: no availability or ingest gate. Must not be nil.
	TopicGet    TopicGetFunc
	TopicList   TopicListFunc
	TopicOwners TopicOwnersFunc
	// TopicSearch invokes core.TopicSearch against the assembled store with
	// the start-time deployment and Topics config and only the database
	// probe: no availability, ingest or embedder gate (tier 6 is core's).
	// Must not be nil.
	TopicSearch TopicSearchFunc
	// TopicAliasAdd and TopicAliasRemove invoke core.TopicAliasAdd and
	// core.TopicAliasRemove against the assembled store with the start-time
	// deployment and Topics config and only the database probe: no
	// availability, ingest or embedder gate. Must not be nil.
	TopicAliasAdd    TopicAliasAddFunc
	TopicAliasRemove TopicAliasRemoveFunc
	// TopicMerge invokes core.TopicMerge with the start-time deployment,
	// Topics config and only the database probe. Must not be nil.
	TopicMerge TopicMergeFunc
	// RecordRejection captures a pre-core rejection for the invocation
	// log. Unlike the closures above, nil is PERMITTED and
	// means NOT INSTALLED: newSDKServer does NOT panic on a nil
	// RecordRejection, the dispatch middleware is never registered, and
	// every hook site skips recording. A Deps with a nil RecordRejection
	// therefore yields a server that is bit-for-bit the pre-feature
	// server — logging is off, not merely quiet. Non-nil installs the
	// middleware and arms the hook sites.
	RecordRejection RejectionRecorderFunc
	// Diagnostics receives one entry, with a stack, per panic recovered on
	// the per-request path (see recover.go). Optional: nil discards the
	// entries, and recovery is installed either way.
	Diagnostics io.Writer
}

// implName + implVersion identify the MCP server in the tool
// manifest handshake. The version is a floor rather than a build
// stamp; a build-stamped version would leak the repo's SHA into
// every MCP handshake without giving the caller anything to key on.
const (
	implName    = "recall"
	implVersion = "0.1.0"
)

// The tool-name constants are the wire names agents call.
// Snake_case matches the SDK's docs conventions and the
// tool-manifest examples. These are the spellings; toolNames (below) is
// the canonical set — a tool name has no standing in this package until
// it is a member of that collection.
const (
	queryToolName    = "recall_query"
	annotateToolName = "recall_annotate"
	statusToolName   = "recall_status"
	// posterListToolName, posterGetToolName and posterLookupToolName
	// are the poster record reads.
	posterListToolName   = "recall_poster_list"
	posterGetToolName    = "recall_poster_get"
	posterLookupToolName = "recall_poster_lookup"
	// posterConversationsToolName and conversationMembersToolName are
	// the membership reads.
	posterConversationsToolName = "recall_poster_conversations"
	conversationMembersToolName = "recall_conversation_members"
	fetchToolName               = "recall_fetch"
	// topicUsageToolName (topics.go) is the Topic usage read,
	// topicRemoveToolName and topicDeleteToolName the Topic remove and
	// delete writes, and topicGetToolName, topicListToolName and topicOwnersToolName the Topic
	// get, list and owners reads, and topicSearchToolName the Topic search
	// read; Topic tools are appended after the message and poster tools.
)

// StatusToolName is statusToolName for callers outside this package: the
// operator's secrets-exposure check (cmd/recall) calls the status tool
// over the local MCP port.
const StatusToolName = statusToolName

// toolNames is the SINGLE canonical collection of registered MCP tool
// names for this package — the SOLE source for BOTH the
// registration path (newSDKServer iterates it, so a tool cannot be
// registered without being listed here) and the membership check
// (isRegisteredTool, consulted by the dispatch middleware). There is no
// second spelling of the tool-name set anywhere in internal/mcp: drift
// is impossible by construction, not by convention. The order fixes the
// AddTool sequence and thus the tool-manifest ordering.
var toolNames = []string{
	queryToolName,
	annotateToolName,
	statusToolName,
	posterListToolName,
	posterGetToolName,
	posterLookupToolName,
	posterConversationsToolName,
	conversationMembersToolName,
	fetchToolName,
	topicUsageToolName,
	topicAddToolName,
	topicRemoveToolName,
	topicDeleteToolName,
	topicGetToolName,
	topicListToolName,
	topicOwnersToolName,
	topicSearchToolName,
	topicAliasAddToolName,
	topicAliasRemoveToolName,
	topicMergeToolName,
}

// isRegisteredTool reports whether name is a member of the canonical
// tool collection — the in-package membership predicate the dispatch
// middleware consults as data to tell a known tool from a
// hallucinated one. It reads toolNames, the same collection the
// registration path iterates, so the answer can never disagree with what
// was actually registered.
func isRegisteredTool(name string) bool {
	for _, n := range toolNames {
		if n == name {
			return true
		}
	}
	return false
}

// Tools returns the manifest descriptor (name, description, input schema)
// of every recall MCP tool, in toolNames order. It is the one source of
// the advertised tool set: newSDKServer registers exactly these
// descriptors, so serve's tools/list is built from them, and the stdio
// bridge (cmd/recall/mcpstdio.go) advertises the same list without
// asking serve, so its tools/list is byte-identical to serve's even while
// serve is down. Each call returns fresh descriptors; a caller may hand
// them to an SDK server as they are.
//
// A name in toolNames with no descriptor is a programmer error in this
// package's own constants, so it panics.
func Tools() []*sdk.Tool {
	descriptors := toolDescriptors()
	tools := make([]*sdk.Tool, 0, len(toolNames))
	for _, name := range toolNames {
		tool, ok := descriptors[name]
		if !ok {
			panic(fmt.Sprintf("mcp.Tools: tool %q is in toolNames but has no descriptor", name))
		}
		tools = append(tools, tool)
	}
	return tools
}

// toolDescriptors builds a fresh descriptor for each tool, keyed by wire
// name. The input schemas travel as the hand-written JSON (json.RawMessage),
// so the SDK sends them byte for byte.
func toolDescriptors() map[string]*sdk.Tool {
	return map[string]*sdk.Tool{
		queryToolName: {
			Name:        queryToolName,
			Description: queryToolDescription,
			InputSchema: json.RawMessage(queryInputSchema),
		},
		annotateToolName: {
			Name:        annotateToolName,
			Description: annotateToolDescription,
			InputSchema: json.RawMessage(annotateInputSchema),
		},
		statusToolName: {
			Name:        statusToolName,
			Description: statusToolDescription,
			InputSchema: json.RawMessage(statusInputSchema),
		},
		posterListToolName: {
			Name:        posterListToolName,
			Description: posterListToolDescription,
			InputSchema: json.RawMessage(posterListInputSchema),
		},
		posterGetToolName: {
			Name:        posterGetToolName,
			Description: posterGetToolDescription,
			InputSchema: json.RawMessage(posterGetInputSchema),
		},
		posterLookupToolName: {
			Name:        posterLookupToolName,
			Description: posterLookupToolDescription,
			InputSchema: json.RawMessage(posterLookupInputSchema),
		},
		posterConversationsToolName: {
			Name:        posterConversationsToolName,
			Description: posterConversationsToolDescription,
			InputSchema: json.RawMessage(posterConversationsInputSchema),
		},
		conversationMembersToolName: {
			Name:        conversationMembersToolName,
			Description: conversationMembersToolDescription,
			InputSchema: json.RawMessage(conversationMembersInputSchema),
		},
		fetchToolName: {
			Name:        fetchToolName,
			Description: core.FetchDescription,
			InputSchema: json.RawMessage(fetchInputSchema),
		},
		topicUsageToolName: {
			Name:        topicUsageToolName,
			Description: core.TopicUsageDescription,
			InputSchema: json.RawMessage(topicUsageInputSchema),
		},
		topicAddToolName: {
			Name:        topicAddToolName,
			Description: core.TopicAddDescription(),
			InputSchema: json.RawMessage(topicAddInputSchema),
		},
		topicRemoveToolName: {
			Name:        topicRemoveToolName,
			Description: core.TopicRemoveDescription(),
			InputSchema: json.RawMessage(topicRemoveInputSchema),
		},
		topicAliasAddToolName: {
			Name:        topicAliasAddToolName,
			Description: core.TopicAliasAddDescription(),
			InputSchema: json.RawMessage(topicAliasInputSchema),
		},
		topicAliasRemoveToolName: {
			Name:        topicAliasRemoveToolName,
			Description: core.TopicAliasRemoveDescription(),
			InputSchema: json.RawMessage(topicAliasInputSchema),
		},
		topicMergeToolName: {
			Name:        topicMergeToolName,
			Description: core.TopicMergeDescription(),
			InputSchema: json.RawMessage(topicMergeInputSchema),
		},
		topicDeleteToolName: {
			Name:        topicDeleteToolName,
			Description: core.TopicDeleteDescription(),
			InputSchema: json.RawMessage(topicDeleteInputSchema),
		},
		topicGetToolName: {
			Name:        topicGetToolName,
			Description: core.TopicGetDescription(),
			InputSchema: json.RawMessage(topicGetInputSchema),
		},
		topicListToolName: {
			Name:        topicListToolName,
			Description: core.TopicListDescription(),
			InputSchema: json.RawMessage(topicListInputSchema),
		},
		topicOwnersToolName: {
			Name:        topicOwnersToolName,
			Description: core.TopicOwnersDescription(),
			InputSchema: json.RawMessage(topicOwnersInputSchema),
		},
		topicSearchToolName: {
			Name:        topicSearchToolName,
			Description: core.TopicSearchDescription(),
			InputSchema: json.RawMessage(topicSearchInputSchema),
		},
	}
}

// newSDKServer builds an *sdk.Server with every recall tool in
// toolNames registered against deps. The caller owns the returned handle.
// This function panics only if deps is invalid — that is a
// programmer error (wiring bug) surfaced at construction, not a
// runtime condition an operator can hit.
// A nil deps.RecordRejection is deliberately NOT guarded here: unlike
// the required closures it is optional, and nil means NOT INSTALLED
// (see the field doc). When it is nil the dispatch middleware is never
// registered and the hook sites skip recording, so the returned server
// is bit-for-bit the pre-feature server — the logging-off path is the
// original path, not a special case layered on top.
func newSDKServer(deps Deps) *sdk.Server {
	if deps.Query == nil {
		panic("mcp.newSDKServer: Deps.Query is nil")
	}
	if deps.Annotate == nil {
		panic("mcp.newSDKServer: Deps.Annotate is nil")
	}
	if deps.Status == nil {
		panic("mcp.newSDKServer: Deps.Status is nil")
	}
	if deps.PosterList == nil {
		panic("mcp.newSDKServer: Deps.PosterList is nil")
	}
	if deps.PosterGet == nil {
		panic("mcp.newSDKServer: Deps.PosterGet is nil")
	}
	if deps.PosterLookup == nil {
		panic("mcp.newSDKServer: Deps.PosterLookup is nil")
	}
	if deps.PosterConversations == nil {
		panic("mcp.newSDKServer: Deps.PosterConversations is nil")
	}
	if deps.ConversationMembers == nil {
		panic("mcp.newSDKServer: Deps.ConversationMembers is nil")
	}
	if deps.Fetch == nil {
		panic("mcp.newSDKServer: Deps.Fetch is nil")
	}
	if deps.TopicUsage == nil {
		panic("mcp.newSDKServer: Deps.TopicUsage is nil")
	}
	if deps.TopicAdd == nil {
		panic("mcp.newSDKServer: Deps.TopicAdd is nil")
	}
	if deps.TopicRemove == nil {
		panic("mcp.newSDKServer: Deps.TopicRemove is nil")
	}
	if deps.TopicAliasAdd == nil {
		panic("mcp.newSDKServer: Deps.TopicAliasAdd is nil")
	}
	if deps.TopicAliasRemove == nil {
		panic("mcp.newSDKServer: Deps.TopicAliasRemove is nil")
	}
	if deps.TopicMerge == nil {
		panic("mcp.newSDKServer: Deps.TopicMerge is nil")
	}
	if deps.TopicDelete == nil {
		panic("mcp.newSDKServer: Deps.TopicDelete is nil")
	}
	if deps.TopicGet == nil {
		panic("mcp.newSDKServer: Deps.TopicGet is nil")
	}
	if deps.TopicList == nil {
		panic("mcp.newSDKServer: Deps.TopicList is nil")
	}
	if deps.TopicOwners == nil {
		panic("mcp.newSDKServer: Deps.TopicOwners is nil")
	}
	if deps.TopicSearch == nil {
		panic("mcp.newSDKServer: Deps.TopicSearch is nil")
	}

	// Resolve each hand-written schema ONCE at construction. The SDK's
	// method-form AddTool (used below) does NOT validate arguments — its
	// doc comment makes validating against the input schema the caller's
	// responsibility — so the hand-written "additionalProperties": false
	// declarations are inert until we validate against them ourselves. A
	// malformed schema here is a programmer error (a wiring bug in this
	// package's own constants), so we panic, matching the nil-deps guards
	// above rather than deferring the fault to first request.
	queryValidator := mustResolveSchema(queryToolName, queryInputSchema)
	annotateValidator := mustResolveSchema(annotateToolName, annotateInputSchema)
	statusValidator := mustResolveSchema(statusToolName, statusInputSchema)
	posterListValidator := mustResolveSchema(posterListToolName, posterListInputSchema)
	posterGetValidator := mustResolveSchema(posterGetToolName, posterGetInputSchema)
	posterLookupValidator := mustResolveSchema(posterLookupToolName, posterLookupInputSchema)
	posterConversationsValidator := mustResolveSchema(posterConversationsToolName, posterConversationsInputSchema)
	conversationMembersValidator := mustResolveSchema(conversationMembersToolName, conversationMembersInputSchema)
	fetchValidator := mustResolveSchema(fetchToolName, fetchInputSchema)
	topicUsageValidator := mustResolveTopicSchema(topicUsageToolName, topicUsageInputSchema, topicUsageProperties)
	topicAddValidator := mustResolveTopicSchema(topicAddToolName, topicAddInputSchema, topicAddProperties)
	topicRemoveValidator := mustResolveTopicSchema(topicRemoveToolName, topicRemoveInputSchema, topicAddProperties)
	topicDeleteValidator := mustResolveTopicSchema(topicDeleteToolName, topicDeleteInputSchema, topicDeleteProperties)
	topicGetValidator := mustResolveTopicSchema(topicGetToolName, topicGetInputSchema, topicGetProperties)
	topicListValidator := mustResolveTopicSchema(topicListToolName, topicListInputSchema, topicPagingProperties)
	topicOwnersValidator := mustResolveTopicSchema(topicOwnersToolName, topicOwnersInputSchema, topicPagingProperties)
	topicAliasAddValidator := mustResolveTopicSchema(topicAliasAddToolName, topicAliasInputSchema, topicAliasProperties)
	topicAliasRemoveValidator := mustResolveTopicSchema(topicAliasRemoveToolName, topicAliasInputSchema, topicAliasProperties)
	topicMergeValidator := mustResolveTopicSchema(topicMergeToolName, topicMergeInputSchema, topicMergeProperties)
	topicSearchValidator := mustResolveTopicSchema(topicSearchToolName, topicSearchInputSchema, topicSearchProperties)

	// recall_query gets a per-tool reshape hook so a mode-enum violation
	// carries the established shared wording ("mode %q: not a valid
	// retrieval mode …") that the CLI emits, rather than the raw
	// jsonschema enum text — keeping error wording identical across
	// surfaces (best-practices surface-parity rule). Other query
	// violations fall through to the generic "invalid arguments" shape.
	queryValidator.reshape = reshapeQuerySchemaError

	// Every hook site below records through one panic-guarded recorder, so
	// a recording panic is swallowed like any other recording failure.
	// Nil stays nil: logging off is still NOT INSTALLED.
	record := recoverRecorderPanics(deps.RecordRejection, deps.Diagnostics)

	// Arm the schema-boundary recorder on every validator. The
	// recorder is nil when logging is off, in which case validate skips
	// recording and the validators are bit-for-bit the pre-feature ones.
	// One assignment per tool, no per-tool stamping logic: the
	// single reject funnel inside validate does the recording.
	queryValidator.record = record
	annotateValidator.record = record
	statusValidator.record = record
	posterListValidator.record = record
	posterGetValidator.record = record
	posterLookupValidator.record = record
	posterConversationsValidator.record = record
	conversationMembersValidator.record = record
	fetchValidator.record = record
	topicUsageValidator.record = record
	topicAddValidator.record = record
	topicRemoveValidator.record = record
	topicDeleteValidator.record = record
	topicGetValidator.record = record
	topicListValidator.record = record
	topicOwnersValidator.record = record
	topicSearchValidator.record = record
	topicAliasAddValidator.record = record
	topicAliasRemoveValidator.record = record
	topicMergeValidator.record = record

	s := sdk.NewServer(&sdk.Implementation{
		Name:    implName,
		Version: implVersion,
	}, nil)

	// Each registrable tool's handler, keyed by wire name. The descriptor
	// each one is registered under comes from Tools (the same list the
	// stdio bridge advertises); the canonical toolNames collection drives
	// WHICH tools are registered and in what order — so a tool cannot be
	// registered without being a member of the collection, and adding a
	// name to the collection without an entry here (or in
	// toolDescriptors) fails loudly at construction rather than silently
	// skipping a tool.
	handlers := map[string]sdk.ToolHandler{
		queryToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := queryValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleQuery(ctx, req, deps.Query, record)
		},
		annotateToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := annotateValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleAnnotate(ctx, req, deps.Annotate, record)
		},
		statusToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := statusValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleStatus(ctx, req, deps.Status, record)
		},
		posterListToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := posterListValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handlePosterList(ctx, req, deps.PosterList, record)
		},
		posterGetToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := posterGetValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handlePosterGet(ctx, req, deps.PosterGet, record)
		},
		posterLookupToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := posterLookupValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handlePosterLookup(ctx, req, deps.PosterLookup, record)
		},
		posterConversationsToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := posterConversationsValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handlePosterConversations(ctx, req, deps.PosterConversations, record)
		},
		conversationMembersToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := conversationMembersValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleConversationMembers(ctx, req, deps.ConversationMembers, record)
		},
		fetchToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := fetchValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleFetch(ctx, req, deps.Fetch, record)
		},
		topicUsageToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicUsageValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicUsage(ctx, req, deps.TopicUsage)
		},
		topicAddToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicAddValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicAdd(ctx, req, deps.TopicAdd)
		},
		topicRemoveToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicRemoveValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicRemove(ctx, req, deps.TopicRemove)
		},
		topicAliasAddToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicAliasAddValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicAliasAdd(ctx, req, deps.TopicAliasAdd)
		},
		topicAliasRemoveToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicAliasRemoveValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicAliasRemove(ctx, req, deps.TopicAliasRemove)
		},
		topicMergeToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicMergeValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicMerge(ctx, req, deps.TopicMerge)
		},
		topicDeleteToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicDeleteValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicDelete(ctx, req, deps.TopicDelete)
		},
		topicGetToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicGetValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicGet(ctx, req, deps.TopicGet)
		},
		topicListToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicListValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicList(ctx, req, deps.TopicList)
		},
		topicOwnersToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicOwnersValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicOwners(ctx, req, deps.TopicOwners)
		},
		topicSearchToolName: func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			if res := topicSearchValidator.validate(req.Params.Arguments); res != nil {
				return res, nil
			}
			return handleTopicSearch(ctx, req, deps.TopicSearch)
		},
	}

	// Register by iterating the canonical collection (Tools walks
	// toolNames): membership in toolNames is the necessary and sufficient
	// condition for a tool to be registered. A name listed in toolNames
	// with no handlers entry is a programmer error in this package's own
	// constants, so we panic — same spirit as the schema/nil-deps panics
	// above.
	//
	// Error-return invariant: every handler above returns its validation and
	// execution failures as an IsError CallToolResult with a NIL Go error
	// (see handleQuery/handleAnnotate/handleStatus/handlePosterList/
	// handlePosterGet/handlePosterLookup/handlePosterConversations/
	// handleConversationMembers/handleFetch and schemaValidator.validate — they call
	// toolError(...) and return (res, nil), never a non-nil error). Consequently no recall-made failure for a REGISTERED
	// tool ever surfaces to the dispatch middleware as a Go error; the only
	// Go errors it can observe for a registered name come from the SDK's own
	// machinery, which is exactly why discrimination is positive on the
	// attempted name and never inferred from the presence of a Go error.
	//
	// No-round-trip invariant: nothing in internal/mcp emits an InputRequest
	// (elicitation / sampling round-trip). If a handler ever did, the SDK's
	// multi-round-trip middleware — which recall's dispatch middleware wraps
	// OUTSIDE (AddReceivingMiddleware runs after sdk.NewServer installed the
	// SDK's own) — could surface a Go error for a registered name mid
	// round-trip. Positive name discrimination already suppresses recording
	// for any registered name, so this invariant is a documented guard, not
	// a correctness dependency; keep it true so the row condition stays a
	// pure "hallucinated name" signal.
	//
	// Each handler is registered behind recoverToolPanics, always —
	// independent of RecordRejection — so a panic fails only its own call
	// (as an IsError result, invariant (1) intact) and serve keeps running.
	// Only this per-request path recovers; see recover.go for the paths that
	// deliberately still crash.
	for _, tool := range Tools() {
		handler, ok := handlers[tool.Name]
		if !ok {
			panic(fmt.Sprintf("mcp.newSDKServer: tool %q is in toolNames but has no handler", tool.Name))
		}
		if topicWriteToolNames[tool.Name] {
			handler = cancelOnRequestEnd(handler)
		}
		s.AddTool(tool, recoverToolPanics(tool.Name, deps.Diagnostics, handler))
	}

	// Install the dispatch-rejection middleware ONLY when a recorder is
	// wired (NOT INSTALLED pin): a nil recorder registers no
	// middleware at all, leaving the server bit-for-bit the pre-feature
	// server. Registered after AddTool so it wraps OUTSIDE the SDK's own
	// receiving middleware (see dispatchRejectionMiddleware for why that
	// placement is load-bearing).
	if record != nil {
		s.AddReceivingMiddleware(dispatchRejectionMiddleware(record))
	}

	return s
}

// schemaValidator carries a tool name and the resolved form of its
// hand-written input schema. It is the enforcement the SDK's method-form
// AddTool omits: the schema string is sent to the client as advisory
// metadata, but nothing server-side rejected a violating argument body
// until this ran. One is built per tool at registration.
type schemaValidator struct {
	toolName string
	resolved *jsonschema.Resolved
	// reshape, when non-nil, gets first crack at a validation failure so a
	// specific tool can restate one violation in its own shared wording
	// (surface parity). It receives the decoded instance and the raw
	// jsonschema error; a non-nil return is used verbatim as the tool-error
	// text, an empty return falls through to the generic "invalid
	// arguments" message. Left nil for tools with no such special case.
	reshape func(instance map[string]any, err error) string
	// record, when non-nil, captures each schema-boundary rejection as an
	// mcp_schema row. Threaded from Deps.RecordRejection at
	// construction so the single toolError funnel inside validate stamps
	// exactly one row per rejection with the verbatim raw arguments (a
	// Topic tool's row is redacted instead, see topic below) and the
	// SAME message string it hands to the caller — no second spelling, no
	// re-extraction from the CallToolResult. Nil means NOT INSTALLED: validate
	// skips recording and behaves bit-for-bit as the pre-feature validator.
	record RejectionRecorderFunc
	// topic, when non-nil, puts the validator in Topic mode: the tool's
	// properties in documented order. Violations are then decided from
	// the argument object's structure into fixed texts, and the
	// mcp_schema row is redacted (topics.go). Nil for every other tool,
	// whose validation, texts and rows are unchanged.
	topic []topicProperty
}

// mustResolveSchema unmarshals a hand-written JSON schema string and
// resolves it for validation. A parse or resolve failure is a programmer
// error in this package's own constants, so it panics at construction —
// same spirit as the nil-deps panics in newSDKServer.
func mustResolveSchema(toolName, schema string) schemaValidator {
	var s jsonschema.Schema
	if err := json.Unmarshal([]byte(schema), &s); err != nil {
		panic(fmt.Sprintf("mcp: %s input schema is not valid JSON schema: %v", toolName, err))
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		panic(fmt.Sprintf("mcp: resolving %s input schema: %v", toolName, err))
	}
	return schemaValidator{toolName: toolName, resolved: resolved}
}

// validate checks a raw argument payload against the resolved schema,
// mirroring the SDK's own applySchema input path: unmarshal into a
// map[string]any so that empty or absent arguments become {} (which must
// stay valid for nullary recall_status and no-text browse recall_query),
// then Validate. A violation returns a tool error (IsError result, not a
// protocol error) naming the tool and the specific violation — e.g. the
// unknown property an LLM caller misspelled — so the caller can self-
// correct. A nil return means "valid, proceed to the handler".
func (v schemaValidator) validate(args json.RawMessage) *sdk.CallToolResult {
	// reject is the single mcp_schema stamp-and-return funnel for all three
	// raise sites below (arguments-decode failure, reshaped violation,
	// generic violation). It records exactly one row per rejection — class
	// mcp_schema, this tool's name, the VERBATIM raw arguments (args
	// unmodified; no {} normalization here — the core rejection builder owns
	// that), and error_text equal to the SAME msg string it hands to
	// toolError — then returns the tool-error result. (A Topic tool's
	// validator diverts to validateTopic below, which stamps the same way
	// with a redacted row.) A nil recorder skips
	// recording (bit-for-bit the pre-feature validator). Funnelling
	// through one point means no raise site can drift the recorded text from
	// the returned text or skip stamping.
	recordRow := func(rawArgs json.RawMessage, msg string) *sdk.CallToolResult {
		if v.record != nil {
			v.record(core.RejectionMCPSchema, v.toolName, rawArgs, msg)
		}
		return toolError(msg)
	}
	reject := func(msg string) *sdk.CallToolResult { return recordRow(args, msg) }

	if v.topic != nil {
		return v.validateTopic(args, recordRow)
	}

	instance := make(map[string]any)
	if len(args) > 0 {
		if err := json.Unmarshal(args, &instance); err != nil {
			return reject(fmt.Sprintf("%s: invalid arguments: %v", v.toolName, err))
		}
	}
	if err := v.resolved.Validate(instance); err != nil {
		if v.reshape != nil {
			if msg := v.reshape(instance, err); msg != "" {
				return reject(msg)
			}
		}
		return reject(fmt.Sprintf("%s: invalid arguments: %v", v.toolName, err))
	}
	return nil
}

// reshapeQuerySchemaError is recall_query's schemaValidator reshape hook.
// It restates exactly one violation — an invalid `mode` (a value outside
// the retrieval-mode enum) — in the shared wording the CLI uses
// (cmd/recall/query.go), so identical caller mistakes read identically on
// both surfaces (best-practices surface-parity rule). Every other
// violation (unknown property, wrong type, missing required) returns ""
// and falls through to the generic "invalid arguments" message.
//
// jsonschema-go v0.4.3 surfaces validation failures as plain fmt.Errorf
// strings with no structured detail, so the mode case is recognized by
// its stable substring — the per-property enum failure the library emits
// as "validating /properties/mode: enum: …". The match is deliberately
// narrow (that exact schema path + keyword) to avoid catching an enum
// added elsewhere later; the offending value is taken from the decoded
// instance, not scraped from the error text.
func reshapeQuerySchemaError(instance map[string]any, err error) string {
	if err == nil || !strings.Contains(err.Error(), "validating /properties/mode: enum:") {
		return ""
	}
	mode, _ := instance["mode"].(string)
	return fmt.Sprintf(
		"recall_query: mode %q: not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)",
		mode)
}

// InProcessSession is the client-side handle an in-process caller uses
// to invoke the recall tools over the in-memory transport pair. It
// exposes exactly the CallTool method the testkit runner needs; Close
// tears down the client session (the paired server session ends when
// the client disconnects). The concrete return type is the SDK's
// *sdk.ClientSession, so a caller already using the Streamable HTTP
// dial helper drives this seam with the same CallTool signature.
type InProcessSession = sdk.ClientSession

// NewInProcess wires the recall tools (via the same newSDKServer
// path the HTTP transport uses) to an in-process client over the SDK's
// in-memory transport pair (sdk.NewInMemoryTransports), and returns a
// connected client session. It exists solely for in-process invocation
// by testkit's error_case runner (queryrunner.go): the runner
// dispatches recall_query arguments through the real handleQuery
// validation path to prove the MCP-tier runtime rejection contract
// (half_life_days, k, max_total) fires without binding a TCP listener —
// it adds NO net.Listen, so the package's one-listener discipline
// (TestMCPLoopback_Structural) is unchanged, and it registers the same
// tool set with identical wire behavior.
//
// deps carries the full Deps bundle; every closure must be non-nil.
// newSDKServer enforces this exactly as the HTTP path does; testkit supplies
// non-nil stubs for the operations it does not exercise.
//
// The returned close func shuts down both the client session and the
// server session; the caller defers it. Not for production; the only
// in-tree caller is testkit.
func NewInProcess(ctx context.Context, deps Deps) (*InProcessSession, func(), error) {
	server := newSDKServer(deps)

	serverTransport, clientTransport := sdk.NewInMemoryTransports()

	// Servers must be connected before clients: the client initializes
	// the MCP session during its own connect.
	serverSession, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("mcp.NewInProcess: server connect: %w", err)
	}

	client := sdk.NewClient(&sdk.Implementation{
		Name:    implName,
		Version: implVersion,
	}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		_ = serverSession.Close()
		return nil, nil, fmt.Errorf("mcp.NewInProcess: client connect: %w", err)
	}

	closeFn := func() {
		_ = clientSession.Close()
		_ = serverSession.Close()
	}
	return clientSession, closeFn, nil
}

// queryToolDescription is the human-facing hint shown in the tool
// manifest. Kept short: the model reads this to decide whether to
// call the tool at all; the field-level docs live in the JSON schema.
const queryToolDescription = "Browse or search items in the recall index (browse / lexical / semantic / hybrid). " +
	"When semantic search is off, every mode but browse and lexical is refused, so use lexical or browse. " +
	"The semantic/hybrid advice below applies when semantic search is on. " +
	"With no text and no mode, returns the filtered items newest-first (browse). " +
	"Browse does NOT rank. Each page returns at most k matches, fewer at the 20,000-character size limit; " +
	"use cursor to continue to older matches. The browse result carries total_matching " +
	"(the full count of matching items) so you can see the magnitude; when it exceeds the returned count and the question is topical, " +
	"ADD QUERY TEXT to rank over the filtered population's FULL history. Match mode to question: exact-token lookups -> lexical " +
	"with the token alone (extra words dilute the match); enumerations (\"every mention of X\") -> lexical, no unrequested filters; " +
	"topical/persona questions about an author -> hybrid; \"most recent N\" -> bare browse, following any returned cursor if a page returns fewer than N " +
	"(ranked order is relevance, not recency). " +
	"With text, dispatches to the named retrieval mode (default: semantic); ranked modes filter-first and rank the ENTIRE filtered population, with no recency window. " +
	"author matches an exact author ID; when you already hold the exact author ID, use author. " +
	"poster takes a poster ID or any name the poster has had (matched exactly) and reports the posters it matched in matched_posters; " +
	"an empty matched_posters means no poster record matched — use author instead. " +
	"Results are the shared paginated envelope: {results, has_more, more_beyond_budget, cursor}; browse responses add total_matching. " +
	"more_beyond_budget is false on every page until a budget-exhausted terminal page flips it true: it means you delivered max_total but more matching items exist — raise max_total to get them. " +
	"A returned cursor resumes the same query on a subsequent call; the cursor is exclusive with all fresh-query parameters. " +
	"On a fresh query (no cursor) the intent parameter is REQUIRED: pass the underlying natural-language question verbatim; it is forbidden alongside a cursor.\n\n" +
	core.QuerySizeDescription

const annotateToolDescription = "Attach tags and key/value entries to an item identified either by item_id (internal ID) or by source + external_id. " +
	"Admin only in a connector deployment: every other caller gets \"admin caller required\". " +
	"Bots are read-only on messages and cannot annotate; they keep what they want to remember in Topics (the recall topic commands and the recall_topic_* tools). " +
	"Tags and entries are additive and idempotent; re-attaching an identical tag or (key,value) pair is a no-op reported in the result. " +
	"No remove-flavored operation exists on this surface by design."

const statusToolDescription = "Report the availability of the query and ingest paths as observed from the recall service. " +
	"Two independent binary path states plus optional upgrade or semantic Catch-Up progress. " +
	"For connector instances with credentials, every caller sees configured and failing credential counts; admin also sees each credential's recorded state, poster identity, duplicate or needed-scope note and request counts. " +
	"Only admin sees an instance's bound Tenant and applicable Cutover Purge state, fixed conversation count, completion time and refusal note. " +
	"A successful cycle with partial credential failure is degraded; a recent successful degraded cycle keeps ingest operational. " +
	"Catch-Up is shown while work remains, semantic search is on, the database and embedder are available, and no upgrade is in progress. " +
	"Admin and open mode see progress counts; every other caller in a connector deployment, or under a config problem, sees only the in-progress flag. " +
	"The result is the shared availability.Status struct. Takes no arguments. " +
	"Always succeeds regardless of path state — a down path is data, not an error."

// statusInputSchema has no properties: recall_status is a nullary tool.
// additionalProperties=false so a caller that passes a stray argument
// sees a schema rejection at the MCP boundary (enforced by
// schemaValidator.validate at the registration wrapper — the SDK's
// method-form AddTool does not validate against this schema itself)
// rather than a silent drop.
const statusInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {}
}`

// queryInputSchema mirrors cmd/recall/query.go's flag surface.
// Filters use the same {key, value?} grammar as --filter — absent
// `value` is the any-value key-exists predicate (core.KV.ValueSet=
// false); present `value` (including empty string) is strict
// equality (core.KV.ValueSet=true). k is a JSON number; absence
// yields core.DefaultK inside the core (KHasValue=false), presence
// (even 0, which the handler then rejects) sets KHasValue=true.
const queryInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "text":           {"type": "string", "description": "query payload; empty or absent is browse"},
    "intent":         {"type": "string", "description": "the underlying natural-language question this query serves; pass it verbatim on fresh queries (required), omit with cursor"},
    "mode":           {"type": "string", "enum": ["browse", "lexical", "semantic", "hybrid"], "description": "retrieval mode; ignored when text is absent"},
    "source":         {"type": "string", "description": "restrict to items from this source"},
    "scope":          {"type": "string", "description": "restrict to items in this scope"},
    "author":         {"type": "string", "description": "restrict to items from this author"},
    "poster":         {"type": "string", "description": "restrict to messages by every poster this value matches: an existing poster ID (<instance>:<native-id>) matches that poster alone; any other value is a name matched exactly (as recall_poster_lookup with exact) across every name a poster has had. Must not be empty after normalization. Every page then carries matched_posters [{poster_id, matched_name, current_name}] in poster ID order (matched_name null for an ID match; [] with no results when nothing matches); narrow by passing a poster_id from it. Fresh-query only."},
    "after":          {"type": "string", "description": "RFC3339 lower bound (inclusive)"},
    "before":         {"type": "string", "description": "RFC3339 upper bound (inclusive)"},
    "filters": {
      "type": "array",
      "description": "metadata-or-annotation predicates; each entry is {key, value?}. Absent value = any-value key-exists; present value (including \"\") = strict equality.",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "key":   {"type": "string"},
          "value": {"type": "string"}
        },
        "required": ["key"]
      }
    },
    "half_life_days": {"type": "number", "description": "recency-bias half-life in days; positive finite. Absent or 0 disables decay."},
    "k":              {"type": "integer", "description": "at most k results per page; absent → core default (25), max 1000"},
    "max_total":      {"type": "integer", "description": "cumulative result-count cap across the cursor chain; absent → core default"},
    "cursor":         {"type": "string", "description": "opaque resume token from a prior page; exclusive with every fresh-query parameter"}
  }
}`

// annotateInputSchema mirrors cmd/recall/annotate.go's flag surface.
// The item reference is either item_id OR (source + external_id) —
// the handler rejects "both" and "neither" the same way the CLI does.
const annotateInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "item_id":     {"type": "integer", "description": "internal item ID (> 0); mutually exclusive with source + external_id"},
    "source":      {"type": "string", "description": "source component of the (source, external_id) reference (paired with external_id)"},
    "external_id": {"type": "string", "description": "external_id component of the (source, external_id) reference (paired with source)"},
    "tags":        {"type": "array", "items": {"type": "string"}, "description": "bare tags to attach (repeatable)"},
    "entries": {
      "type": "array",
      "description": "key/value entries to attach (repeatable)",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "properties": {
          "key":   {"type": "string"},
          "value": {"type": "string"}
        },
        "required": ["key", "value"]
      }
    }
  }
}`

// queryFilterArg is the wire shape of one filters[] entry. Value is
// a *string so json.Unmarshal preserves the "absent vs present"
// distinction the core needs to set KV.ValueSet correctly.
type queryFilterArg struct {
	Key   string  `json:"key"`
	Value *string `json:"value,omitempty"`
}

// queryEntryArg is the wire shape of one annotate entries[] entry.
// Value is required by the schema so a plain string suffices.
type queryEntryArg struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// queryArgs decodes recall_query's arguments. K, MaxTotal, and
// HalfLifeDays are pointers so the handler can mirror the CLI's
// Changed() discipline (an explicit 0 or a negative value is a
// validation error; absence takes the core default). Poster is a pointer
// for the same reason: poster:"" is present and reaches validation.
type queryArgs struct {
	Text         string           `json:"text,omitempty"`
	Intent       string           `json:"intent,omitempty"`
	Mode         string           `json:"mode,omitempty"`
	Source       string           `json:"source,omitempty"`
	Scope        string           `json:"scope,omitempty"`
	Author       string           `json:"author,omitempty"`
	Poster       *string          `json:"poster,omitempty"`
	After        string           `json:"after,omitempty"`
	Before       string           `json:"before,omitempty"`
	Filters      []queryFilterArg `json:"filters,omitempty"`
	HalfLifeDays *float64         `json:"half_life_days,omitempty"`
	K            *int             `json:"k,omitempty"`
	MaxTotal     *int             `json:"max_total,omitempty"`
	Cursor       string           `json:"cursor,omitempty"`
}

// annotateArgs decodes recall_annotate's arguments. ItemID is a
// pointer so 0 (an explicit rejected value) is distinct from
// absence (the "must use source + external_id" branch).
type annotateArgs struct {
	ItemID     *int64          `json:"item_id,omitempty"`
	Source     string          `json:"source,omitempty"`
	ExternalID string          `json:"external_id,omitempty"`
	Tags       []string        `json:"tags,omitempty"`
	Entries    []queryEntryArg `json:"entries,omitempty"`
}

// handlerRejection is the structural mcp_handler stamp-and-return funnel
// shared by every handler. Every PRE-CLOSURE tool-error raise
// site returns handlerRejection(...) so a future site cannot silently skip
// stamping (no Topic tool has a pre-closure site, so none ever reaches
// this funnel): it records exactly one row — class mcp_handler, the attempted
// tool name, the VERBATIM raw arguments (rawArgs pass-through; no
// normalization — the core rejection builder owns {}), and error_text equal
// to the SAME msg string it hands to toolError — then returns the
// (result, nil) pair the handler surfaces to the client. A nil recorder skips
// recording (pre-feature behavior). The tool-error result shape and
// bytes are byte-identical to a bare toolError(msg) call, so wrapping a site
// in this helper never changes the client response.
//
// The MCP no-record set is defined by CLOSURE RETURN VALUES, not core calls:
// only the pre-closure raise sites route through here.
// Post-closure error branches (refusals, reshapeQueryError/reshapeAnnotateError)
// call toolError directly and record nothing.
func handlerRejection(record RejectionRecorderFunc, tool string, rawArgs json.RawMessage, msg string) (*sdk.CallToolResult, error) {
	if record != nil {
		record(core.RejectionMCPHandler, tool, rawArgs, msg)
	}
	return toolError(msg), nil
}

// recorderFrom collapses a handler's trailing variadic recorder to a single
// value: the registration wrapper passes exactly one (deps.RecordRejection,
// itself possibly nil); direct callers that predate handler stamping pass none
// and get the nil-recorder path. The variadic exists solely to keep
// those older three-argument call sites compiling unchanged; the wrappers
// always pass one, so a nil return here means "logging off", never "wired but
// omitted".
func recorderFrom(rec []RejectionRecorderFunc) RejectionRecorderFunc {
	if len(rec) == 0 {
		return nil
	}
	return rec[0]
}

// callerFrom reads the caller's declaration from the PrincipalHeader of
// the HTTP request that carried this one tools/call. It is read
// on every call and never cached: the SDK attaches each POST's own
// headers to the requests that POST carries, so two sessions, or two
// calls on one session, each get their own declaration. A request with no
// HTTP context (the in-process session) carries none, and an absent or
// empty header is no declaration. The value goes straight into the core
// declaration type, which never renders it, and nothing here logs it.
func callerFrom(req *sdk.CallToolRequest) core.CallerDeclaration {
	if req == nil || req.Extra == nil || req.Extra.Header == nil {
		return core.CallerDeclaration{}
	}
	return core.DeclareCaller(req.Extra.Header.Get(PrincipalHeader))
}

// handleQuery decodes recall_query arguments, mirrors the CLI's
// surface validation, and calls the injected QueryFunc. Errors from
// argument parsing or validation surface as tool errors (IsError=
// true); errors from the core surface the same way, a
// core.CursorError taking only the tool prefix because its text
// already names cursor. An invalid mode never reaches the core:
// the schema's retrieval-mode enum is enforced at the registration
// boundary (schemaValidator + reshapeQuerySchemaError), which restates
// it in the shared "mode %q: not a valid retrieval mode …" wording.
func handleQuery(ctx context.Context, req *sdk.CallToolRequest, fn QueryFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	// rawArgs is the verbatim argument payload every pre-closure rejection
	// stamps (json.RawMessage pass-through, no normalization).
	rawArgs := req.Params.Arguments
	var args queryArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, queryToolName, rawArgs, "recall_query: invalid arguments: "+err.Error())
		}
	}

	// --cursor exclusivity, mirroring cmd/recall/query.go's
	// cursorConflictFlags. Naming the offender is required so the
	// caller can drop exactly the wrong parameter rather than
	// reconstructing the prior fresh-query from memory.
	cursorSet := args.Cursor != ""
	if cursorSet {
		var offenders []string
		if args.Text != "" {
			offenders = append(offenders, "text")
		}
		if args.Mode != "" {
			offenders = append(offenders, "mode")
		}
		if args.Source != "" {
			offenders = append(offenders, "source")
		}
		if args.Scope != "" {
			offenders = append(offenders, "scope")
		}
		if args.After != "" {
			offenders = append(offenders, "after")
		}
		if args.Before != "" {
			offenders = append(offenders, "before")
		}
		if args.Author != "" {
			offenders = append(offenders, "author")
		}
		if args.Poster != nil {
			offenders = append(offenders, "poster")
		}
		if len(args.Filters) > 0 {
			offenders = append(offenders, "filters")
		}
		if args.K != nil {
			offenders = append(offenders, "k")
		}
		if args.MaxTotal != nil {
			offenders = append(offenders, "max_total")
		}
		if args.HalfLifeDays != nil {
			offenders = append(offenders, "half_life_days")
		}
		if args.Intent != "" {
			offenders = append(offenders, "intent")
		}
		if len(offenders) > 0 {
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf(
				"recall_query: cursor is exclusive with fresh-query parameters; remove: %s",
				strings.Join(offenders, ", ")))
		}
	} else if strings.TrimSpace(args.Intent) == "" {
		// Intent is required on every fresh query (no cursor).
		// The schema cannot express this conditional requiredness on a
		// flat object, so enforce it here — BEFORE QueryFunc, so no
		// query runs and no query_log row is written.
		return handlerRejection(record, queryToolName, rawArgs, "recall_query: intent is required on fresh queries; pass the underlying natural-language question verbatim")
	}

	// Numeric-surface validation. Mirrors the CLI
	// rejects for --k / --max-total / --half-life-days: an explicit
	// non-positive value is a surface error; absence delegates to
	// the core's default.
	kHasValue := args.K != nil
	kVal := 0
	if kHasValue {
		kVal = *args.K
		if kVal <= 0 {
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf("recall_query: k must be >= 1 (got %d)", kVal))
		}
		if kVal > core.MaxK {
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf("recall_query: k must be <= %d (got %d)", core.MaxK, kVal))
		}
	}
	maxTotal := 0
	if args.MaxTotal != nil {
		maxTotal = *args.MaxTotal
		if maxTotal <= 0 {
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf("recall_query: max_total must be >= 1 (got %d)", maxTotal))
		}
	}
	halfLifeDays := 0.0
	if args.HalfLifeDays != nil {
		halfLifeDays = *args.HalfLifeDays
		switch {
		case math.IsNaN(halfLifeDays):
			return handlerRejection(record, queryToolName, rawArgs, "recall_query: half_life_days must be a positive finite number (got NaN)")
		case math.IsInf(halfLifeDays, 0):
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf("recall_query: half_life_days must be a positive finite number (got %v)", halfLifeDays))
		case halfLifeDays <= 0:
			return handlerRejection(record, queryToolName, rawArgs, fmt.Sprintf("recall_query: half_life_days must be > 0 (got %v)", halfLifeDays))
		}
	}

	afterT, err := parseRFC3339("after", args.After)
	if err != nil {
		return handlerRejection(record, queryToolName, rawArgs, "recall_query: "+err.Error())
	}
	beforeT, err := parseRFC3339("before", args.Before)
	if err != nil {
		return handlerRejection(record, queryToolName, rawArgs, "recall_query: "+err.Error())
	}

	pairs, perr := buildKVPairs(args.Filters)
	if perr != nil {
		return handlerRejection(record, queryToolName, rawArgs, "recall_query: "+perr.Error())
	}

	// Poster filter, presence-aware (poster:"" is present). The
	// core owns normalization; an empty-after-normalization value is the
	// shared validation error, restated in MCP spelling ("recall_query:
	// poster: <reason>", the CLI's "--poster: <reason>") and recorded
	// mcp_handler before the closure.
	if args.Poster != nil {
		if err := core.ValidatePosterFilter(*args.Poster); err != nil {
			return handlerRejection(record, queryToolName, rawArgs, posterValidationMessage(queryToolName, err))
		}
	}

	filter, ferr := core.NewFilter(core.FilterSpec{
		Source: args.Source,
		Scope:  args.Scope,
		Author: args.Author,
		After:  afterT,
		Before: beforeT,
		Pairs:  pairs,
		Poster: args.Poster,
	})
	if ferr != nil {
		// Pre-closure per the boundary rule: the MCP no-record set is
		// defined by CLOSURE RETURN VALUES, not core calls, so this
		// core.NewFilter error stamps mcp_handler. This is the deliberate
		// asymmetry with the CLI's "core call" rule (cmd/recall leaves
		// its NewFilter unwrapped). Unobservable in practice: buildKVPairs
		// above shadows NewFilter's only error (an empty pair key), so this
		// branch is unreachable today — stamped via the uniform helper anyway
		// so the site can never silently skip recording if the shadowing
		// changes.
		return handlerRejection(record, queryToolName, rawArgs, "recall_query: "+ferr.Error())
	}

	page, qerr := fn(ctx, core.PageRequest{
		Filter:       filter,
		K:            kVal,
		KHasValue:    kHasValue,
		Text:         args.Text,
		Intent:       args.Intent,
		Mode:         coretype.RetrievalMode(args.Mode),
		MaxTotal:     maxTotal,
		Cursor:       args.Cursor,
		HalfLifeDays: halfLifeDays,
		Caller:       callerFrom(req),
	})
	if qerr != nil {
		// Query refusal: the reason text stays byte-identical and
		// the request id rides ADJACENT to it — a newline-separated
		// request_id line appended to the SAME TextContent, never a
		// second content block. Empty id (refused continuation of a
		// pre-feature cursor) → no line, payload byte-identical to today.
		// Non-refusal errors keep flowing through reshapeQueryError.
		//
		// Access refusal (config error, visibility config
		// missing, caller identity missing, caller not recognized):
		// the bare fixed text — no
		// tool-name prefix, no request_id line (core logs a refused
		// fresh query's request id but never returns it), never the
		// declared value — byte-identical to the CLI's text after its
		// "recall: " prefix, so a wrong admin secret and an unknown ID
		// give the same tool result. A closure return, so never
		// recorded as an mcp_handler rejection.
		var access *core.AccessRefusalError
		if errors.As(qerr, &access) {
			return toolError(access.Text), nil
		}
		var refusal *core.QueryRefusalError
		if errors.As(qerr, &refusal) {
			msg := refusal.Reason
			if refusal.RequestID != "" {
				msg += "\nrequest_id: " + refusal.RequestID
			}
			return toolError(msg), nil
		}
		return toolError(reshapeQueryError(qerr)), nil
	}
	return renderPage(page)
}

// handleAnnotate decodes recall_annotate arguments, validates the
// item reference discriminator + entries, and calls the injected
// AnnotateFunc. Core-level typed errors (empty payload, invalid
// tag/key, item-not-found) surface as tool errors with their own
// error strings — those messages already identify the offending
// input; naming the MCP parameter would duplicate the reference.
func handleAnnotate(ctx context.Context, req *sdk.CallToolRequest, fn AnnotateFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	// rawArgs is the verbatim argument payload every pre-closure rejection
	// stamps (json.RawMessage pass-through, no normalization).
	rawArgs := req.Params.Arguments
	var args annotateArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, annotateToolName, rawArgs, "recall_annotate: invalid arguments: "+err.Error())
		}
	}

	ref, rerr := buildItemRef(args)
	if rerr != nil {
		// Single raise site funnelling all four buildItemRef rejections (both
		// forms; neither; item_id <= 0; unpaired source/external_id).
		return handlerRejection(record, annotateToolName, rawArgs, "recall_annotate: "+rerr.Error())
	}

	entries := make([]core.AnnotateEntry, 0, len(args.Entries))
	for _, e := range args.Entries {
		entries = append(entries, core.AnnotateEntry{Key: e.Key, Value: e.Value})
	}

	res, aerr := fn(ctx, core.AnnotateRequest{
		Ref:     ref,
		Tags:    append([]string(nil), args.Tags...),
		Entries: entries,
		Caller:  callerFrom(req),
	})
	if aerr != nil {
		// Admin only (core annotate.go): every caller but admin in a
		// connector deployment gets the operator-command refusal, its
		// bare fixed text like an access refusal below, byte-identical to
		// the CLI's text after its "recall: " prefix.
		var operator *core.OperatorRefusalError
		if errors.As(aerr, &operator) {
			return toolError(operator.Error()), nil
		}
		// Access refusal: the bare fixed text, as in
		// handleQuery (no prefix, no request_id line, not recorded).
		var access *core.AccessRefusalError
		if errors.As(aerr, &access) {
			return toolError(access.Text), nil
		}
		// Ingest refusal: return the bare reason string
		// with NO "recall_annotate:" prefix so the tool error text
		// carries the reason CONSTANT verbatim. Same identity property
		// the query-side refusal above upholds.
		var iref *core.IngestRefusalError
		if errors.As(aerr, &iref) {
			return toolError(iref.Reason), nil
		}
		return toolError("recall_annotate: " + reshapeAnnotateError(aerr)), nil
	}
	return renderAnnotate(res)
}

// buildItemRef enforces the "exactly one form" contract that
// cmd/recall/annotate.go's parseAnnotateRef pins: item_id XOR
// (source + external_id); neither and both are validation errors
// naming the conflict. A zero item_id (explicit) is rejected the
// same way the CLI rejects a non-positive positional argument.
func buildItemRef(args annotateArgs) (core.ItemRef, error) {
	haveID := args.ItemID != nil
	haveSource := args.Source != ""
	haveExternal := args.ExternalID != ""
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
		id := *args.ItemID
		if id <= 0 {
			return core.ItemRef{}, fmt.Errorf("item reference: item_id %d: must be > 0", id)
		}
		return core.ItemRefByID(id), nil
	}
	if !haveSource || !haveExternal {
		return core.ItemRef{}, fmt.Errorf(
			"item reference: source and external_id must be supplied together (got source=%q, external_id=%q)",
			args.Source, args.ExternalID)
	}
	return core.ItemRefByExternal(args.Source, args.ExternalID), nil
}

// buildKVPairs converts wire filter entries into core.KV. The
// pointer-nil-ness of Value is the ValueSet discriminator: nil ⇒
// any-value key-exists (bare `--filter <key>` on the CLI); non-nil
// ⇒ strict equality (including the empty-string form). An empty
// key is a validation error naming the entry position.
func buildKVPairs(in []queryFilterArg) ([]core.KV, error) {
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

// parseRFC3339 is the MCP equivalent of cmd/recall/query.go's
// parseTimeFlag. The name argument becomes the offending field
// signposted in the error message.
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

// reshapeQueryError prefixes core's non-refusal query errors with the
// tool name. A core.CursorError's text already names the parameter
// ("cursor: <reason>"), so it too takes only the tool prefix.
// An invalid mode is not reshaped here; the schema enum rejects it at
// the registration boundary (see reshapeQuerySchemaError) so it never
// reaches the core.
func reshapeQueryError(err error) string {
	// Query refusal (QueryRefusalError) is handled at the call site
	// in handleQuery, not here: the refusal carries a request id that
	// must ride adjacent to the bare reason constant, so the seam that
	// emits it lives where the typed error is still in hand. This
	// function shapes only the remaining non-refusal query errors.
	var cerr *core.CursorError
	if errors.As(err, &cerr) {
		return "recall_query: " + cerr.Error()
	}
	return "recall_query: " + err.Error()
}

// handleStatus fans out to the injected StatusFunc, with this request's
// caller declaration (callerFrom), and renders the shared
// availability.Status. The status tool
// ALWAYS returns a success result — a down path is data, not an error.
// The tool takes no arguments. The schema declaration alone never
// enforced that: the SDK's method-form AddTool does not validate
// arguments against the input schema, so additionalProperties=false was
// advisory metadata only. Enforcement now happens in the
// registration wrapper (schemaValidator.validate) before this runs; the
// probe below is retained as defense in depth for any client the wrapper
// somehow bypasses.
// The recorder is a trailing variadic so the registration wrapper threads
// deps.RecordRejection while direct callers that predate handler-level
// stamping (the in-package render tests) invoke the three-argument form and
// get the nil-recorder path — pre-feature behavior — unchanged. At
// most one recorder is passed; recorderFrom collapses the slice.
func handleStatus(ctx context.Context, req *sdk.CallToolRequest, fn StatusFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	if len(rawArgs) > 0 {
		// Defense in depth: schemaValidator.validate already rejects a
		// non-empty object upstream (additionalProperties=false). If a
		// caller somehow reaches here with a non-"{}" body, name the
		// constraint rather than pretend to render.
		var probe map[string]any
		if err := json.Unmarshal(rawArgs, &probe); err != nil {
			return handlerRejection(record, statusToolName, rawArgs, "recall_status: invalid arguments: "+err.Error())
		}
		if len(probe) > 0 {
			return handlerRejection(record, statusToolName, rawArgs, "recall_status: takes no arguments")
		}
	}
	return renderStatus(fn(ctx, callerFrom(req)))
}

// reshapeAnnotateError trims the core's already-clear messages onto
// the MCP surface. Same intent as cmd/recall/annotate.go's
// reshapeAnnotateError: name the requirement in language the
// caller can act on.
func reshapeAnnotateError(err error) string {
	var empty *core.EmptyAnnotateError
	if errors.As(err, &empty) {
		return "at least one tag or entry is required"
	}
	var inv *core.InvalidAnnotationInputError
	if errors.As(err, &inv) {
		switch inv.Field {
		case "tag":
			return fmt.Sprintf("tags[%d]: %s", inv.Index, inv.Reason)
		case "key":
			return fmt.Sprintf("entries[%d]: key %s", inv.Index, inv.Reason)
		}
	}
	return err.Error()
}

// posterListToolDescription and posterGetToolDescription are the
// poster tools' manifest hints.
const posterListToolDescription = "List poster records sorted by poster ID ascending (bytewise). " +
	"Each record is {id, current_name, names[{name, first_seen, last_seen, current}], is_bot, gone, source_identities}; " +
	"current_name, is_bot and gone are null when unknown. " +
	"Optional filters combine with AND: bot (an unknown flag matches neither value), " +
	"source (a connector instance name, never a kind; no match gives an empty page), " +
	"include_gone (default true; false drops posters known to be gone). " +
	"Results are the shared paginated page {results, has_more, more_beyond_budget, cursor}: " +
	"k is the page size (default 25, max 1000), max_total the delivery budget across the chain (default 100). " +
	"A returned cursor resumes the same list and is exclusive with every other parameter; it resumes only this tool. " +
	core.PosterNotPrivateSentence

const posterGetToolDescription = "Get one poster's record by poster_id (<instance>:<native-id>): its current name, " +
	"every known name with first- and last-seen observation times (RFC 3339 UTC), its bot and gone flags (null when unknown) " +
	"and its linked source identities. An unknown poster_id is a not-found tool error naming the ID. " +
	core.PosterNotPrivateSentence

// posterListInputSchema mirrors `recall poster list`'s flag surface.
// Every parameter is optional; bot, k and max_total are
// presence-tracked by the handler. No identity parameter.
const posterListInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "bot":          {"type": "boolean", "description": "keep only posters whose bot flag is this value; absent means no bot filter (an unknown flag matches neither value)"},
    "source":       {"type": "string", "description": "keep only posters of this connector instance (an instance name, never a kind); must not be empty"},
    "include_gone": {"type": "boolean", "default": true, "description": "include posters known to be gone"},
    "k":            {"type": "integer", "description": "page size; absent → 25, max 1000"},
    "max_total":    {"type": "integer", "description": "delivery budget across the cursor chain; absent → 100"},
    "cursor":       {"type": "string", "description": "opaque resume token from a prior recall_poster_list page; exclusive with every other parameter"}
  }
}`

// posterGetInputSchema mirrors `recall poster get <poster-id>`: the
// positional is the CLI form of poster_id.
const posterGetInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "poster_id": {"type": "string", "description": "poster ID <instance>:<native-id>, e.g. work:U0EXAMPLE01"}
  },
  "required": ["poster_id"]
}`

// posterListArgs decodes recall_poster_list's arguments. Every fresh
// parameter is a pointer so presence is tracked: an explicit value
// (bot=false, k=0, source="") is distinct from absence. An empty cursor
// is absent, as on recall_query.
type posterListArgs struct {
	Bot         *bool   `json:"bot,omitempty"`
	Source      *string `json:"source,omitempty"`
	IncludeGone *bool   `json:"include_gone,omitempty"`
	K           *int    `json:"k,omitempty"`
	MaxTotal    *int    `json:"max_total,omitempty"`
	Cursor      string  `json:"cursor,omitempty"`
}

// posterGetArgs decodes recall_poster_get's arguments.
type posterGetArgs struct {
	PosterID string `json:"poster_id"`
}

// posterValidationMessage restates a core poster validation failure in
// MCP spelling (the canonical core.PosterParam names are the MCP
// parameter names) with recall_query's conventions after the tool-name
// prefix: the query's cursor-exclusivity wording naming each offending
// parameter; "<param> <reason>" for a bound on a paged parameter, as
// recall_query words "k must be >= 1 (got 0)"; and "<param>: <reason>"
// for a missing or malformed value (poster_id, lookup's name, the query
// poster filter), as
// recall_query words "after: not a valid RFC3339 timestamp". The
// positionals are poster_id, lookup's name and the membership reads'
// conversation, plus fetch's ids. The CLI restates the same core errors in its own
// spelling (cmd/recall/poster.go).
func posterValidationMessage(tool string, err error) string {
	var conflict *core.PosterCursorConflictError
	if errors.As(err, &conflict) {
		names := make([]string, len(conflict.Offenders))
		for i, p := range conflict.Offenders {
			names[i] = string(p)
		}
		return tool + ": cursor is exclusive with fresh-query parameters; remove: " + strings.Join(names, ", ")
	}
	var verr *core.PosterValidationError
	if errors.As(err, &verr) {
		if verr.Param == core.PosterParamPosterID || verr.Param == core.PosterParamName || verr.Param == core.PosterParamPoster || verr.Param == core.PosterParamConversation || verr.Param == core.PosterParamIDs {
			return tool + ": " + string(verr.Param) + ": " + verr.Reason
		}
		return tool + ": " + string(verr.Param) + " " + verr.Reason
	}
	return tool + ": " + err.Error()
}

// handlePosterList decodes recall_poster_list arguments, rejects an
// invalid request through the core's exposed validation before the
// closure (recorded mcp_handler), calls the injected PosterListFunc and
// renders the shared page. Closure errors are tool errors and record
// nothing: a cursor the core cannot decode — another operation's
// included — is the tool name and the codec's message, which already
// starts "cursor: " and carries the re-issue guidance, as on
// recall_query.
func handlePosterList(ctx context.Context, req *sdk.CallToolRequest, fn PosterListFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args posterListArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, posterListToolName, rawArgs, posterListToolName+": invalid arguments: "+err.Error())
		}
	}
	listReq := core.PosterListRequest{
		Bot:         args.Bot,
		Source:      args.Source,
		IncludeGone: args.IncludeGone,
		K:           args.K,
		MaxTotal:    args.MaxTotal,
		Cursor:      args.Cursor,
	}
	if err := core.ValidatePosterListRequest(listReq); err != nil {
		return handlerRejection(record, posterListToolName, rawArgs, posterValidationMessage(posterListToolName, err))
	}

	page, err := fn(ctx, listReq)
	if err != nil {
		var cerr *core.CursorError
		if errors.As(err, &cerr) {
			return toolError(posterListToolName + ": " + cerr.Error()), nil
		}
		return toolError(posterValidationMessage(posterListToolName, err)), nil
	}
	return renderPosterPage(page)
}

// handlePosterGet decodes recall_poster_get arguments, rejects a
// malformed poster_id before the closure (recorded mcp_handler), calls
// the injected PosterGetFunc and renders the shared record. An unknown
// ID is a closure result — a tool error carrying the core's
// "poster not found: <id>" after the tool-name prefix, recording
// nothing, as recall_annotate's unknown item is.
func handlePosterGet(ctx context.Context, req *sdk.CallToolRequest, fn PosterGetFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args posterGetArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, posterGetToolName, rawArgs, posterGetToolName+": invalid arguments: "+err.Error())
		}
	}
	if err := core.ValidatePosterID(args.PosterID); err != nil {
		return handlerRejection(record, posterGetToolName, rawArgs, posterValidationMessage(posterGetToolName, err))
	}

	res, err := fn(ctx, args.PosterID)
	if err != nil {
		return toolError(posterValidationMessage(posterGetToolName, err)), nil
	}
	return renderPosterRecord(res)
}

// posterLookupToolDescription is recall_poster_lookup's manifest hint:
// the match kinds, the threshold, no auto-pick, exact mode and
// the paging caveat.
const posterLookupToolDescription = "Look up posters by name. name is matched against every name each poster has ever been observed using, " +
	"after normalization (case, accents, extra whitespace and one leading @ are ignored). " +
	"Match kinds, best first: exact (the whole name equals name; the only kind that scores 1), prefix, substring, " +
	"typo (1 or 2 edits, by length), phonetic (sounds alike, by Double Metaphone) and ngram (shared character trigrams). " +
	"Each poster appears once, under its best-matching name, and every poster scoring at least 0.30 is returned, " +
	"ranked by score descending then poster_id ascending. Nothing is auto-picked: when several posters match, " +
	"all of them are returned and the choice is yours. " +
	"Each result is {poster_id, matched_name, matched_name_is_current, current_name, score, match_kind}; " +
	"current_name is null when unknown. " +
	"exact=true returns only posters with a name equal to name after normalization (score 1, match_kind exact). " +
	"Results are the shared paginated page {results, has_more, more_beyond_budget, cursor}: " +
	"k is the page size (default 25, max 1000), max_total the delivery budget across the chain (default 100). " +
	"A returned cursor resumes the same lookup (same name and mode), is exclusive with every other parameter " +
	"and resumes only this tool. Each page re-ranks the current data, so a lookup chain may skip or repeat " +
	"a poster whose names change while the chain is being paged. " +
	core.PosterNotPrivateSentence

// posterLookupInputSchema mirrors `recall poster lookup <name>`'s
// surface: the positional is the CLI form of name. name is
// required only on a fresh lookup, which a flat schema cannot express,
// so the handler enforces it. No identity parameter.
const posterLookupInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "name":      {"type": "string", "description": "the name to look up; required unless cursor is given. Case, accents, extra whitespace and one leading @ are ignored"},
    "exact":     {"type": "boolean", "default": false, "description": "return only posters with a name equal to name after normalization"},
    "k":         {"type": "integer", "description": "page size; absent → 25, max 1000"},
    "max_total": {"type": "integer", "description": "delivery budget across the cursor chain; absent → 100"},
    "cursor":    {"type": "string", "description": "opaque resume token from a prior recall_poster_lookup page; exclusive with every other parameter"}
  }
}`

// posterLookupArgs decodes recall_poster_lookup's arguments. Every
// fresh parameter is a pointer so presence is tracked: an explicit value
// (name="", exact=false, k=0) is distinct from absence. An empty cursor
// is absent, as on recall_query. The name is passed through raw: this
// binding never normalizes it, so name="" reaches the core and gets its
// empty-after-normalization error.
type posterLookupArgs struct {
	Name     *string `json:"name,omitempty"`
	Exact    *bool   `json:"exact,omitempty"`
	K        *int    `json:"k,omitempty"`
	MaxTotal *int    `json:"max_total,omitempty"`
	Cursor   string  `json:"cursor,omitempty"`
}

// handlePosterLookup decodes recall_poster_lookup arguments, rejects an
// invalid request through the core's exposed validation before the
// closure (recorded mcp_handler): cursor exclusivity naming every
// offender, name missing on a fresh lookup, and the k and max_total
// bounds. It then calls the injected PosterLookupFunc and renders the
// shared page. Closure errors are tool errors and record nothing: a name
// empty after normalization ("name: must not be empty after
// normalization") and a cursor the core cannot decode — another
// operation's included — as the tool name and the codec's message
// (already starting "cursor: "), as on recall_query.
func handlePosterLookup(ctx context.Context, req *sdk.CallToolRequest, fn PosterLookupFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args posterLookupArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, posterLookupToolName, rawArgs, posterLookupToolName+": invalid arguments: "+err.Error())
		}
	}
	lookupReq := core.PosterLookupRequest{
		Name:     args.Name,
		Exact:    args.Exact,
		K:        args.K,
		MaxTotal: args.MaxTotal,
		Cursor:   args.Cursor,
	}
	if err := core.ValidatePosterLookupRequest(lookupReq); err != nil {
		return handlerRejection(record, posterLookupToolName, rawArgs, posterValidationMessage(posterLookupToolName, err))
	}

	page, err := fn(ctx, lookupReq)
	if err != nil {
		var cerr *core.CursorError
		if errors.As(err, &cerr) {
			return toolError(posterLookupToolName + ": " + cerr.Error()), nil
		}
		return toolError(posterValidationMessage(posterLookupToolName, err)), nil
	}
	return renderPosterLookupPage(page)
}

// membershipCallerDescription is the membership tools' shared closing
// sentence: the caller gate's refusals as a tool caller meets
// them.
const membershipCallerDescription = "Conversation membership is protected: in a connector deployment with enforcement on, " +
	"an undeclared or unrecognized caller is refused, and without visibility.yaml every caller but admin is refused " +
	"(visibility config missing); while a recall config file is invalid, every caller is refused, admin included."

// posterConversationsToolDescription and
// conversationMembersToolDescription are the membership tools'
// manifest hints.
const posterConversationsToolDescription = "List the conversations where a poster is a current member, limited to the conversations you can see " +
	"(the same conversations your message reads see; admin: all). poster_id is <instance>:<native-id>. " +
	"Each result is {conversation, current_name, kind, first_seen, last_seen}: the conversation reference, its current name " +
	"(null when unknown), its kind, and when recall first and last observed the membership (RFC 3339 UTC). " +
	"Sorted by conversation reference ascending (bytewise). A malformed poster_id is an error; an unknown poster gives an empty page. " +
	"Results are the shared paginated page {results, has_more, more_beyond_budget, cursor}: " +
	"k is the page size (default 25, max 1000), max_total the delivery budget across the chain (default 100). " +
	"A returned cursor resumes the same listing, is exclusive with every other parameter and resumes only this tool. " +
	membershipCallerDescription

const conversationMembersToolDescription = "List the current members of a conversation you can see " +
	"(the same conversations your message reads see; admin: any). conversation is <instance>:<native-conversation-id>. " +
	"Each result is {poster_id, current_name, is_bot, gone}; current_name, is_bot and gone are null when unknown. " +
	"humans_only (boolean, default false) selects only known non-bots before paging and omits is_bot from results. " +
	"Sorted by poster_id ascending (bytewise). A malformed conversation is an error. A conversation you cannot see " +
	"and one that does not exist give the same empty page. " +
	"Results are the shared paginated page {results, has_more, more_beyond_budget, cursor}: " +
	"k is the page size (default 25, max 1000), max_total the delivery budget across the chain (default 100). " +
	"A returned cursor keeps the filter, is exclusive with every other parameter (even humans_only=false) and resumes only this tool. " +
	membershipCallerDescription

// posterConversationsInputSchema mirrors `recall poster conversations
// <poster-id>`'s surface: the positional is the CLI form of
// poster_id. poster_id is required only on a fresh request, which a flat
// schema cannot express, so the handler enforces it. No identity
// parameter: the caller is declared out of band (PrincipalHeader).
const posterConversationsInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "poster_id": {"type": "string", "description": "poster ID <instance>:<native-id>, e.g. work:U0EXAMPLE01; required unless cursor is given"},
    "k":         {"type": "integer", "description": "page size; absent → 25, max 1000"},
    "max_total": {"type": "integer", "description": "delivery budget across the cursor chain; absent → 100"},
    "cursor":    {"type": "string", "description": "opaque resume token from a prior recall_poster_conversations page; exclusive with every other parameter"}
  }
}`

// conversationMembersInputSchema mirrors `recall conversation members
// <conversation-ref>`'s surface: the positional is the CLI form
// of conversation, required only on a fresh request (enforced by the
// handler). No identity parameter.
const conversationMembersInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "conversation": {"type": "string", "description": "conversation reference <instance>:<native-conversation-id>, e.g. work:C0EXAMPLE01; required unless cursor is given"},
    "k":            {"type": "integer", "description": "page size; absent → 25, max 1000"},
    "max_total":    {"type": "integer", "description": "delivery budget across the cursor chain; absent → 100"},
    "humans_only": {"type": "boolean", "description": "only members known not to be bots; omit is_bot; absent or false → unfiltered"},
    "cursor":       {"type": "string", "description": "opaque resume token from a prior recall_conversation_members page; exclusive with every other parameter"}
  }
}`

// posterConversationsArgs decodes recall_poster_conversations'
// arguments. Every fresh parameter is a pointer so presence is tracked:
// an explicit value (poster_id="", k=0) is distinct from absence. An
// empty cursor is absent, as on recall_query.
type posterConversationsArgs struct {
	PosterID *string `json:"poster_id,omitempty"`
	K        *int    `json:"k,omitempty"`
	MaxTotal *int    `json:"max_total,omitempty"`
	Cursor   string  `json:"cursor,omitempty"`
}

// conversationMembersArgs decodes recall_conversation_members'
// arguments, under the same presence rules as posterConversationsArgs.
type conversationMembersArgs struct {
	HumansOnly   *bool   `json:"humans_only,omitempty"`
	Conversation *string `json:"conversation,omitempty"`
	K            *int    `json:"k,omitempty"`
	MaxTotal     *int    `json:"max_total,omitempty"`
	Cursor       string  `json:"cursor,omitempty"`
}

// membershipClosureError renders an error returned FROM a membership or fetch
// closure as a tool error (recording nothing: closure results are never
// mcp_handler rejections). A caller refusal is its bare fixed text — no
// tool-name prefix, no request_id line, never the declared value —
// byte-identical to the CLI's text after its "recall: " prefix, as on
// recall_query. A cursor the core cannot decode, another operation's
// included, is the tool name and the codec's message, which already
// starts "cursor: " and carries the re-issue guidance, as on
// recall_query.
func membershipClosureError(tool string, err error) *sdk.CallToolResult {
	var access *core.AccessRefusalError
	if errors.As(err, &access) {
		return toolError(access.Text)
	}
	var cerr *core.CursorError
	if errors.As(err, &cerr) {
		return toolError(tool + ": " + cerr.Error())
	}
	return toolError(posterValidationMessage(tool, err))
}

// handlePosterConversations decodes recall_poster_conversations
// arguments, rejects an invalid request through the core's exposed
// validation before the closure (recorded mcp_handler): cursor
// exclusivity naming every offender, poster_id missing on a fresh request
// or malformed, and the k and max_total bounds. It then calls the
// injected PosterConversationsFunc with this request's caller declaration
// and renders the shared page; closure errors go through
// membershipClosureError.
func handlePosterConversations(ctx context.Context, req *sdk.CallToolRequest, fn PosterConversationsFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args posterConversationsArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, posterConversationsToolName, rawArgs, posterConversationsToolName+": invalid arguments: "+err.Error())
		}
	}
	coreReq := core.PosterConversationsRequest{
		PosterID: args.PosterID,
		K:        args.K,
		MaxTotal: args.MaxTotal,
		Cursor:   args.Cursor,
	}
	if err := core.ValidatePosterConversationsRequest(coreReq); err != nil {
		return handlerRejection(record, posterConversationsToolName, rawArgs, posterValidationMessage(posterConversationsToolName, err))
	}
	coreReq.Caller = callerFrom(req)

	page, err := fn(ctx, coreReq)
	if err != nil {
		return membershipClosureError(posterConversationsToolName, err), nil
	}
	return renderPosterConversationsPage(page)
}

// handleConversationMembers is handlePosterConversations for
// recall_conversation_members, with conversation in place of poster_id.
func handleConversationMembers(ctx context.Context, req *sdk.CallToolRequest, fn ConversationMembersFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args conversationMembersArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, conversationMembersToolName, rawArgs, conversationMembersToolName+": invalid arguments: "+err.Error())
		}
	}
	coreReq := core.ConversationMembersRequest{
		Conversation: args.Conversation,
		HumansOnly:   args.HumansOnly,
		K:            args.K,
		MaxTotal:     args.MaxTotal,
		Cursor:       args.Cursor,
	}
	if err := core.ValidateConversationMembersRequest(coreReq); err != nil {
		return handlerRejection(record, conversationMembersToolName, rawArgs, posterValidationMessage(conversationMembersToolName, err))
	}
	coreReq.Caller = callerFrom(req)

	page, err := fn(ctx, coreReq)
	if err != nil {
		return membershipClosureError(conversationMembersToolName, err), nil
	}
	return renderConversationMembersPage(page)
}

// fetchInputSchema leaves presence, count and range to shared core validation.
// Caller declaration is out of band, never a tool argument.
const fetchInputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "ids": {"type": "array", "items": {"type": "integer"}, "description": "item_id values from query constituents or matched_constituents; 1 to 1000 IDs on a fresh call"},
    "cursor": {"type": "string", "description": "opaque resume token from a prior recall_fetch response; exclusive with ids"}
  }
}`

// fetchArgs preserves omitted versus explicitly empty IDs and decodes directly
// into int64 values from the raw arguments, without floating-point conversion.
type fetchArgs struct {
	IDs    *[]int64 `json:"ids,omitempty"`
	Cursor string   `json:"cursor,omitempty"`
}

// handleFetch follows the membership boundary: validate before reading this
// request's caller and invoking core; closure errors never stamp a rejection.
func handleFetch(ctx context.Context, req *sdk.CallToolRequest, fn FetchFunc, rec ...RejectionRecorderFunc) (*sdk.CallToolResult, error) {
	record := recorderFrom(rec)
	rawArgs := req.Params.Arguments
	var args fetchArgs
	if len(rawArgs) > 0 {
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return handlerRejection(record, fetchToolName, rawArgs, fetchToolName+": invalid arguments: "+err.Error())
		}
	}
	coreReq := core.FetchRequest{IDs: args.IDs, Cursor: args.Cursor}
	if err := core.ValidateFetchRequest(coreReq); err != nil {
		return handlerRejection(record, fetchToolName, rawArgs, posterValidationMessage(fetchToolName, err))
	}
	coreReq.Caller = callerFrom(req)
	response, err := fn(ctx, coreReq)
	if err != nil {
		return membershipClosureError(fetchToolName, err), nil
	}
	return renderFetchResponse(response)
}
