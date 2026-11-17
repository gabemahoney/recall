package mcp

// Result rendering for the MCP surface.
// Two shapes:
//
//   - renderPage and renderFetchResponse encode the shared *core.Page and
//     *core.FetchResponse as JSON, including a trailing newline, and return
//     it as BOTH structured (StructuredContent — the machine
//     contract, byte-identical to the CLI's --json output) and
//     unstructured (a single TextContent carrying the same JSON
//     text — the fallback for MCP clients that do not consume
//     structuredContent).
//   - renderAnnotate, renderStatus, renderPosterPage,
//     renderPosterRecord, renderPosterLookupPage,
//     renderPosterConversationsPage and renderConversationMembersPage
//     do the same for core.AnnotateResult, availability.Status,
//     *core.PosterPage, core.PosterRecord, *core.PosterLookupPage,
//     *core.PosterConversationsPage and *core.ConversationMembersPage.
//
// The dual rendering is deliberate. JSON tags on the
// core structs are the single serialization source; the SDK's
// ToolHandlerFor auto-populates Content from StructuredContent, but
// this package uses the raw AddTool form (schema is hand-written)
// so we serialize once and attach the identical bytes to both
// fields explicitly.

import (
	"encoding/json"
	"fmt"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// renderPage builds a CallToolResult whose StructuredContent is the
// shared *core.Page and whose Content is a single TextContent
// carrying the same JSON bytes. The two representations are keyed
// on the shared core.EncodeQueryPage encoding so a client reading the text
// content sees byte-identical output to a client reading the
// structured content.
func renderPage(page *core.Page) (*sdk.CallToolResult, error) {
	buf, err := core.EncodeQueryPage(page)
	if err != nil {
		// A marshal failure on a core.Page is a programmer error
		// (the shape is serialisable) — surface it
		// as a tool error so the model sees the reason rather than
		// a protocol fault.
		return toolError(fmt.Sprintf("recall_query: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: page,
	}, nil
}

// renderFetchResponse attaches the shared encoder's exact bytes, including its
// trailing newline, and the same response value as structured content.
func renderFetchResponse(response *core.FetchResponse) (*sdk.CallToolResult, error) {
	buf, err := core.EncodeFetchResponse(response)
	if err != nil {
		return toolError(fmt.Sprintf("%s: encode result: %v", fetchToolName, err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: response,
	}, nil
}

// renderAnnotate builds a CallToolResult whose StructuredContent is
// a verbatim core.AnnotateResult and whose Content mirrors the same
// JSON bytes as text. Same rationale as renderPage.
func renderAnnotate(res core.AnnotateResult) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("recall_annotate: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: res,
	}, nil
}

// renderStatus builds a CallToolResult whose StructuredContent is the
// shared availability.Status and whose Content is a single TextContent
// carrying the same JSON bytes. Same MarshalIndent + dual-attach
// discipline as renderPage / renderAnnotate — a client reading the
// text content sees byte-identical output to a client reading the
// structured content.
func renderStatus(s availability.Status) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("recall_status: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: s,
	}, nil
}

// toolError wraps a validation-or-core-error message in a
// CallToolResult with IsError=true. Per the SDK's guidance on
// CallToolResult.IsError, tool-execution errors go into Content
// with IsError=true — never as protocol-level errors — so the
// model can see the error text and self-correct.
func toolError(msg string) *sdk.CallToolResult {
	return &sdk.CallToolResult{
		IsError: true,
		Content: []sdk.Content{
			&sdk.TextContent{Text: msg},
		},
	}
}

// renderPosterPage builds a CallToolResult whose StructuredContent is
// the shared *core.PosterPage and whose Content is a single TextContent
// carrying the same JSON bytes — the bytes `recall poster list --json`
// prints. Same marshal-once, dual-attach discipline as renderPage.
func renderPosterPage(page *core.PosterPage) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("recall_poster_list: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: page,
	}, nil
}

// renderPosterRecord builds a CallToolResult whose StructuredContent is
// the shared core.PosterRecord and whose Content mirrors the same JSON
// bytes — the bytes `recall poster get --json` prints.
func renderPosterRecord(rec core.PosterRecord) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("recall_poster_get: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: rec,
	}, nil
}

// renderPosterLookupPage builds a CallToolResult whose StructuredContent
// is the shared *core.PosterLookupPage and whose Content mirrors the
// same JSON bytes — the bytes `recall poster lookup --json` prints. Same
// marshal-once, dual-attach discipline as renderPage.
func renderPosterLookupPage(page *core.PosterLookupPage) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("recall_poster_lookup: encode result: %v", err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: page,
	}, nil
}

// renderPosterConversationsPage builds a CallToolResult whose
// StructuredContent is the shared *core.PosterConversationsPage and whose
// Content mirrors the same JSON bytes — the bytes `recall poster
// conversations --json` prints. Same marshal-once, dual-attach discipline
// as renderPage.
func renderPosterConversationsPage(page *core.PosterConversationsPage) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("%s: encode result: %v", posterConversationsToolName, err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: page,
	}, nil
}

// renderConversationMembersPage builds a CallToolResult whose
// StructuredContent is the shared *core.ConversationMembersPage and whose
// Content mirrors the same JSON bytes — the bytes `recall conversation
// members --json` prints. Same marshal-once, dual-attach discipline as
// renderPage.
func renderConversationMembersPage(page *core.ConversationMembersPage) (*sdk.CallToolResult, error) {
	buf, err := json.MarshalIndent(page, "", "  ")
	if err != nil {
		return toolError(fmt.Sprintf("%s: encode result: %v", conversationMembersToolName, err)), nil
	}
	return &sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.TextContent{Text: string(buf)},
		},
		StructuredContent: page,
	}, nil
}
