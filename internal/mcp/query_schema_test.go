package mcp

// recall_query schema-description tests (SR-9.3, MCP half). poster_test.go
// and status_test.go pin the input-schema declarations of the poster and
// status tools; this file pins what the recall_query tool advertises about
// its poster filter, as an MCP client sees it over tools/list:
//
//   - the input schema declares `poster` as a string property with a
//     non-empty description;
//   - the tool description mentions the poster filter.
//
// Stable substring and non-empty checks only — no description prose is
// pinned, so rewording passes while dropping the property, its description
// or the tool-description mention fails. The schema-boundary accept/reject
// decision stays in enforcement_test.go. It drives the real registration
// path through enforcement_test.go's newEnforcementSession and adds no
// fixture of its own.

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// listedQueryTool returns recall_query as tools/list advertises it.
func listedQueryTool(t *testing.T) *sdk.Tool {
	t.Helper()
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	for _, tool := range res.Tools {
		if tool.Name == queryToolName {
			return tool
		}
	}
	t.Fatalf("tools/list does not advertise %s", queryToolName)
	return nil
}

// TestQuerySchema_PosterPropertyDescribed pins that the advertised
// recall_query input schema declares poster as a string property with a
// non-empty description.
func TestQuerySchema_PosterPropertyDescribed(t *testing.T) {
	tool := listedQueryTool(t)
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		t.Fatalf("marshal input schema: %v", err)
	}
	var schema struct {
		Properties map[string]struct {
			Type        string `json:"type"`
			Description string `json:"description"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatalf("input schema is not valid JSON: %v", err)
	}
	prop, ok := schema.Properties["poster"]
	if !ok {
		t.Fatalf("%s input schema declares no poster property", queryToolName)
	}
	if prop.Type != "string" {
		t.Errorf("poster type = %q; want string", prop.Type)
	}
	if strings.TrimSpace(prop.Description) == "" {
		t.Errorf("poster property has an empty description")
	}
}

// TestQuerySchema_ToolDescriptionMentionsPoster pins that the advertised
// recall_query description mentions the poster filter and the
// matched_posters it reports.
func TestQuerySchema_ToolDescriptionMentionsPoster(t *testing.T) {
	tool := listedQueryTool(t)
	for _, want := range []string{"poster", "matched_posters"} {
		if !strings.Contains(tool.Description, want) {
			t.Errorf("%s description must mention %q", queryToolName, want)
		}
	}
}
