package mcp_test

// Credential, Tenant and purge statuses through the in-process recall_status binding.
// The shared fixture's join and audience rules are checked in serve/core;
// this file checks ordered fields and redaction survive both MCP renderings.

import (
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestStatusMCP_CredentialReports(t *testing.T) {
	t.Parallel()
	for _, f := range testkit.CredentialStatusFixtures() {
		for _, audience := range []struct {
			name            string
			admin, disabled bool
		}{
			{"admin", true, false}, {"non_admin", false, false}, {"disabled", false, true}, {"disabled_admin", true, true},
		} {
			t.Run(f.Name+"/"+audience.name, func(t *testing.T) {
				st := f.Status(audience.admin, audience.disabled)
				for label, raw := range renderStatusFixture(t, st) {
					var got availability.Status
					if err := json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(got, st) {
						t.Fatalf("%s changed shared status (err %v): %s", label, err, raw)
					}
					var object struct {
						Connectors []map[string]json.RawMessage `json:"connectors"`
					}
					if err := json.Unmarshal(raw, &object); err != nil || len(object.Connectors) != 2 {
						t.Fatalf("%s: expected two connector objects (err %v)", label, err)
					}
					for i, entry := range object.Connectors {
						tenant, present := entry[testkit.ConnectorFieldTenantID]
						wantPresent := i == 1 && audience.admin
						if present != wantPresent || (present && string(tenant) != `"`+testkit.StatusTenantID+`"`) {
							t.Fatalf("%s connector %d: Tenant %s present %t, want presence %t", label, i, tenant, present, wantPresent)
						}
					}
					if !audience.admin {
						if strings.Contains(string(raw), testkit.StatusTenantID) {
							t.Fatalf("%s leaked the Tenant", label)
						}
						for _, c := range f.Want.Credentials {
							for _, detail := range []string{c.Key, c.PosterID, c.DuplicateOf, c.NeededScope} {
								if detail != "" && strings.Contains(string(raw), detail) {
									t.Fatalf("%s leaked a Credential detail", label)
								}
							}
						}
					}
				}
			})
		}
	}
}

func TestStatusMCP_CutoverPurgeReports(t *testing.T) {
	t.Parallel()
	for _, f := range testkit.CutoverPurgeStatusFixtures() {
		for _, audience := range []struct {
			name            string
			admin, disabled bool
		}{
			{"admin", true, false}, {"non_admin", false, false},
			{"disabled", false, true}, {"disabled_admin", true, true},
		} {
			t.Run(f.Name+"/"+audience.name, func(t *testing.T) {
				st := f.Status(t, audience.admin, audience.disabled)
				for label, raw := range renderStatusFixture(t, st) {
					var got availability.Status
					if err := json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(got, st) {
						t.Fatalf("%s changed the core-scoped purge status (err %v)", label, err)
					}
					var object struct {
						Connectors []map[string]json.RawMessage `json:"connectors"`
					}
					if err := json.Unmarshal(raw, &object); err != nil || len(object.Connectors) != 2 {
						t.Fatalf("%s: expected the shared fixture's two connectors (err %v)", label, err)
					}
					for i, entry := range object.Connectors {
						block, present := entry[testkit.ConnectorFieldCutoverPurge]
						wantPresent := audience.admin && got.Connectors[i].Name == testkit.ConnectorsInstanceWork
						if present != wantPresent {
							t.Fatalf("%s connector %d: purge present %t, want %t", label, i, present, wantPresent)
						}
						if !present {
							continue
						}
						var purge map[string]json.RawMessage
						if err := json.Unmarshal(block, &purge); err != nil {
							t.Fatal(err)
						}
						keys := slices.Sorted(maps.Keys(purge))
						if !slices.Equal(keys, slices.Sorted(slices.Values(f.Keys))) {
							t.Fatalf("%s: purge keys = %v, want %v", label, keys, f.Keys)
						}
						if !reflect.DeepEqual(got.Connectors[i].CutoverPurge, f.Want) {
							t.Fatalf("%s changed the expected purge values", label)
						}
					}
					if !audience.admin && strings.Contains(string(raw), `"`+testkit.ConnectorFieldCutoverPurge+`"`) {
						t.Fatalf("%s leaked the purge block outside its connector", label)
					}
				}
			})
		}
	}
}

// Render an already scoped status through the real in-process MCP binding.
func renderStatusFixture(t *testing.T, st availability.Status) map[string][]byte {
	t.Helper()
	// The server requires every dependency. All unused operations
	// panic if dispatched; only Status has scripted behaviour.
	deps := mcp.Deps{}
	fields := reflect.ValueOf(&deps).Elem()
	for i := 0; i < fields.NumField(); i++ {
		field := fields.Field(i)
		if field.Kind() == reflect.Func {
			field.Set(reflect.MakeFunc(field.Type(), func([]reflect.Value) []reflect.Value {
				panic("unexpected non-status MCP operation")
			}))
		}
	}
	calls := 0
	deps.Status = func(context.Context, core.CallerDeclaration) availability.Status { calls++; return st }
	ctx, cancel := context.WithTimeout(t.Context(), testkit.SurfaceCallTimeout)
	defer cancel()
	session, closeSession, err := mcp.NewInProcess(ctx, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer closeSession()
	result, err := session.CallTool(ctx, &sdk.CallToolParams{Name: "recall_status"})
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError || calls != 1 || len(result.Content) != 1 {
		t.Fatalf("status result: error=%t calls=%d content=%d", result.IsError, calls, len(result.Content))
	}
	text, ok := result.Content[0].(*sdk.TextContent)
	if !ok {
		t.Fatalf("content type %T", result.Content[0])
	}
	structured, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var textJSON, structuredJSON any
	if err := json.Unmarshal([]byte(text.Text), &textJSON); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(structured, &structuredJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(textJSON, structuredJSON) {
		t.Fatal("MCP text and structured JSON differ")
	}
	expected, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var expectedJSON any
	if err := json.Unmarshal(expected, &expectedJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(textJSON, expectedJSON) {
		t.Fatal("MCP JSON added or dropped a shared status field")
	}
	return map[string][]byte{"text": []byte(text.Text), "structured": structured}
}
