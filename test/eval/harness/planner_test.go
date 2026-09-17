package harness

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// TestAnthropicPlannerRoundTrip drives the Anthropic backend against
// an httptest stand-in and checks headers, prompt assembly, and plan
// extraction (including a fenced-JSON reply).
func TestAnthropicPlannerRoundTrip(t *testing.T) {
	var gotReq anthropicRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Header.Get("x-api-key") != "test-key" {
			t.Errorf("x-api-key = %q", r.Header.Get("x-api-key"))
		}
		if r.Header.Get("anthropic-version") == "" {
			t.Error("missing anthropic-version header")
		}
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode request: %v", err)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]string{
				{"type": "text", "text": "```json\n{\"mode\":\"lexical\",\"text\":\"ECONNREFUSED\",\"channel\":\"dev-help\",\"k\":20}\n```"},
			},
		})
	}))
	defer srv.Close()

	t.Setenv("ANTHROPIC_API_KEY", "test-key")
	t.Setenv("ANTHROPIC_BASE_URL", srv.URL)

	m := testManifest()
	p, err := NewPlanner("anthropic", m)
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "anthropic-api" {
		t.Fatalf("Name() = %q", p.Name())
	}
	plan, err := p.PlanQuery(context.Background(), "where did we talk about the deploy failure")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Mode != "lexical" || plan.Text != "ECONNREFUSED" || plan.Channel != "dev-help" || plan.K != 20 {
		t.Fatalf("plan = %+v", plan)
	}
	if gotReq.System == "" || gotReq.Model == "" || len(gotReq.Messages) != 1 {
		t.Fatalf("request shape = %+v", gotReq)
	}
}

// TestPlannerAutoSelection pins the backend-selection rule.
func TestPlannerAutoSelection(t *testing.T) {
	m := testManifest()

	t.Setenv("ANTHROPIC_API_KEY", "k")
	p, err := NewPlanner("auto", m)
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "anthropic-api" {
		t.Fatalf("with key: %q, want anthropic-api", p.Name())
	}

	t.Setenv("ANTHROPIC_API_KEY", "")
	p, err = NewPlanner("auto", m)
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "llama-server" {
		t.Fatalf("without key: %q, want llama-server", p.Name())
	}
}

// TestPlannerSystemPromptContent checks the prompt carries the pieces
// a planner needs: channels, users, corpus-relative TODAY, and mode
// docs — and omits the DM channel.
func TestPlannerSystemPromptContent(t *testing.T) {
	s := plannerSystemPrompt(testManifest())
	for _, want := range []string{"#dev-help", "alice", "recall-bot", "2026-09-12", "mode=lexical", "mode=browse"} {
		if !strings.Contains(s, want) {
			t.Errorf("system prompt missing %q", want)
		}
	}
	if strings.Contains(s, "dm-alice-bob") {
		t.Error("system prompt must not offer the DM channel")
	}
}

func testManifest() *corpusfmt.Manifest {
	path := "../corpus/manifest.yaml"
	m, err := corpusfmt.LoadManifest(path)
	if err != nil {
		panic(err)
	}
	return m
}
