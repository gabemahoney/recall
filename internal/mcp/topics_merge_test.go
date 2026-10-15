package mcp

// Merge binding: advertised schema, unmodified strings, shared rendering and
// rejection privacy. Core and acceptance tests own merge's storage semantics.
import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestTopicMerge_SchemaAndDescription(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range list.Tools {
		if tool.Name == topicMergeToolName {
			if tool.Description != core.TopicMergeDescription() {
				t.Error("description differs from core")
			}
			b, err := json.Marshal(tool.InputSchema)
			if err != nil {
				t.Fatal(err)
			}
			var got any
			if err = json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{"into_key": map[string]any{"type": "string"}, "from_key": map[string]any{"type": "string"}, "owner": map[string]any{"type": "string"}, "intent": map[string]any{"type": "string"}}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("schema %s; want types only %v", b, want)
			}
			return
		}
	}
	t.Fatal("merge absent from tools/list")
}

func TestTopicMerge_SchemaRejectionRecording(t *testing.T) {
	cases := []struct{ name, args, want string }{
		{"cursor", `{"into_key":"secret","cursor":"secret"}`, `"cursor": unknown property`},
		{"values", `{"values":["secret"]}`, `"values": unknown property`},
		{"unknown", `{"bogus":"secret"}`, `"bogus": unknown property`},
		{"into number", `{"into_key":1}`, `into_key: wrong type (want string)`},
		{"from null", `{"from_key":null}`, `from_key: wrong type (want string)`},
		{"owner boolean", `{"owner":true}`, `owner: wrong type (want string)`},
		{"intent array", `{"intent":[]}`, `intent: wrong type (want string)`},
		{"parameter order", `{"intent":1,"from_key":1,"into_key":1}`, `into_key: wrong type (want string)`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			res := callToolRawArgs(t, session, topicMergeToolName, json.RawMessage(tc.args))
			if want := topicMergeToolName + ": invalid arguments: " + tc.want; !res.IsError || textOfResult(res) != want {
				t.Fatalf("got %v %q; want %q", res.IsError, textOfResult(res), want)
			}
			if rec.coreCalls() != 0 || len(rec.rejections) != 1 {
				t.Fatalf("calls %d rows %d", rec.coreCalls(), len(rec.rejections))
			}
			row := rec.rejections[0]
			if row.class != core.RejectionMCPSchema || row.attempted != topicMergeToolName || strings.Contains(string(row.rawArgs), "secret") || strings.Contains(row.errText, "secret") {
				t.Fatal("schema row is not private")
			}
			var args map[string]any
			if err := json.Unmarshal(row.rawArgs, &args); err != nil {
				t.Fatal(err)
			}
			var submitted map[string]any
			if err := json.Unmarshal([]byte(tc.args), &submitted); err != nil {
				t.Fatal(err)
			}
			if len(args) != len(submitted) {
				t.Fatal("row lost property names")
			}
			for k := range submitted {
				if args[k] != core.CallerPlaceholder {
					t.Fatal("row must contain property names and placeholders only")
				}
			}
		})
	}
}

func TestTopicMerge_RawPresenceAndBytes(t *testing.T) {
	cases := []struct {
		name, args, into, from string
		is, fs                 bool
	}{
		{"absent", `{}`, "", "", false, false},
		{"supplied empty", `{"into_key":"","from_key":""}`, "", "", true, true},
		{"pair", `{"into_key":"` + uEsc("d83d") + uEsc("de00") + `"}`, "\U0001F600", "", true, false},
		{"high surrogate", `{"into_key":"x` + uEsc("d800") + `y"}`, "x\xed\xa0\x80y", "", true, false},
		{"low surrogate", `{"from_key":"x` + uEsc("dc00") + `y"}`, "", "x\xed\xb0\x80y", false, true},
		{"into invalid UTF8", "{\"into_key\":\"a\xff\xfeb\"}", "a\xff\xfeb", "", true, false},
		{"from truncated UTF8", "{\"from_key\":\"a\xe2\x82\"}", "", "a\xe2\x82", false, true},
		{"last occurrence", `{"into_key":"first","into_key":"last"}`, "last", "", true, false},
	}
	for _, transport := range []string{"in-process", "http"} {
		for _, tc := range cases {
			t.Run(transport+"/"+tc.name, func(t *testing.T) {
				rec := &enforcementDeps{}
				var session *sdk.ClientSession
				if transport == "http" {
					session = startTopicHTTP(t, rec, "")
				} else {
					var err error
					var closeFn func()
					session, closeFn, err = NewInProcess(t.Context(), rec.deps())
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(closeFn)
				}
				res := callToolRawArgs(t, session, topicMergeToolName, json.RawMessage(tc.args))
				if res.IsError {
					t.Fatal(textOfResult(res))
				}
				if len(rec.topicMergeReqs) != 1 {
					t.Fatal("merge closure was not called once")
				}
				r := rec.topicMergeReqs[0]
				if r.IntoKey != tc.into || r.FromKey != tc.from || r.IntoKeySupplied != tc.is || r.FromKeySupplied != tc.fs {
					t.Errorf("request %#v; want bytes %q/%v %q/%v", r, tc.into, tc.is, tc.from, tc.fs)
				}
			})
		}
	}
}

func TestTopicMerge_RenderingAndNoHandlerRows(t *testing.T) {
	for _, failure := range []error{nil, core.ErrTopicDatabaseUnavailable, core.ErrTopicCallerIdentityRequired, core.ErrTopicOwnerRequired, core.ErrTopicIntoKeyRequired, core.ErrTopicFromKeyRequired, core.TopicMergeBoundError(9000), errors.New("private store failure"), errors.Join(errors.New("private"), core.ErrTopicFromKeyRequired)} {
		t.Run("result", func(t *testing.T) {
			session, rec := newEnforcementSessionRecording(t)
			want := core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesMoved: 2, ValuesCollapsed: 1, KeysMoved: 1}
			rec.topicMerge = func(context.Context, core.TopicMergeRequest) (core.TopicMergeResult, error) { return want, failure }
			got := callToolRawArgs(t, session, topicMergeToolName, json.RawMessage(`{}`))
			if len(rec.rejections) != 0 {
				t.Fatal("closure response must not record a handler rejection")
			}
			if failure != nil {
				var te *core.TopicError
				txt := core.TopicTextDatabaseUnavailable
				if errors.As(failure, &te) {
					txt = te.Text()
				}
				if !got.IsError || textOfResult(got) != txt {
					t.Fatalf("refusal %v %q; want %q", got.IsError, textOfResult(got), txt)
				}
				return
			}
			b, err := core.EncodeTopicResult(want)
			if err != nil {
				t.Fatal(err)
			}
			if got.IsError || textOfResult(got) != string(b) || len(got.Content) != 1 {
				t.Fatal("merge text differs from shared encoding")
			}
			raw, err := json.Marshal(got.StructuredContent)
			if err != nil {
				t.Fatal(err)
			}
			var structured core.TopicMergeResult
			if err = json.Unmarshal(raw, &structured); err != nil {
				t.Fatal(err)
			}
			if structured != want {
				t.Fatalf("structured result %+v; want %+v", structured, want)
			}
		})
	}
}

func TestTopicMerge_RequiresClosure(t *testing.T) {
	deps := (&enforcementDeps{}).baseDeps()
	deps.TopicMerge = nil
	defer func() {
		v := recover()
		if v == nil || !strings.Contains(v.(string), "TopicMerge") {
			t.Fatalf("panic %v must name TopicMerge", v)
		}
	}()
	_, closeFn, err := NewInProcess(t.Context(), deps)
	if err == nil {
		closeFn()
	}
}

func TestTopicMerge_PanicIsPrivateAndSessionSurvives(t *testing.T) {
	session, rec := newEnforcementSessionRecording(t)
	rec.topicMerge = func(context.Context, core.TopicMergeRequest) (core.TopicMergeResult, error) {
		panic("private failure detail")
	}
	first := callToolRawArgs(t, session, topicMergeToolName, json.RawMessage(`{}`))
	if !first.IsError || textOfResult(first) != topicMergeToolName+": "+internalErrorText {
		t.Fatal("panic did not become the fixed private internal-error result")
	}
	rec.topicMerge = nil
	second := callToolRawArgs(t, session, topicMergeToolName, json.RawMessage(`{}`))
	if second.IsError {
		t.Fatal("session did not survive merge panic")
	}
	if len(rec.rejections) != 0 {
		t.Fatal("panic recorded a handler rejection")
	}
}
