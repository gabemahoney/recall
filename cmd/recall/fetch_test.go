package main

// Fetch's CLI boundary: positional parsing and validation order, permitted
// flags/caller declarations, and exact JSON/readable output. Core and surface
// acceptance tests own packing, visibility rosters and durable rejection rows.

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestFetchCLI_CommandContract(t *testing.T) {
	isolate(t)
	cmd := newFetchCmd(&rootFlags{}, io.Discard, io.Discard)
	if cmd.Use != "fetch <item-id>..." || cmd.Long != core.FetchDescription {
		t.Fatal("fetch signature or shared long description differs")
	}
	var flags []string
	cmd.LocalFlags().VisitAll(func(f *pflag.Flag) { flags = append(flags, f.Name) })
	if !reflect.DeepEqual(flags, []string{"cursor", "json"}) {
		t.Fatalf("local flags = %v; want only cursor and json", flags)
	}
	root := newRootCmd(io.Discard, io.Discard)
	registered, rest, err := root.Find([]string{"fetch"})
	if err != nil || len(rest) != 0 || registered.Name() != "fetch" {
		t.Fatalf("root fetch lookup: command %v, rest %v, error %v", registered, rest, err)
	}
	code, stdout, stderr := run(t, "fetch", "--help")
	if code != 0 || stderr != "" || !strings.HasPrefix(stdout, strings.TrimSpace(core.FetchDescription)+"\n\nUsage:") {
		t.Fatalf("fetch help: exit %d, stderr %q, shared description prefix %v", code, stderr, strings.HasPrefix(stdout, strings.TrimSpace(core.FetchDescription)))
	}
}

func TestFetchCLI_PositionalIDsAndContinuation(t *testing.T) {
	isolate(t)
	stateDir := testkit.OpenEmptyStore(t).StateDir
	ids := []int64{9007199254740993, math.MaxInt64, 2, 1}
	cursor, err := core.EncodeFetchCursor(&core.FetchCursor{IDs: ids})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FETCH_TEST_CALLER", testkit.RosterUnknownPoster.Poster)
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"fresh empty cursor", []string{"9007199254740993", "9223372036854775807", "+2", "01", "9007199254740993", "--cursor="}},
		{"cursor and literal caller", []string{"--cursor", cursor, "--principal", testkit.RosterUnknownPoster.Poster}},
		{"cursor and environment caller", []string{"--cursor", cursor, "--principal-env", "FETCH_TEST_CALLER"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"--state-dir", stateDir, "fetch", "--json"}, tc.args...)
			code, stdout, stderr := run(t, args...)
			if code != 0 || stderr != "" {
				t.Fatalf("fetch: exit %d, stderr %q", code, stderr)
			}
			want := &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: ids, Changed: []int64{}}
			encoded, err := core.EncodeFetchResponse(want)
			if err != nil {
				t.Fatal(err)
			}
			if stdout != string(encoded) {
				t.Fatalf("mapped request response = %q; want %q", stdout, encoded)
			}
		})
	}
	code, stdout, stderr := run(t, "--state-dir", stateDir, "fetch", "--cursor", cursor)
	if code != 0 || stderr != "" || stdout != "--- not found: 9007199254740993,9223372036854775807,2,1\n\n--- (no more results)\n" {
		t.Fatalf("readable continuation: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

func TestFetchCLI_ValidationBeforeDeployment(t *testing.T) {
	for _, environment := range []string{"state path is a file", "invalid config", "rejected secret", "disabled warning"} {
		t.Run(environment, func(t *testing.T) {
			isolate(t)
			stateDir := t.TempDir()
			switch environment {
			case "state path is a file":
				stateDir = filepath.Join(stateDir, "file")
				if err := os.WriteFile(stateDir, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "invalid config":
				testkit.VisibilityInvalidUnparsable().Write(t, stateDir)
			case "rejected secret", "disabled warning":
				testkit.ConnectorsSingleDisabled(filepath.Join(t.TempDir(), "absent.jsonl")).Write(t, stateDir)
				testkit.VisibilityDisabled().Write(t, stateDir)
				if environment == "rejected secret" {
					testkit.VisibilityEmpty().Write(t, stateDir)
					testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsGroupBits}).Setenv(t)
				}
			}
			for _, tc := range []struct {
				name string
				args []string
				want string
			}{
				{"parse before conflict and range", []string{"--cursor", "bad", "0", "9223372036854775808", "later-bad"}, "recall: <item-id>: not an integer: \"9223372036854775808\"\n"},
				{"first parse failure", []string{"earlier-bad", "9223372036854775808"}, "recall: <item-id>: not an integer: \"earlier-bad\"\n"},
				{"presence", nil, "recall: <item-id>: required on a fresh request\n"},
				{"exclusivity before range", []string{"--cursor", "bad", "0"}, "recall: --cursor is exclusive with fresh-query parameters; remove: <item-id>\n"},
				{"range after separator", []string{"--", "-9223372036854775808", "0"}, "recall: <item-id>: must be >= 1 (got -9223372036854775808)\n"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					args := append([]string{"--state-dir", stateDir, "fetch"}, tc.args...)
					code, stdout, stderr := run(t, args...)
					if code != 1 || stdout != "" || stderr != tc.want {
						t.Fatalf("validation: exit %d, stdout %q, stderr %q; want %q", code, stdout, stderr, tc.want)
					}
				})
			}
			// The same environment with a valid request reaches its downstream
			// path, so the preceding absence of diagnostics is meaningful.
			code, _, stderr := run(t, "--state-dir", stateDir, "fetch", "1", "--json")
			if environment == "disabled warning" {
				if code != 0 || stderr != "recall: "+core.DisabledModeWarning+"\n" {
					t.Fatalf("disabled control: exit %d, stderr %q", code, stderr)
				}
			} else if code != 1 || stderr == "" {
				t.Fatalf("downstream control: exit %d, stderr %q", code, stderr)
			}
		})
	}
}

func TestFetchCLI_CurrentCaller(t *testing.T) {
	isolate(t)
	w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
	w.Setenv(t)
	h := testkit.Load(t, testkit.Options{JSONL: &testkit.JSONLOptions{}})
	testkit.ConnectorsSingleDisabled(h.JSONL.Path).Write(t, h.StateDir)
	testkit.VisibilityEmpty().Write(t, h.StateDir)
	var id int64
	for _, item := range h.Items {
		id = item.ID
		break
	}
	if id == 0 {
		t.Fatal("fixture has no message")
	}
	cursor, err := core.EncodeFetchCursor(&core.FetchCursor{IDs: []int64{id}})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FETCH_TEST_ADMIN", w.AdminSecret.Reveal())
	for _, tc := range []struct {
		name    string
		args    []string
		refusal string
	}{
		{"admin fresh", []string{strconv.FormatInt(id, 10), "--principal-env", "FETCH_TEST_ADMIN"}, ""},
		{"undeclared continued", []string{"--cursor", cursor}, core.RefusalCallerIdentityMissing},
		{"literal caller continued", []string{"--cursor", cursor, "--principal", testkit.RosterUnknownPoster.Poster}, core.RefusalCallerNotRecognized},
		{"admin continued", []string{"--cursor", cursor, "--principal-env", "FETCH_TEST_ADMIN"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr, cls := runExecute(t, append([]string{"--state-dir", h.StateDir, "fetch", "--json"}, tc.args...)...)
			testkit.AssertNoSecrets(t, "fetch stdout/stderr", []byte(stdout+stderr), w.AdminSecret)
			if cls.present {
				t.Fatalf("core result stamped %q", cls.class)
			}
			if tc.refusal != "" {
				if code != 1 || stdout != "" || stderr != "recall: "+tc.refusal+"\n" {
					t.Fatalf("caller refusal: exit %d, stdout %q, stderr %q", code, stdout, stderr)
				}
				return
			}
			var response core.FetchResponse
			if code != 0 || stderr != "" || json.Unmarshal([]byte(stdout), &response) != nil || len(response.Messages) != 1 || response.Messages[0].ItemID != id {
				t.Fatalf("admin fetch: exit %d, stderr %q, response %q", code, stderr, stdout)
			}
		})
	}
}

func TestFetchCLI_Renderers(t *testing.T) {
	offset, fullLength := 7, 15
	cursor := "resume-token"
	response := &core.FetchResponse{
		Messages: []core.FetchMessage{
			{ItemID: 41, SourceRef: "ref", Source: "source", Scope: "scope", ConversationName: "stored", ConversationKind: "private_channel", Author: "author", Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("east", 2*60*60)), Text: "first\nlast\n"},
			{ItemID: 42, Text: ""},
			{ItemID: 43, Text: "界🙂\n", TextOffset: &offset, TextFullLength: &fullLength},
		},
		NotFound: []int64{9, 3}, Changed: []int64{8, 2}, HasMore: true, NextCursor: &cursor,
	}
	wantText := "--- item 41  2026-01-02T01:04:05Z  source  scope  author  ref\nfirst\nlast\n\n" +
		"--- item 42  -  -  -  -  -\n\n" +
		"--- item 43  -  -  -  -  -  piece 7..10 of 15\n界🙂\n\n" +
		"--- not found: 9,3\n--- changed: 8,2 (fetch again without --cursor)\n" +
		"\n--- more results available; resume with --cursor resume-token\n"
	for _, tc := range []struct {
		name     string
		response *core.FetchResponse
		want     string
	}{
		{"whole empty piece and categories", response, wantText},
		{"terminal empty", &core.FetchResponse{Messages: []core.FetchMessage{}, NotFound: []int64{}, Changed: []int64{}}, "\n--- (no more results)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var text, encoded bytes.Buffer
			if err := renderFetchText(&text, tc.response); err != nil || text.String() != tc.want {
				t.Fatalf("readable = %q, error %v; want %q", text.String(), err, tc.want)
			}
			wantJSON, err := core.EncodeFetchResponse(tc.response)
			if err != nil {
				t.Fatal(err)
			}
			if err := renderFetchJSON(&encoded, tc.response); err != nil || !bytes.Equal(encoded.Bytes(), wantJSON) || !bytes.HasSuffix(encoded.Bytes(), []byte("\n")) || bytes.HasSuffix(encoded.Bytes(), []byte("\n\n")) {
				t.Fatalf("JSON differs from shared encoder or final newline, error %v", err)
			}
		})
	}
	// Fail at every byte boundary, including later headers, body writes,
	// both categories and the trailer. Each renderer must return the error.
	failure := errors.New("test output failure")
	for _, tc := range []struct {
		name   string
		render func(io.Writer, *core.FetchResponse) error
	}{
		{"text", renderFetchText}, {"json", renderFetchJSON},
	} {
		var complete bytes.Buffer
		if err := tc.render(&complete, response); err != nil {
			t.Fatal(err)
		}
		for limit := range complete.Len() {
			writer := &fetchFailWriter{remaining: limit, err: failure}
			if err := tc.render(writer, response); !errors.Is(err, failure) {
				t.Fatalf("%s output failure at byte %d: %v", tc.name, limit, err)
			}
		}
	}
	invalid := &core.FetchResponse{Messages: []core.FetchMessage{{Timestamp: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}}}
	var out bytes.Buffer
	if err := renderFetchJSON(&out, invalid); err == nil || out.Len() != 0 {
		t.Fatalf("encoder failure: error %v, wrote %d bytes", err, out.Len())
	}
}

type fetchFailWriter struct {
	remaining int
	err       error
}

func (w *fetchFailWriter) Write(p []byte) (int, error) {
	if len(p) > w.remaining {
		n := w.remaining
		w.remaining = 0
		return n, w.err
	}
	w.remaining -= len(p)
	return len(p), nil
}
