package core_test

// Scope: fetch request presence, validation precedence and both core entry
// points' before-open/read failures. Caller-derived visibility and byte identity
// live in caller_visibility_test.go; cursor payloads and packing have their own tests.

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

func TestFetchValidation_Request(t *testing.T) {
	ids := func(v ...int64) *[]int64 { return &v }
	thousand := slices.Repeat([]int64{1}, 1000)
	tooMany := append([]int64{0}, thousand...)
	cases := []struct {
		name     string
		req      core.FetchRequest
		reason   string
		conflict bool
	}{
		{name: "absent IDs", reason: "required on a fresh request"},
		{name: "empty cursor is fresh", req: core.FetchRequest{Cursor: ""}, reason: "required on a fresh request"},
		{name: "supplied empty IDs", req: core.FetchRequest{IDs: ids()}, reason: "must list 1 to 1000 IDs (got 0)"},
		{name: "one ID", req: core.FetchRequest{IDs: ids(1)}},
		{name: "maximum int64 ID", req: core.FetchRequest{IDs: ids(math.MaxInt64)}},
		{name: "1000 supplied repeats", req: core.FetchRequest{IDs: &thousand}},
		{name: "1001 repeats exceed count before dedup", req: core.FetchRequest{IDs: ids(slices.Repeat([]int64{1}, 1001)...)}, reason: "must list 1 to 1000 IDs (got 1001)"},
		{name: "count before range", req: core.FetchRequest{IDs: &tooMany}, reason: "must list 1 to 1000 IDs (got 1001)"},
		{name: "zero before negative", req: core.FetchRequest{IDs: ids(9, 0, -4)}, reason: "must be >= 1 (got 0)"},
		{name: "negative before zero", req: core.FetchRequest{IDs: ids(9, -4, 0)}, reason: "must be >= 1 (got -4)"},
		{name: "cursor with empty IDs", req: core.FetchRequest{IDs: ids(), Cursor: "bad*cursor"}, conflict: true},
		{name: "cursor with valid IDs", req: core.FetchRequest{IDs: ids(1), Cursor: "bad*cursor"}, conflict: true},
		{name: "exclusivity before count and range", req: core.FetchRequest{IDs: &tooMany, Cursor: "bad*cursor"}, conflict: true},
		{name: "cursor decoding belongs to core", req: core.FetchRequest{Cursor: "bad*cursor"}},
		{name: "caller is not a fresh parameter", req: core.FetchRequest{Cursor: "bad*cursor", Caller: core.DeclareCaller(testkit.CallerUnknownPosterID)}},
	}
	if !slices.Equal(core.FetchFreshParams(), []core.PosterParam{core.PosterParamIDs}) {
		t.Fatal("fetch fresh parameters must contain only ids")
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wantParams []core.PosterParam
			if tc.req.IDs != nil {
				wantParams = []core.PosterParam{core.PosterParamIDs}
			}
			if !slices.Equal(tc.req.FreshParamsPresent(), wantParams) {
				t.Fatalf("fresh parameter presence = %v, want %v", tc.req.FreshParamsPresent(), wantParams)
			}
			err := core.ValidateFetchRequest(tc.req)
			var validation *core.PosterValidationError
			var conflict *core.PosterCursorConflictError
			switch {
			case tc.conflict:
				if !errors.As(err, &conflict) || !slices.Equal(conflict.Offenders, wantParams) {
					t.Fatalf("error = %v (%T), want ids cursor conflict", err, err)
				}
			case tc.reason != "":
				if !errors.As(err, &validation) || !errors.Is(err, core.ErrPosterValidation) || validation.Param != core.PosterParamIDs || validation.Reason != tc.reason {
					t.Fatalf("error = %v (%T), want ids validation reason %q", err, err, tc.reason)
				}
			default:
				if err != nil {
					t.Fatalf("ValidateFetchRequest: %v", err)
				}
			}
		})
	}
}

func TestFetchValidation_BeforeOpenOrRead(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	if err := h.Store.Close(); err != nil {
		t.Fatal(err)
	}
	ids, empty := []int64{1}, []int64{}
	tooMany := make([]int64, 1001) // count must win over every zero ID
	token, err := core.EncodeFetchCursor(&core.FetchCursor{IDs: ids})
	if err != nil {
		t.Fatal(err)
	}
	valid := core.FetchRequest{IDs: &ids}
	continued := core.FetchRequest{Cursor: token}
	malformed := core.FetchRequest{IDs: &tooMany, Cursor: "bad*cursor"}
	type check struct {
		name string
		req  core.FetchRequest
		vis  core.Visibility
		want error
	}
	cases := []check{
		{"missing IDs", core.FetchRequest{}, testkit.OpenVisibility, &core.PosterValidationError{Param: core.PosterParamIDs, Reason: "required on a fresh request"}},
		{"empty IDs", core.FetchRequest{IDs: &empty}, testkit.OpenVisibility, &core.PosterValidationError{Param: core.PosterParamIDs, Reason: "must list 1 to 1000 IDs (got 0)"}},
		{"count before range", core.FetchRequest{IDs: &tooMany}, testkit.OpenVisibility, &core.PosterValidationError{Param: core.PosterParamIDs, Reason: "must list 1 to 1000 IDs (got 1001)"}},
		{"range", core.FetchRequest{IDs: &[]int64{-9, 0}}, testkit.OpenVisibility, &core.PosterValidationError{Param: core.PosterParamIDs, Reason: "must be >= 1 (got -9)"}},
		{"validation before decode", malformed, testkit.OpenVisibility, &core.PosterCursorConflictError{Offenders: []core.PosterParam{core.PosterParamIDs}}},
	}
	_, cursorErr := core.DecodeFetchCursor("bad*cursor")
	if !errors.Is(cursorErr, core.ErrCursor) {
		t.Fatal("premise: malformed token was accepted")
	}
	cases = append(cases, check{"decode before read", core.FetchRequest{Cursor: "bad*cursor"}, testkit.OpenVisibility, cursorErr})
	for _, req := range []struct {
		name string
		req  core.FetchRequest
	}{{"fresh", valid}, {"continued", continued}, {"malformed", malformed}} {
		cases = append(cases, check{"gate/" + req.name, req.req, core.GatedVisibility(core.Deployment{}),
			&core.AccessRefusalError{Text: core.RefusalCallerIdentityMissing, Kind: core.AccessRefusalCaller}},
			check{"missing decision/" + req.name, req.req, core.Visibility{}, &core.MissingVisibilityError{}})
	}
	for _, entry := range []string{"Fetch", "FetchStateDir absent", "FetchStateDir non-store"} {
		t.Run(entry, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "state")
			marker := []byte("not a store directory")
			if entry == "FetchStateDir non-store" {
				if err := os.WriteFile(dir, marker, 0600); err != nil {
					t.Fatal(err)
				}
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var p *core.FetchResponse
					var err error
					if entry == "Fetch" {
						p, err = core.Fetch(t.Context(), h.Store, tc.req, tc.vis)
					} else {
						p, err = core.FetchStateDir(t.Context(), dir, tc.req, tc.vis)
					}
					if p != nil || !reflect.DeepEqual(err, tc.want) {
						t.Fatalf("response present %v, error = %v (%T), want unwrapped %v (%T)", p != nil, err, err, tc.want, tc.want)
					}
				})
			}
			switch entry {
			case "FetchStateDir absent":
				if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("rejected calls created the state directory: %v", err)
				}
			case "FetchStateDir non-store":
				if got, err := os.ReadFile(dir); err != nil || !slices.Equal(got, marker) {
					t.Fatalf("rejected calls changed the non-store path: %v", err)
				}
			}
		})
	}
}

func TestFetchValidation_StoreErrors(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	ids := []int64{987654321}
	token, err := core.EncodeFetchCursor(&core.FetchCursor{IDs: ids})
	if err != nil {
		t.Fatal(err)
	}
	for _, stateDir := range []bool{false, true} {
		call := func(ctx context.Context, req core.FetchRequest) (*core.FetchResponse, error) {
			if stateDir {
				return core.FetchStateDir(ctx, h.StateDir, req, testkit.OpenVisibility)
			}
			return core.Fetch(ctx, h.Store, req, testkit.OpenVisibility)
		}
		for _, req := range []core.FetchRequest{{IDs: &ids}, {Cursor: token}} {
			p, err := call(t.Context(), req)
			if err != nil || p == nil || !slices.Equal(p.NotFound, ids) || len(p.Messages) != 0 || len(p.Changed) != 0 || p.HasMore || p.NextCursor != nil {
				t.Fatalf("readable store (state dir %v): response %+v, error %v", stateDir, p, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			p, err = call(ctx, req)
			if p != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled read (state dir %v): response present %v, error %v", stateDir, p != nil, err)
			}
		}
	}
	if err := h.Store.Close(); err != nil {
		t.Fatal(err)
	}
	nonStore := filepath.Join(t.TempDir(), "state")
	if err := os.WriteFile(nonStore, []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, stateDir := range []bool{false, true} {
		var previous error
		for _, req := range []core.FetchRequest{{IDs: &ids}, {Cursor: token}, {IDs: &[]int64{1}}} {
			var p *core.FetchResponse
			var err error
			prefix := "core.Fetch: read answers: "
			if stateDir {
				p, err = core.FetchStateDir(t.Context(), nonStore, req, testkit.OpenVisibility)
				prefix = "core.Fetch: open store: "
			} else {
				p, err = core.Fetch(t.Context(), h.Store, req, testkit.OpenVisibility)
			}
			if p != nil || err == nil || errors.Unwrap(err) == nil || err.Error() != prefix+errors.Unwrap(err).Error() {
				t.Fatalf("store failure (state dir %v): response present %v, error %v; want operation-only wrapper", stateDir, p != nil, err)
			}
			if previous != nil && err.Error() != previous.Error() {
				t.Fatal("store failure changed with the requested IDs or cursor")
			}
			previous = err
		}
	}
}
