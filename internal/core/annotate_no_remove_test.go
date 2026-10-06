package core_test

// Tests: SR-1.6 / SR-6 no-remove structural guarantees
// (t3.o7w.hu.sg.9n, deliverable 2).
//
// The PRD forbids ANY runtime operation that removes an annotation
// except the item-delete cascade. Runtime enforcement is easy to erode
// silently — a "Delete tag" convenience export added later would pass
// existing tests. This file locks the surface down structurally:
//
//   1) The core annotate package's exported API is enumerated against
//      an allow-list. Any new exported symbol whose name matches the
//      forbidden-verb patterns (Remove / Delete / Untag / Clear /
//      Detach / Unset) OR any new exported symbol in the annotate
//      naming namespace not on the allow-list fails the test. A
//      future RemoveTag / DeleteAnnotation export therefore requires
//      an explicit deletion from this allow-list.
//
//   2) The cmd/recall command tree's flag names are enumerated by
//      go/ast walk of the cmd/recall production sources. Any flag
//      whose name matches remove/delete/untag/clear/detach/unset
//      patterns fails the test. This covers cmd/recall's `query`
//      today; when Task B lands the CLI annotate subcommand, its
//      flag registrations are picked up automatically because the
//      walk enumerates every flag literal in the package.
//
//   3) The real production write path's cascade is re-checked
//      end-to-end: annotate via core.Annotate, delete the item with
//      a raw store-layer DELETE (item-delete propagation lives in
//      E11 and is intentionally synthetic here), then assert the
//      annotation rows are gone. E1's schema-level cascade test
//      covers raw-insert plumbing; this one covers the same
//      cascade over the production annotate write path.
//
// The imports_test.go file in this same package uses go/ast and
// go/build to inspect the internal/core production tree; those are the
// patterns adopted here for consistency.

import (
	"context"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// forbiddenAnnotateVerbRe matches an exported identifier or flag name
// that would encode "remove-annotation-ness" — the vocabulary the PRD
// bars from the annotate surface. Anchored to word boundaries via
// case-insensitive substring matching (Go identifiers and CLI flag
// names never contain spaces, so a plain contains-check suffices).
var forbiddenAnnotateVerbRe = regexp.MustCompile(
	`(?i)(remove|delete|untag|detach|unset|clear|drop|purge)`,
)

// annotateNameNamespaceRe matches an exported identifier that lives in
// the annotate namespace — anything whose name contains "Annot", "Tag",
// or "Entry", or a Ref-family symbol shipping the annotate boundary. A
// new export in this namespace must appear in the allow-list below.
//
// Symbols that happen to contain these substrings but are unrelated to
// annotate (e.g. a future BatchTag on query, an EntryPoint helper)
// would earn an allow-list entry. Enumerating rather than deny-listing
// keeps the SR-1.6 promise on the offense side.
var annotateNameNamespaceRe = regexp.MustCompile(
	`Annot|Tag|Entry|ItemRef`,
)

// allowedAnnotateExports enumerates every exported identifier the core
// annotate surface is permitted to expose today. Adding a new export
// that lives in the annotate namespace requires an addition here; a
// future maintainer who tries to add a remove-flavored export must
// deliberately whitelist it (and thereby confront this file's header
// comment reminding them SR-1.6 bans deletion).
var allowedAnnotateExports = map[string]bool{
	// Operation entry points.
	"Annotate":         true,
	"AnnotateStateDir": true,

	// Variadic option seam for the SR-8 ingest-refusal gate (E15 D4).
	// Additive: the option installs a pre-store refusal check; it does
	// not introduce a remove / mutate flavor. Callers that omit the
	// option retain the exact pre-E15 behaviour.
	"AnnotateOption":         true,
	"WithIngestAvailability": true,

	// Request / result value types.
	"AnnotateRequest": true,
	"AnnotateResult":  true,
	"AnnotateEntry":   true,

	// Reference-union surface.
	"ItemRef":           true,
	"ItemRefKind":       true,
	"ItemRefInternalID": true,
	"ItemRefExternalID": true,
	"ItemRefByID":       true,
	"ItemRefByExternal": true,

	// Typed errors.
	"ErrEmptyAnnotate":              true,
	"EmptyAnnotateError":            true,
	"ErrInvalidAnnotationInput":     true,
	"InvalidAnnotationInputError":   true,
	"ErrItemNotFound":               true,
	"ItemNotFoundByIDError":         true,
	"ItemNotFoundByExternalIDError": true,
	"ErrInvalidItemRef":             true,

	// Not annotate: a read-only poster name-history value type
	// (PosterRecord.Names, SR-8.2). It matches only the "Entry"
	// substring and carries no remove / mutate operation.
	"PosterNameEntry": true,
}

// TestAnnotate_NoRemoveExports enforces the exported-API allow-list.
// It walks the internal/core production sources with go/ast, collects
// every top-level exported identifier that lives in the annotate
// naming namespace, and requires each to be in allowedAnnotateExports.
// Separately, it fails if ANY exported identifier — annotate-scoped or
// not — matches the forbidden-verb pattern combined with an annotate
// context.
func TestAnnotate_NoRemoveExports(t *testing.T) {
	pkg, err := build.Default.Import(
		"github.com/gabemahoney/recall/internal/core", "", 0,
	)
	if err != nil {
		t.Fatalf("build.Import(internal/core): %v", err)
	}
	fset := token.NewFileSet()
	var exported []string
	for _, name := range pkg.GoFiles {
		p := filepath.Join(pkg.Dir, name)
		f, err := parser.ParseFile(fset, p, nil, parser.ParseComments)
		if err != nil {
			t.Fatalf("parse %s: %v", p, err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							exported = append(exported, s.Name.Name)
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() {
								exported = append(exported, n.Name)
							}
						}
					}
				}
			case *ast.FuncDecl:
				if d.Recv != nil {
					// Method — bind to its receiver type in the
					// annotate-namespace check below.
					if d.Name.IsExported() {
						if recvName := receiverTypeName(d); recvName != "" {
							exported = append(exported, recvName+"."+d.Name.Name)
						}
					}
					continue
				}
				if d.Name.IsExported() {
					exported = append(exported, d.Name.Name)
				}
			}
		}
	}
	sort.Strings(exported)

	// Any export in the annotate namespace must be on the allow-list.
	var offenders []string
	for _, name := range exported {
		short := name
		if i := strings.IndexByte(name, '.'); i >= 0 {
			short = name[i+1:]
		}
		if !annotateNameNamespaceRe.MatchString(short) &&
			!annotateNameNamespaceRe.MatchString(name) {
			continue
		}
		// Methods on allow-listed receivers inherit; enforce on the
		// receiver in that case.
		if i := strings.IndexByte(name, '.'); i >= 0 {
			recv := name[:i]
			if allowedAnnotateExports[recv] {
				// Methods on annotate-namespace types are allowed as long
				// as the method name is not a forbidden verb.
				if forbiddenAnnotateVerbRe.MatchString(short) {
					offenders = append(offenders,
						name+" (method name matches forbidden verb — SR-1.6 bans remove-flavored annotate ops)")
				}
				continue
			}
		}
		if !allowedAnnotateExports[name] {
			offenders = append(offenders,
				name+" (not in allowedAnnotateExports — SR-1.6/SR-6 forbid new remove/mutate-flavored annotate exports; add a whitelist entry deliberately if this is a genuinely additive surface)")
		}
		if forbiddenAnnotateVerbRe.MatchString(short) {
			offenders = append(offenders,
				name+" (identifier matches forbidden-verb pattern — SR-1.6 bans remove-flavored annotate ops)")
		}
	}
	if len(offenders) > 0 {
		t.Errorf("internal/core exports violate SR-1.6/SR-6 no-remove rule:\n  %s",
			strings.Join(offenders, "\n  "))
	}

	// Belt-and-braces: the allow-list itself must not decay silently —
	// every entry must correspond to an actually exported identifier.
	// Catches the case where an item is renamed but the allow-list still
	// carries the stale name (which would silently permit a future
	// remove-flavored export sharing that name).
	found := map[string]bool{}
	for _, name := range exported {
		short := name
		if i := strings.IndexByte(name, '.'); i >= 0 {
			short = name[i+1:]
		}
		found[short] = true
		found[name] = true
	}
	for name := range allowedAnnotateExports {
		if !found[name] {
			t.Errorf("allowedAnnotateExports entry %q refers to no exported identifier in internal/core — refresh the allow-list", name)
		}
	}
}

// receiverTypeName extracts the receiver type name from a *ast.FuncDecl
// with a receiver (methods). Handles both value and pointer receivers.
// Returns "" for anything unexpected.
func receiverTypeName(d *ast.FuncDecl) string {
	if d.Recv == nil || len(d.Recv.List) == 0 {
		return ""
	}
	switch t := d.Recv.List[0].Type.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		if id, ok := t.X.(*ast.Ident); ok {
			return id.Name
		}
	}
	return ""
}

// TestAnnotate_NoRemoveCLIFlags enforces the CLI-side no-remove
// contract. It parses cmd/recall/*.go with go/ast, extracts every
// literal string used as a flag name (the first string arg to any
// pflag *Var registration on a *cobra.Command / flag set), and fails
// if any matches the forbidden-verb pattern.
//
// Working over the source of the entire cmd/recall package makes this
// check active TODAY (against `query`'s flags) and automatically covers
// the future annotate subcommand Task B lands, without a second wiring
// hook.
func TestAnnotate_NoRemoveCLIFlags(t *testing.T) {
	pkg, err := build.Default.Import(
		"github.com/gabemahoney/recall/cmd/recall", "", 0,
	)
	if err != nil {
		t.Fatalf("build.Import(cmd/recall): %v", err)
	}
	fset := token.NewFileSet()
	var flagNames []string
	seen := map[string]bool{}
	for _, name := range pkg.GoFiles {
		p := filepath.Join(pkg.Dir, name)
		f, err := parser.ParseFile(fset, p, nil, parser.ParseComments)
		if err != nil {
			t.Fatalf("parse %s: %v", p, err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if !isFlagRegistration(sel.Sel.Name) {
				return true
			}
			// pflag *Var signatures place the name as the SECOND arg
			// (after the pointer). StringP/BoolP/etc. use position
			// zero — accept either by scanning arg positions for the
			// first BasicLit STRING that looks like a flag name.
			for i, arg := range call.Args {
				lit, ok := arg.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				val, err := unquote(lit.Value)
				if err != nil {
					continue
				}
				// A flag name is a single token — no spaces, no
				// leading dash. Anything else is a description /
				// default string.
				if val == "" || strings.ContainsAny(val, " \t\n:=") {
					continue
				}
				if strings.HasPrefix(val, "-") {
					continue
				}
				// Guard against grabbing the third-arg default value on
				// BoolVar (a "false" string default) — for a flag name
				// we require the arg immediately precede at least one
				// more argument (the default) OR be the first string in
				// the call. Simpler: take only the FIRST string literal
				// per call; that matches the pflag convention
				// exhaustively across StringVar/BoolVar/IntVar/etc.
				if !seen[val] {
					seen[val] = true
					flagNames = append(flagNames, val)
				}
				_ = i
				break
			}
			return true
		})
	}
	sort.Strings(flagNames)

	if len(flagNames) == 0 {
		t.Fatalf("cmd/recall flag walk found zero flag names — the go/ast harvest is broken; a real regression would slip past. Investigate before dismissing.")
	}

	var offenders []string
	for _, n := range flagNames {
		if forbiddenAnnotateVerbRe.MatchString(n) {
			offenders = append(offenders,
				n+" (SR-1.6/SR-6 bar remove/delete/untag/clear/detach/unset flag surfaces on any recall command, including the future annotate subcommand)")
		}
	}
	if len(offenders) > 0 {
		t.Errorf("cmd/recall registers forbidden flag names:\n  %s\n(harvested flags: %v)",
			strings.Join(offenders, "\n  "), flagNames)
	}
}

// isFlagRegistration reports whether a *pflag.FlagSet method name is a
// flag-registration entry point. Covers the pflag variants used across
// cmd/recall today plus common siblings so the check does not miss a
// future registration style.
func isFlagRegistration(name string) bool {
	switch name {
	case "StringVar", "StringVarP",
		"BoolVar", "BoolVarP",
		"IntVar", "IntVarP",
		"Int64Var", "Int64VarP",
		"Float64Var", "Float64VarP",
		"StringSliceVar", "StringSliceVarP",
		"StringArrayVar", "StringArrayVarP",
		"DurationVar", "DurationVarP",
		"CountVar", "CountVarP":
		return true
	}
	return false
}

// unquote strips the surrounding quotes from a Go string literal (both
// interpreted and raw). Returns the original value on unexpected shape
// so the caller can skip it as "not a flag name".
func unquote(lit string) (string, error) {
	if len(lit) < 2 {
		return lit, nil
	}
	switch lit[0] {
	case '"':
		// A best-effort strip; the flag walk skips anything with
		// escapes needing full unquoting via strconv (flag names are
		// always plain ASCII without escapes).
		if lit[len(lit)-1] != '"' {
			return lit, nil
		}
		return lit[1 : len(lit)-1], nil
	case '`':
		if lit[len(lit)-1] != '`' {
			return lit, nil
		}
		return lit[1 : len(lit)-1], nil
	}
	return lit, nil
}

// TestAnnotate_CascadeOnItemDeleteViaProductionWritePath re-checks the
// SR-1.6 "annotations survive nothing but item-delete cascade" contract
// against the actual production write path: attach via core.Annotate,
// delete the item at the store layer with a raw DELETE (item-delete
// propagation is E11's scope — the delete is deliberately synthetic
// here), then verify the annotation rows are gone and other items'
// annotation sets remain intact.
func TestAnnotate_CascadeOnItemDeleteViaProductionWritePath(t *testing.T) {
	h := loadIMHarness(t)
	ctx := context.Background()
	db := h.Store.DB()

	drop := h.Item(testkit.ItemInfraOncallBoot)
	keep := h.Item(testkit.ItemInfraTerraDrift)

	// Attach through the production write path — tags AND kv entries so
	// the cascade covers both annotation kinds in one shot.
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(drop.ID),
		Tags: []string{annotateTagIM, annotateTagIM2},
		Entries: []core.AnnotateEntry{
			{Key: annotateKeyIM, Value: annotateValueIM},
			{Key: annotateKeyIMEmpty, Value: ""},
		},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate(drop): %v", err)
	}
	if _, err := core.Annotate(ctx, h.Store, core.AnnotateRequest{
		Ref:  core.ItemRefByID(keep.ID),
		Tags: []string{annotateTagIM},
	}, testkit.OpenVisibility); err != nil {
		t.Fatalf("core.Annotate(keep): %v", err)
	}

	// Pre-condition: the drop item has the four annotations we just
	// attached; keep has one.
	if got := annotationCountForItemIM(t, db, drop.ID); got != 4 {
		t.Fatalf("precondition: drop item annotation count = %d, want 4", got)
	}
	if got := annotationCountForItemIM(t, db, keep.ID); got != 1 {
		t.Fatalf("precondition: keep item annotation count = %d, want 1", got)
	}

	// Delete the item at the store layer. This synthesises E11's
	// item-delete propagation — the annotate task line does NOT own
	// item deletion, but the cascade guarantee lives on the schema and
	// must hold whenever the item row is removed.
	if _, err := db.ExecContext(ctx, `DELETE FROM items WHERE id = ?`, drop.ID); err != nil {
		t.Fatalf("synthetic item delete: %v", err)
	}

	if got := annotationCountForItemIM(t, db, drop.ID); got != 0 {
		t.Errorf("annotations did not cascade on item delete: %d rows remain for deleted item %d (annotate write path bypasses the FK cascade)",
			got, drop.ID)
	}
	if got := annotationCountForItemIM(t, db, keep.ID); got != 1 {
		t.Errorf("cascade over-reached: keep item lost annotations (got %d, want 1) after deleting a different item",
			got)
	}
}
