package core_test

// Scope: a source audit of where production code takes the explicit open
// decision, core.OpenVisibility (Epic 8 open question 2, SR-11.3). Every
// message read and annotate a surface serves passes the gate's decision
// (core.GatedVisibility), so open access is reachable only through the
// gate or an explicit OpenVisibility. This test pins the second way: the
// production (non-_test.go) references to OpenVisibility anywhere in the
// module, by file and enclosing top-level declaration, must be exactly
// openVisibilitySitesOS. A new reference (a call, or the function passed
// as a value) fails until it is reviewed and listed; a listed site that
// no longer references it fails until the list is pruned. Each site's
// reference count is pinned too, so a second call in a listed function
// is also caught.
//
//   - TestOpenVisibility_ProductionSites: the module audit.
//   - TestOpenVisibility_SiteScannerSees: the scanner's sensitivity, over
//     a generated tree: an aliased import, a closure, a method, a
//     package-level var and a function value are each found, and test
//     files, testdata and dot directories, a file not importing core,
//     and inside core the function's own declaration and a field or
//     method of that name are not.
//
// Not here: what each site does with the decision (the status and
// forget tests own that), and the behaviour of a call that passes no
// decision (caller_visibility_test.go, TestCallerVisibility_DeploymentRequired).
//
// Helpers use the OS suffix. receiverTypeName is shared from
// annotate_no_remove_test.go.

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// coreImportPathOS is internal/core's import path.
const coreImportPathOS = "github.com/gabemahoney/recall/internal/core"

// openVisibilitySitesOS is every production reference site of
// core.OpenVisibility: "<slash path from the module root> <enclosing
// declaration>" to its reference count, each with the reason it may take
// the open decision.
var openVisibilitySitesOS = map[string]int{
	// The caller gate itself: open mode, disabled enforcement and admin
	// get the open decision.
	"internal/core/access.go (Deployment).gateSteps": 3,
	// serve's status closure: status is not a message read (SR-14 scopes
	// it separately), and it reads under the open decision.
	"cmd/recall/serve.go buildStatusClosure": 1,
	// The CLI status command, likewise.
	"cmd/recall/status.go buildStatus": 1,
	// The operator forget command (recall ingest slack forget): an
	// operator action on the state directory, not a caller's read.
	"cmd/recall/ingest.go newIngestSlackForgetCmd": 1,
	// The eval score probe: an operator measurement tool over its own
	// state directory.
	"test/eval/cmd/score-probe/main.go run": 1,
	// testkit.OpenVisibility: the open decision in-process tests pass
	// (test infrastructure; never linked into a recall binary).
	"testkit/visibility.go var OpenVisibility": 1,
	// The SR-20 visibility-overhead measurement (release tier only): its
	// open arm, the baseline the accepted caller's enforced path is timed
	// against, on a test-owned corpus (test infrastructure; never linked
	// into a recall binary). The audit parses every production file
	// whatever its build tags, so release-tagged files are scanned too.
	"testkit/release_visibility_perf.go measureVisibilityOverhead": 1,
}

// TestOpenVisibility_ProductionSites: the production references of
// core.OpenVisibility are exactly openVisibilitySitesOS.
func TestOpenVisibility_ProductionSites(t *testing.T) {
	t.Parallel()
	pkg, err := build.Default.Import(coreImportPathOS, "", build.FindOnly)
	if err != nil {
		t.Fatalf("build.Import(%s): %v", coreImportPathOS, err)
	}
	root := filepath.Dir(filepath.Dir(pkg.Dir))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("premise: no go.mod at the module root %s: %v", root, err)
	}
	got := openVisibilitySitesScanOS(t, root, filepath.Join("internal", "core"))
	if !maps.Equal(got, openVisibilitySitesOS) {
		var diff []string
		for _, k := range slices.Sorted(maps.Keys(got)) {
			if want, ok := openVisibilitySitesOS[k]; !ok || want != got[k] {
				diff = append(diff, fmt.Sprintf("found %s: %d reference(s), listed %d", k, got[k], want))
			}
		}
		for _, k := range slices.Sorted(maps.Keys(openVisibilitySitesOS)) {
			if _, ok := got[k]; !ok {
				diff = append(diff, fmt.Sprintf("listed %s: not found", k))
			}
		}
		t.Errorf("production references of core.OpenVisibility differ from openVisibilitySitesOS; "+
			"a new site needs review (Epic 8 OQ2: a message read takes the gate's decision), a removed one a pruned list:\n  %s",
			strings.Join(diff, "\n  "))
	}
}

// TestOpenVisibility_SiteScannerSees: the scanner finds each form of
// reference in a generated tree and ignores test files and the core
// package's own declaration.
func TestOpenVisibility_SiteScannerSees(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	write := func(rel, src string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	imp := strconv.Quote(coreImportPathOS)
	write("internal/core/visibility.go", "package core\n\ntype Visibility struct{}\n\nfunc OpenVisibility() Visibility { return Visibility{} }\n\nfunc gate() Visibility { return OpenVisibility() }\n\ntype h struct{ OpenVisibility bool }\n\nfunc (v h) field() bool { return v.OpenVisibility }\n")
	write("internal/core/visibility_test.go", "package core\n\nvar _ = OpenVisibility()\n")
	write("cmd/a/a.go", "package main\n\nimport rc "+imp+"\n\nfunc main() {\n\tf := func() { _ = rc.OpenVisibility() }\n\tf()\n\t_ = rc.OpenVisibility\n}\n")
	write("cmd/a/a_test.go", "package main\n\nimport "+imp+"\n\nvar _ = core.OpenVisibility()\n")
	write("lib/b.go", "package lib\n\nimport "+imp+"\n\ntype T struct{}\n\nfunc (*T) M() core.Visibility { return core.OpenVisibility() }\n\nvar V = core.OpenVisibility()\n")
	write("lib/c.go", "package lib\n\ntype other struct{}\n\nfunc (other) OpenVisibility() {}\n\nfunc use(core other) { core.OpenVisibility() }\n")
	write(".hidden/d.go", "package hidden\n\nimport "+imp+"\n\nvar _ = core.OpenVisibility()\n")
	write("lib/testdata/e.go", "package e\n\nimport "+imp+"\n\nvar _ = core.OpenVisibility()\n")

	got := openVisibilitySitesScanOS(t, root, filepath.Join("internal", "core"))
	want := map[string]int{
		"internal/core/visibility.go gate": 1,
		"cmd/a/a.go main":                  2,
		"lib/b.go (T).M":                   1,
		"lib/b.go var V":                   1,
	}
	if !maps.Equal(got, want) {
		t.Errorf("scanned sites %v, want %v", got, want)
	}
}

// openVisibilitySitesScanOS scans every production .go file under root
// (skipping test files, testdata, vendor and dot or underscore
// directories) and returns its OpenVisibility reference sites with their
// counts. Under coreDir (relative to root) a reference is the bare
// identifier, anywhere else a selector on the file's import of
// internal/core; a dot import of it fails t.
func openVisibilitySitesScanOS(t *testing.T, root, coreDir string) map[string]int {
	t.Helper()
	sites := map[string]int{}
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		inCore := filepath.Dir(rel) == coreDir
		var local string
		for _, spec := range f.Imports {
			if p, _ := strconv.Unquote(spec.Path.Value); p == coreImportPathOS {
				local = "core"
				if spec.Name != nil {
					local = spec.Name.Name
				}
			}
		}
		if local == "." {
			t.Errorf("%s dot-imports internal/core; the audit cannot see its OpenVisibility references", filepath.ToSlash(rel))
		}
		if !inCore && local == "" {
			return nil
		}
		for _, decl := range f.Decls {
			var n int
			visit := func(node ast.Node) bool { return openVisibilityRefOS(node, inCore, local, &n) }
			if fd, ok := decl.(*ast.FuncDecl); ok {
				// Its name is a declaration, not a reference.
				if fd.Body != nil {
					ast.Inspect(fd.Body, visit)
				}
			} else {
				ast.Inspect(decl, visit)
			}
			if n > 0 {
				sites[filepath.ToSlash(rel)+" "+declLabelOS(decl)] += n
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan %s: %v", root, err)
	}
	return sites
}

// openVisibilityRefOS is the ast.Inspect visitor counting into n each
// reference to OpenVisibility: the bare identifier inside internal/core,
// a selector on local elsewhere. Inside internal/core a selector
// x.OpenVisibility names a field or method, so only its x is visited,
// and a struct field's names are declarations, so only its type is.
func openVisibilityRefOS(node ast.Node, inCore bool, local string, n *int) bool {
	switch x := node.(type) {
	case *ast.Field:
		if inCore {
			ast.Inspect(x.Type, func(c ast.Node) bool { return openVisibilityRefOS(c, inCore, local, n) })
			return false
		}
	case *ast.SelectorExpr:
		if inCore {
			ast.Inspect(x.X, func(c ast.Node) bool { return openVisibilityRefOS(c, inCore, local, n) })
			return false
		}
		if id, ok := x.X.(*ast.Ident); ok && id.Name == local && x.Sel.Name == "OpenVisibility" {
			*n++
			return false
		}
	case *ast.Ident:
		if inCore && x.Name == "OpenVisibility" {
			*n++
		}
	}
	return true
}

// declLabelOS names a top-level declaration: a function by name, a
// method as (Receiver).Name, a var or const by its first name.
func declLabelOS(decl ast.Decl) string {
	switch d := decl.(type) {
	case *ast.FuncDecl:
		if d.Recv != nil {
			return "(" + receiverTypeName(d) + ")." + d.Name.Name
		}
		return d.Name.Name
	case *ast.GenDecl:
		for _, spec := range d.Specs {
			if vs, ok := spec.(*ast.ValueSpec); ok && len(vs.Names) > 0 {
				return d.Tok.String() + " " + vs.Names[0].Name
			}
		}
		return d.Tok.String()
	}
	return "?"
}
