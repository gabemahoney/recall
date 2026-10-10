package acceptance

// A source audit of the rule "a parallel subtest creates its own
// deadline" (b.w1m, b.h7h; docs/guides/test-writing-guide.md). A
// subtest that calls t.Parallel starts only after its parent's body
// returns and then waits for a -parallel slot, so a context deadline set
// before that wait runs down while the subtest does nothing; on a loaded
// host it fails with "context deadline exceeded" as it starts.
//
//   - TestParallelSubtests_TakeTheirOwnDeadlines: no function literal in
//     this package's test files that calls Parallel on its own
//     *testing.T names a context variable declared outside it (a local
//     or a parameter of an enclosing function).
//   - TestParallelDeadlineScan_Sees: the scan's sensitivity, over
//     generated source: a parent's context.WithTimeout, a context
//     parameter, a package helper's context result (single and
//     multiple), each named from a parallel subtest, is found; a
//     context the subtest takes itself, one a sequential subtest names,
//     one a nested literal declares, and context.Background are not.
//
// Not here, left to review (test-review-guide.md): a context reached
// through a value the parent built (a closure capturing the parent's
// context, called from a parallel subtest), and a context used after a
// t.Run whose subtests are parallel, which returns only once they have
// all waited for a slot and run.

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestParallelSubtests_TakeTheirOwnDeadlines: the scan finds no parallel
// subtest naming a context declared outside it in this package.
func TestParallelSubtests_TakeTheirOwnDeadlines(t *testing.T) {
	t.Parallel()
	found, err := parallelDeadlineScan(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(found) > 0 {
		t.Errorf("parallel subtests name a context deadline set before they waited for a slot; "+
			"take one after t.Parallel (matrixContext in visibility_matrix_test.go):\n  %s", strings.Join(found, "\n  "))
	}
}

// TestParallelDeadlineScan_Sees: the scan reports exactly the uses of an
// outer context in a parallel subtest, in a generated file.
func TestParallelDeadlineScan_Sees(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	src := `package p

import (
	"context"
	"testing"
	"time"
)

func helper(t *testing.T) context.Context { return context.Background() }

func pair(t *testing.T) ([]string, context.Context) { return nil, context.Background() }

func use(context.Context, ...any) {}

func TestA(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fromHelper := helper(t)
	env, fromPair := pair(t)
	plain := context.Background()
	t.Run("parallel", func(t *testing.T) {
		t.Parallel()
		use(parent)     // found
		use(fromHelper) // found
		use(fromPair)   // found
		use(plain, env)
		own := helper(t)
		use(own)
		t.Run("nested", func(t *testing.T) {
			use(own)
			func(inner context.Context) { use(inner) }(own)
		})
	})
	t.Run("sequential", func(t *testing.T) {
		use(parent, fromHelper, fromPair)
	})
}

func run(t *testing.T, ctx context.Context) {
	t.Run("parallel", func(sub *testing.T) {
		sub.Parallel()
		use(ctx) // found
	})
	t.Run("sequential", func(t *testing.T) { use(ctx) })
}
`
	if err := os.WriteFile(filepath.Join(dir, "p_test.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	found, err := parallelDeadlineScan(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"p_test.go:23: parent",
		"p_test.go:24: fromHelper",
		"p_test.go:25: fromPair",
		"p_test.go:42: ctx",
	}
	if !slices.Equal(found, want) {
		t.Errorf("scan found\n  %s\nwant\n  %s", strings.Join(found, "\n  "), strings.Join(want, "\n  "))
	}
}

// parallelDeadlineScan parses the _test.go files of dir and returns, in
// file and line order, "<file>:<line>: <name>" for each use, inside a
// function literal that calls Parallel on its own *testing.T parameter,
// of a context variable declared outside that literal. A context
// variable is a parameter or variable of type context.Context, or one
// assigned a context.With* result or a context.Context result of a
// function the files declare. Names resolve through go/ast's file
// scopes, which are exact for the locals and parameters checked here.
func parallelDeadlineScan(dir string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	var files []*ast.File
	// ctxResults marks, per function the files declare, which of its
	// results are a context.Context.
	ctxResults := map[string][]bool{}
	for _, p := range paths {
		f, err := parser.ParseFile(fset, p, nil, 0)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Recv != nil || fd.Type.Results == nil {
				continue
			}
			var marks []bool
			for _, r := range fd.Type.Results.List {
				for range max(1, len(r.Names)) {
					marks = append(marks, isContextType(r.Type))
				}
			}
			ctxResults[fd.Name.Name] = marks
		}
	}
	// uses holds each offending name once, though nested parallel
	// literals visit it more than once.
	var uses []*ast.Ident
	for _, f := range files {
		ast.Inspect(f, func(n ast.Node) bool {
			lit, ok := n.(*ast.FuncLit)
			if !ok || !callsOwnParallel(lit) {
				return true
			}
			ast.Inspect(lit.Body, func(n ast.Node) bool {
				id, ok := n.(*ast.Ident)
				if !ok || id.Obj == nil || id.Obj.Kind != ast.Var {
					return true
				}
				if decl := id.Obj.Pos(); decl >= lit.Pos() && decl < lit.End() {
					return true
				}
				if isContextVar(id.Obj, ctxResults) {
					uses = append(uses, id)
				}
				return true
			})
			return true
		})
	}
	slices.SortFunc(uses, func(a, b *ast.Ident) int { return cmp.Compare(a.Pos(), b.Pos()) })
	var found []string
	for _, id := range slices.Compact(uses) {
		pos := fset.Position(id.Pos())
		found = append(found, fmt.Sprintf("%s:%d: %s", filepath.Base(pos.Filename), pos.Line, id.Name))
	}
	return found, nil
}

// callsOwnParallel reports whether lit's first parameter is a
// *testing.T on which a statement of its body calls Parallel.
func callsOwnParallel(lit *ast.FuncLit) bool {
	params := lit.Type.Params.List
	if len(params) == 0 || len(params[0].Names) == 0 {
		return false
	}
	star, ok := params[0].Type.(*ast.StarExpr)
	if !ok || !isSelector(star.X, "testing", "T") {
		return false
	}
	name := params[0].Names[0].Name
	for _, st := range lit.Body.List {
		if es, ok := st.(*ast.ExprStmt); ok {
			if call, ok := es.X.(*ast.CallExpr); ok && isSelector(call.Fun, name, "Parallel") {
				return true
			}
		}
	}
	return false
}

// isContextVar reports whether obj is declared as a context: a
// parameter or var of type context.Context, or assigned a context
// result.
func isContextVar(obj *ast.Object, ctxResults map[string][]bool) bool {
	switch d := obj.Decl.(type) {
	case *ast.Field:
		return isContextType(d.Type)
	case *ast.ValueSpec:
		if d.Type != nil {
			return isContextType(d.Type)
		}
		return assignsContext(identNames(d.Names), d.Values, obj.Name, ctxResults)
	case *ast.AssignStmt:
		var names []string
		for _, l := range d.Lhs {
			id, _ := l.(*ast.Ident)
			names = append(names, id.String())
		}
		return assignsContext(names, d.Rhs, obj.Name, ctxResults)
	}
	return false
}

// assignsContext reports whether the value assigned to name, one of
// names, in an assignment from values is a context result.
func assignsContext(names []string, values []ast.Expr, name string, ctxResults map[string][]bool) bool {
	i := slices.Index(names, name)
	switch {
	case i < 0 || len(values) == 0:
		return false
	case len(values) == len(names):
		return callReturnsContext(values[i], 0, ctxResults)
	case len(values) == 1:
		return callReturnsContext(values[0], i, ctxResults)
	}
	return false
}

// callReturnsContext reports whether result i of e is a context: e calls
// a context.With* function (result 0) or a function the files declare
// whose result i is a context.Context.
func callReturnsContext(e ast.Expr, i int, ctxResults map[string][]bool) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch fn := call.Fun.(type) {
	case *ast.SelectorExpr:
		pkg, ok := fn.X.(*ast.Ident)
		return ok && pkg.Name == "context" && strings.HasPrefix(fn.Sel.Name, "With") && i == 0
	case *ast.Ident:
		marks := ctxResults[fn.Name]
		return i < len(marks) && marks[i]
	}
	return false
}

// isContextType reports whether e is context.Context.
func isContextType(e ast.Expr) bool { return isSelector(e, "context", "Context") }

// isSelector reports whether e is x.sel.
func isSelector(e ast.Expr, x, sel string) bool {
	s, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := s.X.(*ast.Ident)
	return ok && id.Name == x && s.Sel.Name == sel
}

// identNames returns the names of ids.
func identNames(ids []*ast.Ident) []string {
	var out []string
	for _, id := range ids {
		out = append(out, id.Name)
	}
	return out
}
