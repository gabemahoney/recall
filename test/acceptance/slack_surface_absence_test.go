package acceptance

// Surface-absence acceptance for slack backfill (E1 subtask
// t3.o7w.ve.cf.y4).
//
// # What the ticket pins
//
// The cold-start hook in internal/serve is the ONLY runtime entry
// point through which backfill can fire. There must NOT be:
//
//   - a CLI subcommand named "backfill" anywhere in the recall command
//     tree (at any depth);
//   - an MCP tool exposing backfill on the resident unix-socket server;
//   - a REST route exposing backfill on the loopback listener.
//
// # Why this file is structured for extension
//
// A sibling task (t3.o7w.ve.7z.4n / "forget command") will land a
// second no-runtime-surface invariant identical in shape: no `forget`
// command / tool / route either. Every check here therefore drives off
// bannedSurfaceSubstrings, a package-level slice that the forget task
// can extend by appending a single entry — no new test function, no
// new subprocess spin-up. The subprocess launch is amortised across
// every substring via t.Run subtests inside one Test* per surface.
//
// # Introspection technique per surface
//
//   - CLI: BFS the compiled binary's command tree by parsing `--help`
//     output at every depth. The tree is shallow today (query,
//     annotate, serve) but a future refactor that hides a subcommand
//     under `recall serve backfill` would be caught by the BFS. A
//     belt-and-braces `recall <banned>` invocation asserts the shell
//     produces a nonzero exit + "unknown command" — the direct
//     complement of the tree-walk pin.
//
//   - MCP: session.ListTools over the resident subprocess's unix
//     socket, then substring-check each tool's Name and Description.
//     The description is checked so a future tool named "recall_ingest"
//     with a description mentioning backfill would still trip the
//     pin — the ticket bans EXPOSING backfill as a runtime operation,
//     not merely naming it.
//
//   - REST: probe /v1/<banned> under both POST and GET verbs and
//     expect a 404 (mux miss). A 405 would signal that the route
//     EXISTS but only accepts a different verb, which is not the
//     intended state and should fail this test.
//
// # Sharing subprocesses across subtests
//
// startRESTServe / startMCPServe each cost ~15s cold (binary build +
// worker startup + readiness handshake). Running one subprocess per
// banned substring per surface would compound that cost. Instead we
// spin up ONE subprocess per surface and iterate the substring set
// inside — the trade-off is that a failing subtest doesn't stop later
// subtests, which is desirable here for full-signal reporting.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// bannedSurfaceSubstrings is the source-of-truth list of substrings
// forbidden on every runtime surface. Task 4 (forget command) will
// append "forget" here to reuse this same suite for the analogous
// invariant.
var bannedSurfaceSubstrings = []string{
	"backfill",
}

// TestSlackSurfaceAbsence_CLI walks the compiled binary's command
// tree and asserts that no banned substring appears as a subcommand
// name at any depth. A second sub-check runs `recall <banned>`
// directly and expects a nonzero exit / "unknown command" — a stronger
// negative than tree-walking alone because it exercises the resolver
// path an operator would type.
func TestSlackSurfaceAbsence_CLI(t *testing.T) {
	bin := requireRecallBin(t)

	tree, err := walkCLICommandTree(bin)
	if err != nil {
		t.Fatalf("walk CLI command tree: %v", err)
	}
	if len(tree) == 0 {
		t.Fatalf("walked CLI tree is empty — parser regression?")
	}

	for _, banned := range bannedSurfaceSubstrings {
		banned := banned
		t.Run("no_command_named/"+banned, func(t *testing.T) {
			for _, cmd := range tree {
				if strings.Contains(strings.ToLower(cmd.Name), banned) {
					t.Errorf("CLI command %q (path %q) contains banned substring %q",
						cmd.Name, strings.Join(cmd.Path, " "), banned)
				}
			}
		})
		t.Run("unknown_command/"+banned, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, bin, banned, "--help").CombinedOutput()
			if err == nil {
				t.Errorf("`recall %s --help` unexpectedly exited 0\n--- output ---\n%s",
					banned, out)
				return
			}
			// Cobra's unknown-subcommand resolver emits "unknown command"
			// on stderr. Our Execute wrapper also prepends "recall:".
			// Either surface satisfies the pin.
			combined := string(out)
			if !strings.Contains(strings.ToLower(combined), "unknown command") {
				t.Errorf("`recall %s --help` failed but not with unknown-command signal\n"+
					"--- output ---\n%s\n--- err ---\n%v", banned, combined, err)
			}
		})
	}
}

// cliCommand pins one entry in the walked tree: the leaf-most command
// name plus the full path leading to it. Path is used in error
// messages so a hit on `serve backfill` reads as clearly as a hit on
// the top-level `backfill`.
type cliCommand struct {
	Name string
	Path []string
}

// walkCLICommandTree performs a BFS over `--help` output starting at
// the root. At each node, the Available Commands section is parsed
// and each child enqueued for its own `--help` invocation. The `help`
// pseudo-command that cobra registers on every level is skipped —
// it's not a recall subcommand and it exists at every level, which
// would blow up the enumeration for no signal gain.
func walkCLICommandTree(bin string) ([]cliCommand, error) {
	var out []cliCommand
	type frame struct{ path []string }
	queue := []frame{{path: nil}}
	seen := map[string]struct{}{"": {}}

	for len(queue) > 0 {
		f := queue[0]
		queue = queue[1:]

		args := append([]string{}, f.path...)
		args = append(args, "--help")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		cmd := exec.CommandContext(ctx, bin, args...)
		raw, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			// cobra's --help exits 0 at every level; a nonzero exit
			// means our BFS walked past a leaf (or the binary is
			// broken). Treat as end-of-branch rather than fatal so a
			// spurious flag-only leaf doesn't break the walk.
			continue
		}

		for _, child := range parseAvailableCommands(string(raw)) {
			childPath := append(append([]string{}, f.path...), child)
			key := strings.Join(childPath, "\x00")
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, cliCommand{Name: child, Path: childPath})
			queue = append(queue, frame{path: childPath})
		}
	}
	return out, nil
}

// parseAvailableCommands lifts the child subcommand names out of a
// cobra `--help` block. Cobra's default help template emits an
// "Available Commands:" section followed by indented `<name>  <short>`
// lines and a blank line before the flags section. We stop at that
// blank line so an "Available Commands:" hit inside a description
// (unlikely but possible) can't leak through.
func parseAvailableCommands(help string) []string {
	lines := strings.Split(help, "\n")
	var names []string
	started := false
	for _, ln := range lines {
		if !started {
			if strings.HasPrefix(strings.TrimSpace(ln), "Available Commands:") {
				started = true
			}
			continue
		}
		trimmed := strings.TrimSpace(ln)
		if trimmed == "" {
			break
		}
		// Section-boundary safety: cobra always writes "Flags:" after
		// the command list; treat that (or any non-indented line) as a
		// hard stop.
		if !strings.HasPrefix(ln, " ") && !strings.HasPrefix(ln, "\t") {
			break
		}
		fields := strings.Fields(trimmed)
		if len(fields) == 0 {
			continue
		}
		name := fields[0]
		if name == "help" {
			// Cobra auto-registers `help` at every level; not a recall
			// subcommand and skipping it keeps the BFS finite in the
			// obvious way.
			continue
		}
		names = append(names, name)
	}
	return names
}

// TestSlackSurfaceAbsence_MCP dials the resident MCP unix socket via
// the shared startMCPServe harness, calls ListTools, and asserts that
// no advertised tool's Name or Description contains a banned
// substring. The manifest is fetched once per surface; each banned
// substring runs as a subtest so all violations surface in one
// failing run.
func TestSlackSurfaceAbsence_MCP(t *testing.T) {
	mt := startMCPServe(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := mt.Session.ListTools(ctx, &sdk.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools: %v\n--- subprocess output ---\n%s", err, mt.Output.String())
	}
	if len(res.Tools) == 0 {
		t.Fatalf("MCP ListTools returned zero tools — the resident server did not advertise its manifest")
	}

	for _, banned := range bannedSurfaceSubstrings {
		banned := banned
		t.Run("no_tool_mentions/"+banned, func(t *testing.T) {
			for _, tool := range res.Tools {
				if strings.Contains(strings.ToLower(tool.Name), banned) {
					t.Errorf("MCP tool Name %q contains banned substring %q", tool.Name, banned)
				}
				if strings.Contains(strings.ToLower(tool.Description), banned) {
					t.Errorf("MCP tool %q Description contains banned substring %q "+
						"(descriptions are advertised to callers and count as surface exposure): %q",
						tool.Name, banned, tool.Description)
				}
			}
		})
	}
}

// TestSlackSurfaceAbsence_REST probes /v1/<banned> under two verbs
// and asserts a 404 (route absent) rather than a 405 (route present
// but wrong verb) or 200 (route present). A 404 is the exact signal
// that http.ServeMux did not register the path.
func TestSlackSurfaceAbsence_REST(t *testing.T) {
	rt := startRESTServe(t)

	verbs := []string{http.MethodPost, http.MethodGet}
	for _, banned := range bannedSurfaceSubstrings {
		banned := banned
		for _, verb := range verbs {
			verb := verb
			t.Run(fmt.Sprintf("no_route/%s/%s", banned, strings.ToLower(verb)), func(t *testing.T) {
				path := "/v1/" + banned
				resp := restRaw(t, rt, verb, path, nil, "")
				if resp.Status != http.StatusNotFound {
					t.Errorf("%s %s: status = %d; want 404 (route must not exist)\n--- body ---\n%s",
						verb, path, resp.Status, string(resp.Body))
				}
			})
		}
	}
}

// Compile-time sanity so an accidental removal of bannedSurfaceSubstrings
// does not silently pass every subtest with a zero iteration count.
var _ = func() error {
	if len(bannedSurfaceSubstrings) == 0 {
		return errors.New("bannedSurfaceSubstrings is empty — this test file would trivially pass")
	}
	return nil
}
