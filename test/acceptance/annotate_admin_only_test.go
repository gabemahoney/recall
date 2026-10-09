package acceptance

// Annotate is admin only in a connector deployment (b.hat: bots are
// read-only on messages; what they want to keep goes in Topics), at the
// surfaces, on a deployment of its own from the testkit matrix harness
// (testkit.StartVisibilityMatrix: the JSONL fixture, enforced, served by
// a real serve and read through the real CLI and MCP):
//
//   - a declared bot that the deployment accepts (testkit.RosterBotFresh,
//     a member of channel one) annotates an item of channel one, which it
//     can read, by internal ID: both surfaces refuse with exactly
//     core.RefusalAdminCallerRequired (the CLI's stderr line minus
//     "recall: " equals the MCP text), and the item carries no tag
//     afterwards;
//   - setup: admin, declared through its run-time-named variable,
//     annotates that item and one of channel two (which the bot cannot
//     read);
//   - the annotations stay readable and filterable: the bot's browse
//     filtered on the tag returns exactly the channel-one item on both
//     surfaces (equivalent pages), and admin's returns both items.
//
// Not here: annotate's admin-only check by mode and carrier
// (internal/core operator_test.go), every roster caller state's
// annotate by both reference forms (visibility_matrix_test.go,
// runAnnotateRows), the undeclared caller and the wrong secret
// (caller_refusal_test.go and connector_deployment_refusal_test.go), and
// the MCP handler's bare rendering of the refusal (internal/mcp).

import (
	"maps"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// TestAnnotateAdminOnly_BotRefusedAdminWritesBotStillFilters is b.hat's
// acceptance test (see the file comment).
func TestAnnotateAdminOnly_BotRefusedAdminWritesBotStillFilters(t *testing.T) {
	t.Parallel()
	ctx := matrixContext(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	bot := d.Caller(testkit.RosterBotFresh)
	visible := d.ConversationItems(testkit.JSONLChannelOne)[0]
	invisible := d.ConversationItems(testkit.JSONLChannelTwo)[0]
	if vis := testkit.RosterBotFresh.VisibleConversations(); !slices.Contains(vis, testkit.JSONLChannelOne) || slices.Contains(vis, testkit.JSONLChannelTwo) {
		t.Fatalf("premise: the bot sees %v; want channel one and not channel two", vis)
	}

	// filtered browses filtering on the tag as c on both surfaces, checks
	// the pages agree, and returns the delivered item IDs.
	filtered := func(t *testing.T, c testkit.SurfaceCaller) map[int64]bool {
		t.Helper()
		k := matrixSinglePageK
		req := testkit.SurfaceRequest{
			Mode:    string(coretype.RetrievalModeBrowse),
			Filters: []testkit.SurfaceFilter{{Key: testkit.RefusalAnnotateTag}},
			K:       &k,
			Caller:  c,
		}
		pages := map[string]*core.Page{}
		for s, o := range d.Query(t, ctx, req) {
			pages[s] = requirePage(t, "browse filtered on the tag", o)
		}
		if len(pages) != len(matrixSurfaces) {
			t.Fatalf("filtered browse came back on %d surfaces; want %d", len(pages), len(matrixSurfaces))
		}
		if err := testkit.CheckEquivalence(pages, 1e-9); err != nil {
			t.Errorf("filtered browse: %v", err)
		}
		return constituentIDs(pages[testkit.StatusSurfaceCLI])
	}

	// The bot's refusal on both surfaces: exactly the admin-only text
	// (CLI: nothing on stdout, "recall: <text>" on stderr; MCP: one text
	// block), never showing the declared poster ID.
	t.Run("bot_annotate_refused_on_both_surfaces_and_writes_nothing", func(t *testing.T) {
		outs := d.Annotate(t, ctx, testkit.AnnotateByID(visible), bot)
		if len(outs) != len(matrixSurfaces) {
			t.Fatalf("bot annotate came back on %d surfaces; want %d", len(outs), len(matrixSurfaces))
		}
		for _, o := range outs {
			assertMatrixRefusal(t, "bot annotate", o, core.RefusalAdminCallerRequired, testkit.RosterBotFresh.Poster, d.Secrets.AdminSecret)
		}
		if hasRefusalTag(t, ctx, d.StateDir, visible) {
			t.Errorf("a refused bot annotate wrote %q", testkit.RefusalAnnotateTag)
		}
		if got := filtered(t, bot); len(got) != 0 {
			t.Errorf("the bot's tag filter found items %v after its refused annotate; want none", slices.Sorted(maps.Keys(got)))
		}
	})

	t.Run("setup_admin_annotates_both_items", func(t *testing.T) {
		for _, it := range []coretype.Item{visible, invisible} {
			for s, o := range d.Annotate(t, ctx, testkit.AnnotateByID(it), d.Admin()) {
				if o.Refused {
					t.Errorf("%s: admin annotate of item %d refused: %q", s, it.ID, o.Text)
				}
			}
			if !hasRefusalTag(t, ctx, d.StateDir, it) {
				t.Errorf("admin annotate of item %d wrote no %q", it.ID, testkit.RefusalAnnotateTag)
			}
		}
	})

	t.Run("existing_annotations_stay_readable_and_filterable", func(t *testing.T) {
		if got, want := filtered(t, bot), itemIDs(visible); !maps.Equal(got, want) {
			t.Errorf("the bot's tag filter found %v; want exactly its visible annotated item %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
		}
		if got, want := filtered(t, d.Admin()), itemIDs(visible, invisible); !maps.Equal(got, want) {
			t.Errorf("admin's tag filter found %v; want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
		}
	})
}
