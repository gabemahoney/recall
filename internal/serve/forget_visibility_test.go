package serve_test

// Scope: the visibility decision on the operator forget path,
// serve.ForgetSlackChannel (SR-12.4 item 12). Forget reads the store
// directly, so the core read path x decision table
// (internal/core/visibility_test.go) does not reach it. Covered here: a
// missing decision fails closed; a restricted decision that excludes the
// target channel answers exactly as forgetting a nonexistent channel
// does; a restricted decision that includes it forgets it exactly as the
// open decision does. Each refused case asserts the item counts and the
// HWM marks file are unchanged.
//
// Not here: the open-mode cascade end to end
// (test/acceptance/slack_forget_test.go), the legacy lifetime rule
// (forget_lifetime_test.go), and the store-level restriction
// (internal/store/visibility_items_test.go).

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/ingest/slack/backfill"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	// forgetTargetVF is the channel each case forgets; forgetControlVF is
	// a second channel no case may touch.
	forgetTargetVF  = "C0EXAMPLE81"
	forgetControlVF = "C0EXAMPLE82"
)

var forgetEpochVF = time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)

// seedForgetVF builds a state directory holding two legacy Slack items in
// the target channel and one in the control channel, with an HWM mark for
// each channel.
func seedForgetVF(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	sink := core.NewIngestSink(s)
	for i, ch := range []string{forgetTargetVF, forgetTargetVF, forgetControlVF} {
		if err := sink.Emit(ctx, ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source:     slack.Source,
			ExternalID: ch + "-msg-" + string(rune('a'+i)),
			Scope:      ch,
			Timestamp:  forgetEpochVF.Add(time.Duration(i) * time.Minute),
			Author:     "U0EXAMPLE81",
			Text:       "forget visibility fixture message " + string(rune('a'+i)),
		}}); err != nil {
			t.Fatalf("emit: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("store close: %v", err)
	}
	marks, err := backfill.LoadMarks(filepath.Join(dir, backfill.StagingDirName))
	if err != nil {
		t.Fatalf("LoadMarks: %v", err)
	}
	for i, ch := range []string{forgetTargetVF, forgetControlVF} {
		if err := marks.Set(ch, forgetEpochVF.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatalf("set HWM %s: %v", ch, err)
		}
	}
	return dir
}

// forgetStateVF is what a forget may change: each channel's items and the
// HWM marks file.
type forgetStateVF struct {
	Target, Control []store.ItemIdentifier
	HWM             []byte
}

func readForgetStateVF(t *testing.T, dir string) forgetStateVF {
	t.Helper()
	ctx := context.Background()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer func() { _ = s.Close() }()
	var st forgetStateVF
	for ch, dst := range map[string]*[]store.ItemIdentifier{forgetTargetVF: &st.Target, forgetControlVF: &st.Control} {
		ids, err := s.ListItemIdentifiersBySourceScope(ctx, slack.Source, ch)
		if err != nil {
			t.Fatalf("list %s: %v", ch, err)
		}
		*dst = ids
	}
	if st.HWM, err = os.ReadFile(filepath.Join(dir, backfill.StagingDirName, backfill.HWMFileName)); err != nil {
		t.Fatalf("read HWM file: %v", err)
	}
	return st
}

// forgetVF forgets channel in a fresh fixture under vis and returns the
// result with the state before and after.
func forgetVF(t *testing.T, channel string, vis core.Visibility) (n int, before, after forgetStateVF, err error) {
	t.Helper()
	dir := seedForgetVF(t)
	before = readForgetStateVF(t, dir)
	if len(before.Target) != 2 || len(before.Control) != 1 {
		t.Fatalf("premise: fixture holds %d target and %d control item(s), want 2 and 1", len(before.Target), len(before.Control))
	}
	n, err = serve.ForgetSlackChannel(context.Background(), dir, channel, vis, nil)
	return n, before, readForgetStateVF(t, dir), err
}

func TestForgetSlackChannel_VisibilityDecision(t *testing.T) {
	restricted := func(source, scope string) core.Visibility {
		return core.RestrictedVisibility([]core.ConversationKey{{Source: source, Scope: scope}})
	}
	cases := []struct {
		name string
		vis  core.Visibility
		// like is the open-decision forget this case must match: of the
		// nonexistent channel for an excluded target, of the target
		// itself for an included one. Empty for the missing decision.
		like string
	}{
		{name: "missing decision fails closed", vis: core.Visibility{}},
		{name: "restricted decision excluding the channel matches a nonexistent channel", vis: restricted(slack.Source, forgetControlVF), like: testkit.NonexistentConversation},
		{name: "restricted decision naming the channel under another source matches a nonexistent channel", vis: restricted(testkit.SourceSlackfake, forgetTargetVF), like: testkit.NonexistentConversation},
		{name: "restricted decision including the channel forgets it as open does", vis: restricted(slack.Source, forgetTargetVF), like: forgetTargetVF},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, before, after, err := forgetVF(t, forgetTargetVF, tc.vis)
			if tc.like == "" {
				var missing *core.MissingVisibilityError
				if !errors.As(err, &missing) || !errors.Is(err, core.ErrVisibilityMissing) {
					t.Fatalf("err = %T (%v), want *core.MissingVisibilityError", err, err)
				}
				if _, err := serve.ForgetSlackChannel(context.Background(), "", "", core.Visibility{}, nil); !errors.As(err, &missing) {
					t.Errorf("with no state directory or channel: err = %v, want the missing-decision error first", err)
				}
			} else {
				wn, _, wafter, werr := forgetVF(t, tc.like, testkit.OpenVisibility)
				if n != wn || !errors.Is(err, werr) || (err == nil) != (werr == nil) {
					t.Fatalf("ForgetSlackChannel = (%d, %v), want the open forget of %s: (%d, %v)", n, err, tc.like, wn, werr)
				}
				if !reflect.DeepEqual(after, wafter) {
					t.Fatalf("state after the forget differs from the open forget of %s\n got: %+v\nwant: %+v", tc.like, after, wafter)
				}
				if tc.like == forgetTargetVF {
					if n != len(before.Target) || len(after.Target) != 0 || !reflect.DeepEqual(after.Control, before.Control) {
						t.Fatalf("forgot %d item(s), leaving %d target and %d control; want both target items gone and the control kept", n, len(after.Target), len(after.Control))
					}
					return
				}
				if !errors.Is(err, serve.ErrForgetNoItems) {
					t.Fatalf("err = %v, want serve.ErrForgetNoItems", err)
				}
			}
			if n != 0 || !reflect.DeepEqual(after, before) {
				t.Errorf("a refused forget changed state: deleted %d; before %+v, after %+v", n, before, after)
			}
		})
	}
}
