package store

// Store-level contract of the two batched reads behind the posters on
// query hits (hit_posters.go; SR-9.2, SR-12.4; Epic 17 t2.4oh.j7.31).
//
// Scope:
//
//   - ItemAuthorsAtIngest returns, per existing item ID, the item's
//     author and the author name recorded at ingest on its connector-item
//     record (stored compare form), "" when none was recorded or the item
//     has no such record; the name is the at-ingest record, never the
//     poster's current name. It applies the caller's conversation
//     restriction in the same read: a restricted-out item is absent
//     exactly as a nonexistent one is, and a restriction naming no
//     conversation admits nothing. Duplicate IDs give one entry.
//   - PosterCurrentNames returns, per string that is a known poster's ID
//     (bytewise), its current name, "" for a known poster with none; an
//     unknown poster ID or a free-form legacy author is absent.
//     Duplicates give one entry.
//   - Both return an empty, non-nil map for nil or empty input without
//     querying (pinned on a closed store, where any query fails), and
//     both bind a set larger than SQLite's default bind-variable limit
//     (one JSON-array parameter).
//
// Not here: how core builds the envelope posters from these reads
// (internal/core/hit_posters_test.go), the JSON and human renderings
// (cmd/recall), and the restricted caller's posters end to end
// (internal/core/hit_posters_visibility_test.go).
//
// The fixture is synthetic and file-local (package store cannot import
// testkit); its names carry an `hp` prefix. Its placeholder IDs are not
// testkit deny-set literals.

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/namenorm"
)

const (
	hpInstance      = "work"
	hpInstanceOther = "home"
	hpConv1Native   = "C0HPCONV01"
	hpConv2Native   = "C0HPCONV02"
	hpConv1Ref      = hpInstance + ":" + hpConv1Native
	hpConv2Ref      = hpInstance + ":" + hpConv2Native

	// hpPosterReported has a name at ingest and, later, a poster report
	// with a different current name.
	hpPosterReported = hpInstance + ":U0HPPOST01"
	// hpPosterNameless authored a message with no name at ingest and was
	// never reported: a known poster with no names at all.
	hpPosterNameless = hpInstance + ":U0HPPOST02"
	// hpPosterAuthorOnly has only a name at ingest (accrued, never
	// current) and authors the only conv-2 message.
	hpPosterAuthorOnly = hpInstance + ":U0HPPOST03"
	// hpPosterUnknown is a well-formed poster ID no poster row holds.
	hpPosterUnknown = hpInstance + ":U0HPPOST99"

	hpLegacyAuthor = "hp-legacy-author" // a free-form legacy author

	hpNameAtIngest       = "  Hp Name At Ingest  " // stored trimmed (compare form)
	hpNameAuthorOnly     = "Hp Author Only Name"
	hpNameReportedLater  = "Hp Current Name"
	hpBeyondBindLimit    = 40_000 // > SQLite's default 32,766 bind variables
	hpNeverExistingDelta = 1_000_000
)

// hpFixture is a store seeded by seedHitPostersStore. Items maps each
// seeded name to its row ID.
type hpFixture struct {
	S     *Store
	Ctx   context.Context
	Items map[string]int64
}

// seedHitPostersStore opens a fresh store and seeds:
//
//	item              (source, scope)   author            name at ingest
//	conv1-named       (work, conv-1)    poster-reported   hpNameAtIngest
//	conv1-unnamed     (work, conv-1)    poster-nameless   (none)
//	conv2-author-only (work, conv-2)    poster-author-only hpNameAuthorOnly
//	legacy            (home, conv-1)    hp-legacy-author  (no record)
//	legacy-authorless (home, conv-1)    (none)            (no record)
//
// then a poster report gives poster-reported the current name
// hpNameReportedLater. The legacy items reuse conv-1's scope under
// another source, so a conv-1 restriction must still omit them.
func seedHitPostersStore(t *testing.T) *hpFixture {
	t.Helper()
	s := openStoreB(t)
	ctx := context.Background()
	fx := &hpFixture{S: s, Ctx: ctx, Items: map[string]int64{}}
	base := time.Unix(1_700_000_000, 0).UTC()

	for _, native := range []string{hpConv1Native, hpConv2Native} {
		if err := s.UpsertConversation(ctx, ConversationDescriptor{
			Instance: hpInstance, NativeID: native, Kind: roConversationKind,
		}); err != nil {
			t.Fatalf("UpsertConversation(%s): %v", native, err)
		}
	}
	for i, c := range []struct{ name, scope, ref, author, authorName string }{
		{"conv1-named", hpConv1Native, hpConv1Ref, hpPosterReported, hpNameAtIngest},
		{"conv1-unnamed", hpConv1Native, hpConv1Ref, hpPosterNameless, ""},
		{"conv2-author-only", hpConv2Native, hpConv2Ref, hpPosterAuthorOnly, hpNameAuthorOnly},
	} {
		at := base.Add(time.Duration(i) * time.Minute)
		it, err := s.InsertConnectorItem(ctx, ConnectorItemInsert{
			Item: coretype.Item{
				Source: hpInstance, ExternalID: c.scope + ":hp-" + c.name, Scope: c.scope,
				Timestamp: at, Author: c.author, Text: "hp " + c.name,
			},
			ConversationRef: c.ref,
			RawTextHash:     "hp-hash-" + c.name,
			AuthorName:      c.authorName,
			Posters:         []string{c.author},
			ObservedAt:      at,
		})
		if err != nil {
			t.Fatalf("InsertConnectorItem(%s): %v", c.name, err)
		}
		fx.Items[c.name] = it.ID
	}
	for i, c := range []struct{ name, author string }{
		{"legacy", hpLegacyAuthor},
		{"legacy-authorless", ""},
	} {
		it, err := s.InsertItem(ctx, coretype.Item{
			Source: hpInstanceOther, ExternalID: "hp-" + c.name, Scope: hpConv1Native,
			Timestamp: base.Add(time.Duration(10+i) * time.Minute), Author: c.author, Text: "hp " + c.name,
		})
		if err != nil {
			t.Fatalf("InsertItem(%s): %v", c.name, err)
		}
		fx.Items[c.name] = it.ID
	}
	if err := s.ApplyPosterReport(ctx, hpPosterReported, hpNameReportedLater, nil, nil, base.Add(time.Hour)); err != nil {
		t.Fatalf("ApplyPosterReport: %v", err)
	}
	return fx
}

// want is the full unrestricted read of every seeded item.
func (fx *hpFixture) want() map[int64]ItemAuthorAtIngest {
	return map[int64]ItemAuthorAtIngest{
		fx.Items["conv1-named"]:       {Author: hpPosterReported, NameAtIngest: namenorm.Compare(hpNameAtIngest)},
		fx.Items["conv1-unnamed"]:     {Author: hpPosterNameless},
		fx.Items["conv2-author-only"]: {Author: hpPosterAuthorOnly, NameAtIngest: hpNameAuthorOnly},
		fx.Items["legacy"]:            {Author: hpLegacyAuthor},
		fx.Items["legacy-authorless"]: {},
	}
}

// pick returns the entries of m for the named seeded items.
func (fx *hpFixture) pick(m map[int64]ItemAuthorAtIngest, names ...string) map[int64]ItemAuthorAtIngest {
	out := map[int64]ItemAuthorAtIngest{}
	for _, n := range names {
		out[fx.Items[n]] = m[fx.Items[n]]
	}
	return out
}

// neverExisting returns an item ID no row holds.
func (fx *hpFixture) neverExisting() int64 {
	var hi int64
	for _, id := range fx.Items {
		hi = max(hi, id)
	}
	return hi + hpNeverExistingDelta
}

func TestItemAuthorsAtIngest_RestrictionAndRecords(t *testing.T) {
	fx := seedHitPostersStore(t)
	all := fx.want()
	if all[fx.Items["conv1-named"]].NameAtIngest == hpNameAtIngest {
		t.Fatalf("fixture: %q is its own compare form; the stored-form check would be vacuous", hpNameAtIngest)
	}
	ids := append(fx.idsOf(), fx.neverExisting())

	conv1 := ConversationKey{Source: hpInstance, Scope: hpConv1Native}
	conv2 := ConversationKey{Source: hpInstance, Scope: hpConv2Native}
	cases := []struct {
		name string
		r    ConversationRestriction
		want map[int64]ItemAuthorAtIngest
	}{
		{"unrestricted reads every existing item, missing ID omitted", Unrestricted(), all},
		{"conv-1 restriction omits conv-2 and the same scope under another source",
			RestrictToConversations([]ConversationKey{conv1}), fx.pick(all, "conv1-named", "conv1-unnamed")},
		{"conv-2 restriction admits only its item",
			RestrictToConversations([]ConversationKey{conv2}), fx.pick(all, "conv2-author-only")},
		{"both conversations", RestrictToConversations([]ConversationKey{conv1, conv2}),
			fx.pick(all, "conv1-named", "conv1-unnamed", "conv2-author-only")},
		{"restriction naming no conversation admits nothing", RestrictToConversations(nil), map[int64]ItemAuthorAtIngest{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, ids, tc.r)
			if err != nil {
				t.Fatalf("ItemAuthorsAtIngest: %v", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Fatalf("ItemAuthorsAtIngest =\n%v\nwant\n%v", got, tc.want)
			}
		})
	}
}

// idsOf returns every seeded item ID.
func (fx *hpFixture) idsOf() []int64 {
	out := make([]int64, 0, len(fx.Items))
	for _, id := range fx.Items {
		out = append(out, id)
	}
	return out
}

func TestItemAuthorsAtIngest_NameIsTheIngestRecordNotTheCurrentName(t *testing.T) {
	fx := seedHitPostersStore(t)
	got, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, []int64{fx.Items["conv1-named"]}, Unrestricted())
	if err != nil {
		t.Fatalf("ItemAuthorsAtIngest: %v", err)
	}
	cur, err := fx.S.PosterCurrentNames(fx.Ctx, []string{hpPosterReported})
	if err != nil {
		t.Fatalf("PosterCurrentNames: %v", err)
	}
	if cur[hpPosterReported] != hpNameReportedLater {
		t.Fatalf("premise: current name %q, want %q", cur[hpPosterReported], hpNameReportedLater)
	}
	if n := got[fx.Items["conv1-named"]].NameAtIngest; n != namenorm.Compare(hpNameAtIngest) {
		t.Fatalf("name at ingest %q after a rename, want the recorded %q", n, namenorm.Compare(hpNameAtIngest))
	}
}

func TestItemAuthorsAtIngest_DuplicatesAndMissingIDs(t *testing.T) {
	fx := seedHitPostersStore(t)
	all := fx.want()
	named, unnamed := fx.Items["conv1-named"], fx.Items["conv1-unnamed"]
	missing := fx.neverExisting()

	cases := []struct {
		name string
		ids  []int64
		want map[int64]ItemAuthorAtIngest
	}{
		{"duplicates give one entry", []int64{named, named, unnamed, named, unnamed},
			fx.pick(all, "conv1-named", "conv1-unnamed")},
		{"only missing IDs give an empty map", []int64{missing, missing + 1, 0, -1}, map[int64]ItemAuthorAtIngest{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, r := range []struct {
				name string
				r    ConversationRestriction
			}{
				{"unrestricted", Unrestricted()},
				{"restricted", RestrictToConversations([]ConversationKey{{Source: hpInstance, Scope: hpConv1Native}})},
			} {
				got, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, tc.ids, r.r)
				if err != nil {
					t.Fatalf("%s: ItemAuthorsAtIngest: %v", r.name, err)
				}
				if got == nil || !maps.Equal(got, tc.want) {
					t.Errorf("%s: ItemAuthorsAtIngest = %#v, want %v", r.name, got, tc.want)
				}
			}
		})
	}
}

func TestItemAuthorsAtIngest_BeyondBindLimit(t *testing.T) {
	fx := seedHitPostersStore(t)
	all := fx.want()
	ids := make([]int64, 0, hpBeyondBindLimit+2)
	start := fx.neverExisting()
	for i := range int64(hpBeyondBindLimit) {
		ids = append(ids, start+i)
	}
	ids = append(ids, fx.Items["conv1-named"], fx.Items["conv2-author-only"])

	for _, tc := range []struct {
		name string
		r    ConversationRestriction
		want map[int64]ItemAuthorAtIngest
	}{
		{"unrestricted", Unrestricted(), fx.pick(all, "conv1-named", "conv2-author-only")},
		{"restricted", RestrictToConversations([]ConversationKey{{Source: hpInstance, Scope: hpConv2Native}}),
			fx.pick(all, "conv2-author-only")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, ids, tc.r)
			if err != nil {
				t.Fatalf("ItemAuthorsAtIngest over %d IDs: %v", len(ids), err)
			}
			if !maps.Equal(got, tc.want) {
				t.Fatalf("ItemAuthorsAtIngest = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPosterCurrentNames_KnownUnknownAndNameless(t *testing.T) {
	fx := seedHitPostersStore(t)
	in := []string{
		hpPosterReported, hpPosterNameless, hpPosterAuthorOnly,
		hpPosterUnknown, hpLegacyAuthor, "",
		// Bytewise: a case variant of a poster ID is not that poster.
		"WORK:U0HPPOST01",
		hpPosterReported, hpPosterAuthorOnly, // duplicates
	}
	got, err := fx.S.PosterCurrentNames(fx.Ctx, in)
	if err != nil {
		t.Fatalf("PosterCurrentNames: %v", err)
	}
	want := map[string]string{
		hpPosterReported:   hpNameReportedLater,
		hpPosterNameless:   "", // known, never named
		hpPosterAuthorOnly: "", // known, name accrued at ingest but never current
	}
	if !maps.Equal(got, want) {
		t.Fatalf("PosterCurrentNames = %#v, want %#v", got, want)
	}
}

func TestPosterCurrentNames_BeyondBindLimit(t *testing.T) {
	fx := seedHitPostersStore(t)
	in := make([]string, 0, hpBeyondBindLimit+1)
	for i := range hpBeyondBindLimit {
		in = append(in, fmt.Sprintf("%s:U0HPABSENT%d", hpInstance, i))
	}
	in = append(in, hpPosterReported)
	got, err := fx.S.PosterCurrentNames(fx.Ctx, in)
	if err != nil {
		t.Fatalf("PosterCurrentNames over %d IDs: %v", len(in), err)
	}
	if want := map[string]string{hpPosterReported: hpNameReportedLater}; !maps.Equal(got, want) {
		t.Fatalf("PosterCurrentNames = %#v, want %#v", got, want)
	}
}

// TestHitPosterReads_EmptyInputDoesNotQuery runs both reads with nil and
// empty input on a closed store: any query would fail, so an empty,
// non-nil map and no error show that neither read queried.
func TestHitPosterReads_EmptyInputDoesNotQuery(t *testing.T) {
	fx := seedHitPostersStore(t)
	if err := fx.S.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := fx.S.PosterCurrentNames(fx.Ctx, []string{hpPosterReported}); err == nil {
		t.Fatalf("premise: a non-empty read on the closed store succeeded")
	}
	if _, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, []int64{fx.Items["conv1-named"]}, Unrestricted()); err == nil {
		t.Fatalf("premise: a non-empty read on the closed store succeeded")
	}

	for _, ids := range [][]int64{nil, {}} {
		for _, r := range []ConversationRestriction{Unrestricted(), RestrictToConversations(nil)} {
			got, err := fx.S.ItemAuthorsAtIngest(fx.Ctx, ids, r)
			if err != nil || got == nil || len(got) != 0 {
				t.Errorf("ItemAuthorsAtIngest(%#v) = %#v, %v; want an empty non-nil map, no error", ids, got, err)
			}
		}
	}
	for _, ids := range [][]string{nil, {}} {
		got, err := fx.S.PosterCurrentNames(fx.Ctx, ids)
		if err != nil || got == nil || len(got) != 0 {
			t.Errorf("PosterCurrentNames(%#v) = %#v, %v; want an empty non-nil map, no error", ids, got, err)
		}
	}
}
