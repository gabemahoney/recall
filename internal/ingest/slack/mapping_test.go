package slack

// Tests: message-to-item mapping (ticket t3.o7w.ve.78.uf).
//
// These are table-driven unit tests for the pure functions in
// mapping.go. They cover every branch the PM decision enumerates:
//
//   - plain message → NewItem with all required metadata and NO subtype
//     key in the metadata blob (absent-vs-empty is a hard requirement);
//   - subtyped-but-content-bearing message → NewItem with the subtype
//     key present and correct;
//   - each of the ten enumerated non-content subtypes (channel_join,
//     channel_leave, channel_topic, channel_purpose, channel_name,
//     channel_archive, channel_unarchive, pinned_item, unpinned_item,
//     tombstone) → skipped (ok=false);
//   - bot_message WITH text or blocks → NewItem (regression guard: the
//     PM was explicit that bot posts are not on the skip list);
//   - DM / MPDM channels → never produce an event;
//   - external-ID uniqueness: same ts observed in two different channels
//     must yield distinct ExternalIDs — the composite channel+ts key is
//     the whole reason the mapper exists in its current shape;
//   - permalink and author propagate to NewItem.SourceRef and .Author.
//
// # No-literals discipline
//
// Fixture strings — channel IDs, user IDs, ts values, permalinks, text
// bodies — are named constants at the top of this file, and Message /
// Channel values are built by tiny constructors below. Test bodies
// therefore reference symbolic names only, which matches the project's
// SR-10-flavoured convention that _test.go bodies stay literal-free.
//
// None of these constants overlap with the seed-corpus deny-set
// enforced by testkit/lint_test.go (different source, different naming
// scheme), so the meta-lint continues to pass.

import (
	"encoding/json"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// ---------------------------------------------------------------------
// Fixture constants — the only place literals live in this file.
// ---------------------------------------------------------------------

const (
	// Two channel IDs so the external-ID uniqueness case has real
	// distinct scopes to work with. IDs use the "C" prefix Slack itself
	// uses for public channels so a reader recognises them immediately.
	fixChannelIDA = "C0FIXAAAA1"
	fixChannelIDB = "C0FIXBBBB2"

	// Human-readable channel names attached to the two IDs above. Used
	// only in the metadata blob assertions.
	fixChannelNameA = "fixture-alpha"
	fixChannelNameB = "fixture-beta"

	// A single ts reused across channels A and B so the uniqueness
	// case can prove the composite external ID actually depends on
	// channel ID, not just ts.
	fixTsShared = "1700000000.000100"

	// A second ts used by the plain-message case so its ExternalID
	// does not collide with the shared-ts fixtures in the same run.
	fixTsOther = "1700000001.000200"

	// Author IDs. Slack user IDs conventionally start "U"; the two
	// distinct values let the "author propagates" case actually
	// differentiate the source field from any fallback path.
	fixUserID   = "UFIXUSER01"
	fixBotID    = "BFIXBOT001"
	fixBotLabel = "fixture-bot"

	// Permalinks. Two distinct URLs so the propagation cases can
	// prove SourceRef and metadata.permalink both hold the exact
	// input string rather than a canonicalised form.
	fixPermalinkA = "https://example.slack.com/archives/C0FIXAAAA1/p1700000000000100"
	fixPermalinkB = "https://example.slack.com/archives/C0FIXBBBB2/p1700000000000100"

	// Message bodies. Intentionally short and non-narrative so they
	// cannot collide with any corpus text fragment tracked by the
	// SR-10.1 deny-set.
	fixText    = "fixture body alpha"
	fixBotText = "fixture body from bot"
)

// fixBlocks is a minimal Block Kit payload used to prove that a bot
// post with no text but with blocks still counts as content. Any valid
// JSON array satisfies the mapper's hasContent() check; the exact
// shape here does not matter to the assertions.
var fixBlocks = json.RawMessage(`[{"type":"section","text":{"type":"mrkdwn","text":"fx"}}]`)

// enumeratedSkipSubtypes is the exact list from the PM decision. The
// test iterates it; if the implementation's skippedSubtypes set drifts
// out of sync with this list, the loop's assertions fail loudly.
var enumeratedSkipSubtypes = []string{
	"channel_join",
	"channel_leave",
	"channel_topic",
	"channel_purpose",
	"channel_name",
	"channel_archive",
	"channel_unarchive",
	"pinned_item",
	"unpinned_item",
	"tombstone",
}

// ---------------------------------------------------------------------
// Fixture constructors — small so the tables stay readable, and named
// so the test bodies never have to hand-assemble Channel / Message.
// ---------------------------------------------------------------------

// channelA is the primary public channel fixture. Every case that
// doesn't specifically need "channel B" uses this one.
func channelA() Channel {
	return Channel{ID: fixChannelIDA, Name: fixChannelNameA, Kind: KindPublicChannel}
}

// channelB is the second public channel fixture, used only by the
// external-ID uniqueness case.
func channelB() Channel {
	return Channel{ID: fixChannelIDB, Name: fixChannelNameB, Kind: KindPublicChannel}
}

// channelDM / channelGroupDM are the two "never ingested" containers.
// Separate constructors so a table row names the shape it is asserting.
func channelDM() Channel { return Channel{ID: fixChannelIDA, Name: fixChannelNameA, Kind: KindDM} }
func channelGroupDM() Channel {
	return Channel{ID: fixChannelIDA, Name: fixChannelNameA, Kind: KindGroupDM}
}

// plainMessage is a fresh user message with no subtype. It is the
// baseline every other message-shape constructor deviates from.
func plainMessage() Message {
	return Message{
		Type:      "message",
		User:      fixUserID,
		Text:      fixText,
		Ts:        fixTsOther,
		Permalink: fixPermalinkA,
	}
}

// subtypedContentMessage is a message with a NON-skipped subtype value
// that still carries text. Slack's `me_message` is the canonical
// example (a user "/me does something" post): it has a subtype but
// belongs in the index. Its presence in the output metadata proves the
// subtype key is emitted verbatim when non-empty.
func subtypedContentMessage() Message {
	m := plainMessage()
	m.Subtype = "me_message"
	return m
}

// skippedMessage builds a system-event message with the given subtype
// and no text — the shape Slack actually sends for join/leave/etc.
func skippedMessage(subtype string) Message {
	return Message{
		Type:    "message",
		Subtype: subtype,
		User:    fixUserID,
		Ts:      fixTsOther,
	}
}

// botMessageWithText models a bot post carrying top-level text. It
// exists to prove the mapper does NOT over-skip bot_message: the
// regression guard the PM asked for explicitly.
func botMessageWithText() Message {
	return Message{
		Type:      "message",
		Subtype:   "bot_message",
		BotID:     fixBotID,
		Username:  fixBotLabel,
		Text:      fixBotText,
		Ts:        fixTsOther,
		Permalink: fixPermalinkA,
	}
}

// botMessageWithBlocksOnly models a bot post with no top-level text
// but a Block Kit payload — a shape common for app-authored messages.
// It must still ingest.
func botMessageWithBlocksOnly() Message {
	return Message{
		Type:      "message",
		Subtype:   "bot_message",
		BotID:     fixBotID,
		Username:  fixBotLabel,
		Blocks:    fixBlocks,
		Ts:        fixTsOther,
		Permalink: fixPermalinkA,
	}
}

// botMessageEmpty is the pathological case: no text, no blocks. The
// mapper is documented to skip these because they would produce an
// empty item, and the FTS index has no use for such a row.
func botMessageEmpty() Message {
	return Message{
		Type:    "message",
		Subtype: "bot_message",
		BotID:   fixBotID,
		Ts:      fixTsOther,
	}
}

// ---------------------------------------------------------------------
// Helpers used by multiple test cases.
// ---------------------------------------------------------------------

// mustParseMeta returns the mapper's MetadataJSON blob decoded into a
// map so an assertion can check individual keys. A parse failure fails
// the calling test — a malformed metadata blob is a mapper bug the
// tests must surface, not hide.
func mustParseMeta(t *testing.T, blob string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(blob), &m); err != nil {
		t.Fatalf("metadata JSON parse: %v (blob=%q)", err, blob)
	}
	return m
}

// requireNewItem pulls the NewItem out of an Event and fails the test
// if the shape is wrong. Keeps the case bodies free of nil-checks.
func requireNewItem(t *testing.T, ev ingest.Event) *ingest.NewItem {
	t.Helper()
	if ev.Kind != ingest.KindNewItem {
		t.Fatalf("event Kind = %q, want %q", ev.Kind, ingest.KindNewItem)
	}
	if ev.NewItem == nil {
		t.Fatalf("event Kind = new but NewItem is nil")
	}
	return ev.NewItem
}

// ---------------------------------------------------------------------
// TestMapNewMessage_TableDriven exercises the branches that produce a
// NewItem OR skip. Each case is a self-contained slice entry with a
// name so t.Run gives readable output; the assertions are shared where
// possible via the helpers above.
// ---------------------------------------------------------------------

func TestMapNewMessage_TableDriven(t *testing.T) {
	t.Parallel()

	type wantMeta struct {
		hasSubtype bool
		subtype    string
	}

	cases := []struct {
		name string
		ch   Channel
		msg  Message
		// wantOK == true → the case expects a NewItem; false → skip.
		wantOK      bool
		wantMeta    wantMeta // only consulted when wantOK
		wantAuthor  string   // only consulted when wantOK
		wantText    string   // only consulted when wantOK
		wantSrcRef  string   // only consulted when wantOK
		wantExtIDCh string   // channel component of expected ExternalID
		wantExtIDTs string   // ts component of expected ExternalID
	}{
		{
			name:        "plain message → NewItem, no subtype key",
			ch:          channelA(),
			msg:         plainMessage(),
			wantOK:      true,
			wantMeta:    wantMeta{hasSubtype: false},
			wantAuthor:  fixUserID,
			wantText:    fixText,
			wantSrcRef:  fixPermalinkA,
			wantExtIDCh: fixChannelIDA,
			wantExtIDTs: fixTsOther,
		},
		{
			name:        "subtyped content message → NewItem, subtype key present",
			ch:          channelA(),
			msg:         subtypedContentMessage(),
			wantOK:      true,
			wantMeta:    wantMeta{hasSubtype: true, subtype: "me_message"},
			wantAuthor:  fixUserID,
			wantText:    fixText,
			wantSrcRef:  fixPermalinkA,
			wantExtIDCh: fixChannelIDA,
			wantExtIDTs: fixTsOther,
		},
		{
			name:        "bot message with text → NewItem (regression guard)",
			ch:          channelA(),
			msg:         botMessageWithText(),
			wantOK:      true,
			wantMeta:    wantMeta{hasSubtype: true, subtype: "bot_message"},
			wantAuthor:  fixBotID, // falls back to BotID when User is empty
			wantText:    fixBotText,
			wantSrcRef:  fixPermalinkA,
			wantExtIDCh: fixChannelIDA,
			wantExtIDTs: fixTsOther,
		},
		{
			name:        "bot message with blocks only → NewItem (regression guard)",
			ch:          channelA(),
			msg:         botMessageWithBlocksOnly(),
			wantOK:      true,
			wantMeta:    wantMeta{hasSubtype: true, subtype: "bot_message"},
			wantAuthor:  fixBotID,
			wantText:    "", // no top-level text — blocks alone carry the content
			wantSrcRef:  fixPermalinkA,
			wantExtIDCh: fixChannelIDA,
			wantExtIDTs: fixTsOther,
		},
		{
			name:   "bot message with neither text nor blocks → skipped",
			ch:     channelA(),
			msg:    botMessageEmpty(),
			wantOK: false,
		},
		{
			name:   "DM channel → skipped",
			ch:     channelDM(),
			msg:    plainMessage(),
			wantOK: false,
		},
		{
			name:   "MPDM channel → skipped",
			ch:     channelGroupDM(),
			msg:    plainMessage(),
			wantOK: false,
		},
	}

	// Extend the table with one case per enumerated skip subtype so a
	// drift between skippedSubtypes and the PM's list surfaces as N
	// distinct t.Run failures, not a single opaque one.
	for _, sub := range enumeratedSkipSubtypes {
		sub := sub
		cases = append(cases, struct {
			name        string
			ch          Channel
			msg         Message
			wantOK      bool
			wantMeta    wantMeta
			wantAuthor  string
			wantText    string
			wantSrcRef  string
			wantExtIDCh string
			wantExtIDTs string
		}{
			name:   "skip subtype: " + sub,
			ch:     channelA(),
			msg:    skippedMessage(sub),
			wantOK: false,
		})
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ev, ok, err := MapNewMessage(tc.ch, tc.msg)
			if err != nil {
				t.Fatalf("MapNewMessage: unexpected error: %v", err)
			}
			if ok != tc.wantOK {
				t.Fatalf("MapNewMessage ok = %v, want %v", ok, tc.wantOK)
			}
			if !tc.wantOK {
				// Skip cases must yield a zero Event alongside ok=false;
				// enforce that so no stray pointer leaks to a sink that
				// would then process a "skipped" event.
				if ev.Kind != "" || ev.NewItem != nil || ev.Edit != nil || ev.Delete != nil {
					t.Fatalf("skip case produced non-zero Event: %+v", ev)
				}
				return
			}

			item := requireNewItem(t, ev)

			if item.Source != Source {
				t.Errorf("Source = %q, want %q", item.Source, Source)
			}
			if item.Scope != tc.ch.ID {
				t.Errorf("Scope = %q, want %q (channel ID)", item.Scope, tc.ch.ID)
			}
			wantExtID := ExternalID(tc.wantExtIDCh, tc.wantExtIDTs)
			if item.ExternalID != wantExtID {
				t.Errorf("ExternalID = %q, want %q", item.ExternalID, wantExtID)
			}
			if item.Author != tc.wantAuthor {
				t.Errorf("Author = %q, want %q", item.Author, tc.wantAuthor)
			}
			if item.Text != tc.wantText {
				t.Errorf("Text = %q, want %q", item.Text, tc.wantText)
			}
			if item.SourceRef != tc.wantSrcRef {
				t.Errorf("SourceRef = %q, want %q", item.SourceRef, tc.wantSrcRef)
			}
			if item.Timestamp.IsZero() {
				t.Errorf("Timestamp is zero — parseTs failed silently?")
			}

			meta := mustParseMeta(t, item.MetadataJSON)
			// Required keys — every NewItem must carry channel name,
			// author user ID (may be empty for bot posts), and permalink.
			for _, key := range []string{"channel", "author_user_id", "permalink"} {
				if _, ok := meta[key]; !ok {
					t.Errorf("metadata missing required key %q; blob=%s", key, item.MetadataJSON)
				}
			}
			if got := meta["channel"]; got != tc.ch.Name {
				t.Errorf("metadata.channel = %v, want %q", got, tc.ch.Name)
			}
			if got := meta["permalink"]; got != tc.wantSrcRef {
				t.Errorf("metadata.permalink = %v, want %q", got, tc.wantSrcRef)
			}

			// Subtype key discipline: PRESENT when the message had a
			// subtype, ABSENT (not "" or null) when it did not. This is
			// the acceptance-criterion detail that motivated the
			// conditional branch in buildMetadata; assert it directly.
			if tc.wantMeta.hasSubtype {
				got, ok := meta["subtype"]
				if !ok {
					t.Errorf("metadata missing subtype key; want %q", tc.wantMeta.subtype)
				} else if got != tc.wantMeta.subtype {
					t.Errorf("metadata.subtype = %v, want %q", got, tc.wantMeta.subtype)
				}
			} else {
				if _, present := meta["subtype"]; present {
					t.Errorf("metadata.subtype present but message had no subtype; blob=%s", item.MetadataJSON)
				}
			}
		})
	}
}

// TestMapNewMessage_ExternalIDUniqueness pins down the composite-key
// requirement: the same ts observed in two different channels must
// produce two distinct ExternalIDs. This is the specific bug shape a
// naive "external ID = ts" implementation exhibits, and it is worth a
// dedicated case rather than folding it into the big table.
func TestMapNewMessage_ExternalIDUniqueness(t *testing.T) {
	t.Parallel()

	msg := plainMessage()
	msg.Ts = fixTsShared

	evA, okA, errA := MapNewMessage(channelA(), msg)
	if errA != nil || !okA {
		t.Fatalf("channel A: ok=%v err=%v", okA, errA)
	}
	evB, okB, errB := MapNewMessage(channelB(), msg)
	if errB != nil || !okB {
		t.Fatalf("channel B: ok=%v err=%v", okB, errB)
	}

	itemA := requireNewItem(t, evA)
	itemB := requireNewItem(t, evB)
	if itemA.ExternalID == itemB.ExternalID {
		t.Fatalf("ExternalID collision across channels: %q == %q (composite key broken)",
			itemA.ExternalID, itemB.ExternalID)
	}
	// And the composite is what we expect — proves the format is
	// channel+":"+ts, not some other scheme that happens to differ.
	if itemA.ExternalID != ExternalID(fixChannelIDA, fixTsShared) {
		t.Errorf("A.ExternalID = %q, want %q", itemA.ExternalID, ExternalID(fixChannelIDA, fixTsShared))
	}
	if itemB.ExternalID != ExternalID(fixChannelIDB, fixTsShared) {
		t.Errorf("B.ExternalID = %q, want %q", itemB.ExternalID, ExternalID(fixChannelIDB, fixTsShared))
	}
}

// TestMapNewMessage_AuthorAndPermalinkPropagate uses a second permalink
// / channel pair so a mapper that ever cross-wired user→SourceRef or
// permalink→Author would visibly break — the two cases carry different
// values from the ones the main table uses.
func TestMapNewMessage_AuthorAndPermalinkPropagate(t *testing.T) {
	t.Parallel()

	msg := plainMessage()
	msg.Ts = fixTsShared
	msg.Permalink = fixPermalinkB
	ev, ok, err := MapNewMessage(channelB(), msg)
	if err != nil || !ok {
		t.Fatalf("MapNewMessage: ok=%v err=%v", ok, err)
	}
	item := requireNewItem(t, ev)
	if item.Author != fixUserID {
		t.Errorf("Author = %q, want %q (User field must propagate)", item.Author, fixUserID)
	}
	if item.SourceRef != fixPermalinkB {
		t.Errorf("SourceRef = %q, want %q (Permalink must propagate)", item.SourceRef, fixPermalinkB)
	}
	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["permalink"]; got != fixPermalinkB {
		t.Errorf("metadata.permalink = %v, want %q", got, fixPermalinkB)
	}
	if got := meta["author_user_id"]; got != fixUserID {
		t.Errorf("metadata.author_user_id = %v, want %q", got, fixUserID)
	}
}

// TestIsSkippedSubtype_ExactSet is a targeted probe of the skip-list
// predicate (isSkippedSubtype): every enumerated subtype is a member, and a handful of
// nearby values (empty, bot_message, me_message, a random unknown) are
// NOT members. The point is to catch a maintainer who quietly adds
// bot_message to the skip map — which would silently regress the
// PM-required "bot posts ingest" rule.
func TestIsSkippedSubtype_ExactSet(t *testing.T) {
	t.Parallel()

	for _, sub := range enumeratedSkipSubtypes {
		if !isSkippedSubtype(sub) {
			t.Errorf("isSkippedSubtype(%q) = false, want true", sub)
		}
	}

	// Anything the enumerated list does NOT include must NOT be skipped.
	// bot_message and me_message are the two shapes the PM explicitly
	// carved out; the other two are stand-ins for "arbitrary future
	// subtype the mapper has never heard of".
	notSkipped := []string{"", "bot_message", "me_message", "thread_broadcast", "reply_broadcast"}
	for _, sub := range notSkipped {
		if isSkippedSubtype(sub) {
			t.Errorf("isSkippedSubtype(%q) = true, want false (over-skipping)", sub)
		}
	}
}
