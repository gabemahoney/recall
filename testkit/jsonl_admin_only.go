package testkit

// Admin-only populations (SR-12.3) for the visibility tests: data that
// sits in one database beside the JSONL connector fixture's and that no
// declared bot may see, only admin. Each population is one
// AdminOnlyPopulation value with its own distinctive token, in every
// message text of the population:
//
//   - AdminOnlyNeverSnapshotted: a connector conversation of the JSONL
//     instance (JSONLNeverSnapshottedConversation) with stored messages
//     and current membership rows (bot one and the human), whose
//     membership snapshot never succeeded. It is the state the cycle
//     runner leaves when a source read fails after the conversation's
//     declaration and messages (connector.Runner applies the partial
//     membership report and records a failed attempt): the population is
//     built through the same core calls (core.ConnectorInstance
//     SyncConversations, ApplyMessage, ApplyPartialMembership), so
//     every invariant holds. The JSONL source file never lists the
//     conversation, so the instance's included set is restored
//     afterwards, as the next cycle would, and no later cycle (in
//     process or under serve) ever snapshots it. JSONL path only.
//   - AdminOnlyUnscoped: a legacy Slack item (source slack.Source) with
//     no scope, so it belongs to no conversation.
//   - AdminOnlyLegacyTail: a legacy Slack item whose scope is the main
//     fixture's channel one native ID: the legacy tail's copy of a
//     channel a connector now covers. (slack, channel one) matches no
//     connector conversation, so even channel one's members never see it.
//   - AdminOnlyCorpusSource: a testkit-corpus-style item (source
//     SourceSlackfake) with the same scope, likewise matching no
//     connector conversation.
//
// The three item populations go through the legacy ingest path
// (core.IngestSink.Emit), the way the Slack tail and the seed corpus
// store items: honest means, never ad hoc SQL.
//
// Load builds them (Options.AdminOnly) on the JSONL path, and the item
// populations on the corpus path too, before it drains any queue, so a
// prepared state directory can then be served with StartServe and an
// admin query finds each token. AddAdminOnlyPopulation adds one to a
// loaded Handle. Handle.AdminOnly holds each population's stored items.

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
)

// AdminOnlyPopulation names one admin-only population.
type AdminOnlyPopulation string

// The admin-only populations.
const (
	// AdminOnlyNeverSnapshotted: a connector conversation with stored
	// messages and current members whose snapshot never succeeded.
	AdminOnlyNeverSnapshotted AdminOnlyPopulation = "never-snapshotted"
	// AdminOnlyUnscoped: a legacy item with no scope.
	AdminOnlyUnscoped AdminOnlyPopulation = "unscoped"
	// AdminOnlyLegacyTail: a legacy Slack item scoped to a channel ID a
	// connector conversation also uses.
	AdminOnlyLegacyTail AdminOnlyPopulation = "legacy-tail"
	// AdminOnlyCorpusSource: a corpus-source item with the same scope.
	AdminOnlyCorpusSource AdminOnlyPopulation = "corpus-source"
)

// AllAdminOnlyPopulations lists every population, in the order Load adds
// them.
var AllAdminOnlyPopulations = []AdminOnlyPopulation{
	AdminOnlyNeverSnapshotted,
	AdminOnlyUnscoped,
	AdminOnlyLegacyTail,
	AdminOnlyCorpusSource,
}

// The never-snapshotted conversation.
const (
	// JSONLNeverSnapshottedConversation is its native ID, in the JSONL
	// instance.
	JSONLNeverSnapshottedConversation = "C0EXAMPLE17"
	// JSONLNeverSnapshottedConversationName is its name.
	JSONLNeverSnapshottedConversationName = "corvantine-annex"
)

// JSONLNeverSnapshottedMembers are its current members: bot one and the
// human, so a member bot proves membership alone grants nothing without
// a successful snapshot.
var JSONLNeverSnapshottedMembers = []string{JSONLBotOne, JSONLHuman}

// JSONLNeverSnapshottedClass is the error class of its failed snapshot
// attempt: the source read failed on a malformed record.
const JSONLNeverSnapshottedClass = ingest.ClassMalformedSource

// One distinctive token per population, in every message text of it.
const (
	JSONLTokenNeverSnapshotted = "obsidiantrellis"
	JSONLTokenUnscoped         = "cobaltmarrow"
	JSONLTokenLegacyTail       = "verdigrisquill"
	JSONLTokenCorpusSource     = "amberglowfen"
)

// Message IDs of the populations (the JSONL message-ID prefix, so the
// deny-set covers them).
const (
	JSONLMsgNeverSnapshottedFirst  = jsonlMessagePrefix + "70" // never-snapshotted conversation, bot one
	JSONLMsgNeverSnapshottedSecond = jsonlMessagePrefix + "71" // never-snapshotted conversation, the human
	JSONLMsgUnscoped               = jsonlMessagePrefix + "72" // unscoped legacy item
	JSONLMsgLegacyTail             = jsonlMessagePrefix + "73" // legacy tail item
	JSONLMsgCorpusSource           = jsonlMessagePrefix + "74" // corpus-source item
)

// Message texts. Each carries its population's token.
const (
	JSONLTextNeverSnapshottedFirst  = JSONLTokenNeverSnapshotted + " annex notes from the relay"
	JSONLTextNeverSnapshottedSecond = "reply on the " + JSONLTokenNeverSnapshotted + " annex notes"
	JSONLTextUnscoped               = JSONLTokenUnscoped + " note with no conversation"
	JSONLTextLegacyTail             = "legacy tail copy of the " + JSONLTokenLegacyTail + " thread"
	JSONLTextCorpusSource           = "seed corpus line about " + JSONLTokenCorpusSource
)

// Token returns the population's distinctive token.
func (p AdminOnlyPopulation) Token() string {
	switch p {
	case AdminOnlyNeverSnapshotted:
		return JSONLTokenNeverSnapshotted
	case AdminOnlyUnscoped:
		return JSONLTokenUnscoped
	case AdminOnlyLegacyTail:
		return JSONLTokenLegacyTail
	case AdminOnlyCorpusSource:
		return JSONLTokenCorpusSource
	}
	panic("testkit: unknown admin-only population " + string(p))
}

// adminOnlyItem is one legacy-path item of an item population.
type adminOnlyItem struct {
	source, externalID, scope, author, text string
	minute                                  int
}

// adminOnlyItems are the item populations' items.
var adminOnlyItems = map[AdminOnlyPopulation][]adminOnlyItem{
	AdminOnlyUnscoped: {{
		source: slack.Source, externalID: JSONLMsgUnscoped, scope: "",
		author: JSONLBotOne, text: JSONLTextUnscoped, minute: 72,
	}},
	AdminOnlyLegacyTail: {{
		source: slack.Source, externalID: JSONLExternalID(JSONLChannelOne, JSONLMsgLegacyTail), scope: JSONLChannelOne,
		author: JSONLBotOne, text: JSONLTextLegacyTail, minute: 73,
	}},
	AdminOnlyCorpusSource: {{
		source: SourceSlackfake, externalID: JSONLExternalID(JSONLChannelOne, JSONLMsgCorpusSource), scope: JSONLChannelOne,
		author: JSONLBotOne, text: JSONLTextCorpusSource, minute: 74,
	}},
}

// AllAdminOnlyLiterals enumerates the populations' distinctive literals
// for the SR-10.1 deny-set: the conversation ID and the tokens. The
// conversation name and the message IDs are covered by the JSONL
// fixture's name stem and message-ID prefix.
var AllAdminOnlyLiterals = []string{
	JSONLNeverSnapshottedConversation,
	JSONLTokenNeverSnapshotted,
	JSONLTokenUnscoped,
	JSONLTokenLegacyTail,
	JSONLTokenCorpusSource,
}

// AddAdminOnlyPopulation adds population p to the loaded handle h (see
// the file comment) and records its stored items in h.AdminOnly[p].
// AdminOnlyNeverSnapshotted needs a handle loaded with Options.JSONL.
// Adding a population twice fails tb. Pending embed and chunk work is
// enqueued as for any ingest; drain it as usual (JSONLHarness
// .DrainQueues, DrainChunkQueue).
func AddAdminOnlyPopulation(tb testing.TB, h *Handle, p AdminOnlyPopulation) {
	tb.Helper()
	if _, done := h.AdminOnly[p]; done {
		tb.Fatalf("testkit.AddAdminOnlyPopulation: %s already added", p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), loadIngestTimeout)
	defer cancel()
	var (
		items []coretype.Item
		err   error
	)
	switch p {
	case AdminOnlyNeverSnapshotted:
		items, err = addNeverSnapshotted(ctx, h)
	case AdminOnlyUnscoped, AdminOnlyLegacyTail, AdminOnlyCorpusSource:
		items, err = addAdminOnlyItems(ctx, h, adminOnlyItems[p])
	default:
		err = fmt.Errorf("unknown population %q", p)
	}
	if err != nil {
		tb.Fatalf("testkit.AddAdminOnlyPopulation(%s): %v", p, err)
	}
	if h.AdminOnly == nil {
		h.AdminOnly = map[AdminOnlyPopulation][]coretype.Item{}
	}
	h.AdminOnly[p] = items
}

// addAdminOnlyPopulations adds every population in ps, for Load.
func addAdminOnlyPopulations(tb testing.TB, h *Handle, ps []AdminOnlyPopulation) {
	tb.Helper()
	for _, p := range ps {
		AddAdminOnlyPopulation(tb, h, p)
	}
}

// addAdminOnlyItems emits items through the legacy ingest path and reads
// each back.
func addAdminOnlyItems(ctx context.Context, h *Handle, items []adminOnlyItem) ([]coretype.Item, error) {
	out := make([]coretype.Item, 0, len(items))
	for _, it := range items {
		ev := ingest.Event{Kind: ingest.KindNewItem, NewItem: &ingest.NewItem{
			Source:     it.source,
			ExternalID: it.externalID,
			Scope:      it.scope,
			Timestamp:  JSONLMessageTime(it.minute),
			Author:     it.author,
			Text:       it.text,
		}}
		if err := h.Sink.Emit(ctx, ev); err != nil {
			return nil, err
		}
		stored, err := h.Store.LookupItemByExternalID(ctx, it.source, it.externalID)
		if err != nil {
			return nil, fmt.Errorf("read back %s item: %w", it.source, err)
		}
		out = append(out, stored)
	}
	return out, nil
}

// addNeverSnapshotted builds the never-snapshotted conversation through
// the JSONL instance's core handle (see the file comment).
func addNeverSnapshotted(ctx context.Context, h *Handle) ([]coretype.Item, error) {
	if h.JSONL == nil {
		return nil, errors.New("needs a handle loaded with Options.JSONL (a connector instance)")
	}
	ci := h.JSONL.Instance()
	included, err := ci.IncludedConversations(ctx)
	if err != nil {
		return nil, err
	}
	restore := make([]ingest.Conversation, 0, len(included))
	for _, c := range included {
		restore = append(restore, ingest.Conversation{ID: c.NativeID, Name: c.Name, Kind: ingest.ConversationKind(c.Kind)})
	}
	conv := ingest.Conversation{
		ID:   JSONLNeverSnapshottedConversation,
		Name: JSONLNeverSnapshottedConversationName,
		Kind: ingest.ConversationPublicChannel,
	}
	if err := ci.SyncConversations(ctx, append(append([]ingest.Conversation(nil), restore...), conv)); err != nil {
		return nil, err
	}
	msgs := []ingest.Message{
		{
			Kind: ingest.MessageNew, ConversationID: JSONLNeverSnapshottedConversation, ID: JSONLMsgNeverSnapshottedFirst,
			AuthorID: JSONLBotOne, Timestamp: JSONLMessageTime(70), Text: JSONLTextNeverSnapshottedFirst,
		},
		{
			Kind: ingest.MessageNew, ConversationID: JSONLNeverSnapshottedConversation, ID: JSONLMsgNeverSnapshottedSecond,
			AuthorID: JSONLHuman, Timestamp: JSONLMessageTime(71), Text: JSONLTextNeverSnapshottedSecond,
		},
	}
	for _, m := range msgs {
		if _, err := ci.ApplyMessage(ctx, JSONLExternalID(m.ConversationID, m.ID), m); err != nil {
			return nil, err
		}
	}
	report := ingest.MembershipReport{Members: JSONLNeverSnapshottedMembers, Complete: true}
	if _, err := ci.ApplyPartialMembership(ctx, JSONLNeverSnapshottedConversation, report, JSONLNeverSnapshottedClass); err != nil {
		return nil, err
	}
	if err := ci.SyncConversations(ctx, restore); err != nil {
		return nil, err
	}
	if err := adminOnlySnapshotCheck(ctx, h.Store, ci.Name()); err != nil {
		return nil, fmt.Errorf("premise: %w", err)
	}
	out := make([]coretype.Item, 0, len(msgs))
	for _, m := range msgs {
		it, err := h.Store.LookupItemByExternalID(ctx, ci.Name(), JSONLExternalID(m.ConversationID, m.ID))
		if err != nil {
			return nil, fmt.Errorf("read back message: %w", err)
		}
		out = append(out, it)
	}
	return out, nil
}

// adminOnlySnapshotCheck reports whether the never-snapshotted
// conversation is in the state the population promises: current
// members, and no successful snapshot. addNeverSnapshotted checks it as
// a premise.
func adminOnlySnapshotCheck(ctx context.Context, s *store.Store, instance string) error {
	ref := instance + ":" + JSONLNeverSnapshottedConversation
	snap, err := s.GetMembershipSnapshot(ctx, ref)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	if !snap.LastSuccessfulAt.IsZero() || snap.LastAttemptOK {
		return errors.New("the conversation has a successful snapshot")
	}
	rows, err := s.ListConversationMemberships(ctx, ref)
	if err != nil {
		return fmt.Errorf("memberships: %w", err)
	}
	current := 0
	for _, m := range rows {
		if m.IsCurrent {
			current++
		}
	}
	if current != len(JSONLNeverSnapshottedMembers) {
		return fmt.Errorf("%d current members, want %d", current, len(JSONLNeverSnapshottedMembers))
	}
	return nil
}
