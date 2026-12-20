package testkit

// The membership seed: posters,
// conversations and memberships written straight into a store through
// apply APIs at two fixed times, with the hand-derived pages
// the membership reads must return. It serves the membership-read unit
// tests only: internal/core's membership operations test and
// internal/store's membership restriction test. Every ID is a
// host-neutral placeholder.
//
// Not the JSONL fixture: membership first- and last-seen are the
// constants MembershipSeedEarlier and MembershipSeedLater, never the
// cycle clock, and a left membership is one report away, not an append
// script. Seed with SeedMemberships (the base set) and, for the k and
// max_total defaults, SeedMembershipBulk; both write into an empty
// store (OpenEmptyStore).
//
// # Base set
//
// Two reports per conversation, both complete: the earlier one at
// MembershipSeedEarlier lists Earlier, the later one at
// MembershipSeedLater lists Later, so Later are the current members, a
// poster in both has first-seen Earlier and last-seen Later, one only
// in Later joined (first- and last-seen Later), and one only in Earlier
// left (not current).
//
//   - The hub (work:U0EXAMPLE61) is a current member of five work
//     conversations, one of each kind, two of them nameless, one joined
//     at the later report; it left a sixth. home:U0EXAMPLE61, the same
//     native ID under the other instance, is in one home conversation.
//   - The commons (work:C0EXAMPLE61) has seven current members covering
//     every bot and gone state (true, false, unknown), a poster with no
//     poster report (no name, both flags unknown), a joiner and a
//     leaver.
//   - IDs are chosen so the bytewise order (the only sort) differs from
//     the case-insensitive one: the lowercase natives u0example65 and
//     c0example63 sort after every uppercase native bytewise but
//     between them case-insensitively.
//
// The distinctive native IDs, the bulk prefixes and the name stem are
// registered in the deny-set (AllMembershipSeedLiterals).

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// Instances: the contract placeholders.
const (
	MembershipSeedInstance      = ContractInstance
	MembershipSeedInstanceOther = ContractInstanceOther
)

// Poster native IDs.
const (
	// MembershipSeedHubNative is the hub: a human, not gone.
	MembershipSeedHubNative = "U0EXAMPLE61"
	// MembershipSeedBotNative is a bot whose gone flag is unknown.
	MembershipSeedBotNative = "U0EXAMPLE62"
	// MembershipSeedGoneNative is a human who is gone.
	MembershipSeedGoneNative = "U0EXAMPLE63"
	// MembershipSeedUnreportedNative has no poster report: no name and
	// both flags unknown.
	MembershipSeedUnreportedNative = "U0EXAMPLE64"
	// MembershipSeedLowerNative is a human whose gone flag is unknown;
	// lowercase.
	MembershipSeedLowerNative = "u0example65"
	// MembershipSeedQuietNative has an unknown bot flag and is not gone.
	MembershipSeedQuietNative = "U0EXAMPLE66"
	// MembershipSeedLeaverNative left the commons and is current
	// nowhere.
	MembershipSeedLeaverNative = "U0EXAMPLE67"
	// MembershipSeedJoinerNative joined the commons at the later report.
	MembershipSeedJoinerNative = "U0EXAMPLE68"
	// MembershipSeedAbsentNative names no poster: a well-formed unknown
	// ID.
	MembershipSeedAbsentNative = "U0EXAMPLE69"
)

// Poster IDs `<instance>:<native-id>`.
const (
	MembershipSeedHubID        = MembershipSeedInstance + ":" + MembershipSeedHubNative
	MembershipSeedBotID        = MembershipSeedInstance + ":" + MembershipSeedBotNative
	MembershipSeedGoneID       = MembershipSeedInstance + ":" + MembershipSeedGoneNative
	MembershipSeedUnreportedID = MembershipSeedInstance + ":" + MembershipSeedUnreportedNative
	MembershipSeedLowerID      = MembershipSeedInstance + ":" + MembershipSeedLowerNative
	MembershipSeedQuietID      = MembershipSeedInstance + ":" + MembershipSeedQuietNative
	MembershipSeedLeaverID     = MembershipSeedInstance + ":" + MembershipSeedLeaverNative
	MembershipSeedJoinerID     = MembershipSeedInstance + ":" + MembershipSeedJoinerNative
	MembershipSeedAbsentID     = MembershipSeedInstance + ":" + MembershipSeedAbsentNative
	// MembershipSeedOtherHubID is the hub's native ID under the other
	// instance: a different poster.
	MembershipSeedOtherHubID = MembershipSeedInstanceOther + ":" + MembershipSeedHubNative
)

// Poster names.
const (
	MembershipSeedHubName      = "Brindlemoor Hub"
	MembershipSeedBotName      = "Brindlemoor Bot"
	MembershipSeedGoneName     = "Brindlemoor Gone"
	MembershipSeedLowerName    = "Brindlemoor Lower"
	MembershipSeedQuietName    = "Brindlemoor Quiet"
	MembershipSeedLeaverName   = "Brindlemoor Leaver"
	MembershipSeedJoinerName   = "Brindlemoor Joiner"
	MembershipSeedOtherHubName = "Brindlemoor Harbor Hub"
)

// Conversation native IDs and names.
const (
	// MembershipSeedCommons is a public channel: the seven-member list.
	MembershipSeedCommons     = "C0EXAMPLE61"
	MembershipSeedCommonsName = "brindlemoor-commons"
	// MembershipSeedAnnex is a private channel the hub joined at the
	// later report.
	MembershipSeedAnnex     = "C0EXAMPLE62"
	MembershipSeedAnnexName = "brindlemoor-annex"
	// MembershipSeedDM is a DM, nameless.
	MembershipSeedDM = "D0EXAMPLE61"
	// MembershipSeedGroupDM is a group DM, nameless.
	MembershipSeedGroupDM = "G0EXAMPLE61"
	// MembershipSeedLowlands is a public channel; lowercase.
	MembershipSeedLowlands     = "c0example63"
	MembershipSeedLowlandsName = "brindlemoor-lowlands"
	// MembershipSeedFormer is a public channel the hub left.
	MembershipSeedFormer     = "C0EXAMPLE64"
	MembershipSeedFormerName = "brindlemoor-former"
	// MembershipSeedHarbor is the other instance's public channel, with
	// the commons' native ID.
	MembershipSeedHarbor     = MembershipSeedCommons
	MembershipSeedHarborName = "brindlemoor-harbor"
)

// Conversation references `<instance>:<native-id>`.
const (
	MembershipSeedCommonsRef  = MembershipSeedInstance + ":" + MembershipSeedCommons
	MembershipSeedAnnexRef    = MembershipSeedInstance + ":" + MembershipSeedAnnex
	MembershipSeedDMRef       = MembershipSeedInstance + ":" + MembershipSeedDM
	MembershipSeedGroupDMRef  = MembershipSeedInstance + ":" + MembershipSeedGroupDM
	MembershipSeedLowlandsRef = MembershipSeedInstance + ":" + MembershipSeedLowlands
	MembershipSeedFormerRef   = MembershipSeedInstance + ":" + MembershipSeedFormer
	MembershipSeedHarborRef   = MembershipSeedInstanceOther + ":" + MembershipSeedHarbor
	// MembershipSeedNonexistentRef is a well-formed reference to a
	// conversation that exists nowhere.
	MembershipSeedNonexistentRef = MembershipSeedInstance + ":" + NonexistentConversation
)

// The two report times, whole seconds (memberships are stored to the
// second).
var (
	MembershipSeedEarlier = time.Date(2026, time.February, 3, 8, 30, 0, 0, time.UTC)
	MembershipSeedLater   = time.Date(2026, time.February, 5, 17, 45, 0, 0, time.UTC)
)

// MembershipSeedPoster is one poster report of the seed.
type MembershipSeedPoster struct {
	ID    string
	Name  string
	IsBot *bool
	Gone  *bool
}

// MembershipSeedPosters are the seed's poster reports. The unreported
// poster has none: a membership report creates it.
var MembershipSeedPosters = []MembershipSeedPoster{
	{MembershipSeedHubID, MembershipSeedHubName, JSONLBool(false), JSONLBool(false)},
	{MembershipSeedBotID, MembershipSeedBotName, JSONLBool(true), nil},
	{MembershipSeedGoneID, MembershipSeedGoneName, JSONLBool(false), JSONLBool(true)},
	{MembershipSeedLowerID, MembershipSeedLowerName, JSONLBool(false), nil},
	{MembershipSeedQuietID, MembershipSeedQuietName, nil, JSONLBool(false)},
	{MembershipSeedLeaverID, MembershipSeedLeaverName, JSONLBool(true), JSONLBool(false)},
	{MembershipSeedJoinerID, MembershipSeedJoinerName, JSONLBool(false), JSONLBool(false)},
	{MembershipSeedOtherHubID, MembershipSeedOtherHubName, JSONLBool(false), JSONLBool(false)},
}

// MembershipSeedConversation is one conversation of the seed and its two
// membership reports.
type MembershipSeedConversation struct {
	Instance string
	Native   string
	// Name is "" for a nameless conversation.
	Name string
	Kind ingest.ConversationKind
	// Earlier and Later are the poster IDs the earlier and the later
	// report list; Later are the current members.
	Earlier []string
	Later   []string
}

// Ref is the conversation reference.
func (c MembershipSeedConversation) Ref() string { return c.Instance + ident.Separator + c.Native }

// MembershipSeedConversations are the base set's conversations.
var MembershipSeedConversations = []MembershipSeedConversation{
	{MembershipSeedInstance, MembershipSeedCommons, MembershipSeedCommonsName, ingest.ConversationPublicChannel,
		[]string{MembershipSeedHubID, MembershipSeedBotID, MembershipSeedGoneID, MembershipSeedUnreportedID, MembershipSeedLowerID, MembershipSeedQuietID, MembershipSeedLeaverID},
		[]string{MembershipSeedHubID, MembershipSeedBotID, MembershipSeedGoneID, MembershipSeedUnreportedID, MembershipSeedLowerID, MembershipSeedQuietID, MembershipSeedJoinerID}},
	{MembershipSeedInstance, MembershipSeedAnnex, MembershipSeedAnnexName, ingest.ConversationPrivateChannel,
		[]string{MembershipSeedBotID},
		[]string{MembershipSeedBotID, MembershipSeedHubID}},
	{MembershipSeedInstance, MembershipSeedDM, "", ingest.ConversationDM,
		[]string{MembershipSeedHubID, MembershipSeedGoneID},
		[]string{MembershipSeedHubID, MembershipSeedGoneID}},
	{MembershipSeedInstance, MembershipSeedGroupDM, "", ingest.ConversationGroupDM,
		[]string{MembershipSeedHubID, MembershipSeedBotID, MembershipSeedUnreportedID},
		[]string{MembershipSeedHubID, MembershipSeedBotID, MembershipSeedUnreportedID}},
	{MembershipSeedInstance, MembershipSeedLowlands, MembershipSeedLowlandsName, ingest.ConversationPublicChannel,
		[]string{MembershipSeedHubID, MembershipSeedLowerID},
		[]string{MembershipSeedHubID, MembershipSeedLowerID}},
	{MembershipSeedInstance, MembershipSeedFormer, MembershipSeedFormerName, ingest.ConversationPublicChannel,
		[]string{MembershipSeedHubID, MembershipSeedBotID},
		[]string{MembershipSeedBotID}},
	{MembershipSeedInstanceOther, MembershipSeedHarbor, MembershipSeedHarborName, ingest.ConversationPublicChannel,
		[]string{MembershipSeedOtherHubID},
		[]string{MembershipSeedOtherHubID}},
}

// SeedMemberships writes the base set into s: every conversation
// (included), every poster report at MembershipSeedEarlier, then each
// conversation's earlier and later membership reports.
func SeedMemberships(tb testing.TB, s *store.Store) {
	tb.Helper()
	ctx := context.Background()
	byInstance := map[string][]store.ConversationDescriptor{}
	for _, c := range MembershipSeedConversations {
		byInstance[c.Instance] = append(byInstance[c.Instance], store.ConversationDescriptor{
			Instance: c.Instance, NativeID: c.Native, Name: c.Name, Kind: string(c.Kind),
		})
	}
	for instance, ds := range byInstance {
		if err := s.SyncIncludedConversations(ctx, instance, ds); err != nil {
			tb.Fatalf("testkit.SeedMemberships: conversations of %s: %v", instance, err)
		}
	}
	for _, p := range MembershipSeedPosters {
		if err := s.ApplyPosterReport(ctx, p.ID, p.Name, p.IsBot, p.Gone, MembershipSeedEarlier); err != nil {
			tb.Fatalf("testkit.SeedMemberships: poster %s: %v", p.ID, err)
		}
	}
	for _, c := range MembershipSeedConversations {
		for _, r := range []struct {
			members []string
			at      time.Time
		}{{c.Earlier, MembershipSeedEarlier}, {c.Later, MembershipSeedLater}} {
			if _, err := s.ApplyMembershipReport(ctx, c.Ref(), store.MembershipInput{Members: r.members, Complete: true}, r.at); err != nil {
				tb.Fatalf("testkit.SeedMemberships: memberships of %s at %s: %v", c.Ref(), r.at, err)
			}
		}
	}
}

// ---------------------------------------------------------------------
// Expected pages of the base set
// ---------------------------------------------------------------------

func membershipSeedName(name string) *string { return &name }

// MembershipSeedHubConversations are the hub's current memberships, the
// whole poster-conversations answer under the open decision, ascending
// bytewise by reference. The former channel (left) and the other
// instance's harbor (another poster) are not among them.
var MembershipSeedHubConversations = []core.PosterConversation{
	{Conversation: MembershipSeedCommonsRef, CurrentName: membershipSeedName(MembershipSeedCommonsName), Kind: string(ingest.ConversationPublicChannel), FirstSeen: MembershipSeedEarlier, LastSeen: MembershipSeedLater},
	{Conversation: MembershipSeedAnnexRef, CurrentName: membershipSeedName(MembershipSeedAnnexName), Kind: string(ingest.ConversationPrivateChannel), FirstSeen: MembershipSeedLater, LastSeen: MembershipSeedLater},
	{Conversation: MembershipSeedDMRef, Kind: string(ingest.ConversationDM), FirstSeen: MembershipSeedEarlier, LastSeen: MembershipSeedLater},
	{Conversation: MembershipSeedGroupDMRef, Kind: string(ingest.ConversationGroupDM), FirstSeen: MembershipSeedEarlier, LastSeen: MembershipSeedLater},
	{Conversation: MembershipSeedLowlandsRef, CurrentName: membershipSeedName(MembershipSeedLowlandsName), Kind: string(ingest.ConversationPublicChannel), FirstSeen: MembershipSeedEarlier, LastSeen: MembershipSeedLater},
}

// MembershipSeedHubConversationsCaseInsensitive is the hub's references
// in case-insensitive order: what an answer sorted any way but bytewise
// would return.
var MembershipSeedHubConversationsCaseInsensitive = []string{
	MembershipSeedCommonsRef, MembershipSeedAnnexRef, MembershipSeedLowlandsRef, MembershipSeedDMRef, MembershipSeedGroupDMRef,
}

// MembershipSeedOtherHubConversations are home:U0EXAMPLE61's.
var MembershipSeedOtherHubConversations = []core.PosterConversation{
	{Conversation: MembershipSeedHarborRef, CurrentName: membershipSeedName(MembershipSeedHarborName), Kind: string(ingest.ConversationPublicChannel), FirstSeen: MembershipSeedEarlier, LastSeen: MembershipSeedLater},
}

// MembershipSeedCommonsMembers are the commons' current members, the
// whole conversation-members answer for a caller that sees it, ascending
// bytewise by poster ID. The leaver is not among them.
var MembershipSeedCommonsMembers = []core.ConversationMember{
	{PosterID: MembershipSeedHubID, CurrentName: membershipSeedName(MembershipSeedHubName), IsBot: JSONLBool(false), Gone: JSONLBool(false)},
	{PosterID: MembershipSeedBotID, CurrentName: membershipSeedName(MembershipSeedBotName), IsBot: JSONLBool(true)},
	{PosterID: MembershipSeedGoneID, CurrentName: membershipSeedName(MembershipSeedGoneName), IsBot: JSONLBool(false), Gone: JSONLBool(true)},
	{PosterID: MembershipSeedUnreportedID},
	{PosterID: MembershipSeedQuietID, CurrentName: membershipSeedName(MembershipSeedQuietName), Gone: JSONLBool(false)},
	{PosterID: MembershipSeedJoinerID, CurrentName: membershipSeedName(MembershipSeedJoinerName), IsBot: JSONLBool(false), Gone: JSONLBool(false)},
	{PosterID: MembershipSeedLowerID, CurrentName: membershipSeedName(MembershipSeedLowerName), IsBot: JSONLBool(false)},
}

// MembershipSeedCommonsHumanIDs is the known-human subset in bytewise order.
var MembershipSeedCommonsHumanIDs = []string{
	MembershipSeedHubID, MembershipSeedGoneID, MembershipSeedJoinerID, MembershipSeedLowerID,
}

// MembershipSeedCommonsMembersCaseInsensitive is the commons' member IDs
// in case-insensitive order.
var MembershipSeedCommonsMembersCaseInsensitive = []string{
	MembershipSeedHubID, MembershipSeedBotID, MembershipSeedGoneID, MembershipSeedUnreportedID,
	MembershipSeedLowerID, MembershipSeedQuietID, MembershipSeedJoinerID,
}

// MembershipSeedDMMembers are the DM's current members.
var MembershipSeedDMMembers = []core.ConversationMember{
	{PosterID: MembershipSeedHubID, CurrentName: membershipSeedName(MembershipSeedHubName), IsBot: JSONLBool(false), Gone: JSONLBool(false)},
	{PosterID: MembershipSeedGoneID, CurrentName: membershipSeedName(MembershipSeedGoneName), IsBot: JSONLBool(false), Gone: JSONLBool(true)},
}

// ---------------------------------------------------------------------
// Decisions over the base set
// ---------------------------------------------------------------------

func membershipSeedKey(instance, native string) core.ConversationKey {
	return core.ConversationKey{Source: instance, Scope: native}
}

// MembershipSeedOverlapKeys are the conversations of
// MembershipSeedOverlapVisibility: three of the hub's five current
// memberships (the commons, the DM and the lowlands; not the annex or
// the group DM), the former channel the hub left, and the harbor.
var MembershipSeedOverlapKeys = []core.ConversationKey{
	membershipSeedKey(MembershipSeedInstance, MembershipSeedCommons),
	membershipSeedKey(MembershipSeedInstance, MembershipSeedDM),
	membershipSeedKey(MembershipSeedInstance, MembershipSeedLowlands),
	membershipSeedKey(MembershipSeedInstance, MembershipSeedFormer),
	membershipSeedKey(MembershipSeedInstanceOther, MembershipSeedHarbor),
}

var (
	// MembershipSeedOverlapVisibility is a restricted decision over
	// MembershipSeedOverlapKeys.
	MembershipSeedOverlapVisibility = core.RestrictedVisibility(MembershipSeedOverlapKeys)
	// MembershipSeedEmptyVisibility is the restricted decision with an
	// empty visible set: a caller with zero visible conversations.
	MembershipSeedEmptyVisibility = core.RestrictedVisibility(nil)
)

// MembershipSeedHubOverlap is the hub's answer under
// MembershipSeedOverlapVisibility.
var MembershipSeedHubOverlap = []core.PosterConversation{
	MembershipSeedHubConversations[0], MembershipSeedHubConversations[2], MembershipSeedHubConversations[4],
}

// ---------------------------------------------------------------------
// Malformed identifiers
// ---------------------------------------------------------------------

// MembershipSeedMalformed is one malformed poster ID or conversation
// reference: a validation error, never a page.
type MembershipSeedMalformed struct {
	Name  string
	Value string
}

// MembershipSeedMalformedIDs are malformed in every way the shared
// `<instance>:<native-id>` syntax rejects; each applies to a poster ID
// and a conversation reference alike.
var MembershipSeedMalformedIDs = []MembershipSeedMalformed{
	{"empty", ""},
	{"bare native, no separator", MembershipSeedHubNative},
	{"empty instance", ident.Separator + MembershipSeedHubNative},
	{"empty native", MembershipSeedInstance + ident.Separator},
	{"uppercase instance", strings.ToUpper(MembershipSeedInstance) + ident.Separator + MembershipSeedHubNative},
	{"reserved instance", ident.ReservedInstanceName + ident.Separator + MembershipSeedCommons},
	{"whitespace in native", MembershipSeedInstance + ident.Separator + MembershipSeedHubNative[:2] + " " + MembershipSeedHubNative[2:]},
}

// ---------------------------------------------------------------------
// Bulk set
// ---------------------------------------------------------------------

// The bulk set, for the k and max_total defaults: MembershipSeedBulkCount
// work posters and as many work conversations. The first poster is a
// member of every bulk conversation and the first conversation has every
// bulk poster, so each read has MembershipSeedBulkCount entries: more
// than the default max_total.
const (
	membershipSeedBulkPosterPrefix = "U0EXAMPLEM"
	membershipSeedBulkConvPrefix   = "C0EXAMPLEM"
	// MembershipSeedBulkCount is the number of bulk posters and of bulk
	// conversations.
	MembershipSeedBulkCount = 130
)

// MembershipSeedBulkPosterIDs and MembershipSeedBulkConversationRefs are
// the bulk set's poster IDs and references, ascending bytewise;
// MembershipSeedBulkPosterID (the first poster) and
// MembershipSeedBulkConversationRef (the first conversation) are the
// two that have MembershipSeedBulkCount entries.
var (
	MembershipSeedBulkPosterIDs        = membershipSeedBulk(membershipSeedBulkPosterPrefix)
	MembershipSeedBulkConversationRefs = membershipSeedBulk(membershipSeedBulkConvPrefix)
	MembershipSeedBulkPosterID         = MembershipSeedBulkPosterIDs[0]
	MembershipSeedBulkConversationRef  = MembershipSeedBulkConversationRefs[0]
)

func membershipSeedBulk(prefix string) []string {
	out := make([]string, 0, MembershipSeedBulkCount)
	for i := 0; i < MembershipSeedBulkCount; i++ {
		out = append(out, fmt.Sprintf("%s%s%s%03d", MembershipSeedInstance, ident.Separator, prefix, i))
	}
	return out
}

// SeedMembershipBulk writes the bulk set into s, every report at
// MembershipSeedLater.
func SeedMembershipBulk(tb testing.TB, s *store.Store) {
	tb.Helper()
	ctx := context.Background()
	ds := make([]store.ConversationDescriptor, 0, MembershipSeedBulkCount)
	for _, ref := range MembershipSeedBulkConversationRefs {
		_, native, _ := strings.Cut(ref, ident.Separator)
		ds = append(ds, store.ConversationDescriptor{Instance: MembershipSeedInstance, NativeID: native, Kind: string(ingest.ConversationPublicChannel)})
	}
	if err := s.SyncIncludedConversations(ctx, MembershipSeedInstance, ds); err != nil {
		tb.Fatalf("testkit.SeedMembershipBulk: conversations: %v", err)
	}
	for i, ref := range MembershipSeedBulkConversationRefs {
		members := []string{MembershipSeedBulkPosterID}
		if i == 0 {
			members = MembershipSeedBulkPosterIDs
		}
		if _, err := s.ApplyMembershipReport(ctx, ref, store.MembershipInput{Members: members, Complete: true}, MembershipSeedLater); err != nil {
			tb.Fatalf("testkit.SeedMembershipBulk: memberships of %s: %v", ref, err)
		}
	}
}

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllMembershipSeedLiterals enumerates the seed's distinctive literals
// for the deny-set: every native poster and conversation ID,
// the bulk prefixes and the name stem in both cases. The instance names
// are generic and not listed.
var AllMembershipSeedLiterals = []string{
	MembershipSeedHubNative,
	MembershipSeedBotNative,
	MembershipSeedGoneNative,
	MembershipSeedUnreportedNative,
	MembershipSeedLowerNative,
	MembershipSeedQuietNative,
	MembershipSeedLeaverNative,
	MembershipSeedJoinerNative,
	MembershipSeedAbsentNative,
	MembershipSeedCommons,
	MembershipSeedAnnex,
	MembershipSeedDM,
	MembershipSeedGroupDM,
	MembershipSeedLowlands,
	MembershipSeedFormer,
	membershipSeedBulkPosterPrefix,
	membershipSeedBulkConvPrefix,
	"Brindlemoor",
	"brindlemoor",
}
