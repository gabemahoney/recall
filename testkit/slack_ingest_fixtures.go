package testkit

// Named fixtures for the E13 Slack-tail acceptance test
// (test/acceptance/ingest_query_test.go). SR-10.1 forbids test files
// outside package testkit from typing channel names, user IDs, tokens,
// or workspace URLs verbatim; the acceptance test therefore references
// every distinctive string from this file.
//
// These constants are NOT added to AllChannels / AllAuthors — they
// belong to the Slack (production Source = "slack") keyspace, disjoint
// from the seed corpus's SourceSlackfake keyspace. The corpus-drift
// verification in testkit.Load compares only corpus-side sets, so
// nothing here interacts with the loader's bidirectional pins.
//
// Ownership rationale for each constant is inlined below so future
// churn (add a new lexical sentinel, retire an unused permalink, etc.)
// has a documented reason to reach for.

// SlackIngestChannelID is the Slack channel ID the acceptance test
// injects events for. It composes the ExternalID (channelID + ":" + ts)
// and becomes the item's Scope. Format matches Slack's actual channel
// ID shape (leading 'C' for a public channel + 9 alphanumerics) so a
// human debugging a query trace recognises it as a channel key.
const SlackIngestChannelID = "C0ACCEPT01"

// SlackIngestChannelName is the human-readable channel name a fake
// ChannelResolver returns for SlackIngestChannelID. Landed in metadata
// JSON under the "channel" key by mapping.buildMetadata. The
// distinctive prefix "recall-accept-*" avoids any collision with the
// AllChannels seed-corpus names.
const SlackIngestChannelName = "recall-accept-ingest"

// SlackIngestAuthorUserID is the Slack user ID stamped as Author on
// every ingested item. Format matches Slack's actual user ID shape
// ('U' + alphanumerics). The E13 mapping stores this verbatim as
// NewItem.Author.
const SlackIngestAuthorUserID = "U0ACCEPT001"

// SlackIngestWorkspaceBaseURL is the workspace base URL the acceptance
// test hands to NewPermalinker. mapping.buildMetadata stores the
// resulting permalink under "permalink" and MapNewMessage stores it as
// NewItem.SourceRef. The `.slack.com` suffix makes the intent obvious
// in a serialized envelope.
const SlackIngestWorkspaceBaseURL = "https://recall-accept.slack.com"

// Slack ts values for the three event phases. Slack ts format is
// "<epoch-seconds>.<microseconds>". These values sit well past every
// corpus timestamp so a debug dump keeps the "corpus vs acceptance"
// split trivially visible in ORDER BY timestamp scans.
const (
	// SlackIngestNewTs is the ts for the initial new-message event.
	SlackIngestNewTs = "1900000000.000100"
	// SlackIngestEditEventTs is the outer envelope ts for the
	// message_changed event. Slack sends a fresh event_ts on the
	// envelope but the inner .message.ts (the original ts, used to
	// build the ExternalID) equals SlackIngestNewTs — that is how
	// classifyMessageEvent's edit branch keeps the item linked to the
	// original insertion.
	SlackIngestEditEventTs = "1900000000.000200"
	// SlackIngestSecondNewTs is the ts for a second, independent
	// new-message event. Used by the delete-propagation test so the
	// sibling item survives while the deleted item disappears.
	SlackIngestSecondNewTs = "1900000000.000300"
	// SlackIngestDeleteEventTs is the outer envelope ts for the
	// message_deleted event; the DeletedTimeStamp field on that
	// envelope carries SlackIngestNewTs so the mapping resolves back
	// to the original item.
	SlackIngestDeleteEventTs = "1900000000.000400"
)

// Lexical sentinels — unique tokens that let lexical-mode queries
// pin post-ingest reachability, post-edit divergence, and post-delete
// unreachability without any embedding-model noise. Each token is a
// concatenated ASCII string unlikely to collide with any natural
// corpus prose fragment; the SR-10.1 lint's deny-set (built from the
// corpus prose + AllChannels/Authors/Item IDs) does not include these.
const (
	// SlackIngestPreEditToken carries pre-edit lexical reachability.
	// The new-message text embeds this token verbatim; the same token
	// must NOT surface any item after the edit lands.
	SlackIngestPreEditToken = "AcceptSlackPreTokenIota44"
	// SlackIngestPostEditToken carries post-edit lexical
	// reachability. The message_changed event's inner text carries
	// this token; a lexical query for it must surface the item after
	// the edit propagation drains.
	SlackIngestPostEditToken = "AcceptSlackPostTokenKappa55"
	// SlackIngestSurvivorToken carries the second, unrelated item's
	// lexical reachability. Used by the delete leg so a survivor item
	// remains queryable while the deleted item is gone.
	SlackIngestSurvivorToken = "AcceptSlackSurvivorTokenLambda66"
)

// SlackIngestNewText is the initial message text the acceptance test
// posts through the fake tail. Includes SlackIngestPreEditToken so
// lexical assertions have a unique reachability anchor.
const SlackIngestNewText = "acceptance corpus message alpha " + SlackIngestPreEditToken

// SlackIngestEditedText is the post-edit message text delivered on the
// inner .message field of the message_changed envelope. Includes
// SlackIngestPostEditToken as the lexical anchor.
const SlackIngestEditedText = "acceptance corpus message alpha edited " + SlackIngestPostEditToken

// SlackIngestSurvivorText is the second, unrelated item's text.
// Includes SlackIngestSurvivorToken as its lexical anchor.
const SlackIngestSurvivorText = "acceptance corpus message beta " + SlackIngestSurvivorToken

// -----------------------------------------------------------------------
// Gap-repair acceptance fixtures (test/acceptance/gap_repair_test.go).
//
// This second bank of constants is disjoint from the SlackIngest* keyspace
// above so a wire-crossing between the two acceptance suites surfaces as
// an obvious ID mismatch. SR-10.1 posture is the same: every distinctive
// string here is a testkit constant; the acceptance test itself contains
// no channel / user / message literal.
//
// The gap-repair scenario models one Slack workspace with:
//
//   - SlackGapRepairChannel*      : a public channel with a stored HWM,
//                                    holding two pre-existing items (an
//                                    edit target and a delete target) that
//                                    were live-ingested before downtime.
//   - SlackGapRepairNoHWM*        : a public channel the bot joined AFTER
//                                    cold backfill (no stored HWM). During
//                                    downtime a message lands here; the
//                                    amended-D3 bounded initial fetch must
//                                    recover it on reconnect.
//
// All ts values sit well past the SlackIngest* fixtures above and past
// every corpus timestamp — a debug dump keeps the buckets trivially
// visible in ORDER BY timestamp scans.
// -----------------------------------------------------------------------

// SlackGapRepairChannelID / SlackGapRepairChannelName name the HWM
// channel — the channel with a stored high-water mark that the
// gap-repair pass fetches "strictly greater than HWM" from.
const (
	SlackGapRepairChannelID   = "C0GAPACC01"
	SlackGapRepairChannelName = "recall-gap-hwm"
)

// SlackGapRepairNoHWMChannelID / SlackGapRepairNoHWMChannelName name the
// bot-visible channel WITHOUT a stored HWM. Amended D3 says the repair
// pass discovers it via EligibleChannelLister and does a bounded initial
// fetch on it.
const (
	SlackGapRepairNoHWMChannelID   = "C0GAPACC02"
	SlackGapRepairNoHWMChannelName = "recall-gap-nohwm"
)

// SlackGapRepairAuthorUserID is the Slack user ID stamped on every
// gap-repair-scenario message. Kept distinct from SlackIngestAuthorUserID
// so wire-crossings between the two suites are obvious.
const SlackGapRepairAuthorUserID = "U0GAPACC001"

// SlackGapRepairWorkspaceBaseURL is the workspace base URL the
// Permalinker is built over. The `.slack.com` suffix keeps operator
// dumps human-recognisable as Slack permalinks.
const SlackGapRepairWorkspaceBaseURL = "https://recall-gaprepair.slack.com"

// Slack ts values for the gap-repair scenario. All values sit strictly
// AFTER SlackGapRepairHWMTs so both preseeded items fall inside the
// repair-window ((hwm, now]) — that is the invariant the reconciler's
// window discipline relies on for the edit/delete legs of the AC.
const (
	// SlackGapRepairHWMTs encodes the stored HWM for the HWM channel:
	// the "last message the store saw live" moment. The repair pass
	// uses it as the strictly-greater lower bound for the fetch.
	SlackGapRepairHWMTs = "1900001000.000000"
	// SlackGapRepairHWMSecs mirrors SlackGapRepairHWMTs as an int64
	// second count so the acceptance test can build a time.Time without
	// re-parsing the ts string. Kept alongside the string so any future
	// change to the ts stays a one-line diff.
	SlackGapRepairHWMSecs int64 = 1900001000

	// SlackGapRepairEditTargetTs is the ts of the pre-existing message
	// the reconciler will detect as edited (fetched text differs from
	// stored text → ClassEdit).
	SlackGapRepairEditTargetTs         = "1900002000.000100"
	SlackGapRepairEditTargetSecs int64 = 1900002000
	SlackGapRepairEditTargetNsec int64 = 100000 // 0.000100 seconds → 100 microseconds → 100_000 nanoseconds

	// SlackGapRepairDeleteTargetTs is the ts of the pre-existing message
	// the reconciler will detect as deleted (stored, in-window, missing
	// from the fetched slice → ClassDelete).
	SlackGapRepairDeleteTargetTs         = "1900002100.000100"
	SlackGapRepairDeleteTargetSecs int64 = 1900002100
	SlackGapRepairDeleteTargetNsec int64 = 100000

	// SlackGapRepairDowntimeNewTs is the ts of a fresh message that
	// landed in the HWM channel during downtime. Reconciler emits
	// ClassNew for it (unknown external ID).
	SlackGapRepairDowntimeNewTs         = "1900003000.000100"
	SlackGapRepairDowntimeNewSecs int64 = 1900003000
	SlackGapRepairDowntimeNewNsec int64 = 100000

	// SlackGapRepairDowntimeNoHWMNewTs is the ts of a fresh message
	// that landed in the no-HWM channel during downtime. Reconciler
	// emits ClassNew for it via the amended-D3 bounded initial fetch.
	SlackGapRepairDowntimeNoHWMNewTs         = "1900003500.000100"
	SlackGapRepairDowntimeNoHWMNewSecs int64 = 1900003500
	SlackGapRepairDowntimeNoHWMNewNsec int64 = 100000

	// SlackGapRepairClockNowSecs is the pinned "now" the fake clock the
	// acceptance test hands the fetcher / repairer returns. Chosen well
	// past every fixture ts so the amended-D3 (now - InitialFetchWindow)
	// lower bound still predates every fetched message.
	SlackGapRepairClockNowSecs int64 = 1900010000
)

// Lexical sentinels for gap-repair reachability / unreachability
// assertions. Distinct from the SlackIngest* token family so a
// cross-suite deny-set collision cannot occur; each token is a single
// long ASCII string unlikely to appear in natural prose.
const (
	// SlackGapRepairEditPreToken carries pre-edit lexical reachability
	// for the edit target: it is in the preseeded text, and the AC says
	// a lexical query for it must NOT surface the item after gap repair.
	SlackGapRepairEditPreToken = "GapEditPreTokenMu77"
	// SlackGapRepairEditPostToken carries post-edit lexical reachability:
	// the fetched (downtime-edited) text embeds it and a lexical query
	// for it must surface the item after gap repair completes.
	SlackGapRepairEditPostToken = "GapEditPostTokenNu88"
	// SlackGapRepairNewToken carries lexical reachability for the
	// downtime NEW message in the HWM channel.
	SlackGapRepairNewToken = "GapNewTokenXi99"
	// SlackGapRepairNoHWMToken carries lexical reachability for the
	// downtime NEW message in the no-HWM channel.
	SlackGapRepairNoHWMToken = "GapNoHWMTokenOmicron00"
	// SlackGapRepairDeleteToken carries pre-delete lexical reachability
	// for the delete target: it is in the preseeded text, and the AC
	// says the item and this token must be unreachable after gap repair.
	SlackGapRepairDeleteToken = "GapDeleteTokenPi11"
)

// Message bodies. Each embeds its lexical token verbatim so the
// acceptance test asserts reachability against a single, unambiguous
// substring per phase.
const (
	// SlackGapRepairEditPreText is the ORIGINAL (pre-downtime) text of
	// the edit target. Live-ingested before downtime; the store holds
	// exactly this string until gap repair rewrites it.
	SlackGapRepairEditPreText = "gap repair pre-edit body " + SlackGapRepairEditPreToken
	// SlackGapRepairEditPostText is the NEW text the fetched history
	// carries for the edit target. hashText(pre) != hashText(post) so
	// the reconciler emits ClassEdit.
	SlackGapRepairEditPostText = "gap repair post-edit body " + SlackGapRepairEditPostToken
	// SlackGapRepairNewText is the text of the downtime NEW message in
	// the HWM channel.
	SlackGapRepairNewText = "gap repair new downtime body " + SlackGapRepairNewToken
	// SlackGapRepairNoHWMText is the text of the downtime NEW message
	// in the no-HWM channel.
	SlackGapRepairNoHWMText = "gap repair no-HWM downtime body " + SlackGapRepairNoHWMToken
	// SlackGapRepairDeleteText is the text of the delete target (as
	// live-ingested before downtime). The fetched history OMITS this
	// message so the reconciler emits ClassDelete.
	SlackGapRepairDeleteText = "gap repair delete-target body " + SlackGapRepairDeleteToken
)
