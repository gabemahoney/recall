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
