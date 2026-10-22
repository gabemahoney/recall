package testkit

// Named fixtures for an item of source "slack" (ident.ReservedInstanceName)
// that a test inserts directly into the store. The fixture rule forbids test files
// outside package testkit from typing channel names, user IDs or message
// text verbatim; such a test references every distinctive string from
// this file.
//
// These constants are NOT added to AllChannels / AllAuthors — they
// belong to the "slack" source keyspace, disjoint from the seed corpus's
// SourceSlackfake keyspace. The corpus-drift verification in testkit.Load
// compares only corpus-side sets, so nothing here interacts with the
// loader's bidirectional pins.

// SlackIngestChannelID is the Slack channel ID of the item. It composes
// the ExternalID (channelID + ":" + ts) and becomes the item's Scope.
// Format matches Slack's actual channel ID shape (leading 'C' for a
// public channel + 9 alphanumerics) so a human debugging a query trace
// recognises it as a channel key.
const SlackIngestChannelID = "C0ACCEPT01"

// SlackIngestAuthorUserID is the Slack user ID stamped as the item's
// Author. Format matches Slack's actual user ID shape ('U' +
// alphanumerics).
const SlackIngestAuthorUserID = "U0ACCEPT001"

// SlackIngestNewTs is the item's Slack ts ("<epoch-seconds>.<microseconds>").
// It sits well past every corpus timestamp so a debug dump keeps the
// split trivially visible in ORDER BY timestamp scans.
const SlackIngestNewTs = "1900000000.000100"

// SlackIngestPreEditToken is a unique lexical token in SlackIngestNewText,
// unlikely to collide with any natural corpus prose fragment; the
// lint's deny-set (built from the corpus prose + AllChannels/Authors/Item
// IDs) does not include it.
const SlackIngestPreEditToken = "AcceptSlackPreTokenIota44"

// SlackIngestNewText is the item's message text. It includes
// SlackIngestPreEditToken as a unique lexical anchor.
const SlackIngestNewText = "acceptance corpus message alpha " + SlackIngestPreEditToken
