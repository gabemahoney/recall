package coretype

// Source-neutral metadata keys of connector items (SR-4.5). The
// connector message path in internal/core writes them into an item's
// metadata_json at ingest; `--filter` matches them like any other
// metadata key; the chunker reads the conversation-kind and thread
// keys; the store's late-root re-key writes the thread key. This is
// the one definition core, store, the chunker, the docs and the tests
// share.
//
// The names never collide with the legacy Slack keys (`channel`,
// `author_user_id`, `permalink`, `subtype`, `thread_ts`), which legacy
// items keep unchanged, nor with any testkit corpus metadata key.
//
// Value shapes (an absent optional value is omitted, never written as
// an empty string or an empty list):
//
//   - MetaConversationName: string, the conversation's current name at
//     ingest. Omitted when the name is unknown.
//   - MetaConversationKind: string, one of public_channel,
//     private_channel, dm, group_dm. Always present on a connector
//     item, so its presence marks an item as a connector item.
//   - MetaThreadKey: string, the native message ID of the thread's
//     root (a root's own message ID). Omitted when the message is
//     neither a reply nor a root.
//   - MetaMentions: list of poster IDs (`<instance>:<native-id>`),
//     de-duplicated, in the order the connector reported them. Omitted
//     when the message mentions nobody. `--filter` matches this key
//     when ANY element equals the filter value; it is the only key
//     with element matching.
//   - MetaAuthorName: string, the author's name at ingest, trimmed and
//     NFC-normalized (the form recorded with the item's connector
//     data). Omitted when the connector gave none.
const (
	MetaConversationName = "conversation_name"
	MetaConversationKind = "conversation_kind"
	MetaThreadKey        = "thread_key"
	MetaMentions         = "mentions"
	MetaAuthorName       = "author_name"
)
