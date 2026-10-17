package core

// The Topic help and tool descriptions (SR-14.6, SR-15.2, Resolution 38).
// Design: docs/architecture/topics.md §6.
//
// One description per Topic operation, defined once here, is both the
// MCP tool description and the CLI command's long help, so the two
// cannot drift; the file also holds the `recall topic` group help.
// Neither cmd/recall nor internal/mcp keeps its own copy.
//
// Each description is written for both surfaces: parameters are named by
// their MCP property names, with the CLI flag alongside where the text
// needs it. Each states what the operation does, its parameters in
// documented order (SR-5.1) with their defaults, its result shape, its
// refusals in tier order, the admin `owner` rule, that Topics are private
// to their owner, and that Topics are unrelated to the topic_summary
// field of message results. Every refusal text quoted is the catalogue's
// constant (topics_errors.go), never retyped.
//
// The shared value-input guidance covers exact text, --values-file and
// --aliases-file, U+0000 separation, echo's trailing newline, `--`, and
// --json for reading values back. The group help and operation descriptions
// reuse it wherever the input format and exact retrieval matter.
//
// Examples use placeholders only (owner work:U0EXAMPLE01).

import (
	"strconv"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicGroupShort is the `recall topic` group's one-line summary.
const TopicGroupShort = "Read and keep a bot's private Topics"

// TopicGroupHelp is the `recall topic` group help (`recall topic --help`).
const TopicGroupHelp = "A Topic is a named list of text values that one bot keeps in recall. " +
	"Each Topic belongs to exactly one owner: the accepted caller identity that keeps it, " +
	"declared with --principal or --principal-env on the CLI and the X-Recall-Principal header over MCP " +
	"(for example work:U0EXAMPLE01). Two callers declaring the same identity share one set of Topics.\n\n" +
	"Topics are private to their owner: no other bot can read or change them. " +
	"Admin can act on any bot's Topics, and every admin call names the one bot it acts on with " +
	"owner (--owner on the CLI). owner is admin only: any other caller that supplies it, " +
	"even empty or as its own identity, is refused with \"" + TopicTextAdminCallerRequired + "\". " +
	"A caller that is neither an accepted owner nor admin is refused with \"" +
	RefusalAcceptedCallerIdentityRequired + "\"; so is every call in open mode, where recall " +
	"does not tell callers apart.\n\n" +
	"Subcommands: add, remove, delete, get, search, list, usage, alias-add, alias-remove, merge, owners.\n\n" +
	topicValueInputRules + "\n\n" +
	"Add/remove and alias-add/alias-remove have independent per-call item and raw-text limits; see each command's help. " +
	topicWriteChunkRules + "\n\n" +
	"Topics are unrelated to the topic_summary field of message search results."

// topicValueInputRules is the value-input guidance (SR-14.6): in the
// group help and in add's description, the first operation that takes
// values.
const topicValueInputRules = "Value input: a value is exact text, kept byte for byte with no trimming or repair. " +
	"Pass a few values as arguments after the key; pass large input through --values-file <path> " +
	"(or --aliases-file <path> for alias-add and alias-remove), with - for standard input. Items in a file are separated by U+0000, and one trailing U+0000 is dropped. " +
	"echo and here-strings add a trailing newline that becomes part of the last value, " +
	"while printf '%s\\0' ... writes items exactly. " +
	"A value that starts with - goes after --. " +
	"When reading values back to remove them, use --json, which keeps each value exact."

const topicWriteChunkRules = "Split larger lists into explicit calls. Each chunk is independently atomic; " +
	"recall does not split calls automatically or make several calls atomic together. " +
	"Delete and merge are exempt from the supplied-item limit. Alias changes may re-embed more existing values than that limit."

var topicWriteInputLimits = "Each add/remove accepts at most " + strconv.Itoa(TopicPerCallItemLimit) +
	" supplied values, and each alias-add/alias-remove at most " + strconv.Itoa(TopicPerCallItemLimit) +
	" supplied aliases. Duplicates and no-ops count, including when the addressing Topic is missing. " +
	"Positional and file/standard-input items form one ordered list. The independent " + strconv.Itoa(TopicPerCallLimit) +
	"-byte per-call limit counts every item's raw text, duplicates included; transport-envelope limits are separate. " +
	"Every item is validated even beyond either limit. Total text bytes are checked before item count, " +
	"then applicable per-item and embedding limits, conflicts and caps. " +
	topicWriteChunkRules

// TopicUsageShort is `recall topic usage`'s one-line summary.
const TopicUsageShort = "Show a bot's Topic usage and limits"

// TopicUsageDescription is the usage operation's description: the
// recall_topic_usage tool description and `recall topic usage`'s long
// help.
const TopicUsageDescription = "Show Topic usage and limits: how many Topics, values and bytes the caller's own Topics " +
	"hold, beside the limits set in topics.yaml. An admin call shows the one bot it names with owner instead.\n\n" +
	"Parameters, in order (all optional):\n" +
	"- owner (--owner): admin only, and then required: the bot whose usage to show, a poster ID such as " +
	"work:U0EXAMPLE01, which need not be known to recall (an unknown bot reads as zeros). No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	"Result: {\"topics_used\", \"topics_limit\", \"values_used\", \"values_limit\", \"bytes_used\", \"bytes_limit\"}, " +
	"read in one snapshot, with no request id. On the CLI, --json prints exactly this object; " +
	"otherwise a table with columns USAGE, USED and LIMIT and rows topics, values and bytes.\n\n" +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"\"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID). " +
	"No refusal repeats what was submitted.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicAddShort is `recall topic add`'s one-line summary.
const TopicAddShort = "Add values to a Topic, creating it on its first add"

// TopicAddDescription returns the add operation's description: the
// recall_topic_add tool description and `recall topic add`'s long help.
// It is built once, at package initialisation, from the figures it quotes
// (the per-call limit and the embedding bound, formatted from their
// constants); an accessor rather than an exported variable so no caller can
// reassign it.
func TopicAddDescription() string { return topicAddDescription }

var topicAddDescription = "Add values to one of the caller's Topics, named by key. The first add of a key creates the Topic, " +
	"subject to the Topic cap, with that written form as its display key; later adds through any of the Topic's keys " +
	"append in call order and never change the display key. Values are distinct by exact bytes.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required. The Topic's key.\n" +
	"- values (the arguments after the key, and --values-file): the values to add. At least one is required. " +
	"On MCP, an array of strings.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topics to add to, a poster ID such as " +
	"work:U0EXAMPLE01, which need not be known to recall. An admin add counts against the target's caps. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicValueInputRules + " Positions are 0-based over the arguments, then the file or standard input.\n\n" +
	"Result: {\"created\", \"outcomes\"}: created is true exactly when this call created the Topic, and outcomes " +
	"holds one word per call position, in order: \"" + TopicOutcomeAdded + "\" (new to the Topic and stored), \"" +
	TopicOutcomeAlreadyPresent + "\" (already in the Topic) or \"" + TopicOutcomeDuplicateInCall +
	"\" (new, but an earlier position of this call repeats it). On the CLI, --json prints exactly this object; " +
	"otherwise a line created: yes or created: no, then a table with columns POSITION and OUTCOME.\n\n" +
	"An add is all or nothing: one refusal rejects the whole call and changes no Topic data. " +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" +
	TopicTextKeyInvalidUTF8 + "\", \"" + TopicTextKeyControlOrFormat + "\" (the key), \"" +
	TopicTextValuesNoneGiven + "\", \"values[<i>]: " + TopicValueRuleTextEmpty + "\", \"values[<i>]: " +
	TopicValueRuleTextInvalidUTF8 + "\", \"values[<i>]: " + TopicValueRuleTextHasNUL + "\" (the lowest position first), \"" +
	TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then the limits: \"values: <n> bytes in this call exceeds the " + strconv.Itoa(TopicPerCallLimit) +
	"-byte per-call limit\", \"" + topicOverItemLimitText("values", "<n>") +
	"\", \"key: <n> bytes exceeds the <limit>-byte key limit\", " +
	"\"values[<i>]: <n> bytes exceeds the <limit>-byte value limit\", " +
	"\"values[<i>]: <size> bytes with the Topic's keys exceeds the " + strconv.Itoa(TopicEmbeddingBound) +
	"-byte embedding bound\"; " +
	"then the caps: \"Topic cap reached: <n> of <limit> Topics; delete or merge Topics to make room\", " +
	"\"value cap reached: <n> of <limit> values\", \"storage cap reached: <n> of <limit> bytes\". " +
	"No refusal repeats what was submitted.\n\n" +
	topicWriteInputLimits + "\n\n" +
	"An add is staged when its checks would exceed a transaction's read bounds: it makes the bot's other Topic writes wait for it, " +
	"with no time limit, while reads never wait. Otherwise it uses one transaction. Results are the same either way. " +
	"An add of any size waits behind the bot's earlier staged writes, with no time limit; " +
	"a write behind several such calls waits for all of them.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicRemoveShort is `recall topic remove`'s one-line summary.
const TopicRemoveShort = "Remove values from a Topic; removing the last one deletes it"

// TopicRemoveDescription returns the remove operation's description: the
// recall_topic_remove tool description and `recall topic remove`'s long help.
// It is built once, at package initialisation, from the figures it quotes; an
// accessor so no caller can reassign it.
func TopicRemoveDescription() string { return topicRemoveDescription }

var topicRemoveDescription = "Remove values from one of the caller's Topics, named by key. Each value is matched by its exact bytes " +
	"against the Topic's values: there is no removal by position, and no trimming or case folding. " +
	"Removing the Topic's last value deletes the Topic, with its keys. A key that names no Topic gives found false " +
	"and changes no Topic data; remove never creates a Topic.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required. Any key of the Topic, in any case.\n" +
	"- values (the arguments after the key, and --values-file): the values to remove. At least one is required. " +
	"On MCP, an array of strings.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topic to remove from, a poster ID such as " +
	"work:U0EXAMPLE01. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicValueInputRules + " Positions are 0-based over the arguments, then the file or standard input.\n\n" +
	"Result: {\"found\", \"deleted\", \"outcomes\"}: found is true when the key named one of the owner's Topics, " +
	"deleted is true exactly when this call removed the last value and so deleted the Topic, and outcomes " +
	"holds one word per call position, in order: \"" + TopicOutcomeRemoved + "\" (the first position of a value the " +
	"Topic held, now removed) or \"" + TopicOutcomeNotPresent + "\" (the Topic did not hold the value, an earlier " +
	"position of this call already named it, or the Topic was not found). On the CLI, --json prints exactly this object; " +
	"otherwise the lines found: yes or found: no and deleted: yes or deleted: no, then a table with columns " +
	"POSITION and OUTCOME. A removed value is gone from every read and from usage the moment the call returns.\n\n" +
	"No Topic cap, value cap, storage cap, size cap or embedding bound is checked on remove, so a bot over every limit can remove. " +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" +
	TopicTextKeyInvalidUTF8 + "\", \"" + TopicTextKeyControlOrFormat + "\" (the key), \"" +
	TopicTextValuesNoneGiven + "\", \"values[<i>]: " + TopicValueRuleTextEmpty + "\", \"values[<i>]: " +
	TopicValueRuleTextInvalidUTF8 + "\", \"values[<i>]: " + TopicValueRuleTextHasNUL + "\" (the lowest position first), \"" +
	TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then the limits, \"values: <n> bytes in this call exceeds the " + strconv.Itoa(TopicPerCallLimit) +
	"-byte per-call limit\", \"" + topicOverItemLimitText("values", "<n>") +
	"\". No refusal repeats what was submitted.\n\n" +
	topicWriteInputLimits + "\n\n" +
	"A remove is all or nothing. A remove is staged when its checks would exceed a transaction's read bounds: " +
	"it makes the bot's other Topic writes wait for it, with no time limit, " +
	"while reads never wait; results are the same either way. " +
	"Admin can remove from any bot's Topic, naming it with owner.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicDeleteShort is `recall topic delete`'s one-line summary.
const TopicDeleteShort = "Delete a Topic with all its keys and values"

// TopicDeleteDescription returns the delete operation's description: the
// recall_topic_delete tool description and `recall topic delete`'s long help.
// It is built once, at package initialisation; an accessor so no caller can
// reassign it.
func TopicDeleteDescription() string { return topicDeleteDescription }

var topicDeleteDescription = "Delete one of the caller's Topics, named by any of its keys, together with every key and value it holds. " +
	"The Topic's values vanish from every read and from usage the moment the call returns. " +
	"A key that names no Topic gives found false and changes no Topic data, so deleting twice ends in the same state. " +
	"The keys are free for a new Topic, whose first add sets its own display key.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required. Any key of the Topic, in any case.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topic to delete, a poster ID such as " +
	"work:U0EXAMPLE01. Admin reclaims a retired bot's space by deleting its Topics one at a time. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	"Result: {\"found\", \"values_removed\"}: found is true when the key named one of the owner's Topics, and " +
	"values_removed is the number of values the Topic held (0 when not found). On the CLI, --json prints exactly " +
	"this object; otherwise the lines found: yes or found: no and values removed: <n>.\n\n" +
	"No Topic cap, value cap, storage cap, size cap or embedding bound is checked on delete. " +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" +
	TopicTextKeyInvalidUTF8 + "\", \"" + TopicTextKeyControlOrFormat + "\" (the key), \"" +
	TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID). No refusal repeats what was submitted.\n\n" +
	"A delete is one transaction, however large the Topic; it never makes the bot's other writes wait. " +
	"Admin can delete any bot's Topic, naming it with owner.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicAliasAddShort is `recall topic alias-add`'s one-line summary.
const TopicAliasAddShort = "Give a Topic more keys (aliases)"

// TopicAliasAddDescription returns the alias add operation's description: the
// recall_topic_alias_add tool description and `recall topic alias-add`'s long
// help. It is built once, at package initialisation, from the figures it
// quotes; an accessor so no caller can reassign it.
func TopicAliasAddDescription() string { return topicAliasAddDescription }

var topicAliasAddDescription = "Give one of the caller's Topics more keys, named by any of its keys. Each alias becomes a key " +
	"equal to the Topic's others: any key addresses the Topic in every operation, in any case, and the display key does not change. " +
	"Aliases are compared case-insensitively. A key that names no Topic gives found false and changes no Topic data; " +
	"alias add never creates a Topic. A new alias is matched by lexical search the moment the call returns.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required. Any key of the Topic, in any case.\n" +
	"- aliases (the arguments after the key, and --aliases-file): the aliases to add. At least one is required. " +
	"On MCP, an array of strings.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topic to add aliases to, a poster ID such as " +
	"work:U0EXAMPLE01. An admin alias add counts against the target's caps. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicValueInputRules + " Positions are 0-based over the arguments, then the file or standard input.\n\n" +
	"Result: {\"found\", \"outcomes\"}: found is true when the key named one of the owner's Topics, and outcomes " +
	"holds one word per call position, in order: \"" + TopicOutcomeAdded + "\" (the first position of a new alias, now a key), \"" +
	TopicOutcomeAlreadyKey + "\" (already a key of this Topic, in any case) or \"" + TopicOutcomeDuplicateInCall +
	"\" (new, but an earlier position of this call repeats it); outcomes is empty when the Topic was not found. " +
	"On the CLI, --json prints exactly this object; otherwise the line found: yes or found: no, then a table with " +
	"columns POSITION and OUTCOME.\n\n" +
	"An alias add is all or nothing: one refusal rejects the whole call and changes no Topic data. " +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" +
	TopicTextKeyInvalidUTF8 + "\", \"" + TopicTextKeyControlOrFormat + "\" (the key), \"" +
	TopicTextAliasesNoneGiven + "\", \"aliases[<i>]: " + topickey.RuleTextEmpty + "\", \"aliases[<i>]: " +
	topickey.RuleTextInvalidUTF8 + "\", \"aliases[<i>]: " + topickey.RuleTextControlOrFormat +
	"\" (the lowest position first), \"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then the limits: \"aliases: <n> bytes in this call exceeds the " + strconv.Itoa(TopicPerCallLimit) +
	"-byte per-call limit\", \"" + topicOverItemLimitText(TopicAliasesParam, "<n>") +
	"\", \"aliases[<i>]: <n> bytes exceeds the <limit>-byte key limit\", " +
	"\"aliases: <size> bytes with the Topic's keys exceeds the " + strconv.Itoa(TopicEmbeddingBound) +
	"-byte embedding bound\"; " +
	"then the conflict, \"aliases[<i>]: " + topicTextAliasConflict + "\" (an alias that is already a key of another of the bot's Topics); " +
	"then the cap, \"storage cap reached: <n> of <limit> bytes\". No refusal repeats what was submitted.\n\n" +
	topicWriteInputLimits + "\n\n" +
	"An alias add is staged when its checks would exceed a transaction's read bounds: it makes the bot's other Topic writes wait for it, " +
	"with no time limit, while reads never wait; results are the same either way.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicAliasRemoveShort is `recall topic alias-remove`'s one-line summary.
const TopicAliasRemoveShort = "Remove keys from a Topic; its last key stays"

// TopicAliasRemoveDescription returns the alias remove operation's
// description: the recall_topic_alias_remove tool description and `recall
// topic alias-remove`'s long help. An accessor so no caller can reassign it.
func TopicAliasRemoveDescription() string { return topicAliasRemoveDescription }

var topicAliasRemoveDescription = "Remove keys from one of the caller's Topics, named by any of its keys; the key that names " +
	"the Topic may be among those removed. Keys are matched case-insensitively. A key of another Topic is never touched. " +
	"Removing the display key promotes the Topic's next key, in order, to display key. " +
	"A key that names no Topic gives found false and changes no Topic data; alias remove never creates a Topic.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required. Any key of the Topic, in any case.\n" +
	"- aliases (the arguments after the key, and --aliases-file): the keys to remove. At least one is required. " +
	"On MCP, an array of strings.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topic to remove keys from, a poster ID such as " +
	"work:U0EXAMPLE01. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicValueInputRules + " Positions are 0-based over the arguments, then the file or standard input.\n\n" +
	"Result: {\"found\", \"outcomes\"}: found is true when the key named one of the owner's Topics, and outcomes " +
	"holds one word per call position, in order: \"" + TopicOutcomeRemoved + "\" (the first position of a key of the Topic, " +
	"now removed) or \"" + TopicOutcomeNotAKey + "\" (not a key of the Topic, an earlier position of this call already " +
	"named it); outcomes is empty when the Topic was not found. " +
	"On the CLI, --json prints exactly this object; otherwise the line found: yes or found: no, then a table with " +
	"columns POSITION and OUTCOME.\n\n" +
	"No Topic cap, value cap, storage cap, size cap or embedding bound is checked on alias remove. " +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" +
	TopicTextKeyInvalidUTF8 + "\", \"" + TopicTextKeyControlOrFormat + "\" (the key), \"" +
	TopicTextAliasesNoneGiven + "\", \"aliases[<i>]: " + topickey.RuleTextEmpty + "\", \"aliases[<i>]: " +
	topickey.RuleTextInvalidUTF8 + "\", \"aliases[<i>]: " + topickey.RuleTextControlOrFormat +
	"\" (the lowest position first), \"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then the limits, \"aliases: <n> bytes in this call exceeds the " + strconv.Itoa(TopicPerCallLimit) +
	"-byte per-call limit\", \"" + topicOverItemLimitText(TopicAliasesParam, "<n>") +
	"\"; then \"" + TopicTextAliasesLastKey + "\" (the call would leave the Topic with no keys). " +
	"No refusal repeats what was submitted.\n\n" +
	topicWriteInputLimits + "\n\n" +
	"An alias remove is all or nothing and one transaction; it never makes the bot's other writes wait. " +
	"Admin can remove keys from any bot's Topic, naming it with owner.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicMergeShort is `recall topic merge`'s one-line summary.
const TopicMergeShort = "Merge two Topics, keeping the into-Topic's display key"

// TopicMergeDescription returns the shared CLI and MCP merge description.
// It is built once from the bound and staging constants; callers cannot
// reassign it.
func TopicMergeDescription() string { return topicMergeDescription }

var topicMergeDescription = "Merge the from-Topic into the into-Topic atomically. The into-Topic's values keep their positions; " +
	"the from-Topic's other values follow in their order, and byte-identical values collapse into the into-Topic's copy. " +
	"The from-Topic's keys become aliases after the into-Topic's keys, in their order. " +
	"The into-Topic's display key stays, and the Topic count drops by one. A merge cannot be undone.\n\n" +
	"Parameters, in order:\n" +
	"- into_key (the first argument): required. Any key of the Topic that survives, in any case. No default.\n" +
	"- from_key (the second argument): required. Any key of the Topic merged away, in any case. No default.\n" +
	"- owner (--owner): admin only, and then required: the bot whose Topics to merge, a poster ID such as " +
	"work:U0EXAMPLE01. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicValueInputRules + "\n\n" +
	"Result: {\"outcome\", \"missing\", \"values_moved\", \"values_collapsed\", \"keys_moved\"}. outcome is \"" +
	TopicOutcomeMerged + "\" when two Topics merged, \"" + TopicOutcomeSameTopic + "\" when both keys name one Topic, or \"" +
	TopicOutcomeNotFound + "\" when either key names no Topic. missing appears only for not_found and is \"" +
	TopicMissingIntoKey + "\", \"" + TopicMissingFromKey + "\" or \"" + TopicMissingBoth + "\", never a submitted key. " +
	"values_moved counts the from-Topic's values appended, values_collapsed its duplicates of the into-Topic's values, " +
	"and keys_moved its keys appended. same_topic and not_found change no Topic data, check no bound, and return all counts as zero. " +
	"On the CLI, --json prints exactly this object; otherwise the lines outcome: <outcome>, missing: <parameter> " +
	"(only for not_found), values moved: <n>, values collapsed: <n> and keys moved: <n>.\n\n" +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave no owner); " +
	"then, in parameter order, \"" + TopicTextIntoKeyRequired + "\", \"into_key: " + topickey.RuleTextEmpty +
	"\", \"into_key: " + topickey.RuleTextInvalidUTF8 + "\", \"into_key: " + topickey.RuleTextControlOrFormat +
	"\" (the into key), \"" + TopicTextFromKeyRequired + "\", \"from_key: " + topickey.RuleTextEmpty +
	"\", \"from_key: " + topickey.RuleTextInvalidUTF8 + "\", \"from_key: " + topickey.RuleTextControlOrFormat +
	"\" (the from key), \"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then the only limit, \"from_key: <size> bytes with the merged keys exceeds the " + strconv.Itoa(TopicEmbeddingBound) +
	"-byte embedding bound\": the merged Topic's largest live value plus its key size plus " +
	strconv.Itoa(TopicEmbeddingOverhead) + " must fit the bound. No cap or size cap is checked, so merge works over lowered caps. " +
	"No refusal repeats what was submitted.\n\n" +
	"A merge of a from-Topic with more than " + strconv.Itoa(store.TopicInlineMergeValues) +
	" live values is staged: it makes the bot's other Topic writes wait for it, with no time limit, while reads never wait. " +
	"Merges at or below that size can also be staged when their checks would exceed a transaction's read bounds; results are the same either way. " +
	"Admin can merge any bot's Topics, naming it with owner.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// topicPageRules is the paging paragraph get, list and owners share: the
// defaults and bounds of k and max_total, the flags, the cursor and the
// two continuation flags.
var topicPageRules = "Paging: a page holds at most k results; k defaults to " + strconv.Itoa(DefaultK) +
	" and must be at most " + strconv.Itoa(MaxK) + ". " +
	"max_total (--max-total) caps the results of a whole chain and defaults to no cap, so a default chain " +
	"delivers everything. has_more says another page follows and cursor continues the chain; " +
	"more_beyond_budget says max_total ended the chain with more results left. " +
	"The cursor works on the CLI (--cursor) and over MCP alike and is bound to the caller it was issued to: " +
	"pass it alone, with no other parameter except --json, --state-dir and the caller flags " +
	"(\"" + TopicTextCursorInvalid + "\" refuses any cursor that cannot continue this call)."

// topicReadRefusals is the refusal list shared by get and list (owners has
// its own): tiers 2 to 4, then the paging checks, in tier order.
var topicReadRefusals = "\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity, " +
	"or presented an admin's cursor); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave neither owner nor cursor); " +
	"then, with a cursor, \"" + topicTextCursorExclusivePrefix + "<names>\" and \"" +
	TopicTextCursorInvalid + "\"; without one, in parameter order, "

// topicReadClosing ends every read description: privacy and the unrelated
// topic_summary field.
const topicReadClosing = "Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."

// TopicGetShort is `recall topic get`'s one-line summary.
const TopicGetShort = "Read a Topic's values back, in order"

// TopicGetDescription is the get operation's description: the
// recall_topic_get tool description and `recall topic get`'s long help.
// TopicGetDescription returns the description above. It is built once, at
// package initialisation, from the figures it quotes (DefaultK and MaxK); an
// accessor so no caller can reassign it.
func TopicGetDescription() string { return topicGetDescription }

var topicGetDescription = "Read one of the caller's Topics back: its display key, its aliases and every value, " +
	"byte for byte, in the order the values were added, one page at a time. An admin call reads the one bot it names.\n\n" +
	"Parameters, in order:\n" +
	"- key (the first argument): required without a cursor. Any key of the Topic, in any case.\n" +
	"- k (--k): page size. Default " + strconv.Itoa(DefaultK) + ", at most " + strconv.Itoa(MaxK) + ".\n" +
	"- max_total (--max-total): the most values the whole chain delivers. Default: no cap.\n" +
	"- cursor (--cursor): continues a chain. Exclusive with key, k, max_total, owner and intent.\n" +
	"- owner (--owner): admin only, and then required unless a cursor is given: the bot whose Topic to read, " +
	"a poster ID such as work:U0EXAMPLE01. A cursor an admin was given already names it. No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicPageRules + "\n\n" +
	topicValueInputRules + "\n\n" +
	"Result: {\"found\", \"display_key\", \"aliases\", \"results\": [{\"value\"}], \"has_more\", " +
	"\"more_beyond_budget\", \"cursor\"}. display_key and aliases are on every page, as read at that page. " +
	"A key that names no Topic gives found false, no display_key or aliases, no results and no cursor, not an error. " +
	"Values are exact: with --json the CLI prints exactly this object, and --json is the way to read values back " +
	"to remove them. Otherwise it prints the display key, the aliases, a VALUE table of Go-quoted values " +
	"and the paging lines.\n\n" +
	"Refusals, earliest first: " + topicReadRefusals +
	"\"" + TopicTextKeyRequired + "\", \"" + TopicTextKeyEmpty + "\", \"" + TopicTextKeyInvalidUTF8 + "\", \"" +
	TopicTextKeyControlOrFormat + "\" (the key), \"k: must be >= 1 (got <n>)\", \"k: must be <= " +
	strconv.Itoa(MaxK) + " (got <n>)\", \"max_total: must be >= 1 (got <n>)\", \"" +
	TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID). No refusal repeats what was submitted.\n\n" +
	topicReadClosing

// TopicListShort is `recall topic list`'s one-line summary.
const TopicListShort = "List a bot's Topics with their value counts"

// TopicListDescription is the list operation's description: the
// recall_topic_list tool description and `recall topic list`'s long help.
// TopicListDescription returns the description above. It is built once, at
// package initialisation, from the figures it quotes (DefaultK and MaxK); an
// accessor so no caller can reassign it.
func TopicListDescription() string { return topicListDescription }

var topicListDescription = "List the caller's Topics sorted by folded display key (Unicode code-point order), " +
	"each with its aliases and its number of values, one page at a time, with the caller's usage on every page. " +
	"An admin call lists the one bot it names.\n\n" +
	"Parameters, in order (all optional except as noted):\n" +
	"- k (--k): page size. Default " + strconv.Itoa(DefaultK) + ", at most " + strconv.Itoa(MaxK) + ".\n" +
	"- max_total (--max-total): the most Topics the whole chain delivers. Default: no cap.\n" +
	"- cursor (--cursor): continues a chain. Exclusive with k, max_total, owner and intent.\n" +
	"- owner (--owner): admin only, and then required unless a cursor is given: the bot whose Topics to list, " +
	"a poster ID such as work:U0EXAMPLE01, which need not be known to recall (an unknown bot lists no Topics). No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicPageRules + "\n\n" +
	topicValueInputRules + "\n\n" +
	"Result: {\"results\": [{\"display_key\", \"aliases\", \"values\"}], \"usage\", \"has_more\", " +
	"\"more_beyond_budget\", \"cursor\"}. usage is the object recall_topic_usage returns, read with the page. " +
	"With --json the CLI prints exactly this object; otherwise a table with columns DISPLAY KEY, ALIASES and VALUES, " +
	"a usage line and the paging lines. Use --json when reading keys back to act on them.\n\n" +
	"Refusals, earliest first: " + topicReadRefusals +
	"\"k: must be >= 1 (got <n>)\", \"k: must be <= " + strconv.Itoa(MaxK) + " (got <n>)\", " +
	"\"max_total: must be >= 1 (got <n>)\", \"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID). " +
	"No refusal repeats what was submitted.\n\n" +
	topicReadClosing

// TopicOwnersShort is `recall topic owners`'s one-line summary.
const TopicOwnersShort = "List the bots that own Topics (admin only)"

// TopicOwnersDescription is the owners operation's description: the
// recall_topic_owners tool description and `recall topic owners`'s long help.
// TopicOwnersDescription returns the description above. It is built once, at
// package initialisation, from the figures it quotes (DefaultK and MaxK); an
// accessor so no caller can reassign it.
func TopicOwnersDescription() string { return topicOwnersDescription }

var topicOwnersDescription = "Admin only. List every bot that owns at least one Topic, sorted by identity, " +
	"each with its Topic, value and byte counts, one page at a time. It takes no owner.\n\n" +
	"Parameters, in order (all optional):\n" +
	"- k (--k): page size. Default " + strconv.Itoa(DefaultK) + ", at most " + strconv.Itoa(MaxK) + ".\n" +
	"- max_total (--max-total): the most owners the whole chain delivers. Default: no cap.\n" +
	"- cursor (--cursor): continues a chain. Exclusive with k, max_total, owner and intent.\n" +
	"- owner (--owner): not accepted; an admin that supplies it is refused.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	topicPageRules + "\n\n" +
	topicValueInputRules + "\n\n" +
	"Result: {\"results\": [{\"owner\", \"topics\", \"values_used\", \"bytes_used\"}], \"has_more\", " +
	"\"more_beyond_budget\", \"cursor\"}. With --json the CLI prints exactly this object; otherwise a table " +
	"with columns OWNER, TOPICS, VALUES and BYTES and the paging lines.\n\n" +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (any non-admin call, with or without a cursor); " +
	"then, with a cursor, \"" + topicTextCursorExclusivePrefix + "<names>\" and \"" +
	TopicTextCursorInvalid + "\"; without one, in parameter order, \"k: must be >= 1 (got <n>)\", \"k: must be <= " +
	strconv.Itoa(MaxK) + " (got <n>)\", \"max_total: must be >= 1 (got <n>)\", \"" + TopicTextOwnerNotAccepted +
	"\". No refusal repeats what was submitted.\n\n" +
	topicReadClosing

// TopicSearchShort is `recall topic search`'s one-line summary.
const TopicSearchShort = "Search a bot's Topic values by text"

// TopicSearchDescription returns the search operation's description: the
// recall_topic_search tool description and `recall topic search`'s long
// help. It is built once, at package initialisation, from the figures it
// quotes (DefaultK, MaxK, DefaultMaxTotal and the embedding bound); an
// accessor so no caller can reassign it.
func TopicSearchDescription() string { return topicSearchDescription }

var topicSearchDescription = "Search the caller's Topic values by text, best match first, one page at a time. " +
	"mode lexical matches words: every word of text must appear in a value or in the keys of the Topic that holds it, " +
	"case- and accent-insensitively, and a result's score says how well it matches. " +
	"mode semantic (the default) ranks by meaning over values together with all of their Topic's keys. " +
	"mode hybrid fuses an any-word lexical match with semantic ranking. " +
	"Search covers every Topic of the caller, or only one when key names it. An admin call searches the one bot it names.\n\n" +
	"Parameters, in order:\n" +
	"- text (the first argument): required. What to search for; not empty or only whitespace, valid UTF-8, " +
	"and for semantic and hybrid at most " + strconv.Itoa(TopicEmbeddingBound) + " bytes.\n" +
	"- key (--key): searches only the Topic this key names, in any case. Default: every Topic.\n" +
	"- mode (--mode): " + TopicSearchModeLexical + ", " + TopicSearchModeSemantic + " or " + TopicSearchModeHybrid +
	". Default " + TopicSearchDefaultMode + ".\n" +
	"- k (--k): page size. Default " + strconv.Itoa(DefaultK) + ", at most " + strconv.Itoa(MaxK) + ".\n" +
	"- max_total (--max-total): the most results the whole chain delivers. Default " + strconv.Itoa(DefaultMaxTotal) + ".\n" +
	"- cursor (--cursor): continues a chain. Exclusive with text, key, mode, k, max_total, owner and intent.\n" +
	"- owner (--owner): admin only, and then required unless a cursor is given: the bot whose Topics to search, " +
	"a poster ID such as work:U0EXAMPLE01, which need not be known to recall (an unknown bot has no results). No default.\n" +
	"- intent (--intent): free text saying why the call is made. No default; it has no effect on the result.\n\n" +
	"Paging: a page holds at most k results and a whole chain at most max_total. " +
	"has_more says another page follows and cursor continues the chain; " +
	"more_beyond_budget says max_total ended the chain with more results left. " +
	"Every page re-runs the search with the chain's frozen parameters and continues strictly after the last result. " +
	"The cursor works on the CLI (--cursor) and over MCP alike and is bound to the caller it was issued to: " +
	"pass it alone, with no other parameter except --json, --state-dir and the caller flags " +
	"(\"" + TopicTextCursorInvalid + "\" refuses any cursor that cannot continue this call).\n\n" +
	topicValueInputRules + "\n\n" +
	"Result: {\"found\", \"results\": [{\"value\", \"score\", \"display_key\"}], \"has_more\", " +
	"\"more_beyond_budget\", \"cursor\"}. found appears only when key is given: it is false, with no results, " +
	"when the key names no Topic. display_key, the Topic's display key, appears only on results of a search across Topics. " +
	"Every semantic and hybrid page also has not_yet_searchable, the number of in-scope values without a vector from " +
	"the current Topic model, which cannot yet rank semantically; it is 0 when none and absent on lexical pages. " +
	"Results come in order of score, best first, then by the Topic's folded display key and the value's place in the Topic. " +
	"Values are exact: with --json the CLI prints exactly this object; otherwise it prints a table with columns " +
	"SCORE, VALUE and, across Topics, DISPLAY KEY. Semantic and hybrid pages add --- not yet searchable: <n> " +
	"after the rows and before the paging lines, including on an empty page.\n\n" +
	"Refusals, earliest first: " +
	"\"" + TopicTextDatabaseUnavailable + "\"; " +
	"\"" + RefusalAcceptedCallerIdentityRequired + "\" (no accepted caller identity and not admin); " +
	"\"" + TopicTextAdminCallerRequired + "\" (a non-admin supplied owner, even empty or as its own identity, " +
	"or presented an admin's cursor); " +
	"\"" + TopicTextOwnerRequired + "\" (admin gave neither owner nor cursor); " +
	"then, with a cursor, \"" + topicTextCursorExclusivePrefix + "<names>\" and \"" +
	TopicTextCursorInvalid + "\"; without one, in parameter order, \"" + TopicTextTextRequired + "\", \"" +
	TopicTextTextInvalidUTF8 + "\", \"text: <n> bytes exceeds the " + strconv.Itoa(TopicEmbeddingBound) +
	"-byte limit for semantic and hybrid search\" (only when the mode is semantic or hybrid, the default included; " +
	"a mode that is not valid never triggers it), \"" + TopicTextKeyEmpty + "\", \"" + TopicTextKeyInvalidUTF8 + "\", \"" +
	TopicTextKeyControlOrFormat + "\" (the key), \"mode <mode>: not a Topic search mode (want one of: " +
	TopicSearchModeLexical + ", " + TopicSearchModeSemantic + ", " + TopicSearchModeHybrid + ")\", " +
	"\"k: must be >= 1 (got <n>)\", \"k: must be <= " + strconv.Itoa(MaxK) + " (got <n>)\", " +
	"\"max_total: must be >= 1 (got <n>)\", \"" + TopicTextOwnerMalformed + "\" (admin's owner is not a poster ID); " +
	"then \"" + TopicTextEmbedderUnavailable + "\" for semantic and hybrid when the embedder is down, an embed call ends as unavailable, " +
	"serve has no embedder, the CLI cannot resolve one, or no current Topic embedding model is recorded; " +
	"after every other check, \"" + TopicTextQueryTooLong + "\" when the embedding backend cannot take the query whole. " +
	"Query text is never truncated. No refusal repeats what was submitted, but the refused mode.\n\n" +
	topicReadClosing
