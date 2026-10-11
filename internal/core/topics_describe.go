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
// Each later operation Epic adds its description here. The value-input
// guidance (exact text, --values-file and --aliases-file, U+0000
// separation, echo's trailing newline, `--`, and --json for reading
// values back) joins the group help and every description with the first
// operation that takes values.
//
// Examples use placeholders only (owner work:U0EXAMPLE01).

import (
	"strconv"

	"github.com/gabemahoney/recall/internal/store"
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
	topicValueInputRules + "\n\n" +
	"Topics are unrelated to the topic_summary field of message search results."

// topicValueInputRules is the value-input guidance (SR-14.6): in the
// group help and in add's description, the first operation that takes
// values.
const topicValueInputRules = "Value input: a value is exact text, kept byte for byte with no trimming or repair. " +
	"Pass a few values as arguments after the key; pass large input through --values-file <path>, " +
	"with - for standard input. Items in a file are separated by U+0000, and one trailing U+0000 is dropped. " +
	"echo and here-strings add a trailing newline that becomes part of the last value, " +
	"while printf '%s\\0' ... writes items exactly. " +
	"A value that starts with - goes after --. " +
	"When reading values back to remove them, use --json, which keeps each value exact."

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
	"An add is all or nothing: one refusal rejects the whole call and stores nothing. " +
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
	"-byte per-call limit\", \"key: <n> bytes exceeds the <limit>-byte key limit\", " +
	"\"values[<i>]: <n> bytes exceeds the <limit>-byte value limit\", " +
	"\"values[<i>]: <size> bytes with the Topic's keys exceeds the " + strconv.Itoa(TopicEmbeddingBound) +
	"-byte embedding bound\"; " +
	"then the caps: \"Topic cap reached: <n> of <limit> Topics; delete or merge Topics to make room\", " +
	"\"value cap reached: <n> of <limit> values\", \"storage cap reached: <n> of <limit> bytes\". " +
	"No refusal repeats what was submitted.\n\n" +
	"An add of more than " + strconv.Itoa(store.TopicInlineAddValues) + " distinct values is staged: it makes the bot's other Topic writes wait for it, " +
	"with no time limit, while reads never wait. Smaller adds do not.\n\n" +
	"Topics are private to their owner and readable by admin. " +
	"Topics are unrelated to the topic_summary field of message search results."
