package testkit

// This file is the exported constant surface for the connector-contract
// fixture family (SR-1 identifiers, SR-18.2 fixture IDs): placeholder
// instance names, native IDs, poster IDs and conversation references
// that connector, core, config and binding tests use instead of typing
// literals. Every value is a host-neutral placeholder (REQ-0): the
// instance `work`, poster `work:U0EXAMPLE01`, conversation
// `C0EXAMPLE01`.
//
// The distinctive native IDs are registered in the SR-10.1 deny-set
// (AllContractIDLiterals, see lint_test.go), so a test file outside
// testkit that hand-types one fails the lint. The composed poster IDs
// and conversation references contain those native IDs, so the same
// registration covers them. The instance names are short generic words
// and are deliberately NOT registered: the lint matches substrings.

// Instance names. Both are valid under SR-1.1 and neither is reserved.
const (
	// ContractInstance is the primary placeholder connector instance.
	ContractInstance = "work"
	// ContractInstanceOther is a second instance, for cross-instance
	// cases (two instances holding the same native ID).
	ContractInstanceOther = "home"
)

// Native IDs, as a source reports them. None contains ':', so each is
// also usable as a JSONL conversation or message ID (SR-1.3).
const (
	// ContractPosterNative is the primary poster's native user ID.
	ContractPosterNative = "U0EXAMPLE01"
	// ContractPosterNativeOther is a second poster's native user ID.
	ContractPosterNativeOther = "U0EXAMPLE02"
	// ContractBotNative is a bot poster's native ID.
	ContractBotNative = "B0EXAMPLE01"
	// ContractConversationNative is the primary conversation's native ID.
	ContractConversationNative = "C0EXAMPLE01"
	// ContractConversationNativeOther is a second conversation's native ID.
	ContractConversationNativeOther = "C0EXAMPLE02"
	// ContractMessageNative is a native message ID.
	ContractMessageNative = "M0EXAMPLE01"
)

// Composed identifiers (SR-1.2, SR-1.3): `<instance>:<native-id>`.
const (
	// ContractPosterID is the primary poster's ID.
	ContractPosterID = ContractInstance + ":" + ContractPosterNative
	// ContractPosterIDOther is the second poster's ID.
	ContractPosterIDOther = ContractInstance + ":" + ContractPosterNativeOther
	// ContractBotPosterID is the bot poster's ID.
	ContractBotPosterID = ContractInstance + ":" + ContractBotNative
	// ContractConversationRef is the primary conversation's reference.
	ContractConversationRef = ContractInstance + ":" + ContractConversationNative
	// ContractConversationRefOther is the second conversation's reference.
	ContractConversationRefOther = ContractInstance + ":" + ContractConversationNativeOther
)

// AllContractIDLiterals enumerates the distinctive connector-contract
// literals a test file might type verbatim. The SR-10.1 lint deny-set
// includes this set. Only distinctive IDs belong here, never a short
// generic value such as an instance name.
var AllContractIDLiterals = []string{
	ContractPosterNative,
	ContractPosterNativeOther,
	ContractBotNative,
	ContractConversationNative,
	ContractConversationNativeOther,
	ContractMessageNative,
}
