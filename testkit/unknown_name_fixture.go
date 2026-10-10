package testkit

// The unknown-name fixture (SR-13.3, SR-15.2, SR-17.5): the one source
// of the texts the CLI unknown-name acceptance tests type. A rejection
// naming an unknown command or subcommand records argv only up to and
// including that name, so the argument texts typed after the name must
// never reach the invocation_log row; the tests assert they are absent.
//
// Every value is a placeholder (REQ-0, SR-0.1): the key-like text is the
// Topic placeholder key "Example Person", and the value-like text is a
// generic phrase. No real person's name appears.
//
// The argument texts are registered in the SR-10.1 deny-set
// (AllUnknownNameArgLiterals, see lint_test.go), so a test file outside
// testkit that hand-types one fails the lint. The mistyped group name is
// a short word and is deliberately NOT registered: the lint matches
// substrings.

const (
	// UnknownNameMistypedGroup is a mistyped command group: one letter
	// off a Topic group name, and no recall command, so cobra rejects it
	// as an unknown root command.
	UnknownNameMistypedGroup = "topik"
	// UnknownNameKeyArg is the key-like argument text typed after the
	// unknown name: the Topic placeholder key.
	UnknownNameKeyArg = TopicKeyPlaceholder
	// UnknownNameValueArg is the value-like argument text typed after
	// the key.
	UnknownNameValueArg = "likes tea"
)

// AllUnknownNameArgLiterals lists the argument texts typed after an
// unknown name, for the SR-10.1 deny-set and for the absence checks.
// Never the mistyped group name.
var AllUnknownNameArgLiterals = []string{
	UnknownNameKeyArg,
	UnknownNameValueArg,
}
