package testkit

// The name-eval fixture family: the
// constants tests use for the committed name-eval labeled set in
// test/eval/names. The set itself (its posters, queries and provenance
// record) is committed data, read through that package's loader; this
// file holds only the values a test compares the loaded set against, so
// no test outside testkit types a real name.
//
// Scope: the three project-authored examples (query and the given name of the
// correct poster) and the sound-alike distractor's given name. Where
// name-lookup fixture (name_lookup_fixture.go) already holds
// a value, the constant here is that constant, so the two families
// never disagree. Expected poster IDs are never constants: a test
// resolves them from the loaded set by name, so no test types a poster
// ID (fixture names and IDs only through testkit constants).
//
// The project example target names are in the deny-set that
// buildDenySet builds (AllNameEvalNameLiterals, plus list for
// the reused ones),
// and so is the committed set's placeholder native-ID prefix in both
// cases (AllNameEvalIDLiterals), so a test cannot pin a raw poster ID.
// The short query fragments are constants but not in the deny-set.
// Identifiers name roles, never the person, because the deny-set
// matches identifiers in test files too.

// The project-authored examples: each query and the given name of
// its one correct poster.
const (
	// NameEvalExampleSoundAlikeQuery is the example's sound-alike query.
	NameEvalExampleSoundAlikeQuery = NameLookupQueryMycc
	// NameEvalExampleSoundAlikeTargetName is the given name of its correct
	// poster.
	NameEvalExampleSoundAlikeTargetName = NameLookupMyccTargetName

	// NameEvalExampleNicknameQuery is the example's nickname query for a formal
	// given name.
	NameEvalExampleNicknameQuery = "Bob"
	// NameEvalExampleNicknameTargetName is the given name of its correct
	// poster.
	NameEvalExampleNicknameTargetName = "Robert"

	// NameEvalExampleShortFormQuery is the example's short-form nickname query,
	// in the recorded spelling (NameLookupQueryDemo is its
	// lowercase form).
	NameEvalExampleShortFormQuery = "Liz"
	// NameEvalExampleShortFormTargetName is the given name of its correct
	// poster.
	NameEvalExampleShortFormTargetName = NameLookupDemoName
)

// NameEvalDistractorName is the given name of the sound-alike distractor
// poster the set must hold: a sound-alike of
// NameEvalExampleSoundAlikeTargetName (Double Metaphone MK for both),
// labeled by no query.
const NameEvalDistractorName = NameLookupMyccTwinName

// NameEvalNativePrefix is the committed set's placeholder native-ID
// prefix: every poster ID is the instance, a colon and this
// prefix with a number. A test checks the IDs' shape with it; it never
// builds an expected ID from it. Registered in the deny-set with its
// lowercase form.
const (
	NameEvalNativePrefix      = "U0EXAMPLEV"
	nameEvalNativePrefixLower = "u0examplev"
)

// AllNameEvalNameLiterals enumerates the family's names not already in
// AllNameLookupNameLiterals, for the deny-set. Query fragments
// are not listed.
var AllNameEvalNameLiterals = []string{
	NameEvalExampleNicknameTargetName,
}

// AllNameEvalIDLiterals enumerates the committed set's distinctive ID
// literals for the deny-set: the native-ID prefix in both cases, which
// covers every poster ID by substring. The instance name is generic and
// not listed.
var AllNameEvalIDLiterals = []string{
	NameEvalNativePrefix,
	nameEvalNativePrefixLower,
}
