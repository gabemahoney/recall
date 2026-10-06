package testkit

// The name-eval fixture family (SR-10.1, SR-18.1, SR-18.2): the
// constants tests use for the committed name-eval labeled set in
// test/eval/names. The set itself (its posters, queries and provenance
// record) is committed data, read through that package's loader; this
// file holds only the values a test compares the loaded set against, so
// no test outside testkit types a real name.
//
// Scope: the three PRD-named examples (query and the given name of the
// correct poster) and the sound-alike distractor's given name. Where
// Epic 16's name-lookup fixture (name_lookup_fixture.go) already holds
// a value, the constant here is that constant, so the two families
// never disagree. Expected poster IDs are never constants: a test
// resolves them from the loaded set by name, so no test types a poster
// ID (SR-18.2: fixture names and IDs only through testkit constants).
//
// The PRD example target names are in the SR-18.1 deny-set that
// buildDenySet builds (AllNameEvalNameLiterals, plus Epic 16's list for
// the reused ones),
// and so is the committed set's placeholder native-ID prefix in both
// cases (AllNameEvalIDLiterals), so a test cannot pin a raw poster ID.
// The short query fragments are constants but not in the deny-set.
// Identifiers name roles, never the person, because the deny-set
// matches identifiers in test files too.

// The PRD-named examples (SR-10.1): each query and the given name of
// its one correct poster.
const (
	// NameEvalPRDSoundAlikeQuery is the PRD's sound-alike query.
	NameEvalPRDSoundAlikeQuery = NameLookupQueryMycc
	// NameEvalPRDSoundAlikeTargetName is the given name of its correct
	// poster.
	NameEvalPRDSoundAlikeTargetName = NameLookupMyccTargetName

	// NameEvalPRDNicknameQuery is the PRD's nickname query for a formal
	// given name.
	NameEvalPRDNicknameQuery = "Bob"
	// NameEvalPRDNicknameTargetName is the given name of its correct
	// poster.
	NameEvalPRDNicknameTargetName = "Robert"

	// NameEvalPRDShortFormQuery is the PRD's short-form nickname query,
	// in the PRD's spelling (Epic 16's NameLookupQueryDemo is its
	// lowercase form).
	NameEvalPRDShortFormQuery = "Liz"
	// NameEvalPRDShortFormTargetName is the given name of its correct
	// poster.
	NameEvalPRDShortFormTargetName = NameLookupDemoName
)

// NameEvalDistractorName is the given name of the sound-alike distractor
// poster the set must hold: a sound-alike of
// NameEvalPRDSoundAlikeTargetName (Double Metaphone MK for both),
// labeled by no query.
const NameEvalDistractorName = NameLookupMyccTwinName

// NameEvalNativePrefix is the committed set's placeholder native-ID
// prefix (REQ-0): every poster ID is the instance, a colon and this
// prefix with a number. A test checks the IDs' shape with it; it never
// builds an expected ID from it. Registered in the deny-set with its
// lowercase form.
const (
	NameEvalNativePrefix      = "U0EXAMPLEV"
	nameEvalNativePrefixLower = "u0examplev"
)

// AllNameEvalNameLiterals enumerates the family's names not already in
// AllNameLookupNameLiterals, for the SR-18.1 deny-set. Query fragments
// are not listed.
var AllNameEvalNameLiterals = []string{
	NameEvalPRDNicknameTargetName,
}

// AllNameEvalIDLiterals enumerates the committed set's distinctive ID
// literals for the deny-set: the native-ID prefix in both cases, which
// covers every poster ID by substring. The instance name is generic and
// not listed.
var AllNameEvalIDLiterals = []string{
	NameEvalNativePrefix,
	nameEvalNativePrefixLower,
}
