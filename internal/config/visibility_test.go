package config_test

// Tests: visibility.yaml (SR-3.1, SR-3.3, SR-3.4) and the cross-file
// rule between it and connectors.yaml (SR-3.4) — the path helper, the
// defaults, every key, every validation class, the one error type per
// file and its text, which problem a file with several reports, and
// CheckConfigPair over every side of the strictly-less rule.
//
// Every file comes from the testkit visibility builders
// (testkit.Visibility*, testkit.ConfigPair*, or a testkit.VisibilitySpec
// rendered by Render) and the testkit connectors builders; this file
// holds no YAML. IDs are the JSONL fixture's placeholders, composed by
// testkit.JSONLPosterID and testkit.JSONLConversationRef.
//
// Covered here:
//   - VisibilityConfigPath: the documented file name at the state
//     directory root, beside model_config.yaml and connectors.yaml, for
//     a state directory resolved from the flag, from RECALL_STATE_DIR
//     and from the default.
//   - Valid files: absent (Present false, every default) told apart
//     from empty (Present true, every default) and from invalid; each
//     key parsed (enforce true and false, grants, denies,
//     human_callers, membership_max_age); a null value for each
//     collection key; an entry with an empty list; lists sorted with
//     duplicates removed.
//   - Invalid files: every testkit invalid variant plus spec-built rows
//     for the classes and keys the variants leave out (zero duration,
//     a key with no value, a malformed deny reference, a collection key
//     of the wrong type, a quoted boolean, duplicate keys at the root
//     and under grants, a poster ID with an empty native part). Each
//     asserts the typed error and problem kind, the schema key and
//     line, that the text names the file, the kind and the key or line,
//     and that no planted value and no fixture poster ID or reference
//     appears in it. Every problem kind has at least one row, and the
//     kinds' codes and labels are distinct.
//   - Which problem a file with several reports: the highest-precedence
//     kind, then the lowest line.
//   - The cross-file rule (CheckConfigPair): cycle_interval below,
//     equal to and above membership_max_age, each side explicit or at
//     its default, and with either file absent. Each file is first
//     loaded alone and must be valid; equal intervals are invalid. The
//     error names both files and both keys with each explicit key's
//     line, and neither duration, configured or default.
//
// Not covered here: how the deployment evaluation, the gate, serve, the
// CLI and status act on these errors (internal/core, cmd/recall,
// test/acceptance). Poster-ID and conversation-reference syntax is
// tabled by the internal/ident tests; the rows here prove the loader
// applies those rules at each place an ID or reference appears.

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/testkit"
)

// Documented visibility.yaml names and values (SR-3.3, SR-3.4), pinned
// here rather than read back from the constants under test.
const (
	documentedVisibilityFileName = "visibility.yaml"
	documentedPairProblemCode    = "cycle_not_below_membership_max_age"
	documentedMembershipMaxAge   = 15 * time.Minute

	visKeyEnforce          = "enforce"
	visKeyGrants           = "grants"
	visKeyDenies           = "denies"
	visKeyHumanCallers     = "human_callers"
	visKeyMembershipMaxAge = "membership_max_age"
)

// Fixture IDs, composed from the JSONL fixture's constants.
var (
	visBotOne     = testkit.JSONLPosterID(testkit.JSONLBotOne)
	visBotTwo     = testkit.JSONLPosterID(testkit.JSONLBotTwo)
	visHuman      = testkit.JSONLPosterID(testkit.JSONLHuman)
	visChannelOne = testkit.JSONLConversationRef(testkit.JSONLChannelOne)
	visChannelTwo = testkit.JSONLConversationRef(testkit.JSONLChannelTwo)
	visDM         = testkit.JSONLConversationRef(testkit.JSONLDM)
)

// visFixtureIDs are every poster ID and reference the builders and the
// rows here put in a file: no visibility error text may contain one.
func visFixtureIDs() []string {
	return []string{visBotOne, visBotTwo, visHuman, visChannelOne, visChannelTwo, visDM}
}

// readVisibility writes f into a fresh state directory and reads it. It
// returns the state directory's visibility.yaml path too.
func readVisibility(t *testing.T, f testkit.VisibilityFixture) (string, config.VisibilityConfig, error) {
	t.Helper()
	stateDir := t.TempDir()
	f.Write(t, stateDir)
	cfg, err := config.ReadVisibilityConfig(stateDir)
	return config.VisibilityConfigPath(stateDir), cfg, err
}

// asVisibilityError fails t unless err is a *config.VisibilityConfigError
// and nothing else.
func asVisibilityError(t *testing.T, err error) *config.VisibilityConfigError {
	t.Helper()
	var ve *config.VisibilityConfigError
	if !errors.As(err, &ve) {
		t.Fatalf("error = %v (%T), want *config.VisibilityConfigError", err, err)
	}
	var ce *config.ConnectorsConfigError
	var pe *config.ConfigPairError
	if errors.As(err, &ce) || errors.As(err, &pe) {
		t.Fatalf("error %v also reads as a connectors.yaml or pair problem", err)
	}
	return ve
}

func TestVisibilityConfigPath(t *testing.T) {
	// Each resolution of the state directory, through the state
	// directory rules; StateDirPath touches nothing.
	flagDir := t.TempDir()
	envDir := t.TempDir()
	xdg := t.TempDir()
	cases := []struct {
		name string
		flag string
		env  string
		want string
	}{
		{name: "flag", flag: flagDir, want: flagDir},
		{name: "RECALL_STATE_DIR", env: envDir, want: envDir},
		{name: "default", want: filepath.Join(xdg, config.DefaultStateDirName)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", xdg)
			t.Setenv(config.StateDirEnvVar, tc.env)
			stateDir, err := config.StateDirPath(tc.flag)
			if err != nil {
				t.Fatalf("StateDirPath: %v", err)
			}
			if stateDir != tc.want {
				t.Fatalf("premise: state directory %q, want %q", stateDir, tc.want)
			}
			got := config.VisibilityConfigPath(stateDir)
			if want := filepath.Join(stateDir, documentedVisibilityFileName); got != want {
				t.Errorf("VisibilityConfigPath = %q, want %q", got, want)
			}
			if config.VisibilityConfigFileName != documentedVisibilityFileName {
				t.Errorf("VisibilityConfigFileName = %q, want %q", config.VisibilityConfigFileName, documentedVisibilityFileName)
			}
			for name, sibling := range map[string]string{
				"model_config.yaml": config.ModelConfigPath(stateDir),
				"connectors.yaml":   config.ConnectorsConfigPath(stateDir),
			} {
				if filepath.Dir(got) != filepath.Dir(sibling) {
					t.Errorf("visibility.yaml directory = %q, want %s's %q", filepath.Dir(got), name, filepath.Dir(sibling))
				}
			}

			// The reader reads the file at that path.
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				t.Fatalf("create state directory: %v", err)
			}
			testkit.VisibilityDisabled().Write(t, stateDir)
			cfg, err := config.ReadVisibilityConfig(stateDir)
			if err != nil || !cfg.Present || cfg.Enforce || cfg.File != got {
				t.Errorf("ReadVisibilityConfig = {File %q, Present %v, Enforce %v}, %v; want the disabled file at %q",
					cfg.File, cfg.Present, cfg.Enforce, err, got)
			}
		})
	}
}

func TestVisibilityConfigValid(t *testing.T) {
	if config.DefaultMembershipMaxAge != documentedMembershipMaxAge {
		t.Errorf("DefaultMembershipMaxAge = %v, want %v", config.DefaultMembershipMaxAge, documentedMembershipMaxAge)
	}
	const maxAge = 7 * time.Minute
	none := map[string][]string{}
	null := func(key string) []testkit.VisibilityField { return []testkit.VisibilityField{{Key: key}} }

	cases := []struct {
		name        string
		fixture     testkit.VisibilityFixture
		wantPresent bool
		wantEnforce bool
		wantGrants  map[string][]string
		wantDenies  map[string][]string
		wantHumans  []string
		wantMaxAge  time.Duration
	}{
		{
			name:        "absent file: every default, not present",
			fixture:     testkit.VisibilityAbsent(),
			wantEnforce: true, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name:        "empty file: every default, present",
			fixture:     testkit.VisibilityEmpty(),
			wantPresent: true,
			wantEnforce: true, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name:        "enforce true",
			fixture:     testkit.VisibilityEnforced(),
			wantPresent: true,
			wantEnforce: true, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name:        "enforce false",
			fixture:     testkit.VisibilityDisabled(),
			wantPresent: true,
			wantEnforce: false, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name:        "membership_max_age",
			fixture:     testkit.VisibilityWithMembershipMaxAge(maxAge),
			wantPresent: true,
			wantEnforce: true, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: maxAge,
		},
		{
			name: "grants",
			fixture: testkit.VisibilityPresent("grants", testkit.VisibilitySpec{Grants: []testkit.VisibilityEntry{
				testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLChannelTwo, testkit.JSONLDM),
				testkit.VisibilityGrant(testkit.JSONLBotTwo, testkit.JSONLChannelOne),
			}}),
			wantPresent: true,
			wantEnforce: true,
			wantGrants:  map[string][]string{visBotOne: {visChannelTwo, visDM}, visBotTwo: {visChannelOne}},
			wantDenies:  none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name: "denies",
			fixture: testkit.VisibilityPresent("denies", testkit.VisibilitySpec{Denies: []testkit.VisibilityEntry{
				testkit.VisibilityGrant(testkit.JSONLHuman, testkit.JSONLDM),
			}}),
			wantPresent: true,
			wantEnforce: true,
			wantGrants:  none,
			wantDenies:  map[string][]string{visHuman: {visDM}},
			wantHumans:  []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name:        "human_callers",
			fixture:     testkit.VisibilityPresent("human-callers", testkit.VisibilitySpec{HumanCallers: []string{visHuman}}),
			wantPresent: true,
			wantEnforce: true, wantGrants: none, wantDenies: none,
			wantHumans: []string{visHuman}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name: "every key",
			fixture: testkit.VisibilityPresent("every-key", testkit.VisibilitySpec{
				Enforce:          testkit.JSONLBool(false),
				Grants:           []testkit.VisibilityEntry{testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLChannelTwo)},
				Denies:           []testkit.VisibilityEntry{testkit.VisibilityGrant(testkit.JSONLBotTwo, testkit.JSONLDM)},
				HumanCallers:     []string{visHuman},
				MembershipMaxAge: maxAge.String(),
			}),
			wantPresent: true,
			wantEnforce: false,
			wantGrants:  map[string][]string{visBotOne: {visChannelTwo}},
			wantDenies:  map[string][]string{visBotTwo: {visDM}},
			wantHumans:  []string{visHuman},
			wantMaxAge:  maxAge,
		},
		{
			name: "lists sorted with duplicates removed",
			fixture: testkit.VisibilityPresent("sorted", testkit.VisibilitySpec{
				Grants:       []testkit.VisibilityEntry{testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLDM, testkit.JSONLChannelTwo, testkit.JSONLDM, testkit.JSONLChannelOne)},
				HumanCallers: []string{visHuman, visBotTwo, visHuman},
			}),
			wantPresent: true,
			wantEnforce: true,
			wantGrants:  map[string][]string{visBotOne: {visChannelOne, visChannelTwo, visDM}},
			wantDenies:  none,
			wantHumans:  []string{visBotTwo, visHuman},
			wantMaxAge:  documentedMembershipMaxAge,
		},
		{
			name: "an entry with an empty list",
			fixture: testkit.VisibilityPresent("empty-list", testkit.VisibilitySpec{
				Grants: []testkit.VisibilityEntry{{Poster: visBotOne}},
			}),
			wantPresent: true,
			wantEnforce: true,
			wantGrants:  map[string][]string{visBotOne: {}},
			wantDenies:  none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
		{
			name: "collection keys with no value are none",
			fixture: testkit.VisibilityPresent("null-collections", testkit.VisibilitySpec{
				Extra: append(append(null(visKeyGrants), null(visKeyDenies)...), null(visKeyHumanCallers)...),
			}),
			wantPresent: true,
			wantEnforce: true, wantGrants: none, wantDenies: none, wantHumans: []string{}, wantMaxAge: documentedMembershipMaxAge,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path, cfg, err := readVisibility(t, tc.fixture)
			if err != nil {
				t.Fatalf("ReadVisibilityConfig: %v", err)
			}
			if cfg.File != path {
				t.Errorf("File = %q, want %q", cfg.File, path)
			}
			if cfg.Present != tc.wantPresent {
				t.Errorf("Present = %v, want %v", cfg.Present, tc.wantPresent)
			}
			if cfg.Enforce != tc.wantEnforce {
				t.Errorf("Enforce = %v, want %v", cfg.Enforce, tc.wantEnforce)
			}
			if cfg.Grants == nil || !reflect.DeepEqual(cfg.Grants, tc.wantGrants) {
				t.Errorf("Grants = %#v, want %#v", cfg.Grants, tc.wantGrants)
			}
			if cfg.Denies == nil || !reflect.DeepEqual(cfg.Denies, tc.wantDenies) {
				t.Errorf("Denies = %#v, want %#v", cfg.Denies, tc.wantDenies)
			}
			if cfg.HumanCallers == nil || !reflect.DeepEqual(cfg.HumanCallers, tc.wantHumans) {
				t.Errorf("HumanCallers = %#v, want %#v", cfg.HumanCallers, tc.wantHumans)
			}
			if cfg.MembershipMaxAge != tc.wantMaxAge {
				t.Errorf("MembershipMaxAge = %v, want %v", cfg.MembershipMaxAge, tc.wantMaxAge)
			}

			// The bytes-only parser agrees with the reader on a present
			// file.
			if !tc.fixture.Absent {
				parsed, err := config.ParseVisibilityConfig(path, tc.fixture.Data)
				if err != nil || !reflect.DeepEqual(parsed, cfg) {
					t.Errorf("ParseVisibilityConfig = %+v, %v; want the reader's %+v", parsed, err, cfg)
				}
			}
		})
	}
}

// visibilityInvalidCases is every testkit invalid variant plus the
// spec-built rows the variants leave out. Spec-built rows plant the
// testkit planted values where a value is checked.
func visibilityInvalidCases() []testkit.VisibilityFixture {
	invalid := func(name string, problem config.VisibilityConfigProblem, key string, spec testkit.VisibilitySpec, planted ...string) testkit.VisibilityFixture {
		return testkit.VisibilityFixture{Name: name, Data: spec.Render(), Problem: problem, Key: key, Planted: planted}
	}
	field := func(key, value string) []testkit.VisibilityField {
		return []testkit.VisibilityField{{Key: key, Value: value}}
	}
	grantOne := testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLChannelOne)
	emptyNative := testkit.JSONLInstance + ident.Separator

	return append(testkit.AllVisibilityInvalidFixtures(),
		invalid("zero-membership-max-age", config.VisibilityConfigNonPositiveDuration, visKeyMembershipMaxAge,
			testkit.VisibilitySpec{MembershipMaxAge: time.Duration(0).String()}),
		invalid("empty-membership-max-age", config.VisibilityConfigEmptyValue, visKeyMembershipMaxAge,
			testkit.VisibilitySpec{Grants: []testkit.VisibilityEntry{grantOne}, Extra: field(visKeyMembershipMaxAge, "")}),
		invalid("malformed-deny-ref", config.VisibilityConfigMalformedConversationRef, visKeyDenies,
			testkit.VisibilitySpec{Denies: []testkit.VisibilityEntry{{Poster: visHuman, Refs: []string{visDM, testkit.VisibilityPlantMalformedRef}}}},
			testkit.VisibilityPlantMalformedRef),
		invalid("grants-not-a-mapping", config.VisibilityConfigWrongType, visKeyGrants,
			testkit.VisibilitySpec{Extra: field(visKeyGrants, testkit.VisibilityPlantRootValue)}, testkit.VisibilityPlantRootValue),
		invalid("denies-not-a-mapping", config.VisibilityConfigWrongType, visKeyDenies,
			testkit.VisibilitySpec{Extra: field(visKeyDenies, testkit.VisibilityPlantRootValue)}, testkit.VisibilityPlantRootValue),
		invalid("human-callers-not-a-list", config.VisibilityConfigWrongType, visKeyHumanCallers,
			testkit.VisibilitySpec{Extra: field(visKeyHumanCallers, testkit.VisibilityPlantRootValue)}, testkit.VisibilityPlantRootValue),
		invalid("enforce-quoted-string", config.VisibilityConfigWrongType, visKeyEnforce,
			testkit.VisibilitySpec{Extra: field(visKeyEnforce, strconv.Quote(strconv.FormatBool(true)))}),
		invalid("duplicate-root-key", config.VisibilityConfigUnparsable, "",
			testkit.VisibilitySpec{Enforce: testkit.JSONLBool(true), Extra: field(visKeyEnforce, strconv.FormatBool(false))}),
		invalid("duplicate-grants-poster", config.VisibilityConfigUnparsable, visKeyGrants,
			testkit.VisibilitySpec{Grants: []testkit.VisibilityEntry{grantOne, testkit.VisibilityGrant(testkit.JSONLBotOne, testkit.JSONLDM)}}),
		invalid("grants-poster-empty-native", config.VisibilityConfigMalformedPosterID, visKeyGrants,
			testkit.VisibilitySpec{Grants: []testkit.VisibilityEntry{grantOne, {Poster: emptyNative, Refs: []string{visDM}}}}),
	)
}

// visibilityLineMarkers names, per invalid case, a string on the line
// the problem must be reported at: the last line of the file holding
// it. "" means no line applies (an unreadable file). A case missing
// here fails, so a new variant must state its line.
var visibilityLineMarkers = map[string]string{
	"unreadable":                 "",
	"unparsable":                 testkit.VisibilityPlantUnterminated,
	"unknown-key":                testkit.VisibilityPlantRootKey,
	"wrong-type":                 testkit.VisibilityPlantNotBool,
	"empty-value":                visKeyEnforce + ":",
	"malformed-grant-poster":     testkit.VisibilityPlantMalformedPoster,
	"malformed-deny-poster":      testkit.VisibilityPlantMalformedPoster,
	"malformed-human-caller":     testkit.VisibilityPlantMalformedPoster,
	"malformed-ref":              testkit.VisibilityPlantMalformedRef,
	"malformed-duration":         testkit.VisibilityPlantMalformedDuration,
	"non-positive-duration":      testkit.VisibilityPlantNonPositiveDuration,
	"zero-membership-max-age":    visKeyMembershipMaxAge,
	"empty-membership-max-age":   visKeyMembershipMaxAge,
	"malformed-deny-ref":         testkit.VisibilityPlantMalformedRef,
	"grants-not-a-mapping":       testkit.VisibilityPlantRootValue,
	"denies-not-a-mapping":       testkit.VisibilityPlantRootValue,
	"human-callers-not-a-list":   testkit.VisibilityPlantRootValue,
	"enforce-quoted-string":      visKeyEnforce,
	"duplicate-root-key":         visKeyEnforce, // the second enforce
	"duplicate-grants-poster":    visBotOne,     // the second entry
	"grants-poster-empty-native": strconv.Quote(testkit.JSONLInstance + ident.Separator),
}

func TestVisibilityConfigInvalid(t *testing.T) {
	covered := map[config.VisibilityConfigProblem]bool{}
	for _, f := range visibilityInvalidCases() {
		covered[f.Problem] = true
		t.Run(f.Name, func(t *testing.T) {
			marker, ok := visibilityLineMarkers[f.Name]
			if !ok {
				t.Fatalf("no line marker for case %q", f.Name)
			}
			wantLine := 0
			if marker != "" {
				if wantLine = lastLineContaining(f.Data, marker); wantLine == 0 {
					t.Fatalf("line marker %q not in the file", marker)
				}
			}

			path, cfg, err := readVisibility(t, f)
			if err == nil {
				t.Fatalf("ReadVisibilityConfig accepted the file: %+v", cfg)
			}
			ve := asVisibilityError(t, err)
			if ve.Problem != f.Problem {
				t.Errorf("Problem = %v, want %v", ve.Problem, f.Problem)
			}
			if ve.Path != path {
				t.Errorf("Path = %q, want %q", ve.Path, path)
			}
			if ve.Key != f.Key {
				t.Errorf("Key = %q, want %q", ve.Key, f.Key)
			}
			if ve.Line != wantLine {
				t.Errorf("Line = %d, want %d (the line holding %q)", ve.Line, wantLine, marker)
			}

			msg := err.Error()
			if msg != config.FormatVisibilityConfigError(ve) {
				t.Errorf("Error() = %q, want the formatter's %q", msg, config.FormatVisibilityConfigError(ve))
			}
			for _, want := range []string{strconv.Quote(path), documentedVisibilityFileName, f.Problem.String()} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q does not contain %q", msg, want)
				}
			}
			if f.Key != "" && !strings.Contains(msg, "key "+f.Key) {
				t.Errorf("error %q does not name key %q", msg, f.Key)
			}
			if wantLine > 0 && !strings.Contains(msg, fmt.Sprintf("line %d", wantLine)) {
				t.Errorf("error %q does not name line %d", msg, wantLine)
			}
			if f.Key == "" && wantLine == 0 && f.Problem != config.VisibilityConfigFileUnreadable {
				t.Errorf("error %q names neither a key nor a line", msg)
			}
			for _, p := range append(f.Planted, visFixtureIDs()...) {
				if strings.Contains(msg, p) {
					t.Errorf("error %q echoes the file value %q", msg, p)
				}
			}

			// The bytes-only parser reports the same problem for a file.
			if !f.Directory {
				_, perr := config.ParseVisibilityConfig(path, f.Data)
				if pe := asVisibilityError(t, perr); *pe != *ve {
					t.Errorf("ParseVisibilityConfig = %+v, want the reader's %+v", *pe, *ve)
				}
			}
		})
	}

	for _, p := range config.VisibilityConfigProblems() {
		if !covered[p] {
			t.Errorf("problem kind %v (%s) has no invalid case", p, p.Code())
		}
	}
}

// TestVisibilityConfigProblems pins the kinds: each has its own code and
// label, the two kinds only visibility.yaml has carry their documented
// codes, and a kind it shares with connectors.yaml reads the same in
// either file.
func TestVisibilityConfigProblems(t *testing.T) {
	codes := map[string]config.VisibilityConfigProblem{}
	labels := map[string]config.VisibilityConfigProblem{}
	for _, p := range config.VisibilityConfigProblems() {
		code, label := p.Code(), p.String()
		if code == fmt.Sprintf("unknown_%d", int(p)) || label == fmt.Sprintf("unknown problem kind %d", int(p)) {
			t.Errorf("kind %d has no code or label: %q, %q", int(p), code, label)
		}
		if other, dup := codes[code]; dup {
			t.Errorf("kinds %d and %d share code %q", int(other), int(p), code)
		}
		if other, dup := labels[label]; dup {
			t.Errorf("kinds %d and %d share label %q", int(other), int(p), label)
		}
		codes[code], labels[label] = p, p
	}
	for kind, want := range map[config.VisibilityConfigProblem]string{
		config.VisibilityConfigMalformedPosterID:        "malformed_poster_id",
		config.VisibilityConfigMalformedConversationRef: "malformed_conversation_ref",
	} {
		if got := kind.Code(); got != want {
			t.Errorf("%v code = %q, want %q", kind, got, want)
		}
	}
	for vis, conn := range map[config.VisibilityConfigProblem]config.ConnectorsConfigProblem{
		config.VisibilityConfigFileUnreadable:      config.ConnectorsConfigFileUnreadable,
		config.VisibilityConfigUnparsable:          config.ConnectorsConfigUnparsable,
		config.VisibilityConfigUnknownKey:          config.ConnectorsConfigUnknownKey,
		config.VisibilityConfigWrongType:           config.ConnectorsConfigWrongType,
		config.VisibilityConfigEmptyValue:          config.ConnectorsConfigEmptyValue,
		config.VisibilityConfigMalformedDuration:   config.ConnectorsConfigMalformedDuration,
		config.VisibilityConfigNonPositiveDuration: config.ConnectorsConfigNonPositiveDuration,
	} {
		if vis.Code() != conn.Code() || vis.String() != conn.String() {
			t.Errorf("%v reads %q/%q, want connectors.yaml's %q/%q", vis, vis.Code(), vis.String(), conn.Code(), conn.String())
		}
	}
}

// TestVisibilityConfigFindingOrder pins which problem a file with
// several reports: the highest-precedence kind wherever it is, then,
// among problems of that kind, the lowest line.
func TestVisibilityConfigFindingOrder(t *testing.T) {
	malformed := testkit.VisibilityPlantMalformedPoster
	cases := []struct {
		name        string
		spec        testkit.VisibilitySpec
		wantProblem config.VisibilityConfigProblem
		wantKey     string
		// marker is on the reported line.
		marker string
	}{
		{
			name: "unknown key outranks an earlier malformed duration",
			spec: testkit.VisibilitySpec{
				MembershipMaxAge: testkit.VisibilityPlantMalformedDuration,
				Extra:            []testkit.VisibilityField{{Key: testkit.VisibilityPlantRootKey, Value: testkit.VisibilityPlantRootValue}},
			},
			wantProblem: config.VisibilityConfigUnknownKey,
			marker:      testkit.VisibilityPlantRootKey,
		},
		{
			name: "malformed poster ID outranks an earlier malformed reference",
			spec: testkit.VisibilitySpec{
				Grants:       []testkit.VisibilityEntry{{Poster: visBotOne, Refs: []string{testkit.VisibilityPlantMalformedRef}}},
				HumanCallers: []string{malformed},
			},
			wantProblem: config.VisibilityConfigMalformedPosterID,
			wantKey:     visKeyHumanCallers,
			marker:      malformed,
		},
		{
			name: "wrong type outranks an earlier empty value",
			spec: testkit.VisibilitySpec{
				Extra: []testkit.VisibilityField{{Key: visKeyMembershipMaxAge}, {Key: visKeyEnforce, Value: testkit.VisibilityPlantNotBool}},
			},
			wantProblem: config.VisibilityConfigWrongType,
			wantKey:     visKeyEnforce,
			marker:      testkit.VisibilityPlantNotBool,
		},
		{
			name: "of one kind, the lowest line",
			spec: testkit.VisibilitySpec{
				Grants:       []testkit.VisibilityEntry{{Poster: malformed, Refs: []string{visDM}}},
				HumanCallers: []string{malformed},
			},
			wantProblem: config.VisibilityConfigMalformedPosterID,
			wantKey:     visKeyGrants,
			marker:      "", // the first line holding the planted poster
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.spec.Render()
			var wantLine int
			if tc.marker != "" {
				wantLine = lastLineContaining(data, tc.marker)
			} else {
				wantLine = firstLineContaining(data, malformed)
			}
			if wantLine == 0 {
				t.Fatal("premise: marker not in the file")
			}
			_, err := config.ParseVisibilityConfig(config.VisibilityConfigPath(t.TempDir()), data)
			ve := asVisibilityError(t, err)
			if ve.Problem != tc.wantProblem || ve.Key != tc.wantKey || ve.Line != wantLine {
				t.Errorf("reported {%v, key %q, line %d}, want {%v, key %q, line %d}",
					ve.Problem, ve.Key, ve.Line, tc.wantProblem, tc.wantKey, wantLine)
			}
		})
	}
}

// firstLineContaining returns the 1-based number of the first line of
// data holding marker, or 0 when none does.
func firstLineContaining(data []byte, marker string) int {
	for i, l := range strings.Split(string(data), "\n") {
		if strings.Contains(l, marker) {
			return i + 1
		}
	}
	return 0
}

// TestConfigPair_CrossFileRule: cycle_interval must be strictly less
// than the effective membership_max_age. Every row's files are each
// valid alone; CheckConfigPair alone decides. The invalid rows are the
// testkit cross-file pairs (equal and greater, each side explicit or at
// its default) plus the same pairs with the defaulted side's file
// absent.
func TestConfigPair_CrossFileRule(t *testing.T) {
	src := filepath.Join(t.TempDir(), "absent", "source.jsonl")
	maxAge := func(d time.Duration) testkit.VisibilityFixture { return testkit.VisibilityWithMembershipMaxAge(d) }
	cycle := func(d time.Duration) testkit.ConnectorsFixture { return testkit.ConnectorsSingleCycle(src, d) }

	type rowC struct {
		name       string
		connectors testkit.ConnectorsFixture
		visibility testkit.VisibilityFixture
		// invalid rows only
		invalid        bool
		cycleExplicit  bool
		maxAgeExplicit bool
		planted        []string
	}
	rows := []rowC{
		{name: "both files absent", connectors: testkit.ConnectorsAbsent(), visibility: testkit.VisibilityAbsent()},
		{name: "default cycle below default max age", connectors: testkit.ConnectorsSingle(src), visibility: testkit.VisibilityEmpty()},
		{name: "cycle just below the default max age", connectors: cycle(documentedMembershipMaxAge - time.Nanosecond), visibility: testkit.VisibilityAbsent()},
		{name: "cycle just below an explicit max age", connectors: cycle(7*time.Minute - time.Nanosecond), visibility: maxAge(7 * time.Minute)},
		{name: "default cycle just below an explicit max age", connectors: testkit.ConnectorsSingle(src), visibility: maxAge(documentedCycleInterval + time.Nanosecond)},
		{name: "connectors absent, default cycle below an explicit max age", connectors: testkit.ConnectorsAbsent(), visibility: maxAge(documentedCycleInterval + time.Nanosecond)},
		{name: "explicit max age above the default lifts the bound", connectors: cycle(2 * documentedMembershipMaxAge), visibility: maxAge(2*documentedMembershipMaxAge + time.Second)},
	}
	pairRow := func(name string, p testkit.ConfigPairFixture) rowC {
		return rowC{
			name: name, connectors: p.Connectors, visibility: p.Visibility, invalid: true,
			cycleExplicit: p.CycleExplicit, maxAgeExplicit: p.MaxAgeExplicit, planted: p.Planted,
		}
	}
	for _, p := range testkit.AllConfigPairInvalidFixtures() {
		rows = append(rows, pairRow(p.Name, p))
	}
	equalAbsent := testkit.ConfigPairCycleEqualDefaultMaxAge()
	equalAbsent.Visibility = testkit.VisibilityAbsent()
	rows = append(rows, pairRow("cycle-equal-default-max-age, visibility.yaml absent", equalAbsent))
	overAbsent := testkit.ConfigPairDefaultCycleOverMaxAge()
	overAbsent.Connectors = testkit.ConnectorsAbsent()
	rows = append(rows, pairRow("default-cycle-over-max-age, connectors.yaml absent", overAbsent))

	sawEqual := false
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			row.connectors.Write(t, dir)
			row.visibility.Write(t, dir)
			conn, err := config.ReadConnectorsConfig(dir)
			if err != nil {
				t.Fatalf("premise: connectors.yaml alone is invalid: %v", err)
			}
			vis, err := config.ReadVisibilityConfig(dir)
			if err != nil {
				t.Fatalf("premise: visibility.yaml alone is invalid: %v", err)
			}
			if !row.invalid {
				if conn.CycleInterval >= vis.MembershipMaxAge {
					t.Fatalf("premise: valid row with cycle %v not below max age %v", conn.CycleInterval, vis.MembershipMaxAge)
				}
				if err := config.CheckConfigPair(conn, vis); err != nil {
					t.Fatalf("CheckConfigPair = %v, want nil (cycle %v < max age %v)", err, conn.CycleInterval, vis.MembershipMaxAge)
				}
				return
			}
			if conn.CycleInterval < vis.MembershipMaxAge {
				t.Fatalf("premise: invalid row with cycle %v below max age %v", conn.CycleInterval, vis.MembershipMaxAge)
			}
			if conn.CycleInterval == vis.MembershipMaxAge {
				sawEqual = true
			}

			err = config.CheckConfigPair(conn, vis)
			var pe *config.ConfigPairError
			if !errors.As(err, &pe) {
				t.Fatalf("CheckConfigPair = %v (%T), want *config.ConfigPairError", err, err)
			}
			connPath, visPath := config.ConnectorsConfigPath(dir), config.VisibilityConfigPath(dir)
			if pe.ConnectorsPath != connPath || pe.VisibilityPath != visPath {
				t.Errorf("paths = %q, %q; want %q, %q", pe.ConnectorsPath, pe.VisibilityPath, connPath, visPath)
			}
			wantConnLine, wantVisLine := 0, 0
			if row.cycleExplicit {
				wantConnLine = lastLineContaining(row.connectors.Data, keyCycleInterval)
			}
			if row.maxAgeExplicit {
				wantVisLine = lastLineContaining(row.visibility.Data, visKeyMembershipMaxAge)
			}
			if pe.ConnectorsLine != wantConnLine || pe.VisibilityLine != wantVisLine {
				t.Errorf("lines = %d, %d; want %d, %d", pe.ConnectorsLine, pe.VisibilityLine, wantConnLine, wantVisLine)
			}

			msg := err.Error()
			if msg != config.FormatConfigPairError(pe) {
				t.Errorf("Error() = %q, want the formatter's %q", msg, config.FormatConfigPairError(pe))
			}
			for _, want := range []string{
				strconv.Quote(connPath), strconv.Quote(visPath),
				documentedConnectorsFileName, documentedVisibilityFileName,
				keyCycleInterval, visKeyMembershipMaxAge,
			} {
				if !strings.Contains(msg, want) {
					t.Errorf("error %q does not name %q", msg, want)
				}
			}
			for _, line := range []int{wantConnLine, wantVisLine} {
				if line > 0 && !strings.Contains(msg, fmt.Sprintf("line %d", line)) {
					t.Errorf("error %q does not name line %d", msg, line)
				}
			}
			// Neither duration appears, configured or default.
			for _, d := range append(row.planted,
				conn.CycleInterval.String(), vis.MembershipMaxAge.String(),
				documentedCycleInterval.String(), documentedMembershipMaxAge.String()) {
				if strings.Contains(msg, d) {
					t.Errorf("error %q echoes the duration %q", msg, d)
				}
			}
			for _, id := range visFixtureIDs() {
				if strings.Contains(msg, id) {
					t.Errorf("error %q echoes the file value %q", msg, id)
				}
			}
		})
	}
	if !sawEqual {
		t.Error("no row asserts equal intervals invalid")
	}

	if config.ConfigPairProblemCode != documentedPairProblemCode {
		t.Errorf("ConfigPairProblemCode = %q, want %q", config.ConfigPairProblemCode, documentedPairProblemCode)
	}
	if config.ConfigPairConnectorsKey != keyCycleInterval || config.ConfigPairVisibilityKey != visKeyMembershipMaxAge {
		t.Errorf("pair keys = %q, %q; want %q, %q", config.ConfigPairConnectorsKey, config.ConfigPairVisibilityKey, keyCycleInterval, visKeyMembershipMaxAge)
	}
}
