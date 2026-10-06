package testkit

// The visibility.yaml fixture family (SR-18.2, SR-18.3): builders that
// render the file from constants, so no test file holds inline YAML. A
// VisibilityFixture is written into a state directory with Write (or
// WriteTo, which also replaces or removes the file between serve
// restarts or while serve runs), handed to StartServe through
// ServeOptions.Visibility, or to Load through Options.Visibility.
//
// Valid variants: absent, empty, enforce: true, enforce: false
// (disabled mode), a chosen membership_max_age, and VisibilityPresent
// for any combination of enforce, grants, denies, human_callers and
// membership_max_age (a VisibilitySpec built with VisibilityGrant and
// JSONLPosterID from the JSONL fixture's constants).
//
// Invalid variants: one builder per config.VisibilityConfigProblem kind,
// plus a malformed poster ID as a deny key and as a human_callers
// entry. Each records the problem kind and schema key config reports
// for it and the distinctive values planted in it, which no error or
// status text may contain (AllVisibilityInvalidFixtures).
//
// Cross-file-invalid pairs: a connectors.yaml and visibility.yaml pair,
// each valid alone, whose cycle_interval is not less than the effective
// membership_max_age, with each side explicit or left at its default
// (AllConfigPairInvalidFixtures).
//
// The planted distinctive values are registered in the SR-10.1
// deny-set (AllVisibilityFixtureLiterals, see lint_test.go). Every ID is
// a host-neutral placeholder (REQ-0).

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
)

// VisibilityFixture is one visibility.yaml state of a state directory.
type VisibilityFixture struct {
	// Name identifies the variant, for subtest names.
	Name string

	// Absent means no visibility.yaml: WriteTo removes any file there.
	Absent bool

	// Directory means visibility.yaml is a directory, so the file
	// cannot be read (config.VisibilityConfigFileUnreadable).
	Directory bool

	// Data is the file's bytes when neither Absent nor Directory.
	Data []byte

	// Problem is the problem kind config reports for the file; zero
	// for a valid variant.
	Problem config.VisibilityConfigProblem

	// Key is the schema key config reports with Problem; empty when
	// none applies or for a valid variant.
	Key string

	// Planted lists the distinctive values in Data that no error or
	// status text may contain. Empty for the valid variants.
	Planted []string
}

// WriteTo puts the fixture into stateDir at config.VisibilityConfigPath,
// replacing whatever is there: the file is written atomically, or
// removed (Absent), or replaced by an empty directory (Directory). A
// test changes the file between serve restarts, or while serve runs,
// by writing another fixture.
func (f VisibilityFixture) WriteTo(stateDir string) error {
	path := config.VisibilityConfigPath(stateDir)
	if err := os.RemoveAll(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("testkit: remove %q: %w", path, err)
	}
	switch {
	case f.Absent:
		return nil
	case f.Directory:
		if err := os.Mkdir(path, 0o700); err != nil {
			return fmt.Errorf("testkit: create directory %q: %w", path, err)
		}
		return nil
	}
	if err := WriteFileAtomic(path, f.Data, 0o600); err != nil {
		return fmt.Errorf("testkit: write %q: %w", path, err)
	}
	return nil
}

// Write is WriteTo, failing tb on an error.
func (f VisibilityFixture) Write(tb testing.TB, stateDir string) {
	tb.Helper()
	if err := f.WriteTo(stateDir); err != nil {
		tb.Fatalf("testkit: visibility fixture %q: %v", f.Name, err)
	}
}

// ---------------------------------------------------------------------
// IDs
// ---------------------------------------------------------------------

// JSONLPosterID is the poster ID of a JSONL fixture poster
// (JSONLBotOne, JSONLHuman, ...) under JSONLInstance: `work:<native>`.
func JSONLPosterID(native string) string {
	return JSONLInstance + ident.Separator + native
}

// JSONLConversationRef is the conversation reference of a JSONL fixture
// conversation (JSONLChannelOne, JSONLDM, ...) under JSONLInstance:
// `work:<native>`.
func JSONLConversationRef(native string) string {
	return JSONLInstance + ident.Separator + native
}

// ---------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------

// VisibilityEntry is one grants or denies entry: a poster ID and the
// conversation references listed under it. An empty Refs renders an
// empty list.
type VisibilityEntry struct {
	Poster string
	Refs   []string
}

// VisibilityGrant is a grants or denies entry for a JSONL fixture
// poster and conversations, by native ID: the poster ID and references
// are composed under JSONLInstance (JSONLPosterID,
// JSONLConversationRef).
func VisibilityGrant(posterNative string, conversationNatives ...string) VisibilityEntry {
	refs := make([]string, 0, len(conversationNatives))
	for _, c := range conversationNatives {
		refs = append(refs, JSONLConversationRef(c))
	}
	return VisibilityEntry{Poster: JSONLPosterID(posterNative), Refs: refs}
}

// VisibilityField is one raw root line `key: value`. An empty Value
// renders `key:` (a key with no value).
type VisibilityField struct {
	Key   string
	Value string
}

// VisibilitySpec is a visibility.yaml to render. Empty fields are
// omitted.
type VisibilitySpec struct {
	// Enforce is rendered when non-nil.
	Enforce *bool
	// Grants and Denies are rendered in order, each poster with its
	// list.
	Grants []VisibilityEntry
	Denies []VisibilityEntry
	// HumanCallers are poster IDs.
	HumanCallers []string
	// MembershipMaxAge is rendered verbatim (a Go duration string, or a
	// planted malformed value).
	MembershipMaxAge string
	// Extra are further raw root lines, after the others.
	Extra []VisibilityField
}

// Schema key names, as the builders write them.
const (
	visibilityKeyEnforce          = "enforce"
	visibilityKeyGrants           = "grants"
	visibilityKeyDenies           = "denies"
	visibilityKeyHumanCallers     = "human_callers"
	visibilityKeyMembershipMaxAge = "membership_max_age"
)

// Render returns the file's bytes. String values are double-quoted (Go
// quoting is valid YAML double-quoted style for these values); Extra
// lines are written as given.
func (s VisibilitySpec) Render() []byte {
	var b strings.Builder
	if s.Enforce != nil {
		b.WriteString(visibilityKeyEnforce + ": " + strconv.FormatBool(*s.Enforce) + "\n")
	}
	entries := func(key string, es []VisibilityEntry) {
		if len(es) == 0 {
			return
		}
		b.WriteString(key + ":\n")
		for _, e := range es {
			if len(e.Refs) == 0 {
				b.WriteString("  " + strconv.Quote(e.Poster) + ": []\n")
				continue
			}
			b.WriteString("  " + strconv.Quote(e.Poster) + ":\n")
			for _, r := range e.Refs {
				b.WriteString("    - " + strconv.Quote(r) + "\n")
			}
		}
	}
	entries(visibilityKeyGrants, s.Grants)
	entries(visibilityKeyDenies, s.Denies)
	if len(s.HumanCallers) > 0 {
		b.WriteString(visibilityKeyHumanCallers + ":\n")
		for _, id := range s.HumanCallers {
			b.WriteString("  - " + strconv.Quote(id) + "\n")
		}
	}
	if s.MembershipMaxAge != "" {
		b.WriteString(visibilityKeyMembershipMaxAge + ": " + strconv.Quote(s.MembershipMaxAge) + "\n")
	}
	for _, f := range s.Extra {
		if f.Value == "" {
			b.WriteString(f.Key + ":\n")
			continue
		}
		b.WriteString(f.Key + ": " + f.Value + "\n")
	}
	return []byte(b.String())
}

// ---------------------------------------------------------------------
// Valid variants
// ---------------------------------------------------------------------

// VisibilityAbsent is no visibility.yaml: in a connector deployment the
// "visibility config missing" condition.
func VisibilityAbsent() VisibilityFixture {
	return VisibilityFixture{Name: "absent", Absent: true}
}

// VisibilityEmpty is a present, empty file: every default (enforced,
// no grants, denies or human callers, the default membership_max_age).
// It is the file install writes.
func VisibilityEmpty() VisibilityFixture {
	return VisibilityFixture{Name: "empty", Data: []byte{}}
}

// VisibilityEnforced is a file saying enforce: true, every other key at
// its default.
func VisibilityEnforced() VisibilityFixture {
	return VisibilityPresent("enforced", VisibilitySpec{Enforce: JSONLBool(true)})
}

// VisibilityDisabled is a file saying enforce: false: disabled mode in
// a connector deployment, no change in open mode.
func VisibilityDisabled() VisibilityFixture {
	return VisibilityPresent("disabled", VisibilitySpec{Enforce: JSONLBool(false)})
}

// VisibilityWithMembershipMaxAge is a file setting only
// membership_max_age to d (for example a short age, so membership goes
// stale within a test).
func VisibilityWithMembershipMaxAge(d time.Duration) VisibilityFixture {
	return VisibilityPresent("membership-max-age", VisibilitySpec{MembershipMaxAge: d.String()})
}

// VisibilityPresent is a valid file rendered from spec, under name: any
// combination of enforce, grants, denies, human_callers and
// membership_max_age. Build entries with VisibilityGrant and IDs with
// JSONLPosterID / JSONLConversationRef.
func VisibilityPresent(name string, spec VisibilitySpec) VisibilityFixture {
	return VisibilityFixture{Name: name, Data: spec.Render()}
}

// ---------------------------------------------------------------------
// Planted values
// ---------------------------------------------------------------------

// visibilityPlantStem starts every planted string value. It is
// registered in the deny-set, so it covers every value built on it.
const visibilityPlantStem = "astrolabe"

// Planted values of the invalid variants. Each appears in its variant's
// file and must never appear in an error or status text.
const (
	// VisibilityPlantRootKey and VisibilityPlantRootValue are an unknown
	// key, and its value, at the root.
	VisibilityPlantRootKey   = visibilityPlantStem + "_root_key"
	VisibilityPlantRootValue = visibilityPlantStem + "-root-value"
	// VisibilityPlantUnterminated opens a double-quoted scalar that
	// never closes, so the file is not parsable YAML.
	VisibilityPlantUnterminated = visibilityPlantStem + "-unterminated"
	// VisibilityPlantNotBool is an enforce value that is not a boolean.
	VisibilityPlantNotBool = visibilityPlantStem + "-maybe"
	// VisibilityPlantMalformedPoster is a poster ID with no ':'.
	VisibilityPlantMalformedPoster = visibilityPlantStem + "-poster"
	// VisibilityPlantMalformedRef is a conversation reference with no
	// ':'.
	VisibilityPlantMalformedRef = visibilityPlantStem + "-conversation"
	// VisibilityPlantMalformedDuration is not a Go duration.
	VisibilityPlantMalformedDuration = visibilityPlantStem + "-15m"
	// VisibilityPlantNonPositiveDuration is a negative duration.
	VisibilityPlantNonPositiveDuration = "-2718s"
)

// Durations of the cross-file pairs. Each pair's file is valid alone.
const (
	// ConfigPairPlantEqual is a cycle_interval and a membership_max_age
	// that are equal: not less, so the pair is invalid.
	ConfigPairPlantEqual = "13m37s"
	// ConfigPairPlantCycleOver and ConfigPairPlantMaxAgeUnder are a
	// cycle_interval greater than a membership_max_age.
	ConfigPairPlantCycleOver   = "14m11s"
	ConfigPairPlantMaxAgeUnder = "13m53s"
	// ConfigPairPlantMaxAgeBelowDefaultCycle is a membership_max_age
	// below the default cycle_interval (2m).
	ConfigPairPlantMaxAgeBelowDefaultCycle = "1m47s"
)

// AllVisibilityFixtureLiterals enumerates the distinctive planted
// literals for the SR-10.1 deny-set: the stem every planted string
// carries and the planted durations. Generic values (the JSONL IDs,
// default durations) are not listed.
var AllVisibilityFixtureLiterals = []string{
	visibilityPlantStem,
	VisibilityPlantNonPositiveDuration,
	ConfigPairPlantEqual,
	ConfigPairPlantCycleOver,
	ConfigPairPlantMaxAgeUnder,
	ConfigPairPlantMaxAgeBelowDefaultCycle,
}

// ---------------------------------------------------------------------
// Invalid variants
// ---------------------------------------------------------------------

// visibilityInvalid renders an invalid variant.
func visibilityInvalid(name string, problem config.VisibilityConfigProblem, key string, s VisibilitySpec, planted ...string) VisibilityFixture {
	return VisibilityFixture{Name: name, Data: s.Render(), Problem: problem, Key: key, Planted: planted}
}

// visibilityValidGrant is a well-formed grants entry (bot one, channel
// one), so an invalid variant holds some valid content beside its
// problem.
func visibilityValidGrant() VisibilityEntry {
	return VisibilityGrant(JSONLBotOne, JSONLChannelOne)
}

// VisibilityInvalidUnreadable is a visibility.yaml that is a directory.
func VisibilityInvalidUnreadable() VisibilityFixture {
	return VisibilityFixture{Name: "unreadable", Directory: true, Problem: config.VisibilityConfigFileUnreadable}
}

// VisibilityInvalidUnparsable is a file whose double-quoted
// membership_max_age never closes.
func VisibilityInvalidUnparsable() VisibilityFixture {
	return visibilityInvalid("unparsable", config.VisibilityConfigUnparsable, "", VisibilitySpec{
		Grants: []VisibilityEntry{visibilityValidGrant()},
		Extra:  []VisibilityField{{Key: visibilityKeyMembershipMaxAge, Value: `"` + VisibilityPlantUnterminated}},
	}, VisibilityPlantUnterminated)
}

// VisibilityInvalidUnknownKey has an unknown key at the root.
func VisibilityInvalidUnknownKey() VisibilityFixture {
	return visibilityInvalid("unknown-key", config.VisibilityConfigUnknownKey, "", VisibilitySpec{
		Grants: []VisibilityEntry{visibilityValidGrant()},
		Extra:  []VisibilityField{{Key: VisibilityPlantRootKey, Value: VisibilityPlantRootValue}},
	}, VisibilityPlantRootKey, VisibilityPlantRootValue)
}

// VisibilityInvalidWrongType has an enforce value that is not a
// boolean.
func VisibilityInvalidWrongType() VisibilityFixture {
	return visibilityInvalid("wrong-type", config.VisibilityConfigWrongType, visibilityKeyEnforce, VisibilitySpec{
		Extra: []VisibilityField{{Key: visibilityKeyEnforce, Value: VisibilityPlantNotBool}},
	}, VisibilityPlantNotBool)
}

// VisibilityInvalidEmptyValue has enforce with no value.
func VisibilityInvalidEmptyValue() VisibilityFixture {
	return visibilityInvalid("empty-value", config.VisibilityConfigEmptyValue, visibilityKeyEnforce, VisibilitySpec{
		Grants: []VisibilityEntry{visibilityValidGrant()},
		Extra:  []VisibilityField{{Key: visibilityKeyEnforce}},
	})
}

// VisibilityInvalidMalformedGrantPoster has a grants key that is not a
// poster ID.
func VisibilityInvalidMalformedGrantPoster() VisibilityFixture {
	return visibilityInvalid("malformed-grant-poster", config.VisibilityConfigMalformedPosterID, visibilityKeyGrants, VisibilitySpec{
		Grants: []VisibilityEntry{{Poster: VisibilityPlantMalformedPoster, Refs: []string{JSONLConversationRef(JSONLChannelOne)}}},
	}, VisibilityPlantMalformedPoster)
}

// VisibilityInvalidMalformedDenyPoster has a denies key that is not a
// poster ID.
func VisibilityInvalidMalformedDenyPoster() VisibilityFixture {
	return visibilityInvalid("malformed-deny-poster", config.VisibilityConfigMalformedPosterID, visibilityKeyDenies, VisibilitySpec{
		Denies: []VisibilityEntry{{Poster: VisibilityPlantMalformedPoster, Refs: []string{JSONLConversationRef(JSONLDM)}}},
	}, VisibilityPlantMalformedPoster)
}

// VisibilityInvalidMalformedHumanCaller has a human_callers entry that
// is not a poster ID.
func VisibilityInvalidMalformedHumanCaller() VisibilityFixture {
	return visibilityInvalid("malformed-human-caller", config.VisibilityConfigMalformedPosterID, visibilityKeyHumanCallers, VisibilitySpec{
		HumanCallers: []string{JSONLPosterID(JSONLHuman), VisibilityPlantMalformedPoster},
	}, VisibilityPlantMalformedPoster)
}

// VisibilityInvalidMalformedRef has a grants list item that is not a
// conversation reference.
func VisibilityInvalidMalformedRef() VisibilityFixture {
	return visibilityInvalid("malformed-ref", config.VisibilityConfigMalformedConversationRef, visibilityKeyGrants, VisibilitySpec{
		Grants: []VisibilityEntry{{Poster: JSONLPosterID(JSONLBotTwo), Refs: []string{VisibilityPlantMalformedRef}}},
	}, VisibilityPlantMalformedRef)
}

// VisibilityInvalidMalformedDuration has a membership_max_age that is
// not a Go duration.
func VisibilityInvalidMalformedDuration() VisibilityFixture {
	return visibilityInvalid("malformed-duration", config.VisibilityConfigMalformedDuration, visibilityKeyMembershipMaxAge, VisibilitySpec{
		MembershipMaxAge: VisibilityPlantMalformedDuration,
	}, VisibilityPlantMalformedDuration)
}

// VisibilityInvalidNonPositiveDuration has a negative
// membership_max_age.
func VisibilityInvalidNonPositiveDuration() VisibilityFixture {
	return visibilityInvalid("non-positive-duration", config.VisibilityConfigNonPositiveDuration, visibilityKeyMembershipMaxAge, VisibilitySpec{
		MembershipMaxAge: VisibilityPlantNonPositiveDuration,
	}, VisibilityPlantNonPositiveDuration)
}

// VisibilityInvalidDisabled is an invalid file that still says
// enforce: false (its membership_max_age is not a Go duration): an
// invalid file never yields disabled mode. It is not in
// AllVisibilityInvalidFixtures, which already holds a malformed-duration
// variant.
func VisibilityInvalidDisabled() VisibilityFixture {
	return visibilityInvalid("disabled-but-invalid", config.VisibilityConfigMalformedDuration, visibilityKeyMembershipMaxAge, VisibilitySpec{
		Enforce:          JSONLBool(false),
		MembershipMaxAge: VisibilityPlantMalformedDuration,
	}, VisibilityPlantMalformedDuration)
}

// AllVisibilityInvalidFixtures returns every invalid variant, at least
// one per config.VisibilityConfigProblem kind, in precedence order.
func AllVisibilityInvalidFixtures() []VisibilityFixture {
	return []VisibilityFixture{
		VisibilityInvalidUnreadable(),
		VisibilityInvalidUnparsable(),
		VisibilityInvalidUnknownKey(),
		VisibilityInvalidWrongType(),
		VisibilityInvalidEmptyValue(),
		VisibilityInvalidMalformedGrantPoster(),
		VisibilityInvalidMalformedDenyPoster(),
		VisibilityInvalidMalformedHumanCaller(),
		VisibilityInvalidMalformedRef(),
		VisibilityInvalidMalformedDuration(),
		VisibilityInvalidNonPositiveDuration(),
	}
}

// ---------------------------------------------------------------------
// Cross-file-invalid pairs
// ---------------------------------------------------------------------

// ConfigPairFixture is a connectors.yaml and visibility.yaml pair, each
// valid alone, that breaks the cross-file rule (cycle_interval not less
// than the effective membership_max_age). connectors.yaml declares one
// jsonl instance (ConnectorsInstanceWork, reading
// ConnectorsPlantSourcePath, which need not exist), so the pair is a
// connector deployment once valid. A test may swap either side for
// another valid fixture of the same effect (for example
// VisibilityAbsent for VisibilityEmpty: both leave the default
// membership_max_age).
type ConfigPairFixture struct {
	// Name identifies the variant, for subtest names.
	Name string

	// Connectors and Visibility are the two files.
	Connectors ConnectorsFixture
	Visibility VisibilityFixture

	// CycleExplicit and MaxAgeExplicit report whether cycle_interval
	// and membership_max_age are set in their files (so the problem
	// carries their lines) or left at their defaults.
	CycleExplicit  bool
	MaxAgeExplicit bool

	// ProblemKeys is the status config_problem key set the pair yields
	// (ConfigProblemKeysPairLines).
	ProblemKeys []string

	// Planted lists the configured durations, which no error or status
	// text may contain.
	Planted []string
}

// WriteTo writes both files into stateDir, replacing whatever is there.
func (f ConfigPairFixture) WriteTo(stateDir string) error {
	if err := f.Connectors.WriteTo(stateDir); err != nil {
		return err
	}
	return f.Visibility.WriteTo(stateDir)
}

// Write is WriteTo, failing tb on an error.
func (f ConfigPairFixture) Write(tb testing.TB, stateDir string) {
	tb.Helper()
	if err := f.WriteTo(stateDir); err != nil {
		tb.Fatalf("testkit: config pair fixture %q: %v", f.Name, err)
	}
}

// configPair builds a pair: cycle is connectors.yaml's cycle_interval
// ("" leaves the default) and maxAge visibility.yaml's
// membership_max_age ("" leaves the default; the file is then present
// and empty).
func configPair(name, cycle, maxAge string) ConfigPairFixture {
	conn := ConnectorsFixture{Name: name, Data: ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		CycleInterval: cycle,
	}.Render()}
	vis := VisibilityEmpty()
	if maxAge != "" {
		vis = VisibilityPresent(name, VisibilitySpec{MembershipMaxAge: maxAge})
	}
	var planted []string
	for _, d := range []string{cycle, maxAge} {
		if d != "" {
			planted = append(planted, d)
		}
	}
	return ConfigPairFixture{
		Name:           name,
		Connectors:     conn,
		Visibility:     vis,
		CycleExplicit:  cycle != "",
		MaxAgeExplicit: maxAge != "",
		ProblemKeys:    ConfigProblemKeysPairLines(cycle != "", maxAge != ""),
		Planted:        planted,
	}
}

// ConfigPairCycleEqualDefaultMaxAge sets cycle_interval to the default
// membership_max_age (15m), which visibility.yaml leaves unset.
func ConfigPairCycleEqualDefaultMaxAge() ConfigPairFixture {
	return configPair("cycle-equal-default-max-age", config.DefaultMembershipMaxAge.String(), "")
}

// ConfigPairCycleOverDefaultMaxAge sets cycle_interval above the
// default membership_max_age (ConnectorsPlantCycleOverMembership).
func ConfigPairCycleOverDefaultMaxAge() ConfigPairFixture {
	return configPair("cycle-over-default-max-age", ConnectorsPlantCycleOverMembership, "")
}

// ConfigPairDefaultCycleEqualMaxAge sets membership_max_age to the
// default cycle_interval (2m), which connectors.yaml leaves unset.
func ConfigPairDefaultCycleEqualMaxAge() ConfigPairFixture {
	return configPair("default-cycle-equal-max-age", "", config.DefaultConnectorCycleInterval.String())
}

// ConfigPairDefaultCycleOverMaxAge sets membership_max_age below the
// default cycle_interval.
func ConfigPairDefaultCycleOverMaxAge() ConfigPairFixture {
	return configPair("default-cycle-over-max-age", "", ConfigPairPlantMaxAgeBelowDefaultCycle)
}

// ConfigPairCycleEqualMaxAge sets both keys to one value.
func ConfigPairCycleEqualMaxAge() ConfigPairFixture {
	return configPair("cycle-equal-max-age", ConfigPairPlantEqual, ConfigPairPlantEqual)
}

// ConfigPairCycleOverMaxAge sets cycle_interval above an explicit
// membership_max_age.
func ConfigPairCycleOverMaxAge() ConfigPairFixture {
	return configPair("cycle-over-max-age", ConfigPairPlantCycleOver, ConfigPairPlantMaxAgeUnder)
}

// AllConfigPairInvalidFixtures returns every cross-file-invalid pair:
// cycle_interval equal to and greater than membership_max_age, with
// each side explicit or at its default.
func AllConfigPairInvalidFixtures() []ConfigPairFixture {
	return []ConfigPairFixture{
		ConfigPairCycleEqualDefaultMaxAge(),
		ConfigPairCycleOverDefaultMaxAge(),
		ConfigPairDefaultCycleEqualMaxAge(),
		ConfigPairDefaultCycleOverMaxAge(),
		ConfigPairCycleEqualMaxAge(),
		ConfigPairCycleOverMaxAge(),
	}
}
