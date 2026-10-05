package testkit

// The connectors.yaml fixture family (SR-18.2, SR-18.3): builders that
// render the file from constants (connectors_constants.go), so no test
// file holds inline YAML. A ConnectorsFixture is written into a state
// directory with Write, or handed to StartServe through
// ServeOptions.Connectors.
//
// Valid variants: absent, empty, a single jsonl instance `work`, the
// same instance disabled, a multi-instance file (two enabled, one
// disabled), explicit settings, a cycle interval alone (the default
// budget follows it), the single and multi-instance files with a
// chosen cycle interval (for a real serve that must cycle quickly),
// and the renamed variant (the same source under
// another name) for the name-permanence case.
//
// Invalid variants: one builder per file-level problem kind of
// config.ConnectorsConfigProblem (plus an unknown key inside an entry
// and a slack-kind entry). Each fixture records the problem kind and
// schema key config reports for it, and the distinctive values planted
// in it, which no error or status text may contain. The two
// name-permanence kinds are states, not files: the renamed variant over
// instance data, and PrepareConnectorInstanceData (a state directory
// with instance data and no connectors.yaml).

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

// ConnectorsFixture is one connectors.yaml state of a state directory.
type ConnectorsFixture struct {
	// Name identifies the variant, for subtest names.
	Name string

	// Absent means no connectors.yaml: Write removes any file there.
	Absent bool

	// Directory means connectors.yaml is a directory, so the file
	// cannot be read (config.ConnectorsConfigFileUnreadable).
	Directory bool

	// Data is the file's bytes when neither Absent nor Directory.
	Data []byte

	// Problem is the problem kind config reports for the file alone
	// (no instance data); zero for a valid variant.
	Problem config.ConnectorsConfigProblem

	// Key is the schema key config reports with Problem; empty when
	// none applies or for a valid variant.
	Key string

	// Planted lists the distinctive values in Data that no error or
	// status text may contain. Empty for the valid variants.
	Planted []string
}

// WriteTo puts the fixture into stateDir at config.ConnectorsConfigPath,
// replacing whatever is there: the file is written atomically, or
// removed (Absent), or replaced by an empty directory (Directory).
func (f ConnectorsFixture) WriteTo(stateDir string) error {
	path := config.ConnectorsConfigPath(stateDir)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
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
func (f ConnectorsFixture) Write(tb testing.TB, stateDir string) {
	tb.Helper()
	if err := f.WriteTo(stateDir); err != nil {
		tb.Fatalf("testkit: connectors fixture %q: %v", f.Name, err)
	}
}

// ---------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------

// ConnectorsField is one raw `key: value` line. An empty Value renders
// `key:` (a key with no value).
type ConnectorsField struct {
	Key   string
	Value string
}

// ConnectorsInstanceSpec is one entry. Empty fields are omitted, so a
// spec can leave out a required key.
type ConnectorsInstanceSpec struct {
	Name string
	Kind string
	// Enabled is rendered when non-nil.
	Enabled *bool
	Path    string
	// Extra are further raw lines of the entry, after the others.
	Extra []ConnectorsField
	// Flow renders the entry as one flow mapping on its "- " line,
	// {key: value, ...}, in the same key order, instead of one line
	// per key; for problems on one line at different columns.
	Flow bool
}

// ConnectorsSpec is a connectors.yaml to render. Empty fields are
// omitted.
type ConnectorsSpec struct {
	Instances []ConnectorsInstanceSpec
	// Durations are rendered verbatim (Go duration strings, or a
	// planted malformed value).
	CycleInterval       string
	BackfillBudget      string
	PosterRefreshPeriod string
	// Extra are further raw root lines, after the others.
	Extra []ConnectorsField
}

// connectorsKey names of the file's keys, as the builders write them.
const (
	connectorsKeyInstances           = "instances"
	connectorsKeyName                = "name"
	connectorsKeyKind                = "kind"
	connectorsKeyEnabled             = "enabled"
	connectorsKeyPath                = "path"
	connectorsKeyCycleInterval       = "cycle_interval"
	connectorsKeyBackfillBudget      = "backfill_budget"
	connectorsKeyPosterRefreshPeriod = "poster_refresh_period"
)

// Render returns the file's bytes. String values are double-quoted
// (Go quoting is valid YAML double-quoted style for these values);
// Extra lines are written as given.
func (s ConnectorsSpec) Render() []byte {
	var b strings.Builder
	quoted := func(key, value string) {
		if value != "" {
			b.WriteString(key + ": " + strconv.Quote(value) + "\n")
		}
	}
	if len(s.Instances) > 0 {
		b.WriteString(connectorsKeyInstances + ":\n")
		for _, in := range s.Instances {
			// The first line of an entry carries the "- " marker; the
			// rest are indented to match.
			lines := connectorsInstanceLines(in)
			for i, l := range lines {
				if i == 0 {
					b.WriteString("  - " + l + "\n")
				} else {
					b.WriteString("    " + l + "\n")
				}
			}
		}
	}
	quoted(connectorsKeyCycleInterval, s.CycleInterval)
	quoted(connectorsKeyBackfillBudget, s.BackfillBudget)
	quoted(connectorsKeyPosterRefreshPeriod, s.PosterRefreshPeriod)
	for _, f := range s.Extra {
		b.WriteString(connectorsRawLine(f) + "\n")
	}
	return []byte(b.String())
}

// connectorsInstanceLines renders an entry's lines without indentation:
// one per key, or, for a Flow entry, the one flow-mapping line.
func connectorsInstanceLines(in ConnectorsInstanceSpec) []string {
	lines := connectorsInstanceKeyLines(in)
	if in.Flow && len(lines) > 0 {
		return []string{"{" + strings.Join(lines, ", ") + "}"}
	}
	if len(lines) == 0 {
		// An entry with no keys is an empty mapping.
		lines = append(lines, "{}")
	}
	return lines
}

// connectorsInstanceKeyLines renders an entry's `key: value` pairs.
func connectorsInstanceKeyLines(in ConnectorsInstanceSpec) []string {
	var lines []string
	add := func(key, value string) {
		if value != "" {
			lines = append(lines, key+": "+strconv.Quote(value))
		}
	}
	add(connectorsKeyName, in.Name)
	add(connectorsKeyKind, in.Kind)
	if in.Enabled != nil {
		lines = append(lines, connectorsKeyEnabled+": "+strconv.FormatBool(*in.Enabled))
	}
	add(connectorsKeyPath, in.Path)
	for _, f := range in.Extra {
		lines = append(lines, connectorsRawLine(f))
	}
	return lines
}

// connectorsRawLine renders a raw field: `key: value`, or `key:` when
// the value is empty.
func connectorsRawLine(f ConnectorsField) string {
	if f.Value == "" {
		return f.Key + ":"
	}
	return f.Key + ": " + f.Value
}

// jsonlInstance is a jsonl entry, enabled unless disabled is set.
func jsonlInstance(name, path string, disabled bool) ConnectorsInstanceSpec {
	in := ConnectorsInstanceSpec{Name: name, Kind: config.ConnectorKindJSONL, Path: path}
	if disabled {
		in.Enabled = JSONLBool(false)
	}
	return in
}

// connectorsValid renders a valid variant.
func connectorsValid(name string, s ConnectorsSpec) ConnectorsFixture {
	return ConnectorsFixture{Name: name, Data: s.Render()}
}

// ---------------------------------------------------------------------
// Valid variants
// ---------------------------------------------------------------------

// ConnectorsAbsent is no connectors.yaml.
func ConnectorsAbsent() ConnectorsFixture {
	return ConnectorsFixture{Name: "absent", Absent: true}
}

// ConnectorsEmpty is a present, empty file: no instances, every
// default.
func ConnectorsEmpty() ConnectorsFixture {
	return ConnectorsFixture{Name: "empty", Data: []byte{}}
}

// ConnectorsSingle is one enabled jsonl instance, ConnectorsInstanceWork,
// reading jsonlPath (a test-owned absolute path), with every default.
func ConnectorsSingle(jsonlPath string) ConnectorsFixture {
	return connectorsValid("single", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceWork, jsonlPath, false)},
	})
}

// ConnectorsSingleDisabled is ConnectorsSingle with the instance
// disabled: still configured, but no cycle runs for it.
func ConnectorsSingleDisabled(jsonlPath string) ConnectorsFixture {
	return connectorsValid("single-disabled", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceWork, jsonlPath, true)},
	})
}

// ConnectorsMulti is three jsonl instances: ConnectorsInstanceWork and
// ConnectorsInstanceHome enabled, ConnectorsInstanceDisabled disabled,
// reading the given paths.
func ConnectorsMulti(workPath, homePath, disabledPath string) ConnectorsFixture {
	return connectorsValid("multi", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{
			jsonlInstance(ConnectorsInstanceWork, workPath, false),
			jsonlInstance(ConnectorsInstanceHome, homePath, false),
			jsonlInstance(ConnectorsInstanceDisabled, disabledPath, true),
		},
	})
}

// ConnectorsWithSettings is ConnectorsSingle with every global setting
// explicit: ConnectorsCycleInterval, ConnectorsBackfillBudget and
// ConnectorsPosterRefreshPeriod.
func ConnectorsWithSettings(jsonlPath string) ConnectorsFixture {
	return connectorsValid("settings", ConnectorsSpec{
		Instances:           []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceWork, jsonlPath, false)},
		CycleInterval:       ConnectorsCycleInterval.String(),
		BackfillBudget:      ConnectorsBackfillBudget.String(),
		PosterRefreshPeriod: ConnectorsPosterRefreshPeriod.String(),
	})
}

// ConnectorsWithCycleOnly is ConnectorsSingle with only
// cycle_interval set (ConnectorsCycleOnlyInterval), so the default
// backfill budget follows it.
func ConnectorsWithCycleOnly(jsonlPath string) ConnectorsFixture {
	return connectorsValid("cycle-only", ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceWork, jsonlPath, false)},
		CycleInterval: ConnectorsCycleOnlyInterval.String(),
	})
}

// ConnectorsSingleCycle is ConnectorsSingle with only cycle_interval
// set, to cycle (the default backfill budget follows it). With
// ConnectorsServeCycleInterval it is the fast-cycling instance an
// acceptance test of a real serve polls.
func ConnectorsSingleCycle(jsonlPath string, cycle time.Duration) ConnectorsFixture {
	return connectorsValid("single-cycle", ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceWork, jsonlPath, false)},
		CycleInterval: cycle.String(),
	})
}

// ConnectorsMultiCycle is ConnectorsMulti with only cycle_interval set,
// to cycle (the default backfill budget follows it).
func ConnectorsMultiCycle(workPath, homePath, disabledPath string, cycle time.Duration) ConnectorsFixture {
	return connectorsValid("multi-cycle", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{
			jsonlInstance(ConnectorsInstanceWork, workPath, false),
			jsonlInstance(ConnectorsInstanceHome, homePath, false),
			jsonlInstance(ConnectorsInstanceDisabled, disabledPath, true),
		},
		CycleInterval: cycle.String(),
	})
}

// ConnectorsRenamed is ConnectorsSingle's source under another name,
// ConnectorsInstanceRenamed. Valid on its own; over a database holding
// ConnectorsInstanceWork's data it omits that instance
// (config.ConnectorsConfigInstanceOmitted).
func ConnectorsRenamed(jsonlPath string) ConnectorsFixture {
	return connectorsValid("renamed", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{jsonlInstance(ConnectorsInstanceRenamed, jsonlPath, false)},
	})
}

// ---------------------------------------------------------------------
// Invalid variants
// ---------------------------------------------------------------------

// connectorsPlantedEntry is a valid jsonl entry under name, reading
// ConnectorsPlantSourcePath.
func connectorsPlantedEntry(name string) ConnectorsInstanceSpec {
	return jsonlInstance(name, ConnectorsPlantSourcePath, false)
}

// connectorsInvalid renders an invalid variant.
func connectorsInvalid(name string, problem config.ConnectorsConfigProblem, key string, s ConnectorsSpec, planted ...string) ConnectorsFixture {
	return ConnectorsFixture{Name: name, Data: s.Render(), Problem: problem, Key: key, Planted: planted}
}

// connectorsEntryKey is the schema key of entry i's key.
func connectorsEntryKey(i int, key string) string {
	k := fmt.Sprintf("%s[%d]", connectorsKeyInstances, i)
	if key != "" {
		k += "." + key
	}
	return k
}

// ConnectorsInvalidUnreadable is a connectors.yaml that is a directory.
func ConnectorsInvalidUnreadable() ConnectorsFixture {
	return ConnectorsFixture{Name: "unreadable", Directory: true, Problem: config.ConnectorsConfigFileUnreadable}
}

// ConnectorsInvalidUnparsable is a file whose double-quoted
// cycle_interval never closes.
func ConnectorsInvalidUnparsable() ConnectorsFixture {
	return connectorsInvalid("unparsable", config.ConnectorsConfigUnparsable, "", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		Extra:     []ConnectorsField{{Key: connectorsKeyCycleInterval, Value: `"` + ConnectorsPlantUnterminated}},
	}, ConnectorsPlantUnterminated, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidUnknownKey has an unknown key at the root.
func ConnectorsInvalidUnknownKey() ConnectorsFixture {
	return connectorsInvalid("unknown-key", config.ConnectorsConfigUnknownKey, "", ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		Extra:     []ConnectorsField{{Key: ConnectorsPlantRootKey, Value: ConnectorsPlantRootValue}},
	}, ConnectorsPlantRootKey, ConnectorsPlantRootValue, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidUnknownInstanceKey has an unknown key inside a jsonl
// entry.
func ConnectorsInvalidUnknownInstanceKey() ConnectorsFixture {
	in := connectorsPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: ConnectorsPlantInstanceKey, Value: ConnectorsPlantInstanceValue}}
	return connectorsInvalid("unknown-instance-key", config.ConnectorsConfigUnknownKey, connectorsEntryKey(0, ""), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{in},
	}, ConnectorsPlantInstanceKey, ConnectorsPlantInstanceValue, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidWrongType has an enabled value that is not a
// boolean.
func ConnectorsInvalidWrongType() ConnectorsFixture {
	in := connectorsPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: connectorsKeyEnabled, Value: ConnectorsPlantNotBool}}
	return connectorsInvalid("wrong-type", config.ConnectorsConfigWrongType, connectorsEntryKey(0, connectorsKeyEnabled), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{in},
	}, ConnectorsPlantNotBool, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidEmptyValue has poster_refresh_period with no value.
func ConnectorsInvalidEmptyValue() ConnectorsFixture {
	return connectorsInvalid("empty-value", config.ConnectorsConfigEmptyValue, connectorsKeyPosterRefreshPeriod, ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsPlantEmptyValueName)},
		Extra:     []ConnectorsField{{Key: connectorsKeyPosterRefreshPeriod}},
	}, ConnectorsPlantEmptyValueName, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidRequiredKeyMissing has a jsonl entry with no path.
func ConnectorsInvalidRequiredKeyMissing() ConnectorsFixture {
	in := connectorsPlantedEntry(ConnectorsPlantNoPathName)
	in.Path = ""
	return connectorsInvalid("required-key-missing", config.ConnectorsConfigRequiredKeyMissing, connectorsEntryKey(0, connectorsKeyPath), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{in},
	}, ConnectorsPlantNoPathName)
}

// ConnectorsInvalidUnknownKind has an entry of a kind no connector has.
func ConnectorsInvalidUnknownKind() ConnectorsFixture {
	in := connectorsPlantedEntry(ConnectorsInstanceWork)
	in.Kind = ConnectorsPlantUnknownKind
	return connectorsInvalid("unknown-kind", config.ConnectorsConfigUnknownKind, connectorsEntryKey(0, connectorsKeyKind), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{in},
	}, ConnectorsPlantUnknownKind, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidSlackKind has an entry of kind slack, an unknown
// kind until the Slack connector exists.
func ConnectorsInvalidSlackKind() ConnectorsFixture {
	return connectorsInvalid("slack-kind", config.ConnectorsConfigUnknownKind, connectorsEntryKey(0, connectorsKeyKind), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{{Name: ConnectorsPlantSlackKindName, Kind: connectorsSlackKind}},
	}, ConnectorsPlantSlackKindName)
}

// connectorsSlackKind is the kind the Slack connector will have.
const connectorsSlackKind = "slack"

// ConnectorsInvalidRelativePath has a jsonl entry with a relative path.
func ConnectorsInvalidRelativePath() ConnectorsFixture {
	in := connectorsPlantedEntry(ConnectorsInstanceWork)
	in.Path = ConnectorsPlantRelativePath
	return connectorsInvalid("relative-path", config.ConnectorsConfigPathNotAbsolute, connectorsEntryKey(0, connectorsKeyPath), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{in},
	}, ConnectorsPlantRelativePath)
}

// ConnectorsInvalidMalformedName has an entry whose name breaks the
// SR-1.1 rule.
func ConnectorsInvalidMalformedName() ConnectorsFixture {
	return connectorsInvalid("malformed-name", config.ConnectorsConfigMalformedName, connectorsEntryKey(0, connectorsKeyName), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsPlantMalformedName)},
	}, ConnectorsPlantMalformedName, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidReservedName has an entry named with the reserved
// name (ident.ReservedInstanceName); being that name, it is not
// distinctive, so only the source path is planted.
func ConnectorsInvalidReservedName() ConnectorsFixture {
	return connectorsInvalid("reserved-name", config.ConnectorsConfigReservedName, connectorsEntryKey(0, connectorsKeyName), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{connectorsPlantedEntry(ident.ReservedInstanceName)},
	}, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidDuplicateName has two entries with one name; the
// second is reported.
func ConnectorsInvalidDuplicateName() ConnectorsFixture {
	return connectorsInvalid("duplicate-name", config.ConnectorsConfigDuplicateName, connectorsEntryKey(1, connectorsKeyName), ConnectorsSpec{
		Instances: []ConnectorsInstanceSpec{
			connectorsPlantedEntry(ConnectorsPlantDuplicateName),
			connectorsPlantedEntry(ConnectorsPlantDuplicateName),
		},
	}, ConnectorsPlantDuplicateName, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidMalformedDuration has a cycle_interval that is not
// a Go duration.
func ConnectorsInvalidMalformedDuration() ConnectorsFixture {
	return connectorsInvalid("malformed-duration", config.ConnectorsConfigMalformedDuration, connectorsKeyCycleInterval, ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		CycleInterval: ConnectorsPlantMalformedDuration,
	}, ConnectorsPlantMalformedDuration, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidNonPositiveDuration has a negative backfill_budget.
func ConnectorsInvalidNonPositiveDuration() ConnectorsFixture {
	return connectorsInvalid("non-positive-duration", config.ConnectorsConfigNonPositiveDuration, connectorsKeyBackfillBudget, ConnectorsSpec{
		Instances:      []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		BackfillBudget: ConnectorsPlantNonPositiveDuration,
	}, ConnectorsPlantNonPositiveDuration, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidCycleBelowMinimum has a cycle_interval below 1s.
func ConnectorsInvalidCycleBelowMinimum() ConnectorsFixture {
	return connectorsInvalid("cycle-below-minimum", config.ConnectorsConfigCycleBelowMinimum, connectorsKeyCycleInterval, ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		CycleInterval: ConnectorsPlantCycleBelowMinimum,
	}, ConnectorsPlantCycleBelowMinimum, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidBudgetNotBelowCycle has a backfill_budget above the
// cycle_interval.
func ConnectorsInvalidBudgetNotBelowCycle() ConnectorsFixture {
	return connectorsInvalid("budget-not-below-cycle", config.ConnectorsConfigBudgetNotBelowCycle, connectorsKeyBackfillBudget, ConnectorsSpec{
		Instances:      []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		CycleInterval:  ConnectorsPlantBudgetCycle,
		BackfillBudget: ConnectorsPlantBudgetOverCycle,
	}, ConnectorsPlantBudgetCycle, ConnectorsPlantBudgetOverCycle, ConnectorsPlantSourcePath)
}

// ConnectorsInvalidCycleNotBelowMembershipMaxAge has a cycle_interval
// above the 15m membership bound.
func ConnectorsInvalidCycleNotBelowMembershipMaxAge() ConnectorsFixture {
	return connectorsInvalid("cycle-not-below-membership-max-age", config.ConnectorsConfigCycleNotBelowMembershipMaxAge, connectorsKeyCycleInterval, ConnectorsSpec{
		Instances:     []ConnectorsInstanceSpec{connectorsPlantedEntry(ConnectorsInstanceWork)},
		CycleInterval: ConnectorsPlantCycleOverMembership,
	}, ConnectorsPlantCycleOverMembership, ConnectorsPlantSourcePath)
}

// AllConnectorsInvalidFixtures returns every invalid variant, at least
// one per file-level problem kind, in precedence order.
func AllConnectorsInvalidFixtures() []ConnectorsFixture {
	return []ConnectorsFixture{
		ConnectorsInvalidUnreadable(),
		ConnectorsInvalidUnparsable(),
		ConnectorsInvalidUnknownKey(),
		ConnectorsInvalidUnknownInstanceKey(),
		ConnectorsInvalidWrongType(),
		ConnectorsInvalidEmptyValue(),
		ConnectorsInvalidRequiredKeyMissing(),
		ConnectorsInvalidUnknownKind(),
		ConnectorsInvalidSlackKind(),
		ConnectorsInvalidRelativePath(),
		ConnectorsInvalidMalformedName(),
		ConnectorsInvalidReservedName(),
		ConnectorsInvalidDuplicateName(),
		ConnectorsInvalidMalformedDuration(),
		ConnectorsInvalidNonPositiveDuration(),
		ConnectorsInvalidCycleBelowMinimum(),
		ConnectorsInvalidBudgetNotBelowCycle(),
		ConnectorsInvalidCycleNotBelowMembershipMaxAge(),
	}
}

// ---------------------------------------------------------------------
// Instance data with no connectors.yaml
// ---------------------------------------------------------------------

// ConnectorInstanceDataState is a state directory prepared by
// PrepareConnectorInstanceData.
type ConnectorInstanceDataState struct {
	// StateDir is the state directory: its database holds instance
	// data for Instance, and it has no connectors.yaml.
	StateDir string
	// Instance is the instance holding the data
	// (ConnectorsInstanceWork).
	Instance string
	// JSONLPath is the JSONL source the data came from, in a
	// test-owned directory; pass it to ConnectorsSingle (the fix) or
	// ConnectorsRenamed (still invalid).
	JSONLPath string
}

// PrepareConnectorInstanceData prepares a test-owned state directory
// whose database holds instance data and which has no connectors.yaml:
// it runs one in-process JSONL connector cycle of the main fixture
// (Load with Options.JSONL) as ConnectorsInstanceWork, then closes the
// store, so the directory can be probed or served. It fails tb on any
// error.
func PrepareConnectorInstanceData(tb testing.TB) ConnectorInstanceDataState {
	tb.Helper()
	stateDir := tb.TempDir()
	h := Load(tb, Options{StateDir: stateDir, JSONL: &JSONLOptions{Instance: ConnectorsInstanceWork}})
	path := h.JSONL.Path
	if err := h.Close(); err != nil {
		tb.Fatalf("testkit.PrepareConnectorInstanceData: close store: %v", err)
	}
	ConnectorsAbsent().Write(tb, stateDir)
	return ConnectorInstanceDataState{StateDir: stateDir, Instance: ConnectorsInstanceWork, JSONLPath: path}
}
