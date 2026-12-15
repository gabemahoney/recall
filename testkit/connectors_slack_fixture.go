package testkit

// Slack connector configuration fixtures share the generic YAML renderer.
// ConnectorsSlack defaults to one Reader; SlackReaders replaces its ordered
// keys. Invalid fixtures keep planted values separate from expected schema
// locations so diagnostics can be checked without echoing configuration.

import (
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
)

// Slack-kind key names, as the builders write them.
const (
	connectorsKeyReaders            = "readers"
	connectorsKeyChannels           = "channels"
	connectorsKeyTokenKey           = "token_key"
	connectorsKeyThreadHorizon      = "thread_horizon"
	connectorsKeyThreadRereadWindow = "thread_reread_window"
	connectorsKeyRescanWindow       = "rescan_window"
	connectorsKeyRescanPeriod       = "rescan_period"
	connectorsKeyDMInclude          = "dm_include"
	connectorsKeyDMBotsAdd          = "dm_bots_add"
	connectorsKeyDMBotsOnly         = "dm_bots_only"
)

// SlackInstanceSpec is one slack entry to render. Empty fields are
// omitted, so a spec can leave out any key.
type SlackInstanceSpec struct {
	// Name is the instance name.
	Name string
	// Disabled renders enabled: false.
	Disabled bool
	// Readers is omitted when nil, and rendered even when explicitly empty.
	Readers []string
	// ThreadHorizon and ThreadRereadWindow are rendered verbatim (Go
	// duration strings, or a planted malformed value).
	ThreadHorizon      string
	ThreadRereadWindow string
	// RescanWindow and RescanPeriod are rescan_window and rescan_period,
	// rendered verbatim like the thread windows.
	RescanWindow string
	RescanPeriod string
	// Extra are further raw lines of the entry, after the others: the
	// seam for keys an extension adds and for unknown-key and
	// malformed-value cases.
	Extra []ConnectorsField
}

// connectorsYAMLList renders ids as a flow list of quoted strings.
func connectorsYAMLList(ids []string) string {
	quoted := make([]string, len(ids))
	for i, id := range ids {
		quoted[i] = strconv.Quote(id)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// Entry renders the spec as a connectors.yaml entry.
func (s SlackInstanceSpec) Entry() ConnectorsInstanceSpec {
	in := ConnectorsInstanceSpec{Name: s.Name, Kind: config.ConnectorKindSlack}
	if s.Disabled {
		in.Enabled = JSONLBool(false)
	}
	if s.Readers != nil {
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyReaders, Value: connectorsYAMLList(s.Readers)})
	}
	add := func(key, value string) {
		if value != "" {
			in.Extra = append(in.Extra, ConnectorsField{Key: key, Value: strconv.Quote(value)})
		}
	}
	add(connectorsKeyThreadHorizon, s.ThreadHorizon)
	add(connectorsKeyThreadRereadWindow, s.ThreadRereadWindow)
	add(connectorsKeyRescanWindow, s.RescanWindow)
	add(connectorsKeyRescanPeriod, s.RescanPeriod)
	in.Extra = append(in.Extra, s.Extra...)
	return in
}

// SlackInstanceOption changes the valid slack instance of
// ConnectorsSlack. Options apply in order.
type SlackInstanceOption func(*connectorsSlackBuild)

// connectorsSlackBuild is what the options change: the entry, and the
// file's global cycle_interval.
type connectorsSlackBuild struct {
	spec          SlackInstanceSpec
	cycleInterval time.Duration
}

// SlackReaders sets the ordered Reader keys; no keys renders an empty list.
func SlackReaders(keys ...string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.Readers = append([]string{}, keys...) }
}

// SlackInstanceName sets the name for a composed multi-instance fixture.
func SlackInstanceName(name string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.Name = name }
}

// SlackThreadHorizon sets thread_horizon.
func SlackThreadHorizon(d time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.ThreadHorizon = d.String() }
}

// SlackThreadRereadWindow sets thread_reread_window (D).
func SlackThreadRereadWindow(d time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.ThreadRereadWindow = d.String() }
}

// SlackRescanWindow sets rescan_window. Without this option the key is
// absent (default config.DefaultSlackRescanWindow).
func SlackRescanWindow(d time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.RescanWindow = d.String() }
}

// SlackRescanPeriod sets rescan_period. Without this option the key is
// absent (default config.DefaultSlackRescanPeriod).
func SlackRescanPeriod(d time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.RescanPeriod = d.String() }
}

// SlackRescan sets both rescan keys, rescan_window and rescan_period:
// the Slack harness's rescan option, for SlackOptions.Instance
// (in-process) and SlackServeOptions.Instance (served) alike.
func SlackRescan(window, period time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) {
		b.spec.RescanWindow, b.spec.RescanPeriod = window.String(), period.String()
	}
}

// SlackDisabled renders the instance with enabled: false.
func SlackDisabled() SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.Disabled = true }
}

// SlackCycleInterval sets the file's cycle_interval (the default
// backfill budget follows it), for a real serve that must cycle
// quickly (ConnectorsServeCycleInterval).
func SlackCycleInterval(d time.Duration) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.cycleInterval = d }
}

// SlackExtra appends raw `key: value` lines to the entry, after the
// slack keys: the additive seam for keys an extension adds before it
// has its own option, and for unknown-key cases.
func SlackExtra(fields ...ConnectorsField) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.Extra = append(b.spec.Extra, fields...) }
}

// ConnectorsSlack renders one Reader instance with default timing settings.
func ConnectorsSlack(opts ...SlackInstanceOption) ConnectorsFixture {
	b := connectorsSlackBuild{spec: SlackInstanceSpec{
		Name:    ConnectorsInstanceWork,
		Readers: []string{SecretsTokenKey},
	}}
	for _, o := range opts {
		o(&b)
	}
	s := ConnectorsSpec{Instances: []ConnectorsInstanceSpec{b.spec.Entry()}}
	if b.cycleInterval > 0 {
		s.CycleInterval = b.cycleInterval.String()
	}
	return connectorsValid("slack", s)
}

// connectorsSlackPlantedEntry is a valid entry for invalid variants to alter.
func connectorsSlackPlantedEntry(name string) SlackInstanceSpec {
	return SlackInstanceSpec{Name: name, Readers: []string{SecretsTokenKey}}
}

func connectorsSlackInvalid(name string, problem config.ConnectorsConfigProblem, key string, in SlackInstanceSpec, planted ...string) ConnectorsFixture {
	return connectorsInvalid(name, problem, key, ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in.Entry()}}, planted...)
}

// ConnectorsSlackInstances composes Readers on one configuration, in order.
func ConnectorsSlackInstances(instances ...SlackInstanceSpec) ConnectorsFixture {
	s := ConnectorsSpec{}
	for _, in := range instances {
		s.Instances = append(s.Instances, in.Entry())
	}
	return connectorsValid("slack-instances", s)
}

// ConnectorsInvalidSlackReaders selects a readers syntax/validation case.
// Cases are missing, null, empty, scalar, entry-type, entry-null, malformed,
// admin, duplicate, shared, shared-disabled, shared-invalid, and mixed.
func ConnectorsInvalidSlackReaders(which string) ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	key := connectorsEntryKey(0, connectorsKeyReaders)
	problem := config.ConnectorsConfigRequiredKeyMissing
	switch which {
	case "missing":
		in.Readers = nil
	case "null":
		in.Readers = nil
		in.Extra = []ConnectorsField{{Key: connectorsKeyReaders, Value: "null"}}
	case "empty":
		in.Readers = []string{}
	case "scalar", "entry-type", "entry-null":
		in.Readers = nil
		value := strconv.Quote(SecretsTokenKey)
		problem = config.ConnectorsConfigWrongType
		if which == "entry-type" {
			value = "[[]]"
			key += "[0]"
		}
		if which == "entry-null" {
			value = "[null]"
			key += "[0]"
			problem = config.ConnectorsConfigMalformedReaderKey
		}
		in.Extra = []ConnectorsField{{Key: connectorsKeyReaders, Value: value}}
	case "malformed":
		in.Readers = []string{ConnectorsPlantSlackTokenKey}
		key += "[0]"
		problem = config.ConnectorsConfigMalformedReaderKey
	case "admin":
		in.Readers = []string{config.AdminSecretKey}
		key += "[0]"
		problem = config.ConnectorsConfigReaderKeyIsAdminKey
	case "duplicate":
		in.Readers = []string{SecretsTokenKey, SecretsTokenKey}
		key += "[1]"
		problem = config.ConnectorsConfigDuplicateReaderKey
	case "shared", "shared-disabled", "shared-invalid", "mixed":
		other := connectorsSlackPlantedEntry(ConnectorsInstanceHome)
		other.Disabled = which == "shared-disabled"
		problem = config.ConnectorsConfigReaderKeyShared
		key = connectorsEntryKey(1, connectorsKeyReaders+"[0]")
		if which == "shared-invalid" {
			in.ThreadHorizon = ConnectorsPlantMalformedDuration
		}
		if which == "mixed" {
			in.Readers = append(in.Readers, ConnectorsPlantSlackTokenKey)
			other.Readers = append(other.Readers, ConnectorsPlantSlackTokenKey)
			problem = config.ConnectorsConfigMalformedReaderKey
			key = connectorsEntryKey(0, connectorsKeyReaders+"[1]")
		}
		return connectorsInvalid("slack-readers-"+which, problem, key, ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in.Entry(), other.Entry()}}, ConnectorsPlantSlackTokenKey, ConnectorsPlantMalformedDuration)
	default:
		panic("unknown readers fixture case")
	}
	return connectorsSlackInvalid("slack-readers-"+which, problem, key, in, ConnectorsPlantSlackTokenKey)
}

// ConnectorsInvalidSlackRemovedKey plants an arbitrary value under a removed
// key. Kind and raw value allow precedence and JSONL/unknown-kind cases.
// JSONL has no other Slack-specific field, so only the tested key is invalid.
func ConnectorsInvalidSlackRemovedKey(key, value, kind string) ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork).Entry()
	in.Kind = kind
	problem := config.ConnectorsConfigRemovedKey
	at := connectorsEntryKey(0, key)
	if kind == config.ConnectorKindJSONL {
		in = ConnectorsInstanceSpec{Name: ConnectorsInstanceWork, Kind: kind, Path: ConnectorsPlantSourcePath}
		problem = config.ConnectorsConfigUnknownKey
		at = connectorsEntryKey(0, "")
	}
	if kind != config.ConnectorKindSlack && kind != config.ConnectorKindJSONL {
		problem = config.ConnectorsConfigUnknownKind
		at = connectorsEntryKey(0, connectorsKeyKind)
	}
	if kind == "" {
		problem = config.ConnectorsConfigRequiredKeyMissing
	}
	in.Extra = append(in.Extra, ConnectorsField{Key: key, Value: value})
	return connectorsInvalid("slack-removed-key", problem, at, ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in}}, ConnectorsPlantSourcePath)
}

// AllConnectorsInvalidSlackReaderFixtures covers each Reader parsing edge.
func AllConnectorsInvalidSlackReaderFixtures() []ConnectorsFixture {
	var out []ConnectorsFixture
	for _, c := range []string{"missing", "null", "empty", "scalar", "entry-type", "entry-null", "malformed", "admin", "duplicate", "shared", "shared-disabled", "shared-invalid", "mixed"} {
		out = append(out, ConnectorsInvalidSlackReaders(c))
	}
	for _, key := range []string{connectorsKeyChannels, connectorsKeyTokenKey, connectorsKeyDMInclude, connectorsKeyDMBotsAdd, connectorsKeyDMBotsOnly} {
		out = append(out, ConnectorsInvalidSlackRemovedKey(key, "[]", config.ConnectorKindSlack))
	}
	return out
}

// ConnectorsInvalidSlackHorizonMalformed has a thread_horizon that is
// not a Go duration.
func ConnectorsInvalidSlackHorizonMalformed() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.ThreadHorizon = ConnectorsPlantMalformedDuration
	return connectorsSlackInvalid("slack-horizon-malformed", config.ConnectorsConfigMalformedDuration,
		connectorsEntryKey(0, connectorsKeyThreadHorizon), in, ConnectorsPlantMalformedDuration)
}

// ConnectorsInvalidSlackRereadNonPositive has a negative
// thread_reread_window.
func ConnectorsInvalidSlackRereadNonPositive() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.ThreadRereadWindow = ConnectorsPlantNonPositiveDuration
	return connectorsSlackInvalid("slack-reread-non-positive", config.ConnectorsConfigNonPositiveDuration,
		connectorsEntryKey(0, connectorsKeyThreadRereadWindow), in, ConnectorsPlantNonPositiveDuration)
}

// ConnectorsInvalidSlackRereadOverHorizon has a thread_reread_window
// longer than its thread_horizon; the problem is reported at D's line.
func ConnectorsInvalidSlackRereadOverHorizon() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.ThreadHorizon = ConnectorsPlantSlackHorizon
	in.ThreadRereadWindow = ConnectorsPlantSlackRereadOverHorizon
	return connectorsSlackInvalid("slack-reread-over-horizon", config.ConnectorsConfigRereadWindowOverHorizon,
		connectorsEntryKey(0, connectorsKeyThreadRereadWindow), in, ConnectorsPlantSlackHorizon, ConnectorsPlantSlackRereadOverHorizon)
}

// ConnectorsInvalidSlackRescanWindowMalformed has a rescan_window that
// is not a Go duration.
func ConnectorsInvalidSlackRescanWindowMalformed() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.RescanWindow = ConnectorsPlantMalformedDuration
	return connectorsSlackInvalid("slack-rescan-window-malformed", config.ConnectorsConfigMalformedDuration,
		connectorsEntryKey(0, connectorsKeyRescanWindow), in, ConnectorsPlantMalformedDuration)
}

// ConnectorsInvalidSlackRescanPeriodZero has a zero rescan_period.
func ConnectorsInvalidSlackRescanPeriodZero() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.RescanPeriod = ConnectorsPlantZeroDuration
	return connectorsSlackInvalid("slack-rescan-period-zero", config.ConnectorsConfigNonPositiveDuration,
		connectorsEntryKey(0, connectorsKeyRescanPeriod), in, ConnectorsPlantZeroDuration)
}

// ConnectorsInvalidSlackRescanPeriodNegative has a negative
// rescan_period.
func ConnectorsInvalidSlackRescanPeriodNegative() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.RescanPeriod = ConnectorsPlantNonPositiveDuration
	return connectorsSlackInvalid("slack-rescan-period-negative", config.ConnectorsConfigNonPositiveDuration,
		connectorsEntryKey(0, connectorsKeyRescanPeriod), in, ConnectorsPlantNonPositiveDuration)
}

// ConnectorsInvalidJSONLRescanKey has rescan_window on a jsonl entry,
// where it is an unknown key, reported at the entry.
func ConnectorsInvalidJSONLRescanKey() ConnectorsFixture {
	in := ConnectorsInstanceSpec{
		Name:  ConnectorsInstanceWork,
		Kind:  config.ConnectorKindJSONL,
		Path:  ConnectorsPlantSourcePath,
		Extra: []ConnectorsField{{Key: connectorsKeyRescanWindow, Value: strconv.Quote(ConnectorsPlantSlackRescanValue)}},
	}
	return connectorsInvalid("jsonl-rescan-key", config.ConnectorsConfigUnknownKey, connectorsEntryKey(0, ""),
		ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in}}, ConnectorsPlantSourcePath, ConnectorsPlantSlackRescanValue)
}

// AllConnectorsInvalidSlackRescanFixtures returns every rescan-key
// invalid variant, one per validation class.
func AllConnectorsInvalidSlackRescanFixtures() []ConnectorsFixture {
	return []ConnectorsFixture{
		ConnectorsInvalidSlackRescanWindowMalformed(),
		ConnectorsInvalidSlackRescanPeriodZero(),
		ConnectorsInvalidSlackRescanPeriodNegative(),
		ConnectorsInvalidJSONLRescanKey(),
	}
}
