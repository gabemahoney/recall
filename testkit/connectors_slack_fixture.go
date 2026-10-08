package testkit

// The Slack-kind connectors.yaml fixtures (SR-3.2 slack keys, SR-18.2):
// a valid slack instance built from options, and one invalid variant
// per slack-key rule. Rendering, ConnectorsFixture and the generic
// variants are in connectors_fixture.go; constants are in
// connectors_constants.go.
//
// The valid instance is ConnectorsInstanceWork, kind slack, allowlisting
// the fake Slack Web API's public and private channels
// (fakeslack.ChannelPublic, fakeslack.ChannelPrivate) and reading its
// token from SecretsTokenKey, with every other key at its default.
// SlackInstanceOption values change it additively: a later Epic adds an
// option (its DM keys, its rescan keys: SlackRescanWindow,
// SlackRescanPeriod and SlackRescan) rather than a new builder, and
// SlackExtra renders any further raw key.
//
// The invalid variants each break one rule and record the problem kind
// and schema key config reports:
//
//   - ConnectorsInvalidSlackTokenKeyMissing: no token_key
//     (config.ConnectorsConfigRequiredKeyMissing). It replaces Epic 10's
//     slack-kind variant, whose entry also had no token_key but pinned
//     `kind: slack` as an unknown kind;
//   - ConnectorsInvalidSlackChannelID: a channels entry with a ':'
//     (config.ConnectorsConfigMalformedChannelID);
//   - ConnectorsInvalidSlackTokenKeyMalformed: a token_key outside the
//     secrets-file key grammar (config.ConnectorsConfigMalformedTokenKey);
//   - ConnectorsInvalidSlackTokenKeyAdmin: token_key equal to
//     config.AdminSecretKey (config.ConnectorsConfigTokenKeyIsAdminKey);
//   - ConnectorsInvalidSlackHorizonMalformed: a thread_horizon that is
//     not a Go duration (config.ConnectorsConfigMalformedDuration);
//   - ConnectorsInvalidSlackRereadNonPositive: a negative
//     thread_reread_window (config.ConnectorsConfigNonPositiveDuration);
//   - ConnectorsInvalidSlackRereadOverHorizon: thread_reread_window
//     longer than thread_horizon
//     (config.ConnectorsConfigRereadWindowOverHorizon).
//
// The DM keys (dm_include, dm_bots_add, dm_bots_only) have one invalid
// variant per validation class, all listed by
// AllConnectorsInvalidSlackDMFixtures:
//
//   - ConnectorsInvalidSlackDMBotsAddUserID: a dm_bots_add entry with a
//     ':' (config.ConnectorsConfigMalformedUserID);
//   - ConnectorsInvalidSlackDMBotsOnlyUserID: the same in dm_bots_only;
//   - ConnectorsInvalidSlackDMIncludeNotBool: a dm_include that is not
//     a boolean (config.ConnectorsConfigWrongType);
//   - ConnectorsInvalidSlackDMBotsNotList: a dm_bots_only that is a
//     scalar, not a list (config.ConnectorsConfigWrongType);
//   - ConnectorsInvalidSlackDMBotsEntryNotString: a dm_bots_add entry
//     that is a list, not a string (config.ConnectorsConfigWrongType);
//   - ConnectorsInvalidSlackDMBotsOnlyNull: dm_bots_only present with
//     no value (config.ConnectorsConfigEmptyValue): null is read
//     neither as unset nor as the empty list;
//   - ConnectorsInvalidJSONLDMKey: a DM key on a jsonl entry
//     (config.ConnectorsConfigUnknownKey).
//
// The rescan keys (rescan_window, rescan_period) have one invalid
// variant per validation class, all listed by
// AllConnectorsInvalidSlackRescanFixtures:
//
//   - ConnectorsInvalidSlackRescanWindowMalformed: a rescan_window that
//     is not a Go duration (config.ConnectorsConfigMalformedDuration);
//   - ConnectorsInvalidSlackRescanPeriodZero: a zero rescan_period
//     (config.ConnectorsConfigNonPositiveDuration);
//   - ConnectorsInvalidSlackRescanPeriodNegative: a negative
//     rescan_period (config.ConnectorsConfigNonPositiveDuration);
//   - ConnectorsInvalidJSONLRescanKey: rescan_window on a jsonl entry
//     (config.ConnectorsConfigUnknownKey).
//
// Each plants the allowlisted channel IDs too, so a "never echoed"
// check covers them. The Slack-key variants, and of the DM variants
// only ConnectorsInvalidSlackDMBotsAddUserID (the one variant of its
// kind), are in AllConnectorsInvalidFixtures.

import (
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// Slack-kind key names, as the builders write them.
const (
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

// ConnectorsSlackChannels returns the default allowlist of the Slack
// variants: the fake's public and private channels, in that order.
func ConnectorsSlackChannels() []string {
	return []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate}
}

// SlackInstanceSpec is one slack entry to render. Empty fields are
// omitted, so a spec can leave out any key.
type SlackInstanceSpec struct {
	// Name is the instance name.
	Name string
	// Disabled renders enabled: false.
	Disabled bool
	// Channels are rendered as a list; nil omits the key, and
	// EmptyChannels renders `channels: []`.
	Channels      []string
	EmptyChannels bool
	// TokenKey is token_key, verbatim.
	TokenKey string
	// ThreadHorizon and ThreadRereadWindow are rendered verbatim (Go
	// duration strings, or a planted malformed value).
	ThreadHorizon      string
	ThreadRereadWindow string
	// RescanWindow and RescanPeriod are rescan_window and rescan_period,
	// rendered verbatim like the thread windows.
	RescanWindow string
	RescanPeriod string
	// DMInclude renders dm_include when non-nil.
	DMInclude *bool
	// DMBotsAdd and DMBotsOnly are rendered as lists: nil omits the
	// key, and an empty, non-nil list renders `[]` (for dm_bots_only:
	// set, admitting no bot).
	DMBotsAdd  []string
	DMBotsOnly []string
	// Extra are further raw lines of the entry, after the others: the
	// seam for keys a later Epic adds and for unknown-key and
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
	switch {
	case s.EmptyChannels:
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyChannels, Value: "[]"})
	case s.Channels != nil:
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyChannels, Value: connectorsYAMLList(s.Channels)})
	}
	add := func(key, value string) {
		if value != "" {
			in.Extra = append(in.Extra, ConnectorsField{Key: key, Value: strconv.Quote(value)})
		}
	}
	add(connectorsKeyTokenKey, s.TokenKey)
	add(connectorsKeyThreadHorizon, s.ThreadHorizon)
	add(connectorsKeyThreadRereadWindow, s.ThreadRereadWindow)
	add(connectorsKeyRescanWindow, s.RescanWindow)
	add(connectorsKeyRescanPeriod, s.RescanPeriod)
	if s.DMInclude != nil {
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyDMInclude, Value: strconv.FormatBool(*s.DMInclude)})
	}
	if s.DMBotsAdd != nil {
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyDMBotsAdd, Value: connectorsYAMLList(s.DMBotsAdd)})
	}
	if s.DMBotsOnly != nil {
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyDMBotsOnly, Value: connectorsYAMLList(s.DMBotsOnly)})
	}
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

// SlackChannels sets the allowlist (none given: `channels: []`, an
// empty allowlist).
func SlackChannels(ids ...string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) {
		b.spec.Channels = append([]string(nil), ids...)
		b.spec.EmptyChannels = len(ids) == 0
	}
}

// SlackTokenKey sets token_key.
func SlackTokenKey(key string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.TokenKey = key }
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

// SlackDMInclude sets dm_include. Without this option the key is
// absent (default true).
func SlackDMInclude(include bool) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.DMInclude = &include }
}

// SlackDMBotsAdd sets dm_bots_add to ids (native user IDs the caller
// passes in, for example the fake's constants); none given renders
// `dm_bots_add: []`. Without this option the key is absent.
func SlackDMBotsAdd(ids ...string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.DMBotsAdd = append([]string{}, ids...) }
}

// SlackDMBotsOnly sets dm_bots_only to ids; none given renders
// `dm_bots_only: []`, which is set and admits no bot. Without this
// option the key is absent (unset: no restriction).
func SlackDMBotsOnly(ids ...string) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.DMBotsOnly = append([]string{}, ids...) }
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
// slack keys: the additive seam for keys a later Epic adds before it
// has its own option, and for unknown-key cases.
func SlackExtra(fields ...ConnectorsField) SlackInstanceOption {
	return func(b *connectorsSlackBuild) { b.spec.Extra = append(b.spec.Extra, fields...) }
}

// ConnectorsSlack is one enabled slack instance, ConnectorsInstanceWork,
// allowlisting ConnectorsSlackChannels and reading SecretsTokenKey,
// with every other key at its default (thread_horizon 30 days, D equal
// to it, rescan_window 7 days, rescan_period 15 minutes), changed by
// opts.
func ConnectorsSlack(opts ...SlackInstanceOption) ConnectorsFixture {
	b := connectorsSlackBuild{spec: SlackInstanceSpec{
		Name:     ConnectorsInstanceWork,
		Channels: ConnectorsSlackChannels(),
		TokenKey: SecretsTokenKey,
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

// connectorsSlackPlantedEntry is a valid slack entry under name with
// the default allowlist and token key, to be broken by the caller.
func connectorsSlackPlantedEntry(name string) SlackInstanceSpec {
	return SlackInstanceSpec{Name: name, Channels: ConnectorsSlackChannels(), TokenKey: SecretsTokenKey}
}

// connectorsSlackInvalid renders an invalid slack variant; the
// allowlisted channel IDs are planted with the given values.
func connectorsSlackInvalid(name string, problem config.ConnectorsConfigProblem, key string, in SlackInstanceSpec, planted ...string) ConnectorsFixture {
	planted = append(planted, ConnectorsSlackChannels()...)
	return connectorsInvalid(name, problem, key, ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in.Entry()}}, planted...)
}

// ConnectorsInvalidSlackTokenKeyMissing has a slack entry with no
// token_key; the problem is reported at the entry's first line.
func ConnectorsInvalidSlackTokenKeyMissing() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsPlantSlackNoTokenName)
	in.TokenKey = ""
	return connectorsSlackInvalid("slack-token-key-missing", config.ConnectorsConfigRequiredKeyMissing,
		connectorsEntryKey(0, connectorsKeyTokenKey), in, ConnectorsPlantSlackNoTokenName)
}

// ConnectorsInvalidSlackChannelID has a slack allowlist whose second
// entry holds a ':'.
func ConnectorsInvalidSlackChannelID() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.Channels = []string{fakeslack.ChannelPublic, ConnectorsPlantSlackChannelID}
	return connectorsSlackInvalid("slack-channel-id", config.ConnectorsConfigMalformedChannelID,
		connectorsEntryKey(0, connectorsKeyChannels+"[1]"), in, ConnectorsPlantSlackChannelID)
}

// ConnectorsInvalidSlackTokenKeyMalformed has a token_key outside the
// secrets-file key grammar.
func ConnectorsInvalidSlackTokenKeyMalformed() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.TokenKey = ConnectorsPlantSlackTokenKey
	return connectorsSlackInvalid("slack-token-key-malformed", config.ConnectorsConfigMalformedTokenKey,
		connectorsEntryKey(0, connectorsKeyTokenKey), in, ConnectorsPlantSlackTokenKey)
}

// ConnectorsInvalidSlackTokenKeyAdmin has token_key equal to the admin
// secret's key; being that name, it is not distinctive, so only the
// channel IDs are planted.
func ConnectorsInvalidSlackTokenKeyAdmin() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.TokenKey = config.AdminSecretKey
	return connectorsSlackInvalid("slack-token-key-admin", config.ConnectorsConfigTokenKeyIsAdminKey,
		connectorsEntryKey(0, connectorsKeyTokenKey), in)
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

// ConnectorsInvalidSlackDMBotsAddUserID has a dm_bots_add whose second
// entry holds a ':'.
func ConnectorsInvalidSlackDMBotsAddUserID() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.DMBotsAdd = []string{fakeslack.UserBot, ConnectorsPlantSlackUserID}
	return connectorsSlackInvalid("slack-dm-bots-add-user-id", config.ConnectorsConfigMalformedUserID,
		connectorsEntryKey(0, connectorsKeyDMBotsAdd+"[1]"), in, ConnectorsPlantSlackUserID)
}

// ConnectorsInvalidSlackDMBotsOnlyUserID has a dm_bots_only whose only
// entry holds a ':'.
func ConnectorsInvalidSlackDMBotsOnlyUserID() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.DMBotsOnly = []string{ConnectorsPlantSlackUserID}
	return connectorsSlackInvalid("slack-dm-bots-only-user-id", config.ConnectorsConfigMalformedUserID,
		connectorsEntryKey(0, connectorsKeyDMBotsOnly+"[0]"), in, ConnectorsPlantSlackUserID)
}

// ConnectorsInvalidSlackDMIncludeNotBool has a dm_include that is not a
// boolean.
func ConnectorsInvalidSlackDMIncludeNotBool() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: connectorsKeyDMInclude, Value: strconv.Quote(ConnectorsPlantNotBool)}}
	return connectorsSlackInvalid("slack-dm-include-not-bool", config.ConnectorsConfigWrongType,
		connectorsEntryKey(0, connectorsKeyDMInclude), in, ConnectorsPlantNotBool)
}

// ConnectorsInvalidSlackDMBotsNotList has a dm_bots_only that is one
// string, not a list.
func ConnectorsInvalidSlackDMBotsNotList() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: connectorsKeyDMBotsOnly, Value: strconv.Quote(ConnectorsPlantSlackUserScalar)}}
	return connectorsSlackInvalid("slack-dm-bots-not-list", config.ConnectorsConfigWrongType,
		connectorsEntryKey(0, connectorsKeyDMBotsOnly), in, ConnectorsPlantSlackUserScalar)
}

// ConnectorsInvalidSlackDMBotsEntryNotString has a dm_bots_add whose
// only entry is a nested list, not a string.
func ConnectorsInvalidSlackDMBotsEntryNotString() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: connectorsKeyDMBotsAdd, Value: "[" + connectorsYAMLList([]string{ConnectorsPlantSlackUserScalar}) + "]"}}
	return connectorsSlackInvalid("slack-dm-bots-entry-not-string", config.ConnectorsConfigWrongType,
		connectorsEntryKey(0, connectorsKeyDMBotsAdd+"[0]"), in, ConnectorsPlantSlackUserScalar)
}

// ConnectorsInvalidSlackDMBotsOnlyNull has dm_bots_only present with
// no value: an empty value, reported at the key.
func ConnectorsInvalidSlackDMBotsOnlyNull() ConnectorsFixture {
	in := connectorsSlackPlantedEntry(ConnectorsInstanceWork)
	in.Extra = []ConnectorsField{{Key: connectorsKeyDMBotsOnly}}
	return connectorsSlackInvalid("slack-dm-bots-only-null", config.ConnectorsConfigEmptyValue,
		connectorsEntryKey(0, connectorsKeyDMBotsOnly), in)
}

// ConnectorsInvalidJSONLDMKey has dm_bots_add on a jsonl entry, where
// it is an unknown key, reported at the entry.
func ConnectorsInvalidJSONLDMKey() ConnectorsFixture {
	in := ConnectorsInstanceSpec{
		Name:  ConnectorsInstanceWork,
		Kind:  config.ConnectorKindJSONL,
		Path:  ConnectorsPlantSourcePath,
		Extra: []ConnectorsField{{Key: connectorsKeyDMBotsAdd, Value: connectorsYAMLList([]string{ConnectorsPlantSlackUserScalar})}},
	}
	return connectorsInvalid("jsonl-dm-key", config.ConnectorsConfigUnknownKey, connectorsEntryKey(0, ""),
		ConnectorsSpec{Instances: []ConnectorsInstanceSpec{in}}, ConnectorsPlantSourcePath, ConnectorsPlantSlackUserScalar)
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

// AllConnectorsInvalidSlackDMFixtures returns every DM-key invalid
// variant, one per validation class.
func AllConnectorsInvalidSlackDMFixtures() []ConnectorsFixture {
	return []ConnectorsFixture{
		ConnectorsInvalidSlackDMBotsAddUserID(),
		ConnectorsInvalidSlackDMBotsOnlyUserID(),
		ConnectorsInvalidSlackDMIncludeNotBool(),
		ConnectorsInvalidSlackDMBotsNotList(),
		ConnectorsInvalidSlackDMBotsEntryNotString(),
		ConnectorsInvalidSlackDMBotsOnlyNull(),
		ConnectorsInvalidJSONLDMKey(),
	}
}
