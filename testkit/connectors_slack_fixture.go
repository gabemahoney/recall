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
// option (its DM keys, its rescan keys) rather than a new builder, and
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
// Each plants the allowlisted channel IDs too, so a "never echoed"
// check covers them. All of them are in AllConnectorsInvalidFixtures.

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
	// Extra are further raw lines of the entry, after the others: the
	// seam for keys a later Epic adds (DM lists, rescan settings) and
	// for unknown-key cases.
	Extra []ConnectorsField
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
		quoted := make([]string, len(s.Channels))
		for i, c := range s.Channels {
			quoted[i] = strconv.Quote(c)
		}
		in.Extra = append(in.Extra, ConnectorsField{Key: connectorsKeyChannels, Value: "[" + strings.Join(quoted, ", ") + "]"})
	}
	add := func(key, value string) {
		if value != "" {
			in.Extra = append(in.Extra, ConnectorsField{Key: key, Value: strconv.Quote(value)})
		}
	}
	add(connectorsKeyTokenKey, s.TokenKey)
	add(connectorsKeyThreadHorizon, s.ThreadHorizon)
	add(connectorsKeyThreadRereadWindow, s.ThreadRereadWindow)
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
// to it), changed by opts.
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
