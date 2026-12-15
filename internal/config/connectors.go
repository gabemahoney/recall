package config

// connectors.yaml: the connector instances and their cycle settings.
//
// # Location
//
// The file lives at the state-directory root, beside model_config.yaml.
// ConnectorsConfigPath is the one place its path is spelled; loaders,
// error text, testkit and docs all go through it.
//
// # Schema
//
//	instances              list of instance entries; default none
//	  - name               required; the instance name (checked by
//	                       internal/ident): 1-32 of [a-z0-9_-], never the
//	                       reserved name; unique among the entries
//	    kind               required; jsonl or slack (any other kind is
//	                       unknown)
//	    enabled            boolean; default true
//	    path               jsonl only, required: absolute path of the JSONL
//	                       source file. A path that does not exist is not a
//	                       config problem; at run time it is the instance's
//	                       source_unavailable error
//	    channels           slack only: the channel allowlist, a list of
//	                       native conversation IDs, each valid under
//	                       ident.ValidateComposableNative (the one native-ID
//	                       rule; no ':', so channelID:ts stays unambiguous).
//	                       A set: a repeated ID counts once, in first-seen
//	                       order. Absent, null or [] is an empty allowlist,
//	                       which is valid: the instance reads no channel,
//	                       though with dm_include on it can still read the
//	                       token owner's 1:1 DMs with dm_bots_add bots
//	    dm_include         slack only: boolean; default true. Whether the
//	                       token owner's 1:1 DMs with bots are included at
//	                       all
//	    dm_bots_add        slack only: an optional list of native user IDs,
//	                       each valid under ident.ValidateComposableNative:
//	                       bots whose DM qualifies whatever their channel
//	                       membership. A set, like channels
//	    dm_bots_only       slack only: an optional list of native user IDs,
//	                       as dm_bots_add: when set, only these bots' DMs
//	                       can be included. [] is set and admits no bot.
//	                       For both lists, absent is told apart from [],
//	                       and a present key with no value (null) is an
//	                       empty_value problem, never read as either.
//	                       Lists given with dm_include: false are valid and
//	                       have no effect
//	    token_key          slack only, required: the secrets-file key holding
//	                       the instance's user token. A valid secrets-file key
//	                       name (ValidSecretsKey) that is not the admin key
//	                       (AdminSecretKey)
//	    thread_horizon     slack only: positive duration; default
//	                       DefaultSlackThreadHorizon (30 days)
//	    thread_reread_window
//	                       slack only: D, positive duration no longer than
//	                       the effective thread_horizon; default equal to
//	                       the effective thread_horizon
//	    rescan_window      slack only: positive duration; default
//	                       DefaultSlackRescanWindow (7 days): how far back
//	                       the trailing rescan re-reads
//	    rescan_period      slack only: positive duration; default
//	                       DefaultSlackRescanPeriod (15 minutes): how often
//	                       the trailing rescan runs. Neither rescan key is
//	                       bounded by another key
//	cycle_interval         duration, at least MinConnectorCycleInterval;
//	                       default DefaultConnectorCycleInterval. It must
//	                       also be less than visibility.yaml's effective
//	                       membership_max_age: that cross-file rule needs
//	                       both files, so CheckConfigPair applies it, not
//	                       this loader
//	backfill_budget        positive duration less than the effective
//	                       cycle_interval; default DefaultBackfillBudget of
//	                       the effective cycle_interval (half of it)
//	poster_refresh_period  positive duration; default
//	                       DefaultPosterRefreshPeriod
//
// Durations are Go duration strings (time.ParseDuration). An empty file
// (or one holding only comments or null) is valid: no instances, every
// default. `instances:` with no value is also no instances. An absent
// file is told apart from an empty one by ConnectorsConfig.Present.
//
// # Decoding
//
// The file is parsed into a yaml.Node tree and walked; decoding is
// strict. Unknown keys at any level, duplicate keys, a second document,
// a value of the wrong shape, and every rule above are problems, each of
// its own kind (connectorsrefusal.go). Problems are classified, never
// described: the error names the file, the kind, the schema key and the
// line, and never a value from the file. The kind-specific keys of an
// entry whose kind is missing or unknown are not judged: that entry is
// already invalid, and its kind is the problem to report.
//
// # Name permanence
//
// LoadConnectorsConfig also takes the names of the instances that hold
// instance data in the database (the caller probes it read-only through
// core.InstanceDataStateDir; this package imports no store). A missing
// file while that set is non-empty, or a valid file without an entry
// for a member, is invalid, and the error tells the operator to set
// enabled: false instead of removing or renaming the instance.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"gopkg.in/yaml.v3"
)

// ConnectorsConfigFileName is the connectors config's file name at the
// state-directory root.
const ConnectorsConfigFileName = "connectors.yaml"

// ConnectorsConfigPath returns the path of connectors.yaml for a
// resolved state directory. It is the one spelling of that path. Pure:
// no environment, no filesystem.
func ConnectorsConfigPath(stateDir string) string {
	return filepath.Join(stateDir, ConnectorsConfigFileName)
}

// ConnectorKindJSONL is the JSONL connector's kind.
const ConnectorKindJSONL = "jsonl"

// ConnectorKindSlack is the Slack connector's kind.
const ConnectorKindSlack = "slack"

// DefaultSlackThreadHorizon is the default thread_horizon of a slack
// instance. The default thread_reread_window is the effective
// horizon.
const DefaultSlackThreadHorizon = 30 * 24 * time.Hour

// Default trailing-rescan settings of a slack instance.
const (
	// DefaultSlackRescanWindow is the default rescan_window: how far back
	// from now the trailing rescan re-reads.
	DefaultSlackRescanWindow = 7 * 24 * time.Hour

	// DefaultSlackRescanPeriod is the default rescan_period: how often
	// the trailing rescan runs.
	DefaultSlackRescanPeriod = 15 * time.Minute
)

// Connector cycle defaults and bounds.
const (
	// DefaultConnectorCycleInterval is the default cycle_interval.
	DefaultConnectorCycleInterval = 2 * time.Minute

	// MinConnectorCycleInterval is the smallest valid cycle_interval.
	MinConnectorCycleInterval = time.Second

	// DefaultPosterRefreshPeriod is the default poster_refresh_period.
	DefaultPosterRefreshPeriod = 30 * time.Minute
)

// DefaultBackfillBudget returns the default backfill_budget for an
// effective cycle interval: half of it.
func DefaultBackfillBudget(cycleInterval time.Duration) time.Duration {
	return cycleInterval / 2
}

// ConnectorsConfig is a loaded connectors.yaml with every default
// filled in.
type ConnectorsConfig struct {
	// File is the file's path (ConnectorsConfigPath).
	File string

	// Present reports whether the file exists. An absent file yields
	// no instances and every default.
	Present bool

	// Instances are the entries, in file order.
	Instances []ConnectorInstanceConfig

	// CycleInterval is cycle_interval.
	CycleInterval time.Duration

	// BackfillBudget is backfill_budget; always positive and less than
	// CycleInterval.
	BackfillBudget time.Duration

	// PosterRefreshPeriod is poster_refresh_period.
	PosterRefreshPeriod time.Duration

	// cycleIntervalLine is the 1-based line of cycle_interval's value,
	// or 0 when the key is unset; CheckConfigPair reports it.
	cycleIntervalLine int
}

// ConnectorInstanceConfig is one instance entry.
type ConnectorInstanceConfig struct {
	// Name is the instance name, validated by ident.ValidateInstanceName.
	Name string

	// Kind is the connector kind (ConnectorKindJSONL).
	Kind string

	// Enabled is enabled (default true). A disabled instance is still
	// configured: it counts for the deployment mode and name
	// permanence, but serve runs no cycle for it.
	Enabled bool

	// Path is the jsonl source file: absolute and cleaned.
	Path string

	// Slack is the slack kind's settings: never nil for a slack
	// instance, nil for every other kind. A pointer, so the entry stays
	// comparable with ==.
	Slack *SlackInstanceConfig
}

// SlackInstanceConfig is a slack instance's kind-specific settings,
// with every default filled in.
type SlackInstanceConfig struct {
	// Channels is the channel allowlist: native conversation IDs, each
	// valid under ident.ValidateComposableNative, without repeats, in
	// first-seen order. Never nil for a slack instance; empty means the
	// instance reads no channel, though with DMInclude on it can still
	// read the token owner's 1:1 DMs with DMBotsAdd bots.
	Channels []string

	// TokenKey is the secrets-file key holding the instance's user
	// token: a valid key name (ValidSecretsKey), never AdminSecretKey.
	// Only the key is configured here; the token is read from the
	// secrets file at run time.
	TokenKey string

	// ThreadHorizon is thread_horizon: replies to a thread whose parent
	// is older than this are not tracked after backfill.
	ThreadHorizon time.Duration

	// ThreadRereadWindow is thread_reread_window (D): the newest part of
	// the horizon re-read every cycle. Positive and never longer than
	// ThreadHorizon.
	ThreadRereadWindow time.Duration

	// RescanWindow is rescan_window: the trailing rescan re-reads the
	// messages and thread replies posted within this long of now, so
	// their edits and deletes are picked up. Always positive.
	RescanWindow time.Duration

	// RescanPeriod is rescan_period: how often the trailing rescan runs.
	// Always positive.
	RescanPeriod time.Duration

	// DMInclude is dm_include (default true): whether the token owner's
	// 1:1 DMs with bots are included at all. When false, the
	// DM lists have no effect.
	DMInclude bool

	// DMBotsAdd is dm_bots_add: native user IDs, each valid under
	// ident.ValidateComposableNative, without repeats, in first-seen
	// order, of bots whose DM meets the membership condition whatever
	// their channel membership. Nil when the key is
	// absent; non-nil (possibly empty) when it is present. An empty list
	// adds no one, like an absent one.
	DMBotsAdd []string

	// DMBotsOnly is dm_bots_only: native user IDs, as DMBotsAdd. Nil
	// when the key is absent (unset: no restriction). Non-nil when it is
	// present, and then only these bots' DMs can be included: an empty,
	// non-nil list is set and admits no bot.
	DMBotsOnly []string
}

// CredentialNames returns the configured credential names in configuration
// order. A kind without credentials returns none. Names are secrets-file
// keys, never credential values.
func (c ConnectorInstanceConfig) CredentialNames() []string {
	if c.Slack == nil {
		return nil
	}
	return []string{c.Slack.TokenKey}
}

// ThreadWindows returns the instance's thread-reply horizon and its
// per-cycle thread re-read window (D), with ok true, for a kind that
// tracks thread replies within a horizon; ok is false (and both zero)
// for any other kind. It is the kind-neutral accessor status reads.
func (c ConnectorInstanceConfig) ThreadWindows() (horizon, reread time.Duration, ok bool) {
	if c.Slack == nil {
		return 0, 0, false
	}
	return c.Slack.ThreadHorizon, c.Slack.ThreadRereadWindow, true
}

// RescanWindows returns the instance's trailing-rescan window and
// period, with ok true, for a kind that runs a trailing rescan; ok is
// false (and both zero) for any other kind. It is the kind-neutral
// accessor status reads.
func (c ConnectorInstanceConfig) RescanWindows() (window, period time.Duration, ok bool) {
	if c.Slack == nil {
		return 0, 0, false
	}
	return c.Slack.RescanWindow, c.Slack.RescanPeriod, true
}

// Configured reports whether any instance is configured, enabled or
// not.
func (c ConnectorsConfig) Configured() bool { return len(c.Instances) > 0 }

// Enabled returns the enabled instances, in file order.
func (c ConnectorsConfig) Enabled() []ConnectorInstanceConfig {
	out := make([]ConnectorInstanceConfig, 0, len(c.Instances))
	for _, in := range c.Instances {
		if in.Enabled {
			out = append(out, in)
		}
	}
	return out
}

// Names returns every configured instance name, sorted.
func (c ConnectorsConfig) Names() []string {
	out := make([]string, 0, len(c.Instances))
	for _, in := range c.Instances {
		out = append(out, in.Name)
	}
	sort.Strings(out)
	return out
}

// defaultConnectorsConfig is the configuration of an absent or empty
// file at path.
func defaultConnectorsConfig(path string) ConnectorsConfig {
	return ConnectorsConfig{
		File:                path,
		Instances:           []ConnectorInstanceConfig{},
		CycleInterval:       DefaultConnectorCycleInterval,
		BackfillBudget:      DefaultBackfillBudget(DefaultConnectorCycleInterval),
		PosterRefreshPeriod: DefaultPosterRefreshPeriod,
	}
}

// LoadConnectorsConfig is the one connectors.yaml loader: it reads the
// file of stateDir (ReadConnectorsConfig) and applies the
// name-permanence check against instanceData, the names of the
// instances holding instance data (CheckConnectorNamePermanence).
// Every problem is a *ConnectorsConfigError.
func LoadConnectorsConfig(stateDir string, instanceData []string) (ConnectorsConfig, error) {
	cfg, err := ReadConnectorsConfig(stateDir)
	if err != nil {
		return ConnectorsConfig{}, err
	}
	if err := CheckConnectorNamePermanence(cfg, instanceData); err != nil {
		return ConnectorsConfig{}, err
	}
	return cfg, nil
}

// ReadConnectorsConfig reads and parses the connectors.yaml of
// stateDir, without the name-permanence check. An absent file is not an
// error: it yields Present false, no instances and every default. Every
// problem with a present file is a *ConnectorsConfigError.
func ReadConnectorsConfig(stateDir string) (ConnectorsConfig, error) {
	path := ConnectorsConfigPath(stateDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return defaultConnectorsConfig(path), nil
		}
		return ConnectorsConfig{}, &ConnectorsConfigError{Path: path, Problem: ConnectorsConfigFileUnreadable}
	}
	return ParseConnectorsConfig(path, data)
}

// ParseConnectorsConfig parses connectors.yaml content. path names the
// file in the result and in errors; it is never read. The result has
// Present true. Every problem is a *ConnectorsConfigError.
func ParseConnectorsConfig(path string, data []byte) (ConnectorsConfig, error) {
	refuse := func(f connectorsFinding) (ConnectorsConfig, error) {
		return ConnectorsConfig{}, &ConnectorsConfigError{Path: path, Problem: f.problem, Key: f.key, Line: f.line}
	}

	root, line, ok := decodeConfigDocument(data)
	if !ok {
		return refuse(connectorsFinding{problem: ConnectorsConfigUnparsable, line: line})
	}
	cfg := defaultConnectorsConfig(path)
	cfg.Present = true

	p := &connectorsParse{}
	if root != nil {
		if root.Kind != yaml.MappingNode {
			return refuse(connectorsFinding{problem: ConnectorsConfigWrongType, line: root.Line})
		}
		p.walkRoot(root)
	}
	if f, found := firstConnectorsFinding(p.found); found {
		return refuse(f)
	}

	cfg.Instances = append(cfg.Instances, p.instances...)
	if p.cycle.set {
		cfg.CycleInterval = p.cycle.value
		cfg.cycleIntervalLine = p.cycle.line
	}
	cfg.BackfillBudget = DefaultBackfillBudget(cfg.CycleInterval)
	if p.budget.set {
		cfg.BackfillBudget = p.budget.value
	}
	if p.refresh.set {
		cfg.PosterRefreshPeriod = p.refresh.value
	}

	// Cross-value rules, checked only on an otherwise valid file, in
	// rank order. With a valid cycle the default budget (half of it) is
	// always positive and below it, so only an explicit budget fails.
	// The bound against membership_max_age is the cross-file rule
	// (CheckConfigPair), not a rule of this file.
	switch {
	case cfg.CycleInterval < MinConnectorCycleInterval:
		return refuse(connectorsFinding{problem: ConnectorsConfigCycleBelowMinimum, key: connKeyCycleInterval, line: p.cycle.line})
	case cfg.BackfillBudget >= cfg.CycleInterval:
		return refuse(connectorsFinding{problem: ConnectorsConfigBudgetNotBelowCycle, key: connKeyBackfillBudget, line: p.budget.line})
	}
	// Per-entry cross-value rule: D never longer than the horizon. With
	// no finding from the walk every entry was decoded, so an entry's
	// index in cfg.Instances is its index in the file. A default D
	// equals the horizon and never fails.
	for i, in := range cfg.Instances {
		if in.Kind == ConnectorKindSlack && in.Slack.ThreadRereadWindow > in.Slack.ThreadHorizon {
			return refuse(connectorsFinding{
				problem: ConnectorsConfigRereadWindowOverHorizon,
				key:     fmt.Sprintf("%s[%d].%s", connKeyInstances, i, connKeyThreadRereadWindow),
				line:    p.rereadLines[i],
			})
		}
	}
	return cfg, nil
}

// CheckConnectorNamePermanence applies the name-permanence rule
// to a loaded configuration: instanceData holds the names of the
// instances with instance data in the database (any order; duplicates
// allowed). It is invalid for the file to be absent while instanceData
// is non-empty (ConnectorsConfigMissingWithInstanceData), or to have no
// entry, enabled or not, for a member (ConnectorsConfigInstanceOmitted).
// The error names the first (bytewise) such instance; that name comes
// from the database, not the file.
func CheckConnectorNamePermanence(cfg ConnectorsConfig, instanceData []string) error {
	if len(instanceData) == 0 {
		return nil
	}
	names := append([]string(nil), instanceData...)
	sort.Strings(names)
	if !cfg.Present {
		return &ConnectorsConfigError{Path: cfg.File, Problem: ConnectorsConfigMissingWithInstanceData, Instance: names[0]}
	}
	configured := make(map[string]bool, len(cfg.Instances))
	for _, in := range cfg.Instances {
		configured[in.Name] = true
	}
	for _, name := range names {
		if !configured[name] {
			return &ConnectorsConfigError{Path: cfg.File, Problem: ConnectorsConfigInstanceOmitted, Instance: name}
		}
	}
	return nil
}

// Schema key names.
const (
	connKeyInstances           = "instances"
	connKeyCycleInterval       = "cycle_interval"
	connKeyBackfillBudget      = "backfill_budget"
	connKeyPosterRefreshPeriod = "poster_refresh_period"

	connKeyName    = "name"
	connKeyKind    = "kind"
	connKeyEnabled = "enabled"
	connKeyPath    = "path"

	connKeyChannels           = "channels"
	connKeyTokenKey           = "token_key"
	connKeyThreadHorizon      = "thread_horizon"
	connKeyThreadRereadWindow = "thread_reread_window"
	connKeyRescanWindow       = "rescan_window"
	connKeyRescanPeriod       = "rescan_period"
	connKeyDMInclude          = "dm_include"
	connKeyDMBotsAdd          = "dm_bots_add"
	connKeyDMBotsOnly         = "dm_bots_only"
)

// connectorsKindKeys lists, per known kind, the kind-specific keys an
// entry of that kind may hold.
var connectorsKindKeys = map[string]map[string]bool{
	ConnectorKindJSONL: {connKeyPath: true},
	ConnectorKindSlack: {
		connKeyChannels:           true,
		connKeyTokenKey:           true,
		connKeyThreadHorizon:      true,
		connKeyThreadRereadWindow: true,
		connKeyRescanWindow:       true,
		connKeyRescanPeriod:       true,
		connKeyDMInclude:          true,
		connKeyDMBotsAdd:          true,
		connKeyDMBotsOnly:         true,
	},
}

// connectorsDuration is one decoded duration key.
type connectorsDuration struct {
	set   bool
	value time.Duration
	line  int
}

// connectorsParse accumulates the decoded values and every problem
// found while walking the document.
type connectorsParse struct {
	found     []connectorsFinding
	instances []ConnectorInstanceConfig
	// rereadLines holds, per decoded instance (aligned with instances),
	// the 1-based line of its thread_reread_window value, or 0 when
	// unset; the cross-value check reports it.
	rereadLines []int

	cycle, budget, refresh connectorsDuration
}

// add records a problem at node's position. Findings are recorded in
// walk order, which is not always document order (an absent required
// key is recorded after the rest of its entry); firstConnectorsFinding
// orders them by position.
func (p *connectorsParse) add(problem ConnectorsConfigProblem, key string, at *yaml.Node) {
	p.found = append(p.found, connectorsFinding{problem: problem, key: key, line: at.Line, column: at.Column})
}

// mappingEntries returns a mapping node's key/value pairs with aliases
// resolved. A key that is not a plain scalar is reported as an unknown
// key (with the enclosing key, scope) and a repeated key as unparsable
// (YAML 1.2 forbids duplicate keys); neither is returned.
func (p *connectorsParse) mappingEntries(scope string, node *yaml.Node) (keys []*yaml.Node, values []*yaml.Node) {
	seen := map[string]bool{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		k, v := resolveAlias(node.Content[i]), resolveAlias(node.Content[i+1])
		if k.Kind != yaml.ScalarNode {
			p.add(ConnectorsConfigUnknownKey, scope, k)
			continue
		}
		if seen[k.Value] {
			p.add(ConnectorsConfigUnparsable, scope, k)
			continue
		}
		seen[k.Value] = true
		keys = append(keys, k)
		values = append(values, v)
	}
	return keys, values
}

// walkRoot checks the root mapping.
func (p *connectorsParse) walkRoot(root *yaml.Node) {
	keys, values := p.mappingEntries("", root)
	for i, k := range keys {
		v := values[i]
		switch k.Value {
		case connKeyInstances:
			p.walkInstances(k, v)
		case connKeyCycleInterval:
			p.cycle = p.duration(connKeyCycleInterval, k, v)
		case connKeyBackfillBudget:
			p.budget = p.duration(connKeyBackfillBudget, k, v)
		case connKeyPosterRefreshPeriod:
			p.refresh = p.duration(connKeyPosterRefreshPeriod, k, v)
		default:
			p.add(ConnectorsConfigUnknownKey, "", k)
		}
	}
}

// duration decodes one duration key's value.
func (p *connectorsParse) duration(key string, k, v *yaml.Node) connectorsDuration {
	if isEmptyYAMLValue(v) {
		p.add(ConnectorsConfigEmptyValue, key, k)
		return connectorsDuration{}
	}
	if v.Kind != yaml.ScalarNode {
		p.add(ConnectorsConfigWrongType, key, v)
		return connectorsDuration{}
	}
	d, err := time.ParseDuration(v.Value)
	if err != nil {
		p.add(ConnectorsConfigMalformedDuration, key, v)
		return connectorsDuration{}
	}
	if d <= 0 {
		p.add(ConnectorsConfigNonPositiveDuration, key, v)
		return connectorsDuration{}
	}
	return connectorsDuration{set: true, value: d, line: v.Line}
}

// walkInstances checks the instances list. A null value is no
// instances.
func (p *connectorsParse) walkInstances(k, v *yaml.Node) {
	if v.Kind == yaml.ScalarNode && v.ShortTag() == "!!null" {
		return
	}
	if v.Kind != yaml.SequenceNode {
		p.add(ConnectorsConfigWrongType, connKeyInstances, v)
		return
	}
	seenNames := map[string]bool{}
	for i, item := range v.Content {
		item = resolveAlias(item)
		scope := fmt.Sprintf("%s[%d]", connKeyInstances, i)
		if isEmptyYAMLValue(item) {
			p.add(ConnectorsConfigEmptyValue, scope, item)
			continue
		}
		if item.Kind != yaml.MappingNode {
			p.add(ConnectorsConfigWrongType, scope, item)
			continue
		}
		in, ok := p.walkInstance(scope, item)
		if !ok {
			continue
		}
		if seenNames[in.Name] {
			p.add(ConnectorsConfigDuplicateName, scope+"."+connKeyName, in.nameNode)
			continue
		}
		seenNames[in.Name] = true
		p.instances = append(p.instances, in.ConnectorInstanceConfig)
		p.rereadLines = append(p.rereadLines, in.rereadLine)
	}
}

// decodedInstance is an entry that decoded without a problem, with its
// name's node, whose position the duplicate check reports.
type decodedInstance struct {
	ConnectorInstanceConfig
	nameNode *yaml.Node
	// rereadLine is the line of a slack entry's thread_reread_window
	// value, or 0.
	rereadLine int
}

// walkInstance checks one entry. ok is false when the entry has a
// problem (already recorded).
func (p *connectorsParse) walkInstance(scope string, node *yaml.Node) (decodedInstance, bool) {
	before := len(p.found)
	keys, values := p.mappingEntries(scope, node)
	byKey := map[string]int{}
	for i, k := range keys {
		byKey[k.Value] = i
	}

	// The kind decides which further keys are valid, so it is read
	// first; its problems are recorded with the other keys' below.
	kind, kindKnown := "", false
	if i, ok := byKey[connKeyKind]; ok {
		if v := values[i]; v.Kind == yaml.ScalarNode && !isEmptyYAMLValue(v) {
			kind = v.Value
			_, kindKnown = connectorsKindKeys[kind]
		}
	}

	in := decodedInstance{ConnectorInstanceConfig: ConnectorInstanceConfig{Kind: kind, Enabled: true}}
	var slackKeys slackDecode
	for i, k := range keys {
		v := values[i]
		switch k.Value {
		case connKeyName:
			key := scope + "." + connKeyName
			switch {
			case isEmptyYAMLValue(v):
				p.add(ConnectorsConfigRequiredKeyMissing, key, k)
			case v.Kind != yaml.ScalarNode:
				p.add(ConnectorsConfigWrongType, key, v)
			default:
				if err := ident.ValidateInstanceName(v.Value); err != nil {
					if errors.Is(err, ident.ErrInstanceReserved) {
						p.add(ConnectorsConfigReservedName, key, v)
					} else {
						p.add(ConnectorsConfigMalformedName, key, v)
					}
					continue
				}
				in.Name, in.nameNode = v.Value, v
			}
		case connKeyKind:
			key := scope + "." + connKeyKind
			switch {
			case isEmptyYAMLValue(v):
				p.add(ConnectorsConfigRequiredKeyMissing, key, k)
			case v.Kind != yaml.ScalarNode:
				p.add(ConnectorsConfigWrongType, key, v)
			case !kindKnown:
				p.add(ConnectorsConfigUnknownKind, key, v)
			}
		case connKeyEnabled:
			key := scope + "." + connKeyEnabled
			switch {
			case isEmptyYAMLValue(v):
				p.add(ConnectorsConfigEmptyValue, key, k)
			case v.Kind != yaml.ScalarNode || v.ShortTag() != "!!bool":
				p.add(ConnectorsConfigWrongType, key, v)
			default:
				b, err := strconv.ParseBool(strings.ToLower(v.Value))
				if err != nil {
					p.add(ConnectorsConfigWrongType, key, v)
					continue
				}
				in.Enabled = b
			}
		default:
			if !kindKnown {
				// Not judged: the entry's kind is missing or unknown,
				// which is the problem reported for it.
				continue
			}
			if !connectorsKindKeys[kind][k.Value] {
				p.add(ConnectorsConfigUnknownKey, scope, k)
				continue
			}
			if kind == ConnectorKindSlack {
				p.walkSlackKey(scope, k, v, &slackKeys)
				continue
			}
			key := scope + "." + connKeyPath
			switch {
			case isEmptyYAMLValue(v):
				p.add(ConnectorsConfigRequiredKeyMissing, key, k)
			case v.Kind != yaml.ScalarNode:
				p.add(ConnectorsConfigWrongType, key, v)
			case !filepath.IsAbs(v.Value):
				p.add(ConnectorsConfigPathNotAbsolute, key, v)
			default:
				in.Path = filepath.Clean(v.Value)
			}
		}
	}

	// Required keys that are absent are reported at the entry's line.
	if _, ok := byKey[connKeyName]; !ok {
		p.add(ConnectorsConfigRequiredKeyMissing, scope+"."+connKeyName, node)
	}
	if _, ok := byKey[connKeyKind]; !ok {
		p.add(ConnectorsConfigRequiredKeyMissing, scope+"."+connKeyKind, node)
	}
	switch kind {
	case ConnectorKindJSONL:
		if _, ok := byKey[connKeyPath]; !ok {
			p.add(ConnectorsConfigRequiredKeyMissing, scope+"."+connKeyPath, node)
		}
	case ConnectorKindSlack:
		if _, ok := byKey[connKeyTokenKey]; !ok {
			p.add(ConnectorsConfigRequiredKeyMissing, scope+"."+connKeyTokenKey, node)
		}
		settings := slackKeys.settings()
		in.Slack = &settings
		in.rereadLine = slackKeys.reread.line
	}
	return in, len(p.found) == before
}

// slackDecode accumulates a slack entry's decoded keys.
type slackDecode struct {
	channels []string
	seen     map[string]bool
	tokenKey string
	horizon  connectorsDuration
	reread   connectorsDuration
	// rescanWindow and rescanPeriod are rescan_window and rescan_period.
	rescanWindow connectorsDuration
	rescanPeriod connectorsDuration

	// dmInclude is dm_include's value when dmIncludeSet.
	dmInclude    bool
	dmIncludeSet bool
	// dmBotsAdd and dmBotsOnly are the decoded lists: nil when the key
	// is absent (or invalid), non-nil when present.
	dmBotsAdd  []string
	dmBotsOnly []string
}

// settings returns the entry's settings with the defaults applied: the
// horizon defaults to DefaultSlackThreadHorizon, D to the effective
// horizon, and the rescan window and period to DefaultSlackRescanWindow
// and DefaultSlackRescanPeriod.
func (d *slackDecode) settings() SlackInstanceConfig {
	s := SlackInstanceConfig{
		Channels:      d.channels,
		TokenKey:      d.tokenKey,
		ThreadHorizon: DefaultSlackThreadHorizon,
		RescanWindow:  DefaultSlackRescanWindow,
		RescanPeriod:  DefaultSlackRescanPeriod,
		DMInclude:     true,
		DMBotsAdd:     d.dmBotsAdd,
		DMBotsOnly:    d.dmBotsOnly,
	}
	if d.dmIncludeSet {
		s.DMInclude = d.dmInclude
	}
	if s.Channels == nil {
		s.Channels = []string{}
	}
	if d.horizon.set {
		s.ThreadHorizon = d.horizon.value
	}
	s.ThreadRereadWindow = s.ThreadHorizon
	if d.reread.set {
		s.ThreadRereadWindow = d.reread.value
	}
	if d.rescanWindow.set {
		s.RescanWindow = d.rescanWindow.value
	}
	if d.rescanPeriod.set {
		s.RescanPeriod = d.rescanPeriod.value
	}
	return s
}

// walkSlackKey checks one slack-specific key of the entry at scope.
func (p *connectorsParse) walkSlackKey(scope string, k, v *yaml.Node, d *slackDecode) {
	key := scope + "." + k.Value
	switch k.Value {
	case connKeyChannels:
		p.walkSlackChannels(key, v, d)
	case connKeyTokenKey:
		switch {
		case isEmptyYAMLValue(v):
			p.add(ConnectorsConfigRequiredKeyMissing, key, k)
		case v.Kind != yaml.ScalarNode || v.ShortTag() != "!!str":
			p.add(ConnectorsConfigWrongType, key, v)
		case !ValidSecretsKey(v.Value):
			p.add(ConnectorsConfigMalformedTokenKey, key, v)
		case v.Value == AdminSecretKey:
			p.add(ConnectorsConfigTokenKeyIsAdminKey, key, v)
		default:
			d.tokenKey = v.Value
		}
	case connKeyThreadHorizon:
		d.horizon = p.duration(key, k, v)
	case connKeyThreadRereadWindow:
		d.reread = p.duration(key, k, v)
	case connKeyRescanWindow:
		d.rescanWindow = p.duration(key, k, v)
	case connKeyRescanPeriod:
		d.rescanPeriod = p.duration(key, k, v)
	case connKeyDMInclude:
		switch {
		case isEmptyYAMLValue(v):
			p.add(ConnectorsConfigEmptyValue, key, k)
		case v.Kind != yaml.ScalarNode || v.ShortTag() != "!!bool":
			p.add(ConnectorsConfigWrongType, key, v)
		default:
			b, err := strconv.ParseBool(strings.ToLower(v.Value))
			if err != nil {
				p.add(ConnectorsConfigWrongType, key, v)
				return
			}
			d.dmInclude, d.dmIncludeSet = b, true
		}
	case connKeyDMBotsAdd:
		d.dmBotsAdd = p.walkSlackUserIDs(key, k, v)
	case connKeyDMBotsOnly:
		d.dmBotsOnly = p.walkSlackUserIDs(key, k, v)
	}
}

// walkSlackUserIDs checks a list of native user IDs (dm_bots_add,
// dm_bots_only) and returns it without repeats, in first-seen order:
// non-nil (possibly empty) when the list is valid, nil when it has a
// problem (already recorded). A present key with no value is an empty
// value: for dm_bots_only, null could be read either as unset or as an
// empty list that admits no bot, so neither is guessed; [] is the
// empty list.
func (p *connectorsParse) walkSlackUserIDs(key string, k, v *yaml.Node) []string {
	if isEmptyYAMLValue(v) {
		p.add(ConnectorsConfigEmptyValue, key, k)
		return nil
	}
	if v.Kind != yaml.SequenceNode {
		p.add(ConnectorsConfigWrongType, key, v)
		return nil
	}
	before := len(p.found)
	ids := []string{}
	seen := map[string]bool{}
	for i, item := range v.Content {
		item = resolveAlias(item)
		itemKey := fmt.Sprintf("%s[%d]", key, i)
		if item.Kind != yaml.ScalarNode || item.ShortTag() != "!!str" && item.ShortTag() != "!!null" {
			p.add(ConnectorsConfigWrongType, itemKey, item)
			continue
		}
		if item.ShortTag() == "!!null" || ident.ValidateComposableNative(item.Value) != nil {
			p.add(ConnectorsConfigMalformedUserID, itemKey, item)
			continue
		}
		if seen[item.Value] {
			continue
		}
		seen[item.Value] = true
		ids = append(ids, item.Value)
	}
	if len(p.found) != before {
		return nil
	}
	return ids
}

// walkSlackChannels checks the channel allowlist. A null value is an
// empty allowlist; a repeated ID counts once.
func (p *connectorsParse) walkSlackChannels(key string, v *yaml.Node, d *slackDecode) {
	if v.Kind == yaml.ScalarNode && v.ShortTag() == "!!null" {
		return
	}
	if v.Kind != yaml.SequenceNode {
		p.add(ConnectorsConfigWrongType, key, v)
		return
	}
	for i, item := range v.Content {
		item = resolveAlias(item)
		itemKey := fmt.Sprintf("%s[%d]", key, i)
		if item.Kind != yaml.ScalarNode || item.ShortTag() != "!!str" && item.ShortTag() != "!!null" {
			p.add(ConnectorsConfigWrongType, itemKey, item)
			continue
		}
		if item.ShortTag() == "!!null" || ident.ValidateComposableNative(item.Value) != nil {
			p.add(ConnectorsConfigMalformedChannelID, itemKey, item)
			continue
		}
		if d.seen == nil {
			d.seen = map[string]bool{}
		}
		if d.seen[item.Value] {
			continue
		}
		d.seen[item.Value] = true
		d.channels = append(d.channels, item.Value)
	}
}

// yamlErrorLine matches the line number yaml.v3 puts at the start of a
// syntax error ("yaml: line 3: ..."). Only the number is kept: the rest
// of the message may quote the file.
var yamlErrorLine = regexp.MustCompile(`^yaml: line (\d+):`)

// decodeConfigDocument parses data as exactly one YAML document and
// returns its root node, or nil for an empty document (no content, only
// comments, or an explicit null). ok is false when data is not parsable
// YAML or holds more than one document; line is then the 1-based line
// of the failure when known, else 0.
func decodeConfigDocument(data []byte) (root *yaml.Node, line int, ok bool) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, 0, true
		}
		return nil, yamlErrorLineOf(err), false
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, yamlErrorLineOf(err), false
		}
		return nil, extra.Line, false
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, 0, true
	}
	root = resolveAlias(doc.Content[0])
	if root.Kind == yaml.ScalarNode && root.ShortTag() == "!!null" {
		return nil, 0, true
	}
	return root, 0, true
}

// yamlErrorLineOf returns the line number of a yaml.v3 syntax error, or
// 0 when the error carries none.
func yamlErrorLineOf(err error) int {
	m := yamlErrorLine.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	n, convErr := strconv.Atoi(m[1])
	if convErr != nil {
		return 0
	}
	return n
}
