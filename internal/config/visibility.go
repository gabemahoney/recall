package config

// visibility.yaml: what declared callers may see in a connector
// deployment (SR-3.3, SR-3.4, SR-13.1).
//
// # Location
//
// The file lives at the state-directory root, beside model_config.yaml
// and connectors.yaml. VisibilityConfigPath is the one place its path is
// spelled; the deployment evaluation, install, error text, testkit and
// docs all go through it.
//
// # Schema
//
//	enforce             boolean; default true. false disables
//	                    enforcement in a connector deployment (SR-13.1);
//	                    without a multi-poster source it changes nothing
//	grants              mapping of poster ID to a list of conversation
//	                    references the poster may also see; default none
//	denies              mapping of poster ID to a list of conversation
//	                    references the poster never sees; default none
//	human_callers       list of poster IDs of humans accepted as callers
//	                    (SR-11.2); default none
//	membership_max_age  positive duration; default DefaultMembershipMaxAge.
//	                    A membership snapshot older than this is stale
//	                    (SR-12.3)
//
// Durations are Go duration strings (time.ParseDuration). Poster IDs and
// conversation references are checked by internal/ident's rules
// (ident.ParsePosterID, ident.ParseConversationRef) and nowhere else.
// An empty file (or one holding only whitespace, comments or null) is
// valid and means every default. grants, denies or human_callers with no
// value is none. An absent file is told apart from an empty one by
// VisibilityConfig.Present.
//
// # Decoding
//
// The file is parsed into a yaml.Node tree and walked; decoding is
// strict, in connectors.yaml's house style. Unknown keys, duplicate keys
// (a poster listed twice under grants included), a second document, a
// value of the wrong shape, a malformed poster ID or reference, and a
// malformed or non-positive duration are problems, each of its own kind
// (VisibilityConfigProblem). Problems are classified, never described:
// the error names the file, the kind, the schema key and the line, and
// never a value from the file (not even a poster ID, which is a grants
// or denies key).
//
// # The cross-file rule
//
// cycle_interval in connectors.yaml must be less than the effective
// membership_max_age here. That rule needs both files, so it is not
// part of this loader: CheckConfigPair applies it (configpair.go).
//
// The loader is pure: it reads only the file at the path it is given,
// no database and no environment variable.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"gopkg.in/yaml.v3"
)

// VisibilityConfigFileName is the visibility config's file name at the
// state-directory root.
const VisibilityConfigFileName = "visibility.yaml"

// VisibilityConfigPath returns the path of visibility.yaml for a
// resolved state directory. It is the one spelling of that path. Pure:
// no environment, no filesystem.
func VisibilityConfigPath(stateDir string) string {
	return filepath.Join(stateDir, VisibilityConfigFileName)
}

// DefaultMembershipMaxAge is visibility.yaml's default
// membership_max_age (SR-3.3). connectors.yaml's cycle_interval must be
// less than the effective value (SR-3.4, CheckConfigPair).
const DefaultMembershipMaxAge = 15 * time.Minute

// VisibilityConfig is a loaded visibility.yaml with every default filled
// in. It is named apart from core's per-read visibility decision
// (core.Visibility): this is the operator's configuration, that is what
// one read may see.
type VisibilityConfig struct {
	// File is the file's path (VisibilityConfigPath).
	File string

	// Present reports whether the file exists. An absent file yields
	// every default; in a connector deployment its absence is the
	// "visibility config missing" condition (SR-3.4), which the
	// deployment evaluation decides, not this loader.
	Present bool

	// Enforce is enforce (default true).
	Enforce bool

	// Grants maps a poster ID to the conversation references it may also
	// see. Each list is sorted bytewise with duplicates removed. Never
	// nil.
	Grants map[string][]string

	// Denies maps a poster ID to the conversation references it never
	// sees, in the same form as Grants. Never nil.
	Denies map[string][]string

	// HumanCallers are the poster IDs of humans accepted as callers,
	// sorted bytewise with duplicates removed. Never nil.
	HumanCallers []string

	// MembershipMaxAge is membership_max_age; always positive.
	MembershipMaxAge time.Duration

	// membershipMaxAgeLine is the 1-based line of membership_max_age's
	// value, or 0 when the key is unset; CheckConfigPair reports it.
	membershipMaxAgeLine int
}

// defaultVisibilityConfig is the configuration of an absent or empty
// file at path.
func defaultVisibilityConfig(path string) VisibilityConfig {
	return VisibilityConfig{
		File:             path,
		Enforce:          true,
		Grants:           map[string][]string{},
		Denies:           map[string][]string{},
		HumanCallers:     []string{},
		MembershipMaxAge: DefaultMembershipMaxAge,
	}
}

// ReadVisibilityConfig reads and parses the visibility.yaml of stateDir.
// Exactly one of three outcomes:
//
//   - absent: a nil error and Present false, with every default;
//   - valid: a nil error and Present true, with the effective values;
//   - invalid: a *VisibilityConfigError (a file that exists but cannot
//     be read included).
func ReadVisibilityConfig(stateDir string) (VisibilityConfig, error) {
	path := VisibilityConfigPath(stateDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return defaultVisibilityConfig(path), nil
		}
		return VisibilityConfig{}, &VisibilityConfigError{Path: path, Problem: VisibilityConfigFileUnreadable}
	}
	return ParseVisibilityConfig(path, data)
}

// ParseVisibilityConfig parses visibility.yaml content. path names the
// file in the result and in errors; it is never read. The result has
// Present true. Every problem is a *VisibilityConfigError.
func ParseVisibilityConfig(path string, data []byte) (VisibilityConfig, error) {
	refuse := func(f visibilityFinding) (VisibilityConfig, error) {
		return VisibilityConfig{}, &VisibilityConfigError{Path: path, Problem: f.problem, Key: f.key, Line: f.line}
	}

	root, line, ok := decodeConfigDocument(data)
	if !ok {
		return refuse(visibilityFinding{problem: VisibilityConfigUnparsable, line: line})
	}
	cfg := defaultVisibilityConfig(path)
	cfg.Present = true
	if root == nil {
		return cfg, nil
	}
	if root.Kind != yaml.MappingNode {
		return refuse(visibilityFinding{problem: VisibilityConfigWrongType, line: root.Line})
	}

	p := &visibilityParse{cfg: &cfg}
	p.walkRoot(root)
	if f, found := firstVisibilityFinding(p.found); found {
		return refuse(f)
	}
	return cfg, nil
}

// Schema key names.
const (
	visKeyEnforce          = "enforce"
	visKeyGrants           = "grants"
	visKeyDenies           = "denies"
	visKeyHumanCallers     = "human_callers"
	visKeyMembershipMaxAge = "membership_max_age"
)

// visibilityParse accumulates the decoded values and every problem
// found while walking the document.
type visibilityParse struct {
	cfg   *VisibilityConfig
	found []visibilityFinding
}

// add records a problem at node's position.
func (p *visibilityParse) add(problem VisibilityConfigProblem, key string, at *yaml.Node) {
	p.found = append(p.found, visibilityFinding{problem: problem, key: key, line: at.Line, column: at.Column})
}

// mappingEntries returns a mapping node's key/value pairs with aliases
// resolved. A key that is not a scalar is reported with badKey and a
// repeated key as unparsable (YAML 1.2 forbids duplicate keys); neither
// is returned. scope is the schema key reported with either.
func (p *visibilityParse) mappingEntries(scope string, badKey VisibilityConfigProblem, node *yaml.Node) (keys []*yaml.Node, values []*yaml.Node) {
	seen := map[string]bool{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		k, v := resolveAlias(node.Content[i]), resolveAlias(node.Content[i+1])
		if k.Kind != yaml.ScalarNode {
			p.add(badKey, scope, k)
			continue
		}
		if seen[k.Value] {
			p.add(VisibilityConfigUnparsable, scope, k)
			continue
		}
		seen[k.Value] = true
		keys = append(keys, k)
		values = append(values, v)
	}
	return keys, values
}

// walkRoot checks the root mapping.
func (p *visibilityParse) walkRoot(root *yaml.Node) {
	keys, values := p.mappingEntries("", VisibilityConfigUnknownKey, root)
	for i, k := range keys {
		v := values[i]
		switch k.Value {
		case visKeyEnforce:
			p.enforce(k, v)
		case visKeyGrants:
			p.cfg.Grants = p.refMap(visKeyGrants, v)
		case visKeyDenies:
			p.cfg.Denies = p.refMap(visKeyDenies, v)
		case visKeyHumanCallers:
			p.cfg.HumanCallers = p.posterList(v)
		case visKeyMembershipMaxAge:
			p.membershipMaxAge(k, v)
		default:
			p.add(VisibilityConfigUnknownKey, "", k)
		}
	}
}

// enforce decodes enforce: a YAML boolean.
func (p *visibilityParse) enforce(k, v *yaml.Node) {
	switch {
	case isEmptyYAMLValue(v):
		p.add(VisibilityConfigEmptyValue, visKeyEnforce, k)
	case v.Kind != yaml.ScalarNode || v.ShortTag() != "!!bool":
		p.add(VisibilityConfigWrongType, visKeyEnforce, v)
	default:
		b, err := strconv.ParseBool(strings.ToLower(v.Value))
		if err != nil {
			p.add(VisibilityConfigWrongType, visKeyEnforce, v)
			return
		}
		p.cfg.Enforce = b
	}
}

// membershipMaxAge decodes membership_max_age: a positive Go duration.
func (p *visibilityParse) membershipMaxAge(k, v *yaml.Node) {
	switch {
	case isEmptyYAMLValue(v):
		p.add(VisibilityConfigEmptyValue, visKeyMembershipMaxAge, k)
		return
	case v.Kind != yaml.ScalarNode:
		p.add(VisibilityConfigWrongType, visKeyMembershipMaxAge, v)
		return
	}
	d, err := time.ParseDuration(v.Value)
	if err != nil {
		p.add(VisibilityConfigMalformedDuration, visKeyMembershipMaxAge, v)
		return
	}
	if d <= 0 {
		p.add(VisibilityConfigNonPositiveDuration, visKeyMembershipMaxAge, v)
		return
	}
	p.cfg.MembershipMaxAge = d
	p.cfg.membershipMaxAgeLine = v.Line
}

// refMap decodes grants or denies (key): a mapping of poster ID to a
// list of conversation references. A null value is none.
func (p *visibilityParse) refMap(key string, v *yaml.Node) map[string][]string {
	out := map[string][]string{}
	if v.Kind == yaml.ScalarNode && v.ShortTag() == "!!null" {
		return out
	}
	if v.Kind != yaml.MappingNode {
		p.add(VisibilityConfigWrongType, key, v)
		return out
	}
	keys, values := p.mappingEntries(key, VisibilityConfigWrongType, v)
	for i, k := range keys {
		if _, err := ident.ParsePosterID(k.Value); err != nil {
			p.add(VisibilityConfigMalformedPosterID, key, k)
			continue
		}
		list := values[i]
		if isEmptyYAMLValue(list) {
			p.add(VisibilityConfigEmptyValue, key, k)
			continue
		}
		if list.Kind != yaml.SequenceNode {
			p.add(VisibilityConfigWrongType, key, list)
			continue
		}
		refs := []string{}
		for _, item := range list.Content {
			item = resolveAlias(item)
			switch {
			case isEmptyYAMLValue(item):
				p.add(VisibilityConfigEmptyValue, key, item)
			case item.Kind != yaml.ScalarNode:
				p.add(VisibilityConfigWrongType, key, item)
			default:
				if _, err := ident.ParseConversationRef(item.Value); err != nil {
					p.add(VisibilityConfigMalformedConversationRef, key, item)
					continue
				}
				refs = append(refs, item.Value)
			}
		}
		out[k.Value] = sortedUnique(refs)
	}
	return out
}

// posterList decodes human_callers: a list of poster IDs. A null value
// is none.
func (p *visibilityParse) posterList(v *yaml.Node) []string {
	ids := []string{}
	if v.Kind == yaml.ScalarNode && v.ShortTag() == "!!null" {
		return ids
	}
	if v.Kind != yaml.SequenceNode {
		p.add(VisibilityConfigWrongType, visKeyHumanCallers, v)
		return ids
	}
	for _, item := range v.Content {
		item = resolveAlias(item)
		switch {
		case isEmptyYAMLValue(item):
			p.add(VisibilityConfigEmptyValue, visKeyHumanCallers, item)
		case item.Kind != yaml.ScalarNode:
			p.add(VisibilityConfigWrongType, visKeyHumanCallers, item)
		default:
			if _, err := ident.ParsePosterID(item.Value); err != nil {
				p.add(VisibilityConfigMalformedPosterID, visKeyHumanCallers, item)
				continue
			}
			ids = append(ids, item.Value)
		}
	}
	return sortedUnique(ids)
}

// sortedUnique returns s sorted bytewise (ident.Compare's order) with
// duplicates removed.
func sortedUnique(s []string) []string {
	sort.Strings(s)
	out := s[:0]
	for i, v := range s {
		if i == 0 || v != s[i-1] {
			out = append(out, v)
		}
	}
	return out
}

// ---------------------------------------------------------------------
// Problems
// ---------------------------------------------------------------------

// VisibilityConfigProblem is one kind of visibility.yaml problem. The
// zero value is not a kind. Values are stable identifiers, not ranks;
// see VisibilityConfigProblems for the precedence order.
type VisibilityConfigProblem int

// visibility.yaml problem kinds.
const (
	// VisibilityConfigFileUnreadable: the file exists but cannot be read
	// (for example a directory, or no read permission).
	VisibilityConfigFileUnreadable VisibilityConfigProblem = iota + 1
	// VisibilityConfigUnparsable: not one YAML document, or a mapping
	// with a duplicate key.
	VisibilityConfigUnparsable
	// VisibilityConfigUnknownKey: a root key the schema does not list.
	VisibilityConfigUnknownKey
	// VisibilityConfigWrongType: a root that is not a mapping, enforce
	// that is not a boolean, grants or denies that is not a mapping, a
	// grants or denies entry or human_callers that is not a list, or a
	// list item or key that is not a scalar.
	VisibilityConfigWrongType
	// VisibilityConfigEmptyValue: enforce or membership_max_age present
	// with no value, a grants or denies entry with no list, or an empty
	// list item.
	VisibilityConfigEmptyValue
	// VisibilityConfigMalformedPosterID: a grants or denies key or a
	// human_callers entry that is not a well-formed poster ID (SR-1.2).
	VisibilityConfigMalformedPosterID
	// VisibilityConfigMalformedConversationRef: a grants or denies list
	// item that is not a well-formed conversation reference (SR-1.3).
	VisibilityConfigMalformedConversationRef
	// VisibilityConfigMalformedDuration: membership_max_age is not a Go
	// duration string.
	VisibilityConfigMalformedDuration
	// VisibilityConfigNonPositiveDuration: membership_max_age is zero or
	// below.
	VisibilityConfigNonPositiveDuration
)

// visibilityProblemInfos are each kind's stable code and fixed label.
// The kinds visibility.yaml shares with connectors.yaml take that file's
// code and label, so one kind reads the same in either file.
var visibilityProblemInfos = map[VisibilityConfigProblem]connectorsProblemInfo{
	VisibilityConfigFileUnreadable:           connectorsProblemInfos[ConnectorsConfigFileUnreadable],
	VisibilityConfigUnparsable:               connectorsProblemInfos[ConnectorsConfigUnparsable],
	VisibilityConfigUnknownKey:               connectorsProblemInfos[ConnectorsConfigUnknownKey],
	VisibilityConfigWrongType:                connectorsProblemInfos[ConnectorsConfigWrongType],
	VisibilityConfigEmptyValue:               connectorsProblemInfos[ConnectorsConfigEmptyValue],
	VisibilityConfigMalformedPosterID:        {"malformed_poster_id", "malformed poster ID"},
	VisibilityConfigMalformedConversationRef: {"malformed_conversation_ref", "malformed conversation reference"},
	VisibilityConfigMalformedDuration:        connectorsProblemInfos[ConnectorsConfigMalformedDuration],
	VisibilityConfigNonPositiveDuration:      connectorsProblemInfos[ConnectorsConfigNonPositiveDuration],
}

// visibilityConfigPrecedence ranks the kinds: when a file has several
// problems, the first kind here that applies is reported; among
// problems of that kind, the first in document order.
var visibilityConfigPrecedence = []VisibilityConfigProblem{
	VisibilityConfigFileUnreadable,
	VisibilityConfigUnparsable,
	VisibilityConfigUnknownKey,
	VisibilityConfigWrongType,
	VisibilityConfigEmptyValue,
	VisibilityConfigMalformedPosterID,
	VisibilityConfigMalformedConversationRef,
	VisibilityConfigMalformedDuration,
	VisibilityConfigNonPositiveDuration,
}

// VisibilityConfigProblems returns every kind in precedence order.
func VisibilityConfigProblems() []VisibilityConfigProblem {
	return append([]VisibilityConfigProblem(nil), visibilityConfigPrecedence...)
}

// String returns the kind's fixed label.
func (p VisibilityConfigProblem) String() string {
	if info, ok := visibilityProblemInfos[p]; ok {
		return info.label
	}
	return fmt.Sprintf("unknown problem kind %d", int(p))
}

// Code returns the kind's stable snake_case identifier, for a
// machine-readable field (for example in status).
func (p VisibilityConfigProblem) Code() string {
	if info, ok := visibilityProblemInfos[p]; ok {
		return info.code
	}
	return fmt.Sprintf("unknown_%d", int(p))
}

// VisibilityConfigError is an invalid visibility.yaml. Its Error() is
// FormatVisibilityConfigError's text, which serve's stderr, the CLI
// refusal and status all show.
type VisibilityConfigError struct {
	// Path is the file's path (VisibilityConfigPath).
	Path string

	// Problem is the problem found, by precedence.
	Problem VisibilityConfigProblem

	// Key is the schema key the problem is at: one of the root keys
	// (for example "grants", for a malformed poster ID used as a grants
	// key, a malformed reference in one of its lists, or a poster listed
	// twice under it, which is unparsable). Empty for an unknown or
	// duplicate key at the root, an unreadable file, a file that is not
	// one YAML document, or a root of the wrong type. It is built from
	// the schema, never from a key the operator typed.
	Key string

	// Line is the 1-based line of the problem in the file, or 0 when
	// none applies or is known.
	Line int
}

// Error returns FormatVisibilityConfigError(e).
func (e *VisibilityConfigError) Error() string {
	return FormatVisibilityConfigError(e)
}

// FormatVisibilityConfigError is the one formatter for a visibility.yaml
// problem. One line, no trailing newline:
//
//	visibility config "<path>" invalid: <label>[ (key <key>, line <n>)]
//
// The path is Go-quoted so the line stays one line whatever it holds.
// No value from the file appears.
func FormatVisibilityConfigError(e *VisibilityConfigError) string {
	var b strings.Builder
	fmt.Fprintf(&b, "visibility config %q invalid: %s", e.Path, e.Problem)
	if where := problemWhere(e.Key, e.Line); where != "" {
		b.WriteString(" (" + where + ")")
	}
	return b.String()
}

// problemWhere renders a problem's position, "key <key>, line <n>",
// leaving out either part when it does not apply; "" when neither does.
func problemWhere(key string, line int) string {
	var where []string
	if key != "" {
		where = append(where, "key "+key)
	}
	if line > 0 {
		where = append(where, fmt.Sprintf("line %d", line))
	}
	return strings.Join(where, ", ")
}

// visibilityFinding is one problem found while walking the file. line
// and column are 1-based; 0 means unknown. The column only orders
// findings and is never shown.
type visibilityFinding struct {
	problem VisibilityConfigProblem
	key     string
	line    int
	column  int
}

// firstVisibilityFinding returns the finding of the highest-precedence
// kind present and, among several of that kind, the first in document
// order, as connectors.yaml's findings are chosen.
func firstVisibilityFinding(found []visibilityFinding) (visibilityFinding, bool) {
	for _, p := range visibilityConfigPrecedence {
		var best visibilityFinding
		ok := false
		for _, f := range found {
			if f.problem == p && (!ok || visibilityFindingBefore(f, best)) {
				best, ok = f, true
			}
		}
		if ok {
			return best, true
		}
	}
	return visibilityFinding{}, false
}

// visibilityFindingBefore reports whether a comes strictly before b in
// document order: by line, then by column, an unknown (0) position after
// every known one, so the first found wins a tie.
func visibilityFindingBefore(a, b visibilityFinding) bool {
	if a.line != b.line {
		return positionBefore(a.line, b.line)
	}
	return positionBefore(a.column, b.column)
}
