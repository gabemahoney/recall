package config

// topics.yaml: the per-owner Topic caps (SR-4.1, SR-4.2, SR-4.4).
//
// # Location
//
// The file lives at the state-directory root, beside connectors.yaml,
// visibility.yaml and model_config.yaml. TopicsConfigPath is the one
// place its path is spelled. Caps come only from this file: never from an
// environment variable, a flag, an MCP argument or the calling process.
//
// # Schema
//
//	max_topics         Topics per owner; default 100
//	max_values         values per owner; default 25000
//	max_storage_bytes  storage usage per owner, in bytes; default 26214400
//	max_value_bytes    bytes per value; default 4096
//	max_key_bytes      bytes per key (display key and aliases); default 256
//
// Every cap is a positive whole number held as a signed 64-bit integer.
// An absent file, an empty file, or one holding only whitespace, comments
// or null means every default; a key the file does not set keeps its
// default. The key names and defaults are spelled only in this package.
//
// # Decoding
//
// The file is parsed into a yaml.Node tree and walked, strictly, in
// visibility.yaml's and connectors.yaml's house style: the shared
// document decoder (one document only), alias resolution and duplicate-
// key detection. A whole number is decided from the raw scalar text,
// never from yaml.v3's resolved tag: an untagged, plain-style scalar
// whose text is an optional sign followed by either a single 0 or decimal
// digits that do not start with 0. A leading zero, hex, octal, binary,
// underscores, an explicit tag, a float, a boolean, a non-empty quoted
// string, a block scalar, a list and a mapping are not whole numbers. A
// null in any spelling, and an empty or whitespace-only string (quoted
// or not), is an empty value; emptiness is checked before type, as the
// other two loaders do. Magnitudes are parsed without overflow.
//
// # Invalid classes
//
// In precedence order, each with its problem text:
//
//  1. file unreadable: the file exists but cannot be read;
//  2. not parsable as YAML: not one YAML document, or a repeated key;
//  3. unknown key: a root key the schema does not list;
//  4. value of the wrong type: a root that is not a mapping, or a value
//     that is not a whole number;
//  5. empty value: a key with no value;
//  6. whole number too large: above 9223372036854775807;
//  7. not positive: at or below zero, whatever its size;
//  8. max_key_bytes + max_value_bytes + 64 exceeds the 8000-byte
//     embedding bound: the sum, with an unset key at its default, is
//     above TopicsEmbeddingBound. It is computed without overflow (any
//     term above the bound already breaks the rule) and checked only
//     when no other class applies.
//
// The first five texts are the ones connectors.yaml and visibility.yaml
// use for the same classes.
//
// # The error line
//
// An invalid file reports one problem: the highest-precedence class that
// applies, then the earliest position (an unknown position after every
// known one). Its one line, from FormatTopicsConfigError, is
//
//	topics config "<path>" invalid: <problem>[ (key <key>, line <n>)]
//
// naming only what applies. The path is Go-quoted. The key is always a
// schema key: an unknown key, and a duplicate at the root, are reported
// by line only. The sum rule names no key; its line is that of whichever
// of its two keys the file sets later. No value from the file ever
// appears.
//
// # The bound constants
//
// TopicsEmbeddingBound and TopicsEmbeddingOverhead mirror internal/core's
// TopicEmbeddingBound and TopicEmbeddingOverhead, which are the source of
// truth. This package cannot import core (core imports config), so it
// keeps this copy, and a test pins the two equal.
//
// The loader is pure: it reads only the file at its path, no database
// and no environment variable, and it never contacts the embedder.

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// TopicsConfigFileName is the Topic caps file's name at the
// state-directory root.
const TopicsConfigFileName = "topics.yaml"

// TopicsConfigPath returns the path of topics.yaml for a resolved state
// directory. It is the one spelling of that path. Pure: no environment,
// no filesystem.
func TopicsConfigPath(stateDir string) string {
	return filepath.Join(stateDir, TopicsConfigFileName)
}

// topics.yaml schema keys.
const (
	TopicsKeyMaxTopics       = "max_topics"
	TopicsKeyMaxValues       = "max_values"
	TopicsKeyMaxStorageBytes = "max_storage_bytes"
	TopicsKeyMaxValueBytes   = "max_value_bytes"
	TopicsKeyMaxKeyBytes     = "max_key_bytes"
)

// topicsConfigKeys are the schema keys in the schema's order.
var topicsConfigKeys = []string{
	TopicsKeyMaxTopics,
	TopicsKeyMaxValues,
	TopicsKeyMaxStorageBytes,
	TopicsKeyMaxValueBytes,
	TopicsKeyMaxKeyBytes,
}

// TopicsConfigKeys returns every topics.yaml key in the schema's order.
func TopicsConfigKeys() []string {
	return append([]string(nil), topicsConfigKeys...)
}

// topics.yaml defaults (SR-4.1).
const (
	DefaultTopicsMaxTopics       = 100
	DefaultTopicsMaxValues       = 25000
	DefaultTopicsMaxStorageBytes = 26214400
	DefaultTopicsMaxValueBytes   = 4096
	DefaultTopicsMaxKeyBytes     = 256
)

// TopicsEmbeddingBound is config's copy of core.TopicEmbeddingBound (B,
// in bytes), used by the cap-sum rule. A test pins it equal to core's.
const TopicsEmbeddingBound = 8000

// TopicsEmbeddingOverhead is config's copy of
// core.TopicEmbeddingOverhead (in bytes), used by the cap-sum rule. A
// test pins it equal to core's.
const TopicsEmbeddingOverhead = 64

// TopicsConfig is a loaded topics.yaml with every default filled in.
// Every cap is positive.
type TopicsConfig struct {
	// File is the file's path (TopicsConfigPath).
	File string

	// MaxTopics is max_topics: Topics per owner.
	MaxTopics int64

	// MaxValues is max_values: values per owner.
	MaxValues int64

	// MaxStorageBytes is max_storage_bytes: storage usage per owner.
	MaxStorageBytes int64

	// MaxValueBytes is max_value_bytes: bytes per value.
	MaxValueBytes int64

	// MaxKeyBytes is max_key_bytes: bytes per key.
	MaxKeyBytes int64
}

// defaultTopicsConfig is the configuration of an absent or empty file at
// path.
func defaultTopicsConfig(path string) TopicsConfig {
	return TopicsConfig{
		File:            path,
		MaxTopics:       DefaultTopicsMaxTopics,
		MaxValues:       DefaultTopicsMaxValues,
		MaxStorageBytes: DefaultTopicsMaxStorageBytes,
		MaxValueBytes:   DefaultTopicsMaxValueBytes,
		MaxKeyBytes:     DefaultTopicsMaxKeyBytes,
	}
}

// field returns the cap a schema key sets, or nil for any other key.
func (c *TopicsConfig) field(key string) *int64 {
	switch key {
	case TopicsKeyMaxTopics:
		return &c.MaxTopics
	case TopicsKeyMaxValues:
		return &c.MaxValues
	case TopicsKeyMaxStorageBytes:
		return &c.MaxStorageBytes
	case TopicsKeyMaxValueBytes:
		return &c.MaxValueBytes
	case TopicsKeyMaxKeyBytes:
		return &c.MaxKeyBytes
	}
	return nil
}

// ReadTopicsConfig reads and parses the topics.yaml of stateDir. Exactly
// one of three outcomes:
//
//   - absent: every default and a nil error;
//   - valid: the effective caps and a nil error;
//   - invalid: a *TopicsConfigError (a file that exists but cannot be
//     read included).
func ReadTopicsConfig(stateDir string) (TopicsConfig, error) {
	path := TopicsConfigPath(stateDir)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return defaultTopicsConfig(path), nil
		}
		return TopicsConfig{}, &TopicsConfigError{Path: path, Problem: TopicsConfigFileUnreadable}
	}
	return ParseTopicsConfig(path, data)
}

// ParseTopicsConfig parses topics.yaml content. path names the file in
// the result and in errors; it is never read. Every problem is a
// *TopicsConfigError.
func ParseTopicsConfig(path string, data []byte) (TopicsConfig, error) {
	refuse := func(f topicsFinding) (TopicsConfig, error) {
		return TopicsConfig{}, &TopicsConfigError{Path: path, Problem: f.problem, Key: f.key, Line: f.line}
	}

	root, line, ok := decodeConfigDocument(data)
	if !ok {
		return refuse(topicsFinding{problem: TopicsConfigUnparsable, line: line})
	}
	cfg := defaultTopicsConfig(path)
	if root == nil {
		return cfg, nil
	}
	if root.Kind != yaml.MappingNode {
		return refuse(topicsFinding{problem: TopicsConfigWrongType, line: root.Line})
	}

	p := &topicsParse{cfg: &cfg, keyNodes: map[string]*yaml.Node{}}
	p.walkRoot(root)
	if f, found := firstTopicsFinding(p.found); found {
		return refuse(f)
	}
	if f, broken := p.sumRule(); broken {
		return refuse(f)
	}
	return cfg, nil
}

// topicsParse accumulates the decoded caps and every problem found while
// walking the document.
type topicsParse struct {
	cfg   *TopicsConfig
	found []topicsFinding

	// keyNodes maps each schema key the file sets to its key node.
	keyNodes map[string]*yaml.Node
}

// add records a problem at node's position.
func (p *topicsParse) add(problem TopicsConfigProblem, key string, at *yaml.Node) {
	p.found = append(p.found, topicsFinding{problem: problem, key: key, line: at.Line, column: at.Column})
}

// walkRoot checks the root mapping: each key once, each known key's
// value a positive whole number.
func (p *topicsParse) walkRoot(root *yaml.Node) {
	seen := map[string]bool{}
	for i := 0; i+1 < len(root.Content); i += 2 {
		k, v := resolveAlias(root.Content[i]), resolveAlias(root.Content[i+1])
		if k.Kind != yaml.ScalarNode {
			p.add(TopicsConfigUnknownKey, "", k)
			continue
		}
		if seen[k.Value] {
			p.add(TopicsConfigUnparsable, "", k)
			continue
		}
		seen[k.Value] = true
		dest := p.cfg.field(k.Value)
		scope := ""
		if dest != nil {
			scope = k.Value
		}
		p.nestedDuplicates(scope, root.Content[i+1])
		if dest == nil {
			p.add(TopicsConfigUnknownKey, "", k)
			continue
		}
		p.keyNodes[k.Value] = k
		p.wholeNumber(k, v, dest)
	}
}

// nestedDuplicates reports, as unparsable, a key repeated in any mapping
// under a root value (YAML 1.2 forbids duplicate keys at every level).
// scope is the schema key reported with it, or "" for an unknown key.
// Alias nodes are not followed: their targets are checked where they
// are defined.
func (p *topicsParse) nestedDuplicates(scope string, n *yaml.Node) {
	switch n.Kind {
	case yaml.MappingNode:
		seen := map[string]bool{}
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := resolveAlias(n.Content[i])
			if k.Kind == yaml.ScalarNode {
				if seen[k.Value] {
					p.add(TopicsConfigUnparsable, scope, k)
				}
				seen[k.Value] = true
			}
			p.nestedDuplicates(scope, n.Content[i])
			p.nestedDuplicates(scope, n.Content[i+1])
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			p.nestedDuplicates(scope, item)
		}
	}
}

// wholeNumberText is a whole number's raw text: an optional sign, then a
// single 0 or decimal digits that do not start with 0.
var wholeNumberText = regexp.MustCompile(`^[+-]?(0|[1-9][0-9]*)$`)

// wholeNumber decodes the value v of the cap key k into dest: a positive
// whole number no larger than the largest signed 64-bit integer.
func (p *topicsParse) wholeNumber(k, v *yaml.Node, dest *int64) {
	key := k.Value
	switch {
	case isEmptyYAMLValue(v):
		p.add(TopicsConfigEmptyValue, key, k)
		return
	case v.Kind != yaml.ScalarNode || v.Style != 0 || !wholeNumberText.MatchString(v.Value):
		p.add(TopicsConfigWrongType, key, v)
		return
	}
	digits := strings.TrimLeft(v.Value, "+-")
	if strings.HasPrefix(v.Value, "-") || digits == "0" {
		p.add(TopicsConfigNotPositive, key, v)
		return
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		// The text is a valid positive decimal, so the only failure
		// is a magnitude past the int64 range.
		p.add(TopicsConfigTooLarge, key, v)
		return
	}
	*dest = n
}

// sumRule applies the cap-sum rule to the decoded caps:
// max_key_bytes + max_value_bytes + TopicsEmbeddingOverhead must be at
// most TopicsEmbeddingBound. Both caps are positive here. Its finding
// sits at whichever of the two keys the file sets later, and names no
// key.
func (p *topicsParse) sumRule() (topicsFinding, bool) {
	k, v := p.cfg.MaxKeyBytes, p.cfg.MaxValueBytes
	// Either term above the bound breaks the rule on its own; with both
	// at or below it, the sum cannot overflow.
	if k <= TopicsEmbeddingBound && v <= TopicsEmbeddingBound &&
		k+v+TopicsEmbeddingOverhead <= TopicsEmbeddingBound {
		return topicsFinding{}, false
	}
	f := topicsFinding{problem: TopicsConfigOverEmbeddingBound}
	for _, key := range []string{TopicsKeyMaxKeyBytes, TopicsKeyMaxValueBytes} {
		n, set := p.keyNodes[key]
		if !set {
			continue
		}
		at := topicsFinding{line: n.Line, column: n.Column}
		if f.line == 0 || topicsFindingBefore(f, at) {
			f.line, f.column = at.line, at.column
		}
	}
	return f, true
}

// ---------------------------------------------------------------------
// Problems
// ---------------------------------------------------------------------

// TopicsConfigProblem is one kind of topics.yaml problem. The zero value
// is not a kind. Values are stable identifiers, not ranks; see
// TopicsConfigProblems for the precedence order.
type TopicsConfigProblem int

// topics.yaml problem kinds.
const (
	// TopicsConfigFileUnreadable: the file exists but cannot be read
	// (for example a directory, or no read permission).
	TopicsConfigFileUnreadable TopicsConfigProblem = iota + 1
	// TopicsConfigUnparsable: not one YAML document, or a repeated key.
	TopicsConfigUnparsable
	// TopicsConfigUnknownKey: a root key the schema does not list.
	TopicsConfigUnknownKey
	// TopicsConfigWrongType: a root that is not a mapping, or a cap
	// that is not a whole number.
	TopicsConfigWrongType
	// TopicsConfigEmptyValue: a cap key with no value.
	TopicsConfigEmptyValue
	// TopicsConfigTooLarge: a whole number above the largest signed
	// 64-bit integer.
	TopicsConfigTooLarge
	// TopicsConfigNotPositive: a whole number at or below zero.
	TopicsConfigNotPositive
	// TopicsConfigOverEmbeddingBound: max_key_bytes + max_value_bytes +
	// TopicsEmbeddingOverhead is above TopicsEmbeddingBound.
	TopicsConfigOverEmbeddingBound
)

// topicsProblemLabels are each kind's fixed problem text. The kinds
// topics.yaml shares with connectors.yaml take that file's label, so one
// kind reads the same in every file.
var topicsProblemLabels = map[TopicsConfigProblem]string{
	TopicsConfigFileUnreadable: connectorsProblemInfos[ConnectorsConfigFileUnreadable].label,
	TopicsConfigUnparsable:     connectorsProblemInfos[ConnectorsConfigUnparsable].label,
	TopicsConfigUnknownKey:     connectorsProblemInfos[ConnectorsConfigUnknownKey].label,
	TopicsConfigWrongType:      connectorsProblemInfos[ConnectorsConfigWrongType].label,
	TopicsConfigEmptyValue:     connectorsProblemInfos[ConnectorsConfigEmptyValue].label,
	TopicsConfigTooLarge:       "whole number too large",
	TopicsConfigNotPositive:    "not positive",
	TopicsConfigOverEmbeddingBound: fmt.Sprintf("%s + %s + %d exceeds the %d-byte embedding bound",
		TopicsKeyMaxKeyBytes, TopicsKeyMaxValueBytes, TopicsEmbeddingOverhead, TopicsEmbeddingBound),
}

// topicsConfigPrecedence ranks the kinds: when a file has several
// problems, the first kind here that applies is reported; among
// problems of that kind, the first in document order.
var topicsConfigPrecedence = []TopicsConfigProblem{
	TopicsConfigFileUnreadable,
	TopicsConfigUnparsable,
	TopicsConfigUnknownKey,
	TopicsConfigWrongType,
	TopicsConfigEmptyValue,
	TopicsConfigTooLarge,
	TopicsConfigNotPositive,
	TopicsConfigOverEmbeddingBound,
}

// TopicsConfigProblems returns every kind in precedence order.
func TopicsConfigProblems() []TopicsConfigProblem {
	return append([]TopicsConfigProblem(nil), topicsConfigPrecedence...)
}

// String returns the kind's fixed problem text.
func (p TopicsConfigProblem) String() string {
	if label, ok := topicsProblemLabels[p]; ok {
		return label
	}
	return fmt.Sprintf("unknown problem kind %d", int(p))
}

// TopicsConfigError is an invalid topics.yaml. Its Error() is
// FormatTopicsConfigError's line.
type TopicsConfigError struct {
	// Path is the file's path (TopicsConfigPath).
	Path string

	// Problem is the problem found, by precedence.
	Problem TopicsConfigProblem

	// Key is the schema key the problem is at, for example
	// "max_topics". Empty for an unknown or duplicate key at the root,
	// an unreadable file, a file that is not one YAML document, a root
	// of the wrong type, and the sum rule. It is built from the schema,
	// never from a key the operator typed.
	Key string

	// Line is the 1-based line of the problem in the file, or 0 when
	// none applies or is known.
	Line int
}

// Error returns FormatTopicsConfigError(e).
func (e *TopicsConfigError) Error() string {
	return FormatTopicsConfigError(e)
}

// FormatTopicsConfigError is the one formatter for a topics.yaml
// problem. One line, no trailing newline:
//
//	topics config "<path>" invalid: <problem>[ (key <key>, line <n>)]
//
// The path is Go-quoted so the line stays one line whatever it holds.
// No value from the file appears.
func FormatTopicsConfigError(e *TopicsConfigError) string {
	var b strings.Builder
	fmt.Fprintf(&b, "topics config %q invalid: %s", e.Path, e.Problem)
	if where := problemWhere(e.Key, e.Line); where != "" {
		b.WriteString(" (" + where + ")")
	}
	return b.String()
}

// topicsFinding is one problem found while walking the file. line and
// column are 1-based; 0 means unknown. The column only orders findings
// and is never shown.
type topicsFinding struct {
	problem TopicsConfigProblem
	key     string
	line    int
	column  int
}

// firstTopicsFinding returns the finding of the highest-precedence kind
// present and, among several of that kind, the first in document order.
func firstTopicsFinding(found []topicsFinding) (topicsFinding, bool) {
	for _, p := range topicsConfigPrecedence {
		var best topicsFinding
		ok := false
		for _, f := range found {
			if f.problem == p && (!ok || topicsFindingBefore(f, best)) {
				best, ok = f, true
			}
		}
		if ok {
			return best, true
		}
	}
	return topicsFinding{}, false
}

// topicsFindingBefore reports whether a comes strictly before b in
// document order: by line, then by column, an unknown (0) position after
// every known one, so the first found wins a tie.
func topicsFindingBefore(a, b topicsFinding) bool {
	if a.line != b.line {
		return positionBefore(a.line, b.line)
	}
	return positionBefore(a.column, b.column)
}
