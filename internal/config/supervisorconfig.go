package config

// supervisor.yaml: the recall supervisor's config file (SR-3.5).
//
// # Location
//
// SupervisorConfigPathIn is the one place the file's path is spelled below a
// config home; SupervisorConfigPath resolves the config home
// ($XDG_CONFIG_HOME, or ~/.config when XDG_CONFIG_HOME is unset or empty)
// and calls it. The supervisor, install and tests all call one of the two;
// no other Go code builds the path.
//
// # Schema
//
// The file holds launch parameters only. No key carries a secret. Durations
// are Go duration strings (time.ParseDuration). Every key is optional:
//
//	serve.state_dir      absolute path; default: recall's state-directory
//	                     rules ($RECALL_STATE_DIR, else the XDG data default)
//	serve.mcp_port       1-65535; default DefaultMCPPort
//	readiness_bound      positive duration; default DefaultReadinessBound
//	heartbeat_interval   positive duration; default DefaultHeartbeatInterval
//	heartbeat_staleness  positive duration greater than heartbeat_interval;
//	                     default DefaultHeartbeatStalenessIntervals times
//	                     the effective heartbeat_interval
//	log_dir              absolute path; default DefaultSupervisorLogDirName
//	                     inside the effective state directory
//
// # Decoding
//
// The file is parsed into a yaml.Node tree and walked against
// supervisorSchema, a table of dotted key names. Decoding is strict: a key
// the table does not list is refused, so are a section that is not a
// mapping, a value that is not a scalar, duplicate keys and a second YAML
// document. Validation failures are classified, never described (see
// supervisorrefusal.go): the error a caller sees names the file and the
// class of problem, never a value. Later schema growth (more sections,
// required keys, more classes) adds rows to supervisorSchema and cases to
// the walk; the walk itself does not change shape.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ConfigHomeEnvVar is the XDG variable naming the user's config home.
const ConfigHomeEnvVar = "XDG_CONFIG_HOME"

// ConfigDirName is recall's subdirectory inside the config home.
const ConfigDirName = "recall"

// SupervisorConfigFileName is the supervisor config's file name inside
// recall's config directory.
const SupervisorConfigFileName = "supervisor.yaml"

// DefaultMCPPort is the loopback TCP port the MCP Streamable HTTP surface
// binds when `recall serve --mcp-port` is omitted, and the default of the
// supervisor config's serve.mcp_port. Chosen to clear the well-known
// on-box ports TEI (8080) and llama-server (8081) already occupy in the
// recall topology; a distinct four-digit port keeps `ss -ltnp` output
// collision-free.
const DefaultMCPPort = 7318

// Supervisor config defaults (SR-3.5).
const (
	// DefaultReadinessBound bounds how long a supervised child may take
	// to become ready. Parsed and validated now; sidecar supervision uses
	// it.
	DefaultReadinessBound = 5 * time.Minute

	// DefaultHeartbeatInterval is how often the supervisor writes its
	// heartbeat.
	DefaultHeartbeatInterval = 10 * time.Second

	// DefaultHeartbeatStalenessIntervals is the default heartbeat_staleness
	// expressed in effective heartbeat intervals.
	DefaultHeartbeatStalenessIntervals = 3

	// DefaultSupervisorLogDirName is the default log_dir, relative to the
	// effective state directory.
	DefaultSupervisorLogDirName = "logs"
)

// SupervisorConfig is a loaded supervisor.yaml with every default filled
// in. Paths are absolute and cleaned.
type SupervisorConfig struct {
	// Serve holds the serve child's launch parameters.
	Serve SupervisorServeConfig

	// ReadinessBound is readiness_bound.
	ReadinessBound time.Duration

	// HeartbeatInterval is heartbeat_interval.
	HeartbeatInterval time.Duration

	// HeartbeatStaleness is heartbeat_staleness; always greater than
	// HeartbeatInterval.
	HeartbeatStaleness time.Duration

	// LogDir is log_dir.
	LogDir string
}

// SupervisorServeConfig is the `serve` section.
type SupervisorServeConfig struct {
	// StateDir is serve.state_dir, or the effective default state
	// directory when the key is absent.
	StateDir string

	// MCPPort is serve.mcp_port.
	MCPPort int
}

// SupervisorConfigPath returns the supervisor config's path:
// $XDG_CONFIG_HOME/recall/supervisor.yaml, or
// ~/.config/recall/supervisor.yaml when XDG_CONFIG_HOME is unset or empty.
// It never touches the filesystem.
func SupervisorConfigPath() (string, error) {
	home, err := configHome()
	if err != nil {
		return "", fmt.Errorf("resolve supervisor config path: %w", err)
	}
	return SupervisorConfigPathIn(home), nil
}

// SupervisorConfigPathIn returns the supervisor config's path under the
// config home configHome: configHome/recall/supervisor.yaml. It is the one
// spelling of the path below the config home; SupervisorConfigPath resolves
// the config home and calls it. Pure: no environment, no filesystem.
func SupervisorConfigPathIn(configHome string) string {
	return filepath.Join(configHome, ConfigDirName, SupervisorConfigFileName)
}

// configHome returns the user's config home: $XDG_CONFIG_HOME, or
// ~/.config when XDG_CONFIG_HOME is unset or empty.
func configHome() (string, error) {
	if xdg := os.Getenv(ConfigHomeEnvVar); xdg != "" {
		return xdg, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config"), nil
}

// LoadSupervisorConfig reads and parses the supervisor config at path.
// Every validation failure is a *SupervisorConfigError whose Error() is the
// fixed-form refusal line. The one other error is an unresolvable default
// state directory (no serve.state_dir, no RECALL_STATE_DIR, no home).
func LoadSupervisorConfig(path string) (SupervisorConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return SupervisorConfig{}, &SupervisorConfigError{Path: path, Class: SupervisorConfigFileMissing}
		}
		return SupervisorConfig{}, &SupervisorConfigError{Path: path, Class: SupervisorConfigFileUnreadable}
	}
	return ParseSupervisorConfig(path, data)
}

// ParseSupervisorConfig parses supervisor config content. path is used only
// to name the file in a refusal; it is never read. Errors are as for
// LoadSupervisorConfig.
func ParseSupervisorConfig(path string, data []byte) (SupervisorConfig, error) {
	refuse := func(class SupervisorConfigClass) (SupervisorConfig, error) {
		return SupervisorConfig{}, &SupervisorConfigError{Path: path, Class: class}
	}

	root, ok := decodeSupervisorDocument(data)
	if !ok {
		return refuse(SupervisorConfigUnparsable)
	}

	p := newSupervisorParse()
	if root != nil {
		if root.Kind != yaml.MappingNode {
			return refuse(SupervisorConfigWrongType)
		}
		p.walkMapping("", root)
	}
	if class, found := firstSupervisorConfigClass(p.classes); found {
		return refuse(class)
	}

	cfg := SupervisorConfig{
		Serve:             SupervisorServeConfig{MCPPort: DefaultMCPPort},
		ReadinessBound:    DefaultReadinessBound,
		HeartbeatInterval: DefaultHeartbeatInterval,
	}
	if v, ok := p.ports[supKeyServeMCPPort]; ok {
		cfg.Serve.MCPPort = v
	}
	if v, ok := p.durations[supKeyReadinessBound]; ok {
		cfg.ReadinessBound = v
	}
	if v, ok := p.durations[supKeyHeartbeatInterval]; ok {
		cfg.HeartbeatInterval = v
	}
	if v, ok := p.durations[supKeyHeartbeatStaleness]; ok {
		if v <= cfg.HeartbeatInterval {
			return refuse(SupervisorConfigStalenessNotAboveInterval)
		}
		cfg.HeartbeatStaleness = v
	} else {
		cfg.HeartbeatStaleness = defaultHeartbeatStaleness(cfg.HeartbeatInterval)
	}

	if v, ok := p.paths[supKeyServeStateDir]; ok {
		cfg.Serve.StateDir = v
	} else {
		dir, err := defaultSupervisedStateDir()
		if err != nil {
			return SupervisorConfig{}, fmt.Errorf("supervisor config %q: no default state directory resolvable; set serve.state_dir to an absolute path", path)
		}
		cfg.Serve.StateDir = dir
	}
	if v, ok := p.paths[supKeyLogDir]; ok {
		cfg.LogDir = v
	} else {
		cfg.LogDir = filepath.Join(cfg.Serve.StateDir, DefaultSupervisorLogDirName)
	}
	return cfg, nil
}

// defaultHeartbeatStaleness is DefaultHeartbeatStalenessIntervals times
// interval, saturating instead of overflowing.
func defaultHeartbeatStaleness(interval time.Duration) time.Duration {
	if interval > math.MaxInt64/DefaultHeartbeatStalenessIntervals {
		return math.MaxInt64
	}
	return interval * DefaultHeartbeatStalenessIntervals
}

// defaultSupervisedStateDir applies recall's state-directory precedence
// with no flag (RECALL_STATE_DIR, else the documented default) and makes
// the result absolute. Unlike ResolveStateDir it never touches the
// filesystem: the config is validated before anything is created.
func defaultSupervisedStateDir() (string, error) {
	raw, _ := pickStateDir("")
	if raw == "" {
		return "", errors.New("no state directory resolvable")
	}
	return filepath.Abs(raw)
}

// Dotted names of the supervisor config's keys.
const (
	supKeyServe              = "serve"
	supKeyServeStateDir      = "serve.state_dir"
	supKeyServeMCPPort       = "serve.mcp_port"
	supKeyReadinessBound     = "readiness_bound"
	supKeyHeartbeatInterval  = "heartbeat_interval"
	supKeyHeartbeatStaleness = "heartbeat_staleness"
	supKeyLogDir             = "log_dir"
)

// supervisorKeyKind says how a key's value is checked and decoded.
type supervisorKeyKind int

const (
	supervisorKeySection  supervisorKeyKind = iota + 1 // a mapping of further keys
	supervisorKeyPath                                  // an absolute path
	supervisorKeyPort                                  // an integer in 1-65535
	supervisorKeyDuration                              // a positive Go duration
)

// supervisorSchema lists every key the file may hold, by dotted name. A
// key absent from this table is an unknown key.
var supervisorSchema = map[string]supervisorKeyKind{
	supKeyServe:              supervisorKeySection,
	supKeyServeStateDir:      supervisorKeyPath,
	supKeyServeMCPPort:       supervisorKeyPort,
	supKeyReadinessBound:     supervisorKeyDuration,
	supKeyHeartbeatInterval:  supervisorKeyDuration,
	supKeyHeartbeatStaleness: supervisorKeyDuration,
	supKeyLogDir:             supervisorKeyPath,
}

// supervisorParse accumulates the decoded values and every problem class
// found while walking the document.
type supervisorParse struct {
	classes   map[SupervisorConfigClass]bool
	paths     map[string]string
	ports     map[string]int
	durations map[string]time.Duration
}

func newSupervisorParse() *supervisorParse {
	return &supervisorParse{
		classes:   map[SupervisorConfigClass]bool{},
		paths:     map[string]string{},
		ports:     map[string]int{},
		durations: map[string]time.Duration{},
	}
}

// walkMapping checks each key of a mapping node against supervisorSchema.
// prefix is the dotted name of the enclosing section ("" at the root).
func (p *supervisorParse) walkMapping(prefix string, node *yaml.Node) {
	seen := map[string]bool{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		k, v := resolveAlias(node.Content[i]), resolveAlias(node.Content[i+1])
		// A key spelled with a dot would alias a nested schema name
		// ("serve.mcp_port" at the root); no real key contains one.
		if k.Kind != yaml.ScalarNode || strings.Contains(k.Value, ".") {
			p.classes[SupervisorConfigUnknownKey] = true
			continue
		}
		name := k.Value
		if prefix != "" {
			name = prefix + "." + name
		}
		if seen[name] {
			// Duplicate keys are invalid YAML (YAML 1.2, 3.2.1.1).
			p.classes[SupervisorConfigUnparsable] = true
			continue
		}
		seen[name] = true
		kind, known := supervisorSchema[name]
		if !known {
			p.classes[SupervisorConfigUnknownKey] = true
			continue
		}
		p.walkValue(name, kind, v)
	}
}

// walkValue checks and decodes one known key's value.
func (p *supervisorParse) walkValue(name string, kind supervisorKeyKind, v *yaml.Node) {
	if isEmptyYAMLValue(v) {
		p.classes[SupervisorConfigEmptyValue] = true
		return
	}
	if kind == supervisorKeySection {
		if v.Kind != yaml.MappingNode {
			p.classes[SupervisorConfigWrongType] = true
			return
		}
		p.walkMapping(name, v)
		return
	}
	if v.Kind != yaml.ScalarNode {
		p.classes[SupervisorConfigWrongType] = true
		return
	}
	switch kind {
	case supervisorKeyPath:
		if !filepath.IsAbs(v.Value) {
			p.classes[SupervisorConfigPathNotAbsolute] = true
			return
		}
		p.paths[name] = filepath.Clean(v.Value)
	case supervisorKeyPort:
		n, err := strconv.Atoi(v.Value)
		if err != nil || n < 1 || n > 65535 {
			p.classes[SupervisorConfigPortOutOfRange] = true
			return
		}
		p.ports[name] = n
	case supervisorKeyDuration:
		d, err := time.ParseDuration(v.Value)
		if err != nil {
			p.classes[SupervisorConfigMalformedDuration] = true
			return
		}
		if d <= 0 {
			p.classes[SupervisorConfigNonPositiveDuration] = true
			return
		}
		p.durations[name] = d
	}
}

// decodeSupervisorDocument parses data as exactly one YAML document and
// returns its root node, or nil for an empty document (no content, only
// comments, or an explicit null). ok is false when data is not parsable
// YAML or holds more than one document.
func decodeSupervisorDocument(data []byte) (root *yaml.Node, ok bool) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, errors.Is(err, io.EOF)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, false
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) == 0 {
		return nil, true
	}
	root = resolveAlias(doc.Content[0])
	if root.Kind == yaml.ScalarNode && root.ShortTag() == "!!null" {
		return nil, true
	}
	return root, true
}

// resolveAlias returns the node an alias refers to, or n itself.
func resolveAlias(n *yaml.Node) *yaml.Node {
	if n.Kind == yaml.AliasNode && n.Alias != nil {
		return n.Alias
	}
	return n
}

// isEmptyYAMLValue reports a key present with no value: YAML null (`key:`,
// `key: null`, `key: ~`) or a string that is empty or only whitespace.
func isEmptyYAMLValue(v *yaml.Node) bool {
	if v.Kind != yaml.ScalarNode {
		return false
	}
	if v.ShortTag() == "!!null" {
		return true
	}
	return strings.TrimSpace(v.Value) == ""
}
