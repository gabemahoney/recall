package testkit

// Supervisor config builder (SR-18.2) and the harness config home
// (SR-18.3).
//
// Scope. This file owns every supervisor.yaml a test uses. No test file
// outside testkit writes supervisor YAML inline: it asks for a
// SupervisorConfigVariant and gets a SupervisorConfigFixture back.
//
//   - WriteSupervisorConfig writes one variant into a test-owned config
//     home under tb.TempDir(), at the path config.SupervisorConfigPath
//     resolves when XDG_CONFIG_HOME points at that home. Fixture.Setenv
//     (in-process) and Fixture.Env (subprocess) point the path helper at
//     it.
//   - Every value written comes from a named constant here or from a
//     test-owned directory; nothing is hand-typed per call site.
//   - Each refused variant carries a distinctive Sentinel, written into
//     the file as a value or key wherever the variant's problem allows it
//     and otherwise as a valid sibling log_dir. A refusal line containing
//     the sentinel has echoed configured content.
//   - SupervisorConfigRefusalCases maps every refused variant to the class
//     the loader must report. Tests iterate it rather than keeping their
//     own copy.
//   - HarnessConfigHome is the empty, read-only config home the serve
//     harness pins XDG_CONFIG_HOME to (see sanitisedServeEnv).
//
// Extending (later Epics): add a variant constant, its slug in
// supervisorVariantSlugs, its content in supervisorConfigDoc, and, for a
// refused variant, a SupervisorConfigRefusalCases row. New keys get a
// supervisorDoc field and a line in render.

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/deploy"
	"github.com/gabemahoney/recall/internal/config"
)

// Values the valid variants write. Each differs from its documented
// default, so a test can tell an honoured key from a default.
const (
	// SupervisorFixtureMCPPort is serve.mcp_port in the full variant. It
	// is never bound by the config tests; a test that starts a child
	// passes WithSupervisorMCPPort(PickFreePort()) instead.
	SupervisorFixtureMCPPort = 39217

	// SupervisorFixtureReadinessBound is readiness_bound in the full
	// variant.
	SupervisorFixtureReadinessBound = 90 * time.Second

	// SupervisorFixtureHeartbeatInterval is heartbeat_interval in every
	// variant that sets it.
	SupervisorFixtureHeartbeatInterval = 2 * time.Second

	// SupervisorFixtureHeartbeatStaleness is heartbeat_staleness in the
	// full variant: above the interval and deliberately not three
	// intervals, so an explicit value is distinguishable from the
	// default.
	SupervisorFixtureHeartbeatStaleness = 7 * time.Second

	// SupervisorFixturePortLowest and SupervisorFixturePortHighest are the
	// accepted serve.mcp_port bounds.
	SupervisorFixturePortLowest  = 1
	SupervisorFixturePortHighest = 65535

	// SupervisorFixturePortAboveRange is the refused port just above the
	// range; port 0 is the refused port just below it.
	SupervisorFixturePortAboveRange = SupervisorFixturePortHighest + 1
)

// Directory names inside a fixture's test-owned root.
const (
	// SupervisorFixtureConfigHomeName is the config home (the value for
	// XDG_CONFIG_HOME).
	SupervisorFixtureConfigHomeName = "config-home"

	// SupervisorFixtureStateDirName is serve.state_dir in the variants
	// that set it.
	SupervisorFixtureStateDirName = "state"

	// SupervisorFixtureLogDirName is log_dir in the full variant; it is
	// not the default ("logs" inside the state directory).
	SupervisorFixtureLogDirName = "supervisor-logs"
)

// supervisorSentinelPrefix starts every sentinel; the variant's slug
// completes it.
const supervisorSentinelPrefix = "svcfg-sentinel-"

// Supervisor config keys, as written.
const (
	supYAMLServe              = "serve"
	supYAMLStateDir           = "state_dir"
	supYAMLMCPPort            = "mcp_port"
	supYAMLReadinessBound     = "readiness_bound"
	supYAMLHeartbeatInterval  = "heartbeat_interval"
	supYAMLHeartbeatStaleness = "heartbeat_staleness"
	supYAMLLogDir             = "log_dir"

	// supYAMLEmptyString is a present key with an empty string value.
	supYAMLEmptyString = `""`
	// supYAMLDocumentSeparator starts a second YAML document.
	supYAMLDocumentSeparator = "---"
	// supYAMLNoKeysComment is the whole of the comments-only variant.
	supYAMLNoKeysComment = "# supervisor config with no keys: every default applies"
	// supYAMLIndent indents a key inside the serve section.
	supYAMLIndent = "  "
)

// supervisorConfigFilePerm is the mode of a written config file.
const supervisorConfigFilePerm os.FileMode = 0o600

// SupervisorConfigVariant is one supervisor config a test can ask for.
type SupervisorConfigVariant int

// Accepted variants.
const (
	// SupervisorVariantFull sets every Epic 3 key to a non-default value:
	// test-owned serve.state_dir and log_dir, and the SupervisorFixture*
	// port and durations.
	SupervisorVariantFull SupervisorConfigVariant = iota + 1

	// SupervisorVariantMinimal sets only serve.state_dir (test-owned);
	// every other key takes its default. It never resolves the default
	// state directory, so it is safe for a test that starts a child.
	SupervisorVariantMinimal

	// SupervisorVariantNoKeys is comments only: every key takes its
	// default, including serve.state_dir (pin RECALL_STATE_DIR first).
	SupervisorVariantNoKeys

	// SupervisorVariantEmptyFile is a zero-byte file; as NoKeys.
	SupervisorVariantEmptyFile

	// SupervisorVariantIntervalOnly sets serve.state_dir and
	// heartbeat_interval, leaving heartbeat_staleness to its default of
	// three intervals.
	SupervisorVariantIntervalOnly

	// SupervisorVariantTemplate is the tracked deploy template, byte for
	// byte (state_dir is commented out: pin RECALL_STATE_DIR first).
	SupervisorVariantTemplate

	// SupervisorVariantPortLowest and SupervisorVariantPortHighest are the
	// full variant with serve.mcp_port at each accepted bound.
	SupervisorVariantPortLowest
	SupervisorVariantPortHighest

	// SupervisorVariantStalenessJustAbove is the full variant with
	// heartbeat_staleness one nanosecond above heartbeat_interval.
	SupervisorVariantStalenessJustAbove
)

// Refused variants: one per validation class (the port range has one
// per side), then sub-cases of a class and a multi-problem file. Each
// is the full variant with one problem unless its comment says
// otherwise. SupervisorConfigRefusalCases gives each one's class.
const (
	// SupervisorVariantMissing writes no file (the config home exists).
	SupervisorVariantMissing SupervisorConfigVariant = iota + 100

	// SupervisorVariantUnreadable puts a directory at the config path.
	SupervisorVariantUnreadable

	// SupervisorVariantUnparsable leaves a quoted heartbeat_interval
	// unterminated.
	SupervisorVariantUnparsable

	// SupervisorVariantUnknownKey adds a top-level key not in the schema.
	SupervisorVariantUnknownKey

	// SupervisorVariantWrongType gives readiness_bound a list value.
	SupervisorVariantWrongType

	// SupervisorVariantEmptyValue sets heartbeat_interval to "".
	SupervisorVariantEmptyValue

	// SupervisorVariantRelativePath sets log_dir to a relative path.
	SupervisorVariantRelativePath

	// SupervisorVariantPortZero and SupervisorVariantPortAboveRange set
	// serve.mcp_port just outside each end of 1-65535.
	SupervisorVariantPortZero
	SupervisorVariantPortAboveRange

	// SupervisorVariantMalformedDuration sets readiness_bound to text
	// that is not a Go duration.
	SupervisorVariantMalformedDuration

	// SupervisorVariantNonPositiveDuration sets readiness_bound to 0s.
	SupervisorVariantNonPositiveDuration

	// SupervisorVariantStalenessEqualsInterval and
	// SupervisorVariantStalenessBelowInterval set heartbeat_staleness to
	// the interval and to one nanosecond below it.
	SupervisorVariantStalenessEqualsInterval
	SupervisorVariantStalenessBelowInterval

	// Sub-cases.

	// SupervisorVariantDuplicateKey repeats log_dir.
	SupervisorVariantDuplicateKey

	// SupervisorVariantSecondDocument appends a second YAML document.
	SupervisorVariantSecondDocument

	// SupervisorVariantDottedKey spells serve.mcp_port as one top-level
	// key.
	SupervisorVariantDottedKey

	// SupervisorVariantNonIntegerPort sets serve.mcp_port to text.
	SupervisorVariantNonIntegerPort

	// SupervisorVariantRootNotMapping is a top-level list, not a mapping.
	SupervisorVariantRootNotMapping

	// SupervisorVariantSeveralProblems combines an unknown key, port 0
	// and a malformed duration; the unknown key ranks first.
	SupervisorVariantSeveralProblems
)

// supervisorVariantSlugs names each variant (test names, sentinels).
var supervisorVariantSlugs = map[SupervisorConfigVariant]string{
	SupervisorVariantFull:                    "full",
	SupervisorVariantMinimal:                 "minimal",
	SupervisorVariantNoKeys:                  "no-keys",
	SupervisorVariantEmptyFile:               "empty-file",
	SupervisorVariantIntervalOnly:            "interval-only",
	SupervisorVariantTemplate:                "template",
	SupervisorVariantPortLowest:              "port-lowest",
	SupervisorVariantPortHighest:             "port-highest",
	SupervisorVariantStalenessJustAbove:      "staleness-just-above",
	SupervisorVariantMissing:                 "missing",
	SupervisorVariantUnreadable:              "unreadable",
	SupervisorVariantUnparsable:              "unparsable",
	SupervisorVariantUnknownKey:              "unknown-key",
	SupervisorVariantWrongType:               "wrong-type",
	SupervisorVariantEmptyValue:              "empty-value",
	SupervisorVariantRelativePath:            "relative-path",
	SupervisorVariantPortZero:                "port-zero",
	SupervisorVariantPortAboveRange:          "port-above-range",
	SupervisorVariantMalformedDuration:       "malformed-duration",
	SupervisorVariantNonPositiveDuration:     "non-positive-duration",
	SupervisorVariantStalenessEqualsInterval: "staleness-equals-interval",
	SupervisorVariantStalenessBelowInterval:  "staleness-below-interval",
	SupervisorVariantDuplicateKey:            "duplicate-key",
	SupervisorVariantSecondDocument:          "second-document",
	SupervisorVariantDottedKey:               "dotted-key",
	SupervisorVariantNonIntegerPort:          "non-integer-port",
	SupervisorVariantRootNotMapping:          "root-not-mapping",
	SupervisorVariantSeveralProblems:         "several-problems",
}

// String returns the variant's slug.
func (v SupervisorConfigVariant) String() string {
	if s, ok := supervisorVariantSlugs[v]; ok {
		return s
	}
	return fmt.Sprintf("supervisor-variant-%d", int(v))
}

// SupervisorConfigRefusalCase is one refused variant and the class the
// loader must report for it.
type SupervisorConfigRefusalCase struct {
	Variant SupervisorConfigVariant
	Class   config.SupervisorConfigClass
}

// SupervisorConfigRefusalCases lists every refused variant with its
// class: one per class first (in precedence order), then the sub-cases.
var SupervisorConfigRefusalCases = []SupervisorConfigRefusalCase{
	{SupervisorVariantMissing, config.SupervisorConfigFileMissing},
	{SupervisorVariantUnreadable, config.SupervisorConfigFileUnreadable},
	{SupervisorVariantUnparsable, config.SupervisorConfigUnparsable},
	{SupervisorVariantUnknownKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantWrongType, config.SupervisorConfigWrongType},
	{SupervisorVariantEmptyValue, config.SupervisorConfigEmptyValue},
	{SupervisorVariantRelativePath, config.SupervisorConfigPathNotAbsolute},
	{SupervisorVariantPortZero, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantPortAboveRange, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantMalformedDuration, config.SupervisorConfigMalformedDuration},
	{SupervisorVariantNonPositiveDuration, config.SupervisorConfigNonPositiveDuration},
	{SupervisorVariantStalenessEqualsInterval, config.SupervisorConfigStalenessNotAboveInterval},
	{SupervisorVariantStalenessBelowInterval, config.SupervisorConfigStalenessNotAboveInterval},
	{SupervisorVariantDuplicateKey, config.SupervisorConfigUnparsable},
	{SupervisorVariantSecondDocument, config.SupervisorConfigUnparsable},
	{SupervisorVariantDottedKey, config.SupervisorConfigUnknownKey},
	{SupervisorVariantNonIntegerPort, config.SupervisorConfigPortOutOfRange},
	{SupervisorVariantRootNotMapping, config.SupervisorConfigWrongType},
	{SupervisorVariantSeveralProblems, config.SupervisorConfigUnknownKey},
}

// SupervisorConfigFixture is a supervisor config written by
// WriteSupervisorConfig.
type SupervisorConfigFixture struct {
	// Variant is what was written.
	Variant SupervisorConfigVariant

	// ConfigHome is the test-owned value for XDG_CONFIG_HOME.
	ConfigHome string

	// Path is the config file's path inside ConfigHome: what
	// config.SupervisorConfigPath returns once ConfigHome is set.
	Path string

	// StateDir and LogDir are the test-owned serve.state_dir and log_dir
	// the variant writes, or "" when it leaves that key out (or writes it
	// with a refused value). Neither directory is created.
	StateDir string
	LogDir   string

	// MCPPort is the accepted serve.mcp_port written, or 0 when none is.
	MCPPort int

	// Sentinel is the distinctive text a refused variant plants in the
	// file. "" for accepted variants and for Missing and Unreadable,
	// which have no content.
	Sentinel string
}

// Env returns the "XDG_CONFIG_HOME=<ConfigHome>" entry that points a
// subprocess's path helper at the fixture. Append it after
// sanitisedServeEnv's pin (ServeOptions.Env); last wins.
func (f SupervisorConfigFixture) Env() string {
	return config.ConfigHomeEnvVar + "=" + f.ConfigHome
}

// Setenv points this process's path helper at the fixture for the rest
// of the test.
func (f SupervisorConfigFixture) Setenv(t *testing.T) {
	t.Helper()
	t.Setenv(config.ConfigHomeEnvVar, f.ConfigHome)
}

// SupervisorConfigOption adjusts what WriteSupervisorConfig writes.
type SupervisorConfigOption func(*supervisorConfigOptions)

type supervisorConfigOptions struct {
	mcpPort int
}

// WithSupervisorMCPPort sets serve.mcp_port for every variant whose
// problem is not the port: the full-based variants write port instead of
// SupervisorFixtureMCPPort, and Minimal and IntervalOnly add it. Use it
// with PickFreePort when the config starts a child.
func WithSupervisorMCPPort(port int) SupervisorConfigOption {
	return func(o *supervisorConfigOptions) { o.mcpPort = port }
}

// WriteSupervisorConfig writes variant v into a fresh test-owned config
// home under tb.TempDir() and returns where it went. It fails the test on
// any write error or an unknown variant.
func WriteSupervisorConfig(tb testing.TB, v SupervisorConfigVariant, opts ...SupervisorConfigOption) SupervisorConfigFixture {
	tb.Helper()
	var o supervisorConfigOptions
	for _, opt := range opts {
		opt(&o)
	}
	root := tb.TempDir()
	f := SupervisorConfigFixture{
		Variant:    v,
		ConfigHome: filepath.Join(root, SupervisorFixtureConfigHomeName),
	}
	f.Path = config.SupervisorConfigPathIn(f.ConfigHome)
	if err := os.MkdirAll(f.ConfigHome, 0o755); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): create config home: %v", v, err)
	}

	switch v {
	case SupervisorVariantMissing:
		return f
	case SupervisorVariantUnreadable:
		if err := os.MkdirAll(f.Path, 0o755); err != nil {
			tb.Fatalf("testkit.WriteSupervisorConfig(%s): create directory at config path: %v", v, err)
		}
		return f
	}

	data, err := supervisorConfigDoc(v, root, o, &f)
	if err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(f.Path), 0o755); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): create config dir: %v", v, err)
	}
	if err := os.WriteFile(f.Path, data, supervisorConfigFilePerm); err != nil {
		tb.Fatalf("testkit.WriteSupervisorConfig(%s): write: %v", v, err)
	}
	return f
}

// supervisorDoc is a supervisor config as rendered YAML scalars. A field
// left "" is omitted; a value written verbatim (quoted paths, lists,
// broken text) is already rendered.
type supervisorDoc struct {
	stateDir, mcpPort                                     string
	readinessBound, heartbeatInterval, heartbeatStaleness string
	logDir                                                string
	extraLines                                            []string
}

// render writes the document in schema order, then extraLines.
func (d supervisorDoc) render() []byte {
	var b strings.Builder
	line := func(indent, key, value string) {
		if value != "" {
			fmt.Fprintf(&b, "%s%s: %s\n", indent, key, value)
		}
	}
	if d.stateDir != "" || d.mcpPort != "" {
		b.WriteString(supYAMLServe + ":\n")
		line(supYAMLIndent, supYAMLStateDir, d.stateDir)
		line(supYAMLIndent, supYAMLMCPPort, d.mcpPort)
	}
	line("", supYAMLReadinessBound, d.readinessBound)
	line("", supYAMLHeartbeatInterval, d.heartbeatInterval)
	line("", supYAMLHeartbeatStaleness, d.heartbeatStaleness)
	line("", supYAMLLogDir, d.logDir)
	for _, l := range d.extraLines {
		b.WriteString(l + "\n")
	}
	return []byte(b.String())
}

// supervisorConfigDoc returns variant v's file content and records in f
// what it wrote. root is the fixture's test-owned root.
func supervisorConfigDoc(v SupervisorConfigVariant, root string, o supervisorConfigOptions, f *SupervisorConfigFixture) ([]byte, error) {
	stateDir := filepath.Join(root, SupervisorFixtureStateDirName)
	port := SupervisorFixtureMCPPort
	if o.mcpPort != 0 {
		port = o.mcpPort
	}
	sentinel := supervisorSentinelPrefix + v.String()
	sentinelDir := quoteYAML(filepath.Join(root, sentinel))
	interval := SupervisorFixtureHeartbeatInterval

	full := supervisorDoc{
		stateDir:           quoteYAML(stateDir),
		mcpPort:            strconv.Itoa(port),
		readinessBound:     SupervisorFixtureReadinessBound.String(),
		heartbeatInterval:  interval.String(),
		heartbeatStaleness: SupervisorFixtureHeartbeatStaleness.String(),
		logDir:             quoteYAML(filepath.Join(root, SupervisorFixtureLogDirName)),
	}
	// accept records the accepted values a full-based variant wrote.
	accept := func(d supervisorDoc, p int) []byte {
		f.StateDir, f.LogDir, f.MCPPort = stateDir, filepath.Join(root, SupervisorFixtureLogDirName), p
		d.mcpPort = strconv.Itoa(p)
		return d.render()
	}
	// refuse plants the sentinel as log_dir and records it.
	refuse := func(d supervisorDoc) []byte {
		f.Sentinel = sentinel
		d.logDir = sentinelDir
		return d.render()
	}
	// optionalPort is the port line for variants that write none unless
	// WithSupervisorMCPPort asks.
	optionalPort := ""
	if o.mcpPort != 0 {
		optionalPort = strconv.Itoa(o.mcpPort)
	}

	switch v {
	case SupervisorVariantFull:
		return accept(full, port), nil
	case SupervisorVariantPortLowest:
		return accept(full, SupervisorFixturePortLowest), nil
	case SupervisorVariantPortHighest:
		return accept(full, SupervisorFixturePortHighest), nil
	case SupervisorVariantStalenessJustAbove:
		d := full
		d.heartbeatStaleness = (interval + time.Nanosecond).String()
		return accept(d, port), nil
	case SupervisorVariantMinimal:
		f.StateDir, f.MCPPort = stateDir, o.mcpPort
		return supervisorDoc{stateDir: quoteYAML(stateDir), mcpPort: optionalPort}.render(), nil
	case SupervisorVariantIntervalOnly:
		f.StateDir, f.MCPPort = stateDir, o.mcpPort
		return supervisorDoc{stateDir: quoteYAML(stateDir), mcpPort: optionalPort, heartbeatInterval: interval.String()}.render(), nil
	case SupervisorVariantNoKeys:
		return []byte(supYAMLNoKeysComment + "\n"), nil
	case SupervisorVariantEmptyFile:
		return []byte{}, nil
	case SupervisorVariantTemplate:
		return deploy.SupervisorConfigTemplate(), nil

	case SupervisorVariantUnparsable:
		d := full
		d.heartbeatInterval = `"` + sentinel
		return refuse(d), nil
	case SupervisorVariantUnknownKey:
		d := full
		d.extraLines = []string{sentinel + ": " + sentinel}
		return refuse(d), nil
	case SupervisorVariantWrongType:
		d := full
		d.readinessBound = "[" + sentinel + "]"
		return refuse(d), nil
	case SupervisorVariantEmptyValue:
		d := full
		d.heartbeatInterval = supYAMLEmptyString
		return refuse(d), nil
	case SupervisorVariantRelativePath:
		d := full
		f.Sentinel = sentinel
		d.logDir = quoteYAML(filepath.Join(sentinel, SupervisorFixtureLogDirName))
		return d.render(), nil
	case SupervisorVariantPortZero:
		d := full
		d.mcpPort = "0"
		return refuse(d), nil
	case SupervisorVariantPortAboveRange:
		d := full
		d.mcpPort = strconv.Itoa(SupervisorFixturePortAboveRange)
		return refuse(d), nil
	case SupervisorVariantMalformedDuration:
		d := full
		d.readinessBound = sentinel
		return refuse(d), nil
	case SupervisorVariantNonPositiveDuration:
		d := full
		d.readinessBound = time.Duration(0).String()
		return refuse(d), nil
	case SupervisorVariantStalenessEqualsInterval:
		d := full
		d.heartbeatStaleness = interval.String()
		return refuse(d), nil
	case SupervisorVariantStalenessBelowInterval:
		d := full
		d.heartbeatStaleness = (interval - time.Nanosecond).String()
		return refuse(d), nil
	case SupervisorVariantDuplicateKey:
		d := full
		d.extraLines = []string{supYAMLLogDir + ": " + sentinelDir}
		f.Sentinel = sentinel
		return d.render(), nil
	case SupervisorVariantSecondDocument:
		d := full
		d.extraLines = []string{supYAMLDocumentSeparator, supYAMLLogDir + ": " + sentinelDir}
		f.Sentinel = sentinel
		return d.render(), nil
	case SupervisorVariantDottedKey:
		d := full
		d.extraLines = []string{supYAMLServe + "." + supYAMLMCPPort + ": " + strconv.Itoa(port)}
		return refuse(d), nil
	case SupervisorVariantNonIntegerPort:
		d := full
		d.mcpPort = sentinel
		return refuse(d), nil
	case SupervisorVariantRootNotMapping:
		f.Sentinel = sentinel
		return []byte("- " + sentinel + "\n"), nil
	case SupervisorVariantSeveralProblems:
		d := full
		d.mcpPort = "0"
		d.readinessBound = sentinel
		d.extraLines = []string{sentinel + ": " + sentinel}
		return refuse(d), nil
	}
	return nil, fmt.Errorf("unknown supervisor config variant %s", v)
}

// quoteYAML renders s as a YAML double-quoted scalar. Go's quoting is a
// subset YAML accepts for the ASCII paths written here.
func quoteYAML(s string) string {
	return strconv.Quote(s)
}

// harnessConfigHomeName is HarnessConfigHome's directory under the
// testkit stable root.
const harnessConfigHomeName = "harness-config-home"

// harnessConfigHomePerm makes the harness config home read-only, so a
// harness subprocess that tries to write a config there fails instead of
// leaving state for the next run.
const harnessConfigHomePerm os.FileMode = 0o555

var harnessConfigHomeOnce sync.Once

// HarnessConfigHome returns the config home every harness subprocess
// sees as XDG_CONFIG_HOME (sanitisedServeEnv). It is one stable, empty,
// read-only directory under the testkit stable root, shared by every
// test process: there is nothing in it to leak or race on, and no
// supervisor config under it, so the path helper resolves to a missing
// file rather than the developer's real one. The path is returned even if
// creating the directory failed; the pin must hold regardless.
func HarnessConfigHome() string {
	dir := filepath.Join(stableCacheBase, stableRootName, harnessConfigHomeName)
	harnessConfigHomeOnce.Do(func() {
		if _, err := StableBuildDir(harnessConfigHomeName); err == nil {
			_ = os.Chmod(dir, harnessConfigHomePerm)
		}
	})
	return dir
}
