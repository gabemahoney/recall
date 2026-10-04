package backlog

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/gabemahoney/recall/internal/config"
)

// Production is what this process can learn about recall's production
// deployment, read-only: the state directories a production serve may
// use and the MCP ports it may listen on. The generator and the drain
// driver refuse to touch any of them.
type Production struct {
	// StateDirs are absolute, cleaned paths: the documented default
	// state directory (XDG_DATA_HOME aware), RECALL_STATE_DIR when set,
	// and serve.state_dir from the supervisor config when one exists.
	StateDirs []string

	// MCPPorts are config.DefaultMCPPort plus serve.mcp_port from the
	// supervisor config when one exists.
	MCPPorts []int

	// SupervisorConfigPath is where the supervisor config was looked
	// for (config.SupervisorConfigPath). SupervisorConfigFound reports
	// whether it existed and loaded.
	SupervisorConfigPath  string
	SupervisorConfigFound bool
}

// LookupProduction resolves Production. It reads the supervisor config
// (located with config.SupervisorConfigPath, read with
// config.LoadSupervisorConfig) and never writes anything.
//
// A supervisor config that exists but does not load is an error: the
// production state directory and MCP port it names cannot be known, so
// nothing may proceed until the operator fixes it. A missing config is
// not an error; the defaults still apply.
func LookupProduction() (Production, error) {
	var p Production

	def, err := config.DefaultStateDir()
	if err != nil {
		return p, fmt.Errorf("resolve the production state directory: %w", err)
	}
	p.addStateDir(def)
	if env := os.Getenv(config.StateDirEnvVar); env != "" {
		p.addStateDir(env)
	}
	p.MCPPorts = []int{config.DefaultMCPPort}

	path, err := config.SupervisorConfigPath()
	if err != nil {
		return p, fmt.Errorf("locate the supervisor config: %w", err)
	}
	p.SupervisorConfigPath = path
	if _, statErr := os.Stat(path); errors.Is(statErr, fs.ErrNotExist) {
		return p, nil
	}
	cfg, err := config.LoadSupervisorConfig(path)
	if err != nil {
		return p, fmt.Errorf("the supervisor config at %s does not load, so the production state directory and MCP port are unknown: %w", path, err)
	}
	p.SupervisorConfigFound = true
	p.addStateDir(cfg.Serve.StateDir)
	if cfg.Serve.MCPPort != config.DefaultMCPPort {
		p.MCPPorts = append(p.MCPPorts, cfg.Serve.MCPPort)
	}
	return p, nil
}

func (p *Production) addStateDir(dir string) {
	if dir == "" {
		return
	}
	abs := resolvePath(dir)
	for _, d := range p.StateDirs {
		if d == abs {
			return
		}
	}
	p.StateDirs = append(p.StateDirs, abs)
}

// RefuseStateDir returns an error when dir is, is inside, or contains a
// production state directory.
func (p Production) RefuseStateDir(dir string) error {
	target := resolvePath(dir)
	for _, prod := range p.StateDirs {
		if pathWithin(target, prod) || pathWithin(prod, target) {
			return fmt.Errorf("refusing %s: it overlaps recall's production state directory %s", target, prod)
		}
	}
	return nil
}

// RefusePort returns an error when port is a production MCP port.
func (p Production) RefusePort(port int) error {
	for _, prod := range p.MCPPorts {
		if port == prod {
			return fmt.Errorf("refusing MCP port %d: it is the production serve's MCP port", port)
		}
	}
	return nil
}

// resolvePath returns path made absolute and cleaned, with symlinks
// resolved in the longest prefix that exists, so two spellings of one
// directory compare equal.
func resolvePath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = filepath.Clean(path)
	}
	existing, rest := abs, ""
	for {
		if resolved, err := filepath.EvalSymlinks(existing); err == nil {
			if rest == "" {
				return resolved
			}
			return filepath.Join(resolved, rest)
		}
		parent := filepath.Dir(existing)
		if parent == existing {
			return abs
		}
		rest = filepath.Join(filepath.Base(existing), rest)
		existing = parent
	}
}

// pathWithin reports whether path is base or lies below it.
func pathWithin(path, base string) bool {
	if path == base {
		return true
	}
	rel, err := filepath.Rel(base, path)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
