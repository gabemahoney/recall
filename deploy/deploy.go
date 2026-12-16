// Package deploy holds recall's tracked deployment assets: the files
// install places on an operator's machine. Each asset is a plain file in
// this directory, so the Makefile can copy it by path, and is embedded here,
// so Go code (install, tests) reads the exact same bytes.
//
// Assets:
//
//   - supervisor.yaml: the documented supervisor config template.
//     Install creates the operator's supervisor config from it only when
//     that file is absent. Its embedder and chunker paths and
//     embedder.model_id are empty, so the real loader refuses it verbatim
//     (empty value) until the operator fills them in; filled in, it loads
//     as valid. It holds no user path, device UUID or host name.
//
//   - recall-supervise-loop: the flock-guarded respawn loop that keeps
//     `recall supervise run` running. Its header is its
//     contract: arguments, environment, files, exit codes and test-only
//     timing overrides. Install puts it beside the binary.
//
//   - recall-supervise-start: the documented start command. It clears the
//     explicit-stop marker and starts the loop in a new session with a
//     minimal environment (listed in its header), then returns. Install
//     puts it beside the binary.
//
//   - recall-supervise.desktop: recall's autostart entry template. Its
//     Exec runs the start command; install writes it into the autostart
//     directory with AutostartBinDirPlaceholder replaced by the absolute
//     install bin directory, so the tracked file holds no user path.
//
//   - recall-supervise.service: user service template; install renders the
//     binary directory and enables it with a default.target.wants link.
//
// This package imports nothing from recall.
package deploy

import _ "embed"

// SupervisorConfigTemplateFile is the template's file name in this
// directory.
const SupervisorConfigTemplateFile = "supervisor.yaml"

//go:embed supervisor.yaml
var supervisorConfigTemplate []byte

// SupervisorConfigTemplate returns a copy of the supervisor config
// template's bytes, exactly as tracked.
func SupervisorConfigTemplate() []byte {
	return append([]byte(nil), supervisorConfigTemplate...)
}

// Respawn-loop, start-command and autostart-entry file names in this
// directory. Install keeps the same names at the destination.
const (
	RespawnLoopFile    = "recall-supervise-loop"
	StartCommandFile   = "recall-supervise-start"
	AutostartEntryFile = "recall-supervise.desktop"
	ServiceUnitFile    = "recall-supervise.service"
)

// AutostartBinDirPlaceholder is the text in the autostart entry template
// that install replaces with its absolute install bin directory.
const AutostartBinDirPlaceholder = "@RECALL_INSTALL_BIN_DIR@"

//go:embed recall-supervise-loop
var respawnLoopScript []byte

//go:embed recall-supervise-start
var startCommandScript []byte

//go:embed recall-supervise.desktop
var autostartEntryTemplate []byte

// RespawnLoopScript returns a copy of the respawn-loop script's bytes,
// exactly as tracked.
func RespawnLoopScript() []byte {
	return append([]byte(nil), respawnLoopScript...)
}

// StartCommandScript returns a copy of the start command script's bytes,
// exactly as tracked.
func StartCommandScript() []byte {
	return append([]byte(nil), startCommandScript...)
}

// AutostartEntryTemplate returns a copy of the autostart entry template's
// bytes, exactly as tracked (AutostartBinDirPlaceholder not yet
// replaced).
func AutostartEntryTemplate() []byte {
	return append([]byte(nil), autostartEntryTemplate...)
}

//go:embed recall-supervise.service
var serviceUnitTemplate []byte

// ServiceUnitTemplate returns the user unit with its install placeholder.
func ServiceUnitTemplate() []byte {
	return append([]byte(nil), serviceUnitTemplate...)
}
