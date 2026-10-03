// Package deploy holds recall's tracked deployment assets: the files
// install places on an operator's machine. Each asset is a plain file in
// this directory, so the Makefile can copy it by path, and is embedded here,
// so Go code (install, tests) reads the exact same bytes.
//
// Assets:
//
//   - supervisor.yaml: the documented supervisor config template (SR-3.5).
//     Install creates the operator's supervisor config from it only when
//     that file is absent. It loads as valid through the real loader.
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
