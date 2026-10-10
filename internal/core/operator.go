package core

// The operator-command authorization check (SR-12.6, SR-3.4, SR-13.1,
// SR-15.1, decision 50).
//
// Operator commands (every CLI command behind the admin gate,
// cmd/recall/admingate.go) act on the state directory as a whole, so in
// a deployment where callers are told apart only admin may run them.
// Annotate, the one message write, takes the same check on both
// surfaces (annotate.go): bots are read-only on messages.
//
//   - open mode: every call proceeds and the declaration is ignored. The
//     secrets file is never read (Deployment.LoadAdminSecret leaves an
//     open deployment unchanged), so open-mode output stays byte-identical
//     (SR-17);
//   - a connector deployment, enforced or disabled, or a config error
//     (any invalid recall config file, an invalid pair, or a missing
//     connectors.yaml over instance data): only a declaration that
//     matches the admin secret (Deployment.isAdmin, the constant-time
//     compare the caller gate uses) proceeds. Every other call, declared
//     or not, a wrong admin secret included, gets one refusal value,
//     *OperatorRefusalError with RefusalAdminCallerRequired;
//   - a deployment that was never resolved (the zero Kind) or of an
//     unknown kind fails closed with the same refusal.
//
// The check reads nothing: the binding resolves the deployment and loads
// its admin secret (Deployment.LoadAdminSecret, the one secrets-file
// loader) before calling it, as it does for the read gate. A deployment
// whose secret was not loaded has admin disabled, so it refuses everyone:
// it fails closed.
//
// Unlike the read gate, a config error does not refuse admin: an operator
// command never reads messages for a caller, and admin is the one caller
// who may repair the state directory. Disabled mode does not open the
// commands to everyone either: SR-12.6 applies in every connector
// deployment, whether enforcement is on or off.
//
// # What a refusal carries
//
// Exactly its fixed text: never the declared value, never a word about
// why the declaration did not match. The CLI renders it as
// `recall: admin caller required` on stderr with exit code 1 and nothing
// on stdout; recall_annotate returns the bare text as a tool error, as it
// does an access refusal. It is not an invocation-log rejection: the
// closed five-class set is unchanged (SR-11.3).

import "errors"

// RefusalAdminCallerRequired is the fixed refusal text of an operator
// command or an annotate run by anyone but admin in a connector
// deployment or under a config error (SR-12.6). It never echoes a
// declared value.
const RefusalAdminCallerRequired = "admin caller required"

// ErrAdminCallerRequired is the sentinel every OperatorRefusalError
// unwraps to.
var ErrAdminCallerRequired = errors.New("recall: operator command refused")

// OperatorRefusalError is the operator-command check's refusal. Error()
// is exactly RefusalAdminCallerRequired.
type OperatorRefusalError struct{}

// Error returns RefusalAdminCallerRequired.
func (e *OperatorRefusalError) Error() string { return RefusalAdminCallerRequired }

// Unwrap so errors.Is(err, ErrAdminCallerRequired) succeeds.
func (e *OperatorRefusalError) Unwrap() error { return ErrAdminCallerRequired }

// AuthorizeOperator is the operator-command check (see the file comment)
// for caller in deployment d, whose admin secret the binding loaded with
// LoadAdminSecret: nil when the command may proceed, and an
// *OperatorRefusalError otherwise. It reads nothing and never fails for
// any other reason.
func (d Deployment) AuthorizeOperator(caller CallerDeclaration) error {
	switch d.Kind {
	case DeploymentOpen:
		return nil
	case DeploymentConnector, DeploymentConfigError:
		if d.isAdmin(caller) {
			return nil
		}
	}
	return &OperatorRefusalError{}
}
