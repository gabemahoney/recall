package main

// `recall annotate` binding (SR-7.2 + SR-7.1). This file wires the flag
// surface and hands off to core.AnnotateStateDir; there is no resolution,
// accumulation, or store import here (the SR-7.1 grep-audit —
// `grep -R internal/store cmd/` returns empty — depends on that
// discipline).
//
// Annotate is admin only in a connector deployment (core annotate.go):
// bots are read-only on messages. Every other caller gets
// `recall: admin caller required` on stderr, exit code 1, nothing on
// stdout, unstamped.
//
// # Flag surface
//
//	<item-id>                positional; internal item ID (int64, > 0).
//	                         Mutually exclusive with --source / --external-id.
//	--source <s>             +
//	--external-id <e>        together, the (source, external-id) reference
//	                         form. Both required if either is set.
//	--tag <t>                repeatable; bare tag annotation.
//	--set <k>=<v>            repeatable; kv annotation. Split on the FIRST
//	                         `=`, so a value may itself contain `=`. Missing
//	                         `=` or empty key is a parse error naming the
//	                         offending argument, and no core call is made.
//	--json                   emit AnnotateResult as JSON (E10 pre-mirror).
//
// SR-1.6 pin: no --remove / --delete / --untag / --clear / --detach /
// --unset / --drop / --purge flag is registered. The structural test in
// internal/core/annotate_no_remove_test.go walks this package with go/ast
// and fails if any such flag lands.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/serve"
)

// newAnnotateCmd registers the `annotate` subcommand.
//
// The global --state-dir, --principal and --principal-env flags are
// inherited from the root command.
func newAnnotateCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		source     string
		externalID string
		rawTags    []string
		rawSets    []string
		asJSON     bool
	)

	cmd := &cobra.Command{
		Use:   "annotate [item-id]",
		Short: "Attach tags and key/value entries to an item (admin only in a connector deployment)",
		Long: "Attach tags and key/value entries to an existing item. The item is named " +
			"either by its internal ID (positional argument) or by its (source, external-id) " +
			"pair via --source and --external-id; the two forms are mutually exclusive.\n" +
			"\n" +
			"In a connector deployment only admin may annotate: every other caller gets " +
			"\"admin caller required\". Bots are read-only on messages; they keep what they " +
			"want to remember in Topics (coming later). In open mode every call proceeds.\n" +
			"\n" +
			"Tags (--tag) and entries (--set key=value) are repeatable and additive: " +
			"re-attaching an identical tag or an exact (key,value) pair is an idempotent " +
			"no-op reported as such. Attaching the same key with a different value " +
			"accumulates a second row (multi-valued keys). No remove-flavored operation " +
			"exists on this surface by design (SR-1.6).\n" +
			"\n" +
			"--set values may contain '=': the split is on the FIRST '=' only. A --set " +
			"argument with no '=' or with an empty key is a parse error naming the value.",
		Args:          cobra.MaximumNArgs(1),
		SilenceUsage:  true,
		SilenceErrors: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}

			ref, err := parseAnnotateRef(args, source, externalID)
			if err != nil {
				return err
			}

			entries, err := parseSetEntries(rawSets)
			if err != nil {
				return err
			}

			req := core.AnnotateRequest{
				Ref:     ref,
				Tags:    append([]string(nil), rawTags...),
				Entries: entries,
				// The caller's declaration (--principal / --principal-env),
				// resolved once before RunE and passed through uninterpreted.
				// Only core reads it: the admin-only check (AuthorizeOperator
				// below, requireAnnotateAdmin inside core) and then the
				// access gate.
				Caller: flags.callerDeclaration(),
			}

			// SR-13 deployment (connectors.yaml, visibility.yaml and the
			// latch), resolved on EVERY invocation (SR-3.2, SR-3.3),
			// then core's admin-only check and the SR-11.3 caller gate
			// before the availability provider is opened or consulted. A
			// refusal prints exactly "recall: <text>" (no request_id
			// line) and exits 1, unstamped (no invocation-log row); no
			// annotation is written. The gate's outcome is the decision
			// that rides into core (GatedVisibility), which takes both
			// again for the write itself.
			deployment, err := core.ResolveDeploymentStateDir(cmd.Context(), stateDir)
			if err != nil {
				return err
			}
			// SR-15.1: in a connector deployment or under a config
			// error the admin secret is read on every invocation (this
			// command's own read, never serve's), before the caller
			// gate that compares it (or, under a config error, refuses);
			// a rejected or insecure secret writes its fixed message to
			// stderr ahead of any refusal. Open mode reads nothing.
			deployment = loadAdminSecret(deployment, stateDir, stderr, "recall:")
			// Admin only (core annotate.go): first, so every caller but
			// admin gets "admin caller required", the operator-command
			// refusal. It reads nothing; open mode proceeds.
			if err := deployment.AuthorizeOperator(req.Caller); err != nil {
				return err
			}
			// SR-11.3 caller gate and SR-12.1 visibility decision: the CLI
			// annotate's one seam for them. The decision is the gate's
			// outcome on this invocation's deployment: open in open and
			// disabled mode and for admin, an accepted caller's visible
			// set (an item outside it is the same not-found as a
			// nonexistent one, and nothing is written), or a refusal.
			// The early check reads the database read-only and creates
			// nothing. The binding computes no visibility.
			vis := core.GatedVisibility(deployment)
			if _, err := deployment.CallerVisibilityStateDir(cmd.Context(), stateDir, req.Caller); err != nil {
				return err
			}

			// SR-8 ingest-refusal gate (E15 D4): every process that
			// runs an annotate must consult the SR-8 provider BEFORE
			// touching the store so a down ingest path — most
			// importantly "upgrade in progress" — refuses the write
			// with the SAME reason string every other surface returns.
			// In a one-shot CLI the provider is built from the store
			// handle + sidecar health seams; tail signals are absent
			// by design (see serve.OpenOneshotAvailability's file
			// header). The provider's underlying store handle is
			// separate from the one AnnotateStateDir opens — SQLite
			// WAL journal mode makes concurrent reads safe.
			av, err := serve.OpenOneshotAvailability(stateDir, stderr)
			if err != nil {
				return err
			}
			defer func() { _ = av.Close() }()

			res, err := core.AnnotateStateDir(cmd.Context(), stateDir, req, vis,
				core.WithIngestAvailability(av.Provider),
			)
			if err != nil {
				// SR-8 ingest-refusal: surface the BARE reason string
				// so CLI stderr carries the reason CONSTANT verbatim
				// (cobra prefixes "Error: "). Same identity property
				// the query CLI upholds — the MCP tool returns it bare;
				// both surfaces read the same constant.
				var refusal *core.IngestRefusalError
				if errors.As(err, &refusal) {
					return errors.New(refusal.Reason)
				}
				return reshapeAnnotateError(err)
			}

			if asJSON {
				return renderAnnotateJSON(stdout, res)
			}
			return renderAnnotateText(stdout, res)
		},
	}

	// Context wiring so RunE has a cancellable context to hand core.
	cmd.SetContext(context.Background())

	f := cmd.Flags()
	f.StringVar(&source, "source", "",
		"source component of the (source, external-id) reference (paired with --external-id)")
	f.StringVar(&externalID, "external-id", "",
		"external-id component of the (source, external-id) reference (paired with --source)")
	f.StringArrayVar(&rawTags, "tag", nil,
		"bare tag to attach (repeatable)")
	f.StringArrayVar(&rawSets, "set", nil,
		"key/value entry to attach as key=value (repeatable; split on the first '=')")
	f.BoolVar(&asJSON, "json", false,
		"emit the AnnotateResult as JSON instead of a human confirmation")
	return cmd
}

// parseAnnotateRef enforces the mutually-exclusive reference form
// contract:
//
//   - exactly one positional argument, OR both --source and --external-id;
//   - mixing the two forms, supplying neither, or supplying only one of
//     the pair, is a validation error naming the conflict (SR-5.4 style).
//
// The positional argument is parsed as a strictly-positive int64.
func parseAnnotateRef(args []string, source, externalID string) (core.ItemRef, error) {
	havePositional := len(args) == 1
	haveSource := source != ""
	haveExternalID := externalID != ""
	haveExternalForm := haveSource || haveExternalID

	// Placement rule (shared with query.go/ingest.go per t2.d9w.4i.7z):
	// stamp cli_validation at the point the validation error value is
	// CONSTRUCTED. This helper owns every error it returns and they are all
	// pre-core input validation, so each is stamped inside the helper.
	// Error() byte-identity keeps stderr/exit code unchanged.
	if havePositional && haveExternalForm {
		return core.ItemRef{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
			"item reference: positional <item-id> and --source/--external-id are mutually exclusive; supply exactly one form")}
	}
	if !havePositional && !haveExternalForm {
		return core.ItemRef{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
			"item reference: supply either a positional <item-id> or both --source and --external-id")}
	}
	if havePositional {
		id, err := strconv.ParseInt(strings.TrimSpace(args[0]), 10, 64)
		if err != nil {
			return core.ItemRef{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
				"item reference: positional <item-id> %q: not a valid integer: %w", args[0], err)}
		}
		if id <= 0 {
			return core.ItemRef{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
				"item reference: positional <item-id> %q: must be > 0", args[0])}
		}
		return core.ItemRefByID(id), nil
	}
	if !haveSource || !haveExternalID {
		return core.ItemRef{}, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf(
			"item reference: --source and --external-id must be supplied together (got --source=%q, --external-id=%q)",
			source, externalID)}
	}
	return core.ItemRefByExternal(source, externalID), nil
}

// parseSetEntries splits each `--set key=value` occurrence on the FIRST
// `=` so a value may itself contain `=`. An argument with no `=` or an
// empty key is a validation error naming the offending value; the core
// call is NOT made on any parse error.
func parseSetEntries(raw []string) ([]core.AnnotateEntry, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]core.AnnotateEntry, 0, len(raw))
	for _, s := range raw {
		idx := strings.IndexByte(s, '=')
		if idx < 0 {
			// Stamped cli_validation inside the helper (placement rule in
			// parseAnnotateRef): both errors here are pre-core input
			// validation.
			return nil, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--set %q: expected key=value", s)}
		}
		key := s[:idx]
		val := s[idx+1:]
		if key == "" {
			return nil, &rejectionError{class: core.RejectionCLIValidation, err: fmt.Errorf("--set %q: empty key", s)}
		}
		out = append(out, core.AnnotateEntry{Key: key, Value: val})
	}
	return out, nil
}

// reshapeAnnotateError re-writes core.Annotate's typed errors into
// operator-facing messages. The core error strings are already
// informative; reshape only where the flag/argument name delivers a
// better signpost than the internal wording.
//
// BOUNDARY (t2.d9w.4i.7z): every error this function produces arrives FROM
// the core.AnnotateStateDir call — EmptyAnnotateError and
// InvalidAnnotationInputError originate in the core, so their reshapes are
// post-core and are NOT stamped cli_validation (SR-2.2 default-deny: no
// stamp => no row). The IngestRefusalError bare-reason return and the
// environment-resolution errors (resolveStateDir, OpenOneshotAvailability)
// in the RunE closure are likewise left unstamped.
func reshapeAnnotateError(err error) error {
	var empty *core.EmptyAnnotateError
	if errors.As(err, &empty) {
		return fmt.Errorf("at least one --tag or --set is required")
	}
	var inv *core.InvalidAnnotationInputError
	if errors.As(err, &inv) {
		switch inv.Field {
		case "tag":
			return fmt.Errorf("--tag at index %d: %s", inv.Index, inv.Reason)
		case "key":
			return fmt.Errorf("--set at index %d: key %s", inv.Index, inv.Reason)
		}
	}
	// Not-found and invalid-ref errors already carry a clear message;
	// surface them verbatim through the top-level "recall: <err>"
	// wrapper. Non-zero exit is handled by the caller returning err.
	return err
}
