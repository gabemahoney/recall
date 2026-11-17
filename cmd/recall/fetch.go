package main

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/gabemahoney/recall/internal/core"
)

// newFetchCmd parses and renders fetch; validation, access and the fetch chain
// live in core. Caller declaration is environment, never a fresh parameter.
func newFetchCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		cursor string
		asJSON bool
		ids    []int64
	)
	cmd := &cobra.Command{
		Use:           "fetch <item-id>...",
		Short:         "Read full stored message text by item ID",
		Long:          core.FetchDescription,
		SilenceUsage:  true,
		SilenceErrors: true,
		Args: func(cmd *cobra.Command, args []string) error {
			// Parse every positional before RunE so type errors take the
			// root's cli_parse path, ahead of all core validation.
			ids = nil
			for _, arg := range args {
				id, err := strconv.ParseInt(arg, 10, 64)
				if err != nil {
					return fmt.Errorf("<item-id>: not an integer: %q", arg)
				}
				ids = append(ids, id)
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			req := core.FetchRequest{Cursor: cursor}
			if len(args) > 0 {
				req.IDs = &ids
			}
			if err := core.ValidateFetchRequest(req); err != nil {
				return posterCLIValidationError(err)
			}
			req.Caller = flags.callerDeclaration()

			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			deployment, err := membershipDeployment(cmd.Context(), stateDir, stderr)
			if err != nil {
				return err
			}
			response, err := core.FetchStateDir(cmd.Context(), stateDir, req, core.GatedVisibility(deployment))
			if err != nil {
				// Core refusals and cursor errors remain unstamped, so the
				// shared rejection recorder writes no invocation row.
				return posterCLICoreError(err)
			}
			if asJSON {
				return renderFetchJSON(stdout, response)
			}
			return renderFetchText(stdout, response)
		},
	}
	cmd.Flags().StringVar(&cursor, "cursor", "", "resume token from a prior fetch response (exclusive with <item-id>)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the response as JSON instead of readable text")
	return cmd
}

func renderFetchJSON(w io.Writer, response *core.FetchResponse) error {
	data, err := core.EncodeFetchResponse(response)
	if err != nil {
		return fmt.Errorf("encode fetch response: %w", err)
	}
	_, err = w.Write(data)
	return err
}

func renderFetchText(w io.Writer, response *core.FetchResponse) error {
	field := func(value string) string {
		if value == "" {
			return "-"
		}
		return value
	}
	for _, message := range response.Messages {
		timestamp := "-"
		if !message.Timestamp.IsZero() {
			timestamp = message.Timestamp.UTC().Format(time.RFC3339)
		}
		if _, err := fmt.Fprintf(w, "--- item %d  %s  %s  %s  %s  %s", message.ItemID,
			timestamp, field(message.Source), field(message.Scope), field(message.Author), field(message.SourceRef)); err != nil {
			return err
		}
		if message.TextOffset != nil && message.TextFullLength != nil {
			if _, err := fmt.Fprintf(w, "  piece %d..%d of %d", *message.TextOffset,
				*message.TextOffset+utf8.RuneCountInString(message.Text), *message.TextFullLength); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "\n%s\n", message.Text); err != nil {
			return err
		}
	}
	if len(response.NotFound) > 0 {
		if _, err := fmt.Fprintf(w, "--- not found: %s\n", fetchIDList(response.NotFound)); err != nil {
			return err
		}
	}
	if len(response.Changed) > 0 {
		if _, err := fmt.Fprintf(w, "--- changed: %s (fetch again without --cursor)\n", fetchIDList(response.Changed)); err != nil {
			return err
		}
	}
	return renderPaginationTrailer(w, response.HasMore, response.NextCursor, false)
}

func fetchIDList(ids []int64) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatInt(id, 10)
	}
	return strings.Join(values, ",")
}
