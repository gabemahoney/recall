package main

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"
)

// newQueryCmd registers the `query` subcommand stub. The full implementation
// lands in a later Task (Task 5); this stub exists so `recall --help` lists
// `query` and the command tree is stable from the first commit.
//
// `--tag` and `--set` (E9) are declared repeatable via StringArray so that
// later work does not need to change the flag surface.
func newQueryCmd(flags *rootFlags, stdout, stderr io.Writer) *cobra.Command {
	var (
		tags []string
		sets []string
	)

	cmd := &cobra.Command{
		Use:   "query [terms...]",
		Short: "Query the recall index",
		Long:  "Query the recall index. Full implementation arrives in a later task.",
		RunE: func(cmd *cobra.Command, args []string) error {
			stateDir, err := resolveStateDir(flags)
			if err != nil {
				return err
			}
			_ = stateDir
			_ = tags
			_ = sets
			return fmt.Errorf("query: not implemented yet")
		},
	}

	cmd.Flags().StringArrayVar(&tags, "tag", nil, "restrict to tag (repeatable)")
	cmd.Flags().StringArrayVar(&sets, "set", nil, "restrict to set (repeatable)")
	return cmd
}
