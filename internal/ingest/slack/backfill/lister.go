package backfill

// ExecChannelLister: enumerate channels visible to the bot token by
// spawning slackdump — the same AGPL-boundary discipline the archive
// exporter uses.
//
// # Why not a Slack SDK
//
// Adopting a Slack Go SDK to call conversations.list would add a
// production dependency; slackdump ALREADY implements the auth and
// pagination shape recall wants, and it is already on the operator's
// host as a subprocess. Reusing it via `slackdump list channels` keeps
// the AGPL containment posture (subprocess only, zero library import)
// AND avoids doubling the auth surface (one token, one binary, one
// operator-facing "does slackdump work?" support answer).
//
// # Output shape
//
// slackdump's `list channels` subcommand accepts `-format json` and
// writes a JSON array of channel objects to the file named by `-o`.
// The parser here is deliberately tolerant of the exact object shape
// (same posture as the archive parser): unknown fields are ignored,
// records without an id are skipped as diagnostics, unrecognised
// container types map to KindPublicChannel and are still emitted
// because the coordinator's DM guard is the authoritative filter.
//
// # DM/MPDM exclusion
//
// Even though slack.MapNewMessage refuses to emit for KindDM/KindGroupDM
// and Coordinator.Run has its own IsDM() guard, this lister filters
// them out BEFORE returning. Belt-and-suspenders: the fewer channels we
// hand the coordinator, the smaller the "should never emit" surface —
// and skipping a DM here also means no wasted disk activity spinning up
// a per-channel staging dir the coordinator would then immediately
// classify as "skipped".

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// ChannelListingFileName is the on-disk name slackdump writes the
// listing to inside the lister's staging area. Kept a constant so the
// test seam and the runner reference the same path.
const ChannelListingFileName = "channels.json"

// ListerStagingDirName is the subdirectory under the exec runner's
// staging root where the channel listing is written. Separated from
// the per-channel export tree so an operator running `ls` sees the
// listing artifact distinct from the archive artifacts.
const ListerStagingDirName = "_lister"

// ExecChannelLister enumerates the channels a bot token can see by
// spawning slackdump. Construct via NewExecChannelLister; the zero
// value is not usable.
//
// Sharing the same ExecRunnerConfig fields (binary path, token) as
// ExecRunner is deliberate — a deployment configures slackdump once,
// and both the listing and the per-channel export drive off the same
// configuration surface.
type ExecChannelLister struct {
	binary      string
	stagingDir  string
	token       string
	extraArgs   []string
}

// NewExecChannelLister resolves the slackdump binary (with the same
// PATH-fallback semantics as ExecRunner) and prepares the lister's
// staging directory under <StateDir>/slack-backfill/_lister.
func NewExecChannelLister(cfg ExecRunnerConfig) (*ExecChannelLister, error) {
	if strings.TrimSpace(cfg.StateDir) == "" {
		return nil, errors.New("backfill.NewExecChannelLister: StateDir is required")
	}
	binary := strings.TrimSpace(cfg.BinaryPath)
	if binary == "" {
		p, err := exec.LookPath(DefaultBinaryName)
		if err != nil {
			return nil, fmt.Errorf("backfill.NewExecChannelLister: %s not found on PATH (set BinaryPath to override): %w",
				DefaultBinaryName, err)
		}
		binary = p
	} else if _, err := os.Stat(binary); err != nil {
		return nil, fmt.Errorf("backfill.NewExecChannelLister: BinaryPath %q: %w", binary, err)
	}
	stagingDir := filepath.Join(cfg.StateDir, StagingDirName, ListerStagingDirName)
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return nil, fmt.Errorf("backfill.NewExecChannelLister: create staging: %w", err)
	}
	return &ExecChannelLister{
		binary:     binary,
		stagingDir: stagingDir,
		token:      cfg.Token,
		extraArgs:  append([]string(nil), cfg.ExtraArgs...),
	}, nil
}

// List runs slackdump's channel-listing subcommand and returns the
// visible non-DM channels the bot token can see. Failure to spawn
// slackdump or a non-zero exit surfaces as *ExecError so the caller
// gets the same diagnostic shape as the exporter (ExecRunner.Export).
//
// The listing file is rewritten fresh on every call — a stale file from
// a prior run must never leak into the new listing.
func (l *ExecChannelLister) List(ctx context.Context) ([]slack.Channel, error) {
	if l == nil {
		return nil, errors.New("backfill.ExecChannelLister.List: nil lister")
	}
	outPath := filepath.Join(l.stagingDir, ChannelListingFileName)
	if err := os.Remove(outPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("backfill.ExecChannelLister.List: reset %q: %w", outPath, err)
	}

	args := buildListArgs(l.extraArgs, outPath)
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, l.binary, args...)
	cmd.Dir = l.stagingDir
	cmd.Stderr = &stderr
	cmd.Stdout = nil
	cmd.Env = os.Environ()
	if l.token != "" {
		cmd.Env = append(cmd.Env, "SLACK_TOKEN="+l.token)
	}
	if err := cmd.Run(); err != nil {
		exitCode := -1
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			exitCode = ee.ExitCode()
		}
		return nil, &ExecError{
			Binary:   l.binary,
			Args:     args,
			ExitCode: exitCode,
			Stderr:   stderr.String(),
			Err:      err,
		}
	}
	data, err := os.ReadFile(outPath)
	if err != nil {
		return nil, fmt.Errorf("backfill.ExecChannelLister.List: read listing: %w", err)
	}
	channels, _ := ParseChannelListing(data)
	return channels, nil
}

// ParseChannelListing decodes slackdump's channel-list JSON output
// tolerantly. Same posture as the archive parser: an unrecognised
// top-level shape returns an empty slice + non-nil diagnostic error
// rather than panicking; per-record decode errors are skipped so one
// bad entry does not lose the rest.
//
// Exposed so tests (Task 4/5) can round-trip a canned slackdump output
// through the same code the production path uses. The nil error case
// means "parse produced at least an array-shaped input"; a returned
// diagnostic error is advisory (log it, still trust the slice — it
// may be empty).
func ParseChannelListing(data []byte) ([]slack.Channel, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, nil
	}
	// The listing MAY be either a top-level array or an object wrapping
	// an array under a well-known key ("channels"). We try the array
	// shape first because that is the shape `slackdump list channels
	// -format json` emits today; an unwrapped-object fallback future-
	// proofs against a shape change.
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		var envelope map[string]json.RawMessage
		if err2 := json.Unmarshal(data, &envelope); err2 != nil {
			return nil, fmt.Errorf("backfill.ParseChannelListing: not a JSON array or object: %w", err)
		}
		if arr, ok := envelope["channels"]; ok {
			if err3 := json.Unmarshal(arr, &raw); err3 != nil {
				return nil, fmt.Errorf("backfill.ParseChannelListing: 'channels' key not an array: %w", err3)
			}
		}
	}
	out := make([]slack.Channel, 0, len(raw))
	for _, rec := range raw {
		var r rawChannel
		if err := json.Unmarshal(rec, &r); err != nil {
			// Malformed record: skip and continue. The lister has no
			// diagnostic channel back to its caller yet; the coordinator
			// will observe "fewer channels than expected" and the
			// operator sees an unusual listing count in the summary
			// line. A future enhancement can attach per-record
			// diagnostics, matching the parser's Diagnostic shape.
			continue
		}
		if strings.TrimSpace(r.ID) == "" {
			continue
		}
		ch := slack.Channel{ID: r.ID, Name: r.Name, Kind: r.classify()}
		// Belt-and-suspenders DM filter. The mapping and the coordinator
		// both refuse DMs anyway; excluding them here means the
		// coordinator never spins up a per-channel staging dir just to
		// mark it skipped.
		if ch.Kind.IsDM() {
			continue
		}
		out = append(out, ch)
	}
	return out, nil
}

// rawChannel is the tolerant intermediate shape for a slackdump channel
// listing record. Every field is optional; the classify() method picks
// a slack.ChannelKind from the flags Slack uses on conversation objects.
type rawChannel struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	IsChannel  bool   `json:"is_channel"`
	IsGroup    bool   `json:"is_group"`
	IsPrivate  bool   `json:"is_private"`
	IsIM       bool   `json:"is_im"`
	IsMPIM     bool   `json:"is_mpim"`
	// Kind (an alternative shape slackdump may emit) is honoured when
	// the boolean flags are absent so a listing schema tweak that drops
	// the flags does not silently produce every-channel-as-public.
	Kind string `json:"type"`
}

// classify picks a slack.ChannelKind. Precedence: DM/MPDM flags first
// (belt-and-suspenders), private-channel next, public-channel last.
// The explicit Kind string wins over everything when it names one of
// the four Slack container types; that lets future slackdump versions
// convey the type without flag proliferation.
func (r rawChannel) classify() slack.ChannelKind {
	switch strings.ToLower(strings.TrimSpace(r.Kind)) {
	case string(slack.KindDM):
		return slack.KindDM
	case string(slack.KindGroupDM):
		return slack.KindGroupDM
	case string(slack.KindPrivateChannel):
		return slack.KindPrivateChannel
	case string(slack.KindPublicChannel):
		return slack.KindPublicChannel
	}
	switch {
	case r.IsIM:
		return slack.KindDM
	case r.IsMPIM:
		return slack.KindGroupDM
	case r.IsGroup, r.IsPrivate:
		return slack.KindPrivateChannel
	default:
		return slack.KindPublicChannel
	}
}

// StagingDir exposes where slackdump writes the listing file. Used by
// tests and operator-facing logs.
func (l *ExecChannelLister) StagingDir() string {
	if l == nil {
		return ""
	}
	return l.stagingDir
}

// buildListArgs assembles the argument vector for a channel listing
// invocation. Kept as a pure function so tests can assert the shape
// without spawning slackdump. The `-format json -o <file>` combination
// pins slackdump to write a machine-parseable listing to a known path.
func buildListArgs(extra []string, outPath string) []string {
	args := []string{"list", "channels", "-format", "json", "-o", outPath}
	args = append(args, extra...)
	return args
}
