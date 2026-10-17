// Package topicwritecontrol provides isolated, opt-in Topic write lifecycle
// controls for process tests. It never receives keys, values or caller data.
//
// Set RECALL_TOPIC_WRITE_CONTROL_DIR to a test-owned directory. Atomically
// create <operation>.arm containing {"attempt":1,"phase":"before_commit"}
// (or "after_commit"). Operations are add, remove, delete, alias_add,
// alias_remove and merge. Attempt is a positive, test-assigned label: use a
// fresh label for each attempted call, including after a serve restart.
// Arm only the call under observation, after setup; each arm is consumed once
// by rename to <operation>.claimed. A restart never reads a claimed control.
// Rearm only after observing the preceding acknowledgement.
//
// <operation>.<attempt>.<phase>.reached acknowledges the selected boundary.
// Its JSON contains only operation, attempt, phase and boundary. Release by
// creating the matching .release file, or cancel the request. Use a fresh
// directory/attempt label to prevent old acknowledgements or releases being
// reused. Invalid controls and filesystem failures fail the opted-in call;
// they never echo paths or configuration bytes to callers.
//
// Before-commit holds run after successful checks and SQL, immediately before
// the actual visible commit. No mutation is visible; cancellation rolls the
// transaction back. They intentionally extend a transaction's recorded hold,
// so never enable controls during production lock measurements. After-commit
// holds run after successful core completion and lease release, before any
// success response, with no database lock held. A staged no-op with no visible
// transaction reports boundary state_confirmation instead of visible_commit;
// its acknowledgement must not be used as evidence of a mutation's commit.
package topicwritecontrol

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const EnvVar = "RECALL_TOPIC_WRITE_CONTROL_DIR"

const (
	BeforeCommit = "before_commit"
	AfterCommit  = "after_commit"
)

type contextKey struct{}

type control struct {
	dir, operation string
	checked        bool
	visible        bool
	arm            *Arm
}

// Arm selects one attempt and one boundary; it contains no request data.
type Arm struct {
	Attempt int    `json:"attempt"`
	Phase   string `json:"phase"`
}

// Acknowledgement identifies an observed boundary without submitted text.
type Acknowledgement struct {
	Operation string `json:"operation"`
	Attempt   int    `json:"attempt"`
	Phase     string `json:"phase"`
	Boundary  string `json:"boundary"`
}

var errControl = errors.New("topic write control failed")

// WithOperation scopes a control to one write call. Unset controls allocate
// nothing and add no filesystem work to ordinary calls.
func WithOperation(ctx context.Context, operation string) context.Context {
	dir := os.Getenv(EnvVar)
	if dir == "" {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, &control{dir: dir, operation: operation})
}

// BeforeVisibleCommit is called only after a visible transaction's body has
// succeeded, before Commit. A refusal or staging fallback never consumes an arm.
func BeforeVisibleCommit(ctx context.Context) error {
	c, _ := ctx.Value(contextKey{}).(*control)
	if c == nil {
		return nil
	}
	c.visible = true
	return c.before(ctx, "visible_commit")
}

func (c *control) before(ctx context.Context, boundary string) error {
	if c.checked {
		return nil
	}
	c.checked = true
	if err := os.Rename(filepath.Join(c.dir, c.operation+".arm"), filepath.Join(c.dir, c.operation+".claimed")); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return errControl
	}
	f, err := os.Open(filepath.Join(c.dir, c.operation+".claimed"))
	if err != nil {
		return errControl
	}
	dec := json.NewDecoder(io.LimitReader(f, 1024))
	dec.DisallowUnknownFields()
	var arm Arm
	err = dec.Decode(&arm)
	var extra any
	end := dec.Decode(&extra)
	closeErr := f.Close()
	if err != nil || end != io.EOF || closeErr != nil || arm.Attempt < 1 || (arm.Phase != BeforeCommit && arm.Phase != AfterCommit) {
		return errControl
	}
	c.arm = &arm
	if arm.Phase == BeforeCommit {
		return c.wait(ctx, boundary)
	}
	return nil
}

// Complete runs after the successful write has returned and all store locks
// and staged-write resources have been released. It precedes success rendering
// on CLI and both MCP transports. Refused calls never reach this boundary.
func Complete(ctx context.Context) error {
	c, _ := ctx.Value(contextKey{}).(*control)
	if c == nil {
		return nil
	}
	boundary := "visible_commit"
	if !c.visible {
		boundary = "state_confirmation"
		if err := c.before(ctx, boundary); err != nil {
			return err
		}
	}
	if c.arm != nil && c.arm.Phase == AfterCommit {
		return c.wait(ctx, boundary)
	}
	return nil
}

func (c *control) wait(ctx context.Context, boundary string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stem := c.operation + "." + strconv.Itoa(c.arm.Attempt) + "." + c.arm.Phase
	pending := filepath.Join(c.dir, stem+".pending")
	f, err := os.OpenFile(pending, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errControl
	}
	err = json.NewEncoder(f).Encode(Acknowledgement{c.operation, c.arm.Attempt, c.arm.Phase, boundary})
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		return errControl
	}
	// Publish the complete acknowledgement atomically. Link also refuses a
	// stale acknowledgement instead of overwriting evidence from an old call.
	if err := os.Link(pending, filepath.Join(c.dir, stem+".reached")); err != nil {
		return errControl
	}
	if err := os.Remove(pending); err != nil {
		return errControl
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(c.dir, stem+".release")); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return errControl
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
