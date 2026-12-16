package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
)

// The closed states of a one-time Cutover Purge.
const (
	ConnectorPurgeStatePending = "pending"
	ConnectorPurgeStateRunning = "running"
	ConnectorPurgeStateDone    = "done"
)

// ConnectorPurge is durable independently of connector health. Zero times
// mean absent. ConversationCount is meaningful only once fixed, and remains
// the original count as unfinished rows shrink. RefusedPopulationSize is
// meaningful only with RefusedAt, while pending.
type ConnectorPurge struct {
	Instance              string
	State                 string
	RefusedAt             time.Time
	RefusedPopulationSize int64
	FixedAt               time.Time
	ConversationCount     int64
	CompletedAt           time.Time
}

const connectorPurgeColumns = `instance, state, refused_at, refused_population_size,
	fixed_at, conversation_count, completed_at`

// listConnectorPurges reads only durable lifecycle scalars, using the status
// caller's read snapshot. It never reads population or unfinished-set members.
func listConnectorPurges(ctx context.Context, q queryer) ([]ConnectorPurge, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+connectorPurgeColumns+` FROM connector_purges ORDER BY instance ASC`)
	if err != nil {
		return nil, connectorPurgeError(ctx, "status read", err)
	}
	defer rows.Close()
	var out []ConnectorPurge
	for rows.Next() {
		purge, err := scanConnectorPurge(rows)
		if err != nil {
			return nil, connectorPurgeError(ctx, "status read", err)
		}
		out = append(out, purge)
	}
	if err := rows.Err(); err != nil {
		return nil, connectorPurgeError(ctx, "status read", err)
	}
	if err := rows.Close(); err != nil {
		return nil, connectorPurgeError(ctx, "status read", err)
	}
	return out, nil
}

// GetConnectorPurge returns the record without requiring a health row.
// ErrNotFound means initialization has never committed, not an empty population.
func (s *Store) GetConnectorPurge(ctx context.Context, instance string) (ConnectorPurge, error) {
	if err := ident.ValidateInstanceName(instance); err != nil {
		return ConnectorPurge{}, err
	}
	p, err := scanConnectorPurge(s.db.QueryRowContext(ctx,
		`SELECT `+connectorPurgeColumns+` FROM connector_purges WHERE instance = ?`, instance))
	if errors.Is(err, sql.ErrNoRows) {
		return ConnectorPurge{}, ErrNotFound
	}
	if err != nil {
		return ConnectorPurge{}, connectorPurgeError(ctx, "read", err)
	}
	return p, nil
}

// EnsureConnectorPurge atomically creates pending and captures every stored
// conversation of instance, included or deselected. Existing records in any
// state are returned unchanged: even an empty population is captured only once.
func (s *Store) EnsureConnectorPurge(ctx context.Context, instance string) (ConnectorPurge, error) {
	if err := ident.ValidateInstanceName(instance); err != nil {
		return ConnectorPurge{}, err
	}
	var p ConnectorPurge
	_, err := s.runTopicTx(ctx, TopicTxConnectorPurgeState, func(t *topicTx) error {
		var err error
		p, err = scanConnectorPurge(t.QueryRowContext(ctx,
			`SELECT `+connectorPurgeColumns+` FROM connector_purges WHERE instance = ?`, instance))
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := validatePurgeConversations(ctx, t, instance, false); err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurge, TopicStmtInsert,
			`INSERT INTO connector_purges (instance, state) VALUES (?, ?)`, instance, ConnectorPurgeStatePending); err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurgePopulation, TopicStmtInsert, `
			INSERT INTO connector_purge_population (instance, conversation_ref)
			SELECT instance, ref FROM conversations WHERE instance = ?`, instance); err != nil {
			return err
		}
		p = ConnectorPurge{Instance: instance, State: ConnectorPurgeStatePending}
		return nil
	})
	if err != nil {
		return ConnectorPurge{}, connectorPurgeError(ctx, "initialize", err)
	}
	return p, nil
}

// FixConnectorPurge evaluates only a pending purge, using the saved population
// minus listingRefs. The caller must supply this cycle's successfully recorded,
// exhaustive listing; it is checked against the current included set. This
// method cannot establish the connector's exhaustiveness. Every reference is
// validated even for an already fixed purge. No caller supplies a count/state.
//
// A whole nonempty population is refused, with a durable time and population
// size. Otherwise the exact set/count/time are fixed once, the population and
// refusal are cleared, and an empty set completes in the same commit.
func (s *Store) FixConnectorPurge(ctx context.Context, instance string, listingRefs []string, at time.Time) (ConnectorPurge, error) {
	if err := validatePurgeTime(instance, at); err != nil {
		return ConnectorPurge{}, err
	}
	seen := make(map[string]bool, len(listingRefs))
	for _, ref := range listingRefs {
		r, err := ident.ParseConversationRef(ref)
		if err != nil || r.Instance != instance || seen[ref] {
			return ConnectorPurge{}, errors.New("store: invalid purge listing reference")
		}
		seen[ref] = true
	}
	// A string slice is always JSON-marshalable; nil is normalized to an
	// empty array so the SQL relation is the same for either empty input.
	refs := append([]string{}, listingRefs...)
	listing, err := json.Marshal(refs)
	if err != nil {
		return ConnectorPurge{}, errors.New("store: encode purge listing failed")
	}
	at = time.Unix(at.Unix(), 0).UTC()
	var p ConnectorPurge
	_, err = s.runTopicTx(ctx, TopicTxConnectorPurgeState, func(t *topicTx) error {
		var err error
		p, err = scanConnectorPurge(t.QueryRowContext(ctx,
			`SELECT `+connectorPurgeColumns+` FROM connector_purges WHERE instance = ?`, instance))
		if err != nil || p.State != ConnectorPurgeStatePending {
			return err
		}
		var recorded bool
		if err := t.QueryRowContext(ctx, `SELECT
			NOT EXISTS (SELECT 1 FROM json_each(?) l WHERE NOT EXISTS (
				SELECT 1 FROM conversations c WHERE c.instance = ? AND c.ref = l.value AND c.included = 1))
			AND NOT EXISTS (SELECT 1 FROM conversations c WHERE c.instance = ? AND c.included = 1
				AND c.ref NOT IN (SELECT value FROM json_each(?)))`,
			string(listing), instance, instance, string(listing)).Scan(&recorded); err != nil {
			return err
		}
		if !recorded {
			return errors.New("purge listing is not the recorded listing")
		}
		if err := validatePurgeConversations(ctx, t, instance, true); err != nil {
			return err
		}
		var population, candidate int64
		if err := t.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(p.conversation_ref NOT IN (
			SELECT value FROM json_each(?))), 0)
			FROM connector_purge_population p WHERE p.instance = ?`, string(listing), instance).
			Scan(&population, &candidate); err != nil {
			return err
		}
		if population > 0 && candidate == population {
			if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurge, TopicStmtUpdate, `
				UPDATE connector_purges SET refused_at = ?, refused_population_size = ? WHERE instance = ?`,
				at.Unix(), population, instance); err != nil {
				return err
			}
			p.RefusedAt, p.RefusedPopulationSize = at, population
			return nil
		}
		if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurgeConversation, TopicStmtInsert, `
			INSERT INTO connector_purge_conversations (instance, conversation_ref)
			SELECT p.instance, p.conversation_ref FROM connector_purge_population p
			WHERE p.instance = ? AND p.conversation_ref NOT IN (SELECT value FROM json_each(?))`,
			instance, string(listing)); err != nil {
			return err
		}
		if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurgePopulation, TopicStmtDelete,
			`DELETE FROM connector_purge_population WHERE instance = ?`, instance); err != nil {
			return err
		}
		p = ConnectorPurge{Instance: instance, State: ConnectorPurgeStateRunning, FixedAt: at, ConversationCount: candidate}
		if candidate == 0 {
			p.State, p.CompletedAt = ConnectorPurgeStateDone, at
		}
		_, err = t.execBookkeeping(ctx, TopicBookConnectorPurge, TopicStmtUpdate, `
			UPDATE connector_purges SET state = ?, refused_at = NULL, refused_population_size = NULL,
				fixed_at = ?, conversation_count = ?, completed_at = ? WHERE instance = ?`,
			p.State, at.Unix(), candidate, nullUnix(p.CompletedAt), instance)
		return err
	})
	if err != nil {
		return ConnectorPurge{}, connectorPurgeError(ctx, "fix", err)
	}
	return p, nil
}

// CompleteConnectorPurge records completion in its own transaction, only for
// a running purge with no unfinished conversations. Pending and done are no-ops.
// In particular, the crash gap after the last delete requires no extra batch.
func (s *Store) CompleteConnectorPurge(ctx context.Context, instance string, at time.Time) (ConnectorPurge, error) {
	if err := validatePurgeTime(instance, at); err != nil {
		return ConnectorPurge{}, err
	}
	at = time.Unix(at.Unix(), 0).UTC()
	var p ConnectorPurge
	_, err := s.runTopicTx(ctx, TopicTxConnectorPurgeState, func(t *topicTx) error {
		var err error
		p, err = scanConnectorPurge(t.QueryRowContext(ctx,
			`SELECT `+connectorPurgeColumns+` FROM connector_purges WHERE instance = ?`, instance))
		if err != nil || p.State != ConnectorPurgeStateRunning {
			return err
		}
		var remaining bool
		if err := t.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM connector_purge_conversations WHERE instance = ?)`, instance).Scan(&remaining); err != nil {
			return err
		}
		if remaining {
			return nil
		}
		if _, err := t.execBookkeeping(ctx, TopicBookConnectorPurge, TopicStmtUpdate,
			`UPDATE connector_purges SET state = ?, completed_at = ? WHERE instance = ?`,
			ConnectorPurgeStateDone, at.Unix(), instance); err != nil {
			return err
		}
		p.State, p.CompletedAt = ConnectorPurgeStateDone, at
		return nil
	})
	if err != nil {
		return ConnectorPurge{}, connectorPurgeError(ctx, "complete", err)
	}
	return p, nil
}

func validatePurgeTime(instance string, at time.Time) error {
	if err := ident.ValidateInstanceName(instance); err != nil {
		return err
	}
	if at.IsZero() || at.Year() < 1 || at.Year() > 9999 || time.Unix(at.Unix(), 0).IsZero() {
		return errors.New("store: invalid purge timestamp")
	}
	return nil
}

// Validate stored identities before copying them into a purge table. Scope
// is in SQL; ownership and the native/reference correspondence are checked too.
func validatePurgeConversations(ctx context.Context, t *topicTx, instance string, population bool) error {
	q := `SELECT ref, instance, native_id FROM conversations WHERE instance = ?`
	if population {
		q = `SELECT p.conversation_ref, c.instance, c.native_id
			FROM connector_purge_population p LEFT JOIN conversations c ON c.ref = p.conversation_ref
			WHERE p.instance = ?`
	}
	rows, err := t.QueryContext(ctx, q, instance)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ref, owner, native string
		if err := rows.Scan(&ref, &owner, &native); err != nil {
			return err
		}
		parsed, err := ident.ParseConversationRef(ref)
		if err != nil || parsed.Instance != instance || owner != instance || parsed.Native != native {
			return errors.New("invalid stored purge conversation")
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return rows.Close()
}

func scanConnectorPurge(r rowScanner) (ConnectorPurge, error) {
	var p ConnectorPurge
	var refused, population, fixed, count, completed sql.NullInt64
	if err := r.Scan(&p.Instance, &p.State, &refused, &population, &fixed, &count, &completed); err != nil {
		return ConnectorPurge{}, err
	}
	if err := ident.ValidateInstanceName(p.Instance); err != nil {
		return ConnectorPurge{}, err
	}
	invalid := errors.New("invalid stored purge state")
	if refused.Valid != population.Valid || fixed.Valid != count.Valid ||
		(population.Valid && population.Int64 <= 0) || (count.Valid && count.Int64 < 0) {
		return ConnectorPurge{}, invalid
	}
	switch p.State {
	case ConnectorPurgeStatePending:
		if fixed.Valid || completed.Valid {
			return ConnectorPurge{}, invalid
		}
	case ConnectorPurgeStateRunning:
		if !fixed.Valid || count.Int64 == 0 || refused.Valid || completed.Valid {
			return ConnectorPurge{}, invalid
		}
	case ConnectorPurgeStateDone:
		if !fixed.Valid || !completed.Valid || refused.Valid {
			return ConnectorPurge{}, invalid
		}
	default:
		return ConnectorPurge{}, invalid
	}
	for _, v := range []struct {
		n sql.NullInt64
		t *time.Time
	}{{refused, &p.RefusedAt}, {fixed, &p.FixedAt}, {completed, &p.CompletedAt}} {
		if v.n.Valid {
			*v.t = time.Unix(v.n.Int64, 0).UTC()
			if err := validatePurgeTime(p.Instance, *v.t); err != nil {
				return ConnectorPurge{}, err
			}
		}
	}
	p.RefusedPopulationSize, p.ConversationCount = population.Int64, count.Int64
	return p, nil
}

// Never expose SQLite diagnostics or rejected bytes. Cancellation remains
// recognizable to the caller while every other failure has a fixed message.
func connectorPurgeError(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("store: purge %s: %w", op, ctx.Err())
	}
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("store: purge %s: %w", op, context.Canceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("store: purge %s: %w", op, context.DeadlineExceeded)
	}
	return fmt.Errorf("store: purge %s failed", op)
}
