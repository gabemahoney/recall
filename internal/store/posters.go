package store

// Posters and name accrual (SR-2.2, SR-7) on the 007 tables.
//
// Every name observation takes the next value of the durable
// observation sequence, inside the same transaction as the name write,
// so first-seen and last-seen order comes from sequence numbers and
// observations within one second still order correctly (SR-7.2).
//
// Names are normalized here, through internal/namenorm, and nowhere
// else: the stored name is its compare form (trimmed, NFC, case kept)
// and lookup_form is its lookup form. A name that is empty after
// normalization is unknown and never accrued.
//
// There are no delete or rename methods: posters and names are never
// deleted, and a name row only ever gets a later last-seen time and
// sequence number (SR-2.3; the 007 triggers abort anything else).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/namenorm"
)

// Poster is a poster as stored, with its accrued names.
type Poster struct {
	// ID is the poster ID `<instance>:<native-id>`.
	ID       string
	Instance string
	NativeID string
	// IsBot and Gone are nil while unknown.
	IsBot *bool
	Gone  *bool
	// CurrentName is the name of the poster's most recent poster report
	// that carried one; empty means the poster has no current name.
	CurrentName string
	// Names are every accrued name, ordered by first-seen sequence.
	Names []PosterName
}

// EffectiveIsBot is the bot flag where a rule needs a value: unknown
// counts as not a bot (SR-7.3).
func (p Poster) EffectiveIsBot() bool { return p.IsBot != nil && *p.IsBot }

// EffectiveGone is the gone flag where a rule needs a value: unknown
// counts as not gone (SR-7.3).
func (p Poster) EffectiveGone() bool { return p.Gone != nil && *p.Gone }

// PosterName is one accrued name of a poster.
type PosterName struct {
	// Name is the compare form (trimmed, NFC, case preserved).
	Name string
	// LookupForm is the SR-8.6 lookup form of Name.
	LookupForm   string
	FirstSeen    time.Time
	LastSeen     time.Time
	FirstSeenSeq int64
	LastSeenSeq  int64
}

// PosterObservation is one observation of a poster, applied by
// ApplyPosterObservations.
type PosterObservation struct {
	// PosterID is the poster ID `<instance>:<native-id>`. The poster is
	// created if absent.
	PosterID string
	// Name is the observed name, raw; it is normalized here. Empty (or
	// empty after normalization) means none: nothing accrues.
	Name string
	// FromReport marks a poster report. Only a poster report sets the
	// current name (when Name is non-empty) and the flags. Any other
	// observation (a message's author name at ingest) accrues the name
	// and changes nothing else.
	FromReport bool
	// IsBot and Gone apply only when FromReport is set. Nil keeps the
	// stored value.
	IsBot *bool
	Gone  *bool
	// At is the observation time (recall's clock). Zero means the
	// store's clock.
	At time.Time
}

// EnsurePoster creates the poster if absent, with no current name and
// unknown flags. created reports whether it was created.
func (s *Store) EnsurePoster(ctx context.Context, posterID string) (created bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("store.EnsurePoster: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	created, err = ensurePosterTx(ctx, tx, posterID)
	if err != nil {
		return false, fmt.Errorf("store.EnsurePoster: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("store.EnsurePoster: commit: %w", err)
	}
	return created, nil
}

// RecordNameObservation accrues one name for a poster that is not a
// poster report (a message's author name at ingest): the poster is
// created if absent, and the name accrues without changing the current
// name or the flags.
func (s *Store) RecordNameObservation(ctx context.Context, posterID, name string, at time.Time) error {
	return s.ApplyPosterObservations(ctx, []PosterObservation{{PosterID: posterID, Name: name, At: at}})
}

// ApplyPosterReport applies one poster report in one transaction: the
// poster is created if absent, a non-empty name accrues and becomes
// the current name, and each non-nil flag overwrites the stored value.
func (s *Store) ApplyPosterReport(ctx context.Context, posterID, name string, isBot, gone *bool, at time.Time) error {
	return s.ApplyPosterObservations(ctx, []PosterObservation{{
		PosterID: posterID, Name: name, FromReport: true, IsBot: isBot, Gone: gone, At: at,
	}})
}

// ApplyPosterObservations applies a batch of observations in slice
// order within one transaction. Each name observation takes the next
// observation sequence number, so the batch order is the sequence
// order (SR-7.2: within one cycle, observations follow the connector's
// report order). Any failure rolls the whole batch back.
func (s *Store) ApplyPosterObservations(ctx context.Context, obs []PosterObservation) error {
	if len(obs) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store.ApplyPosterObservations: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for i, o := range obs {
		if err := s.applyPosterObservationTx(ctx, tx, o); err != nil {
			return fmt.Errorf("store.ApplyPosterObservations: observation %d: %w", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store.ApplyPosterObservations: commit: %w", err)
	}
	return nil
}

// GetPoster reads one poster with its names ordered by first-seen
// sequence. ErrNotFound when no such poster exists.
func (s *Store) GetPoster(ctx context.Context, posterID string) (Poster, error) {
	p, err := getPoster(ctx, s.db, posterID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Poster{}, fmt.Errorf("store.GetPoster: %w", err)
	}
	return p, err
}

// rowQueryer is the read surface *sql.DB and *sql.Tx share that
// getPoster needs.
type rowQueryer interface {
	queryer
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// getPoster is GetPoster over q. It returns ErrNotFound itself, unwrapped,
// and any other failure unprefixed for the caller to wrap.
func getPoster(ctx context.Context, q rowQueryer, posterID string) (Poster, error) {
	var (
		p           Poster
		isBot, gone sql.NullInt64
		current     sql.NullString
	)
	err := q.QueryRowContext(ctx, `
		SELECT id, instance, native_id, is_bot, gone, current_name
		FROM posters WHERE id = ?`, posterID,
	).Scan(&p.ID, &p.Instance, &p.NativeID, &isBot, &gone, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return Poster{}, ErrNotFound
	}
	if err != nil {
		return Poster{}, err
	}
	p.IsBot = nullBool(isBot)
	p.Gone = nullBool(gone)
	p.CurrentName = current.String

	rows, err := q.QueryContext(ctx, `
		SELECT name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq
		FROM poster_names WHERE poster_id = ?
		ORDER BY first_seen_seq ASC`, posterID)
	if err != nil {
		return Poster{}, fmt.Errorf("names: %w", err)
	}
	defer rows.Close()
	p.Names = make([]PosterName, 0)
	for rows.Next() {
		var (
			n                   PosterName
			firstSeen, lastSeen int64
		)
		if err := rows.Scan(&n.Name, &n.LookupForm, &firstSeen, &lastSeen, &n.FirstSeenSeq, &n.LastSeenSeq); err != nil {
			return Poster{}, fmt.Errorf("scan name: %w", err)
		}
		n.FirstSeen = time.Unix(firstSeen, 0).UTC()
		n.LastSeen = time.Unix(lastSeen, 0).UTC()
		p.Names = append(p.Names, n)
	}
	if err := rows.Err(); err != nil {
		return Poster{}, fmt.Errorf("names rows: %w", err)
	}
	return p, nil
}

// ListPosterIDs returns every poster ID of an instance, ascending
// bytewise.
func (s *Store) ListPosterIDs(ctx context.Context, instance string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id FROM posters WHERE instance = ? ORDER BY id ASC`, instance)
	if err != nil {
		return nil, fmt.Errorf("store.ListPosterIDs: %w", err)
	}
	defer rows.Close()
	out := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("store.ListPosterIDs: scan: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store.ListPosterIDs: rows: %w", err)
	}
	return out, nil
}

// LastObservationSequence returns the last observation sequence number
// handed out (0 before the first observation).
func (s *Store) LastObservationSequence(ctx context.Context) (int64, error) {
	var v int64
	if err := s.db.QueryRowContext(ctx,
		`SELECT last_value FROM observation_sequence WHERE id = 1`).Scan(&v); err != nil {
		return 0, fmt.Errorf("store.LastObservationSequence: %w", err)
	}
	return v, nil
}

// applyPosterObservationTx applies one observation inside tx.
func (s *Store) applyPosterObservationTx(ctx context.Context, tx *sql.Tx, o PosterObservation) error {
	if _, err := ensurePosterTx(ctx, tx, o.PosterID); err != nil {
		return err
	}
	at := o.At
	if at.IsZero() {
		at = s.now()
	}
	name := namenorm.Compare(o.Name)
	if name != "" {
		if err := accrueNameTx(ctx, tx, o.PosterID, name, at); err != nil {
			return err
		}
	}
	if !o.FromReport {
		return nil
	}
	if name != "" {
		if _, err := tx.ExecContext(ctx,
			`UPDATE posters SET current_name = ? WHERE id = ?`, name, o.PosterID,
		); err != nil {
			return fmt.Errorf("set current name: %w", err)
		}
	}
	if o.IsBot != nil {
		if _, err := tx.ExecContext(ctx,
			`UPDATE posters SET is_bot = ? WHERE id = ?`, boolInt(*o.IsBot), o.PosterID,
		); err != nil {
			return fmt.Errorf("set is_bot: %w", err)
		}
	}
	if o.Gone != nil {
		if _, err := tx.ExecContext(ctx,
			`UPDATE posters SET gone = ? WHERE id = ?`, boolInt(*o.Gone), o.PosterID,
		); err != nil {
			return fmt.Errorf("set gone: %w", err)
		}
	}
	return nil
}

// ensurePosterTx validates posterID (SR-1.2) and creates the poster if
// absent, with no current name and unknown flags. It never rewrites an
// existing poster.
func ensurePosterTx(ctx context.Context, tx *sql.Tx, posterID string) (bool, error) {
	ref, err := ident.ParsePosterID(posterID)
	if err != nil {
		return false, fmt.Errorf("poster ID: %w", err)
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO posters (id, instance, native_id) VALUES (?, ?, ?)
		ON CONFLICT(id) DO NOTHING`,
		ref.String(), ref.Instance, ref.Native)
	if err != nil {
		return false, fmt.Errorf("insert poster: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("insert poster: rows affected: %w", err)
	}
	return n == 1, nil
}

// nextObservationSeqTx hands out the next observation sequence number
// (last_value + 1) inside tx. The 007 trigger aborts any update that
// does not raise the value.
func nextObservationSeqTx(ctx context.Context, tx *sql.Tx) (int64, error) {
	var v int64
	if err := tx.QueryRowContext(ctx, `
		UPDATE observation_sequence SET last_value = last_value + 1
		WHERE id = 1 RETURNING last_value`).Scan(&v); err != nil {
		return 0, fmt.Errorf("next observation sequence: %w", err)
	}
	return v, nil
}

// accrueNameTx records one observation of name (already in compare
// form, non-empty) for posterID: a new name gets a row with first and
// last seen set to this observation; a known name advances only its
// last-seen time and sequence number.
func accrueNameTx(ctx context.Context, tx *sql.Tx, posterID, name string, at time.Time) error {
	seq, err := nextObservationSeqTx(ctx, tx)
	if err != nil {
		return err
	}
	unix := at.Unix()
	res, err := tx.ExecContext(ctx, `
		UPDATE poster_names SET last_seen = ?, last_seen_seq = ?
		WHERE poster_id = ? AND name = ?`,
		unix, seq, posterID, name)
	if err != nil {
		return fmt.Errorf("advance name: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("advance name: rows affected: %w", err)
	}
	if n > 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO poster_names
			(poster_id, name, lookup_form, first_seen, last_seen, first_seen_seq, last_seen_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		posterID, name, namenorm.Lookup(name), unix, unix, seq, seq,
	); err != nil {
		return fmt.Errorf("insert name: %w", err)
	}
	return nil
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullBool(v sql.NullInt64) *bool {
	if !v.Valid {
		return nil
	}
	b := v.Int64 != 0
	return &b
}
