package repository

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// UpsertOwned is UpsertBatch for days read through a connection: those whose
// connection (ConnectionID) was deleted since are left out, and the ids of
// these connections returned. A paused connection still exists.
func (r *SnapshotRepo) UpsertOwned(ctx context.Context, snapshots []*Snapshot) (gone []string, err error) {
	pending := slices.Clone(snapshots)
	for len(pending) > 0 {
		missing, err := r.upsertWhileConnected(ctx, pending)
		if err != nil || len(missing) == 0 {
			return gone, err
		}
		// A deletion still open may be rolled back: its outcome is waited for
		// here, where no lock is held that it could be waiting on.
		alive, err := lockConnections(ctx, r.pool, missing, "FOR KEY SHARE")
		if err != nil {
			return gone, err
		}
		for _, id := range missing {
			if slices.Contains(alive, id) {
				continue
			}
			gone = append(gone, id)
			pending = slices.DeleteFunc(pending, func(s *Snapshot) bool { return s.ConnectionID == id })
		}
	}
	return gone, nil
}

// upsertWhileConnected writes the batch and commits it only when every
// connection behind it exists, else returns the ones missing. The connections
// are locked last and without waiting: a deletion removes the snapshots first,
// so holding the connection while writing them would deadlock with it.
func (r *SnapshotRepo) upsertWhileConnected(ctx context.Context, snapshots []*Snapshot) (missing []string, err error) {
	r.hasLabelColumn(ctx)
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := r.upsertAll(ctx, tx, snapshots); err != nil {
		return nil, err
	}
	var ids []string
	for _, s := range snapshots {
		if !slices.Contains(ids, s.ConnectionID) {
			ids = append(ids, s.ConnectionID)
		}
	}
	alive, err := lockConnections(ctx, tx, ids, "FOR KEY SHARE SKIP LOCKED")
	if err != nil {
		return nil, err
	}
	missing = slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(alive, id) })
	if len(missing) > 0 {
		return missing, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit snapshots: %w", err)
	}
	return nil, nil
}

func lockConnections(ctx context.Context, q placeQuerier, ids []string, lock string) ([]string, error) {
	rows, err := q.Query(ctx, `SELECT id::text FROM exchange_connections WHERE id::text = ANY($1) `+lock, ids)
	if err != nil {
		return nil, fmt.Errorf("lock connections: %w", err)
	}
	alive, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("lock connections: %w", err)
	}
	return alive, nil
}

// RewriteStored writes back rows read earlier, and fails with ErrNotFound,
// writing nothing, when one of them was deleted since.
func (r *SnapshotRepo) RewriteStored(ctx context.Context, snapshots []*Snapshot) error {
	r.hasLabelColumn(ctx)
	ids := make([]string, len(snapshots))
	for i, s := range snapshots {
		ids[i] = s.ID
	}
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	tag, err := tx.Exec(ctx, `SELECT 1 FROM snapshot_data WHERE id::text = ANY($1) FOR UPDATE`, ids)
	if err != nil {
		return fmt.Errorf("lock stored snapshots: %w", err)
	}
	if tag.RowsAffected() != int64(len(ids)) {
		return fmt.Errorf("lock stored snapshots: %w", ErrNotFound)
	}
	if err := r.upsertAll(ctx, tx, snapshots); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
