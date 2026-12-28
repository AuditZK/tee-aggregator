package repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

type placeQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// PlaceRow is one exchange and label a user has connections or snapshots
// under, as stored: the caller normalizes the exchange.
type PlaceRow struct {
	Exchange     string
	Label        string
	Active       bool
	Paused       bool
	HasSnapshots bool
	// Accounts holds the fingerprints of every connection under the label,
	// comma separated, empty when none is pinned.
	Accounts string
}

// LabelMemory is what label_history_floors keeps of a label, zero when it
// holds nothing. A zero Floor means no limit.
type LabelMemory struct {
	Floor           time.Time
	CredentialsHash string
	// Accounts is the label's record in label_broker_accounts, given to the
	// decision of CreateInPlace and nowhere else.
	Accounts string
}

// HasLabelFloors reports whether the schema includes label_history_floors
// (migration 027). Without it no history floor is set or read.
func (r *ConnectionRepo) HasLabelFloors(ctx context.Context) bool {
	r.getCapabilityFlags(ctx)
	r.capMu.Lock()
	defer r.capMu.Unlock()
	return r.hasLabelFloorsTable
}

// PlaceRows lists what the user's places are counted from: connections in any
// state, and the snapshots deleted ones left behind.
func (r *ConnectionRepo) PlaceRows(ctx context.Context, userUID string) ([]PlaceRow, error) {
	return r.placeRows(ctx, r.pool, userUID)
}

func (r *ConnectionRepo) placeRows(ctx context.Context, q placeQuerier, userUID string) ([]PlaceRow, error) {
	r.getCapabilityFlags(ctx)
	r.capMu.Lock()
	snapshotLabel := "''"
	if r.hasSnapshotLabelCol {
		snapshotLabel = "TRIM(COALESCE(label, ''))"
	}
	r.capMu.Unlock()
	uid, active := r.qcol("user_uid"), "COALESCE("+r.qcol("is_active")+", false)"
	accounts := "''"
	if r.HasBrokerAccountsCol(ctx) {
		accounts = "COALESCE(string_agg(" + r.qcol("broker_accounts") + ", ','), '')"
	}

	rows, err := q.Query(ctx, `
		SELECT exchange, TRIM(COALESCE(label, '')), bool_or(`+active+`), bool_or(NOT `+active+`), false, `+accounts+`
		FROM exchange_connections WHERE `+uid+` = $1 GROUP BY 1, 2
		UNION ALL
		SELECT DISTINCT exchange, `+snapshotLabel+`, false, false, true, ''
		FROM snapshot_data WHERE `+uid+` = $1 AND LOWER(TRIM(exchange)) <> 'all'`, userUID)
	if err != nil {
		return nil, fmt.Errorf("list places: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[PlaceRow])
	if err != nil {
		return nil, fmt.Errorf("read places: %w", err)
	}
	return out, nil
}

// CreateInPlace inserts a connection once decide accepts it, given the user's
// places and what is remembered of the label, and stores the memory decide
// returns and the connection's accounts. One user's calls run one at a time, so two
// of them cannot both take the last place, nor the same account under two
// labels. decide must not touch the database or the network: the
// transaction holds a connection of the pool.
func (r *ConnectionRepo) CreateInPlace(ctx context.Context, conn *ExchangeConnection, decide func([]PlaceRow, LabelMemory) (LabelMemory, error)) error {
	// Probed before the transaction: the probe takes its own pool connection.
	hasFloors := r.HasLabelFloors(ctx)
	pins := conn.BrokerAccounts != "" && r.HasBrokerAccountsCol(ctx)
	hasAccounts, watched := r.HasLabelAccountsTable(ctx), r.hasLabelWatch(ctx)
	keepsStart := conn.RebuildFrom != nil && r.HasRebuildFromCol(ctx)

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin connection create: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "connection-places:"+conn.UserUID); err != nil {
		return fmt.Errorf("lock user places: %w", err)
	}
	places, err := r.placeRows(ctx, tx, conn.UserUID)
	if err != nil {
		return err
	}
	var memory LabelMemory
	if hasFloors {
		if memory, err = labelMemory(ctx, tx, conn.UserUID, conn.Exchange, conn.Label); err != nil {
			return err
		}
	}
	if hasAccounts {
		if memory.Accounts, err = labelAccounts(ctx, tx, conn.UserUID, conn.Exchange, conn.Label); err != nil {
			return err
		}
	}
	next, err := decide(places, memory)
	if err != nil {
		return err
	}
	if err := r.create(ctx, tx, conn); err != nil {
		return err
	}
	if pins {
		if _, err := tx.Exec(ctx, `UPDATE exchange_connections SET `+r.qcol("broker_accounts")+` = $1 WHERE id = $2`, conn.BrokerAccounts, conn.ID); err != nil {
			return fmt.Errorf("pin new connection: %w", err)
		}
		if hasAccounts {
			if err := rememberLabelAccounts(ctx, tx, watched, conn.UserUID, conn.Exchange, conn.Label, conn.BrokerAccounts, conn.CreatedAt); err != nil {
				return err
			}
		}
	}
	if keepsStart {
		if _, err := tx.Exec(ctx, `UPDATE exchange_connections SET `+r.qcol("rebuild_from")+` = $1 WHERE id = $2`, conn.RebuildFrom.UTC(), conn.ID); err != nil {
			return fmt.Errorf("store history start: %w", err)
		}
	}
	if hasFloors {
		var floor *time.Time
		if !next.Floor.IsZero() {
			floor = &next.Floor
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO label_history_floors AS l (user_uid, exchange, label, floor, credentials_hash)
			VALUES ($1, $2, $3, $4, NULLIF($5, ''))
			ON CONFLICT (user_uid, exchange, label) DO UPDATE SET
			  floor = GREATEST(l.floor, EXCLUDED.floor),
			  credentials_hash = EXCLUDED.credentials_hash,
			  updated_at = now()`,
			conn.UserUID, conn.Exchange, conn.Label, floor, next.CredentialsHash); err != nil {
			return fmt.Errorf("remember label: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit connection create: %w", err)
	}
	return nil
}

func labelMemory(ctx context.Context, q rowQuerier, userUID, exchange, label string) (LabelMemory, error) {
	var floor *time.Time
	var m LabelMemory
	err := q.QueryRow(ctx, `
		SELECT floor, COALESCE(credentials_hash, '') FROM label_history_floors
		WHERE user_uid = $1 AND exchange = $2 AND label = $3`, userUID, exchange, label).Scan(&floor, &m.CredentialsHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return LabelMemory{}, nil
	}
	if err != nil {
		return LabelMemory{}, fmt.Errorf("read label memory: %w", err)
	}
	if floor != nil {
		m.Floor = floor.UTC()
	}
	return m, nil
}

// LabelMemory reads what is remembered of a label.
func (r *ConnectionRepo) LabelMemory(ctx context.Context, userUID, exchange, label string) (LabelMemory, error) {
	if !r.HasLabelFloors(ctx) {
		return LabelMemory{}, nil
	}
	return labelMemory(ctx, r.pool, userUID, exchange, label)
}

// RememberLabelCredentials records the hash a label's connection now holds and
// leaves its floor alone.
func (r *ConnectionRepo) RememberLabelCredentials(ctx context.Context, userUID, exchange, label, credentialsHash string) error {
	if !r.HasLabelFloors(ctx) {
		return nil
	}
	if _, err := r.pool.Exec(ctx, `
		INSERT INTO label_history_floors (user_uid, exchange, label, credentials_hash)
		VALUES ($1, $2, $3, NULLIF($4, ''))
		ON CONFLICT (user_uid, exchange, label) DO UPDATE SET
		  credentials_hash = EXCLUDED.credentials_hash, updated_at = now()`,
		userUID, exchange, label, credentialsHash); err != nil {
		return fmt.Errorf("remember label credentials: %w", err)
	}
	return nil
}

// HasSnapshotSince reports whether a connection has a snapshot dated on or
// after day.
func (r *ConnectionRepo) HasSnapshotSince(ctx context.Context, conn *ExchangeConnection, day time.Time) (bool, error) {
	r.getCapabilityFlags(ctx)
	var found bool
	if err := r.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM snapshot_data
			WHERE `+r.qcol("user_uid")+` = $1 AND exchange = $2 AND label = $3 AND timestamp >= $4)`,
		conn.UserUID, conn.Exchange, conn.Label, day.UTC()).Scan(&found); err != nil {
		return false, fmt.Errorf("look up snapshots: %w", err)
	}
	return found, nil
}

// LatestSnapshotAt is the newest snapshot stored under a connection's label,
// zero when there is none.
func (r *ConnectionRepo) LatestSnapshotAt(ctx context.Context, conn *ExchangeConnection) (time.Time, error) {
	r.getCapabilityFlags(ctx)
	var newest *time.Time
	if err := r.pool.QueryRow(ctx, `
		SELECT MAX(timestamp) FROM snapshot_data
		WHERE `+r.qcol("user_uid")+` = $1 AND exchange = $2 AND label = $3`,
		conn.UserUID, conn.Exchange, conn.Label).Scan(&newest); err != nil {
		return time.Time{}, fmt.Errorf("read newest snapshot: %w", err)
	}
	if newest == nil {
		return time.Time{}, nil
	}
	return newest.UTC(), nil
}

// HasOtherLabel reports whether the user has, or had, another label than label
// on an exchange: a connection in any state, snapshots or recorded accounts.
func (r *ConnectionRepo) HasOtherLabel(ctx context.Context, userUID, exchange, label string) (bool, error) {
	r.getCapabilityFlags(ctx)
	r.capMu.Lock()
	snapshotLabel, accountsTable := r.hasSnapshotLabelCol, r.hasLabelAccountsTable
	r.capMu.Unlock()
	uid := r.qcol("user_uid")
	query := `SELECT 1 FROM exchange_connections WHERE ` + uid + ` = $1 AND exchange = $2 AND TRIM(COALESCE(label, '')) <> $3`
	if snapshotLabel {
		query += ` UNION ALL SELECT 1 FROM snapshot_data WHERE ` + uid + ` = $1 AND exchange = $2 AND TRIM(COALESCE(label, '')) <> $3`
	}
	if accountsTable {
		query += ` UNION ALL SELECT 1 FROM label_broker_accounts WHERE user_uid = $1 AND exchange = $2 AND label <> $3`
	}
	var found bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (`+query+`)`, userUID, exchange, strings.TrimSpace(label)).Scan(&found); err != nil {
		return false, fmt.Errorf("look up other labels: %w", err)
	}
	return found, nil
}

// HasPausedUnpinned reports whether another label of the user on an exchange
// has a paused connection whose account was never recorded.
func (r *ConnectionRepo) HasPausedUnpinned(ctx context.Context, userUID, exchange, label string) (bool, error) {
	if !r.HasBrokerAccountsCol(ctx) {
		return false, nil
	}
	var found bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM exchange_connections
		WHERE `+r.qcol("user_uid")+` = $1 AND exchange = $2 AND TRIM(COALESCE(label, '')) <> $3
		  AND NOT `+r.qcol("is_active")+` AND COALESCE(`+r.qcol("broker_accounts")+`, '') = '')`,
		userUID, exchange, strings.TrimSpace(label)).Scan(&found); err != nil {
		return false, fmt.Errorf("look up paused connections: %w", err)
	}
	return found, nil
}
