package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// LabelAccountsByUser returns the accounts remembered of each of the user's
// labels on an exchange, those of deleted connections included.
func (r *ConnectionRepo) LabelAccountsByUser(ctx context.Context, userUID, exchange string) (map[string]string, error) {
	out := map[string]string{}
	if !r.HasLabelAccountsTable(ctx) {
		return out, nil
	}
	exchange, _ = labelAccountsKey(exchange, "")
	rows, err := r.pool.Query(ctx, `SELECT label, accounts FROM label_broker_accounts WHERE user_uid = $1 AND exchange = $2`, userUID, exchange)
	if err != nil {
		return nil, fmt.Errorf("list label accounts: %w", err)
	}
	var label, accounts string
	if _, err := pgx.ForEachRow(rows, []any{&label, &accounts}, func() error {
		out[label] = accounts
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read label accounts: %w", err)
	}
	return out, nil
}

// ListByCredentialsHash returns the user's connections on an exchange holding
// the same credentials, paused ones included, with their pinned accounts.
func (r *ConnectionRepo) ListByCredentialsHash(ctx context.Context, userUID, exchange, credentialsHash string) ([]*ExchangeConnection, error) {
	hasHash, _, _, _, _ := r.getCapabilityFlags(ctx)
	if !hasHash || credentialsHash == "" || !r.HasBrokerAccountsCol(ctx) {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `SELECT id, `+r.qcol("user_uid")+`, exchange, label, `+r.qcol("is_active")+`, COALESCE(`+r.qcol("broker_accounts")+`, '')
		FROM exchange_connections WHERE `+r.qcol("user_uid")+` = $1 AND exchange = $2 AND `+r.qcol("credentials_hash")+` = $3`,
		userUID, exchange, credentialsHash)
	if err != nil {
		return nil, fmt.Errorf("list connections sharing credentials: %w", err)
	}
	conns, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*ExchangeConnection, error) {
		var c ExchangeConnection
		err := row.Scan(&c.ID, &c.UserUID, &c.Exchange, &c.Label, &c.IsActive, &c.BrokerAccounts)
		return &c, err
	})
	if err != nil {
		return nil, fmt.Errorf("read connections sharing credentials: %w", err)
	}
	return conns, nil
}

// RebuildRequested reports whether a connection's holder asked for its history.
func (r *ConnectionRepo) RebuildRequested(ctx context.Context, connID string) (bool, error) {
	if !r.HasRebuildRequestedAtCol(ctx) {
		return false, nil
	}
	var requested bool
	if err := r.pool.QueryRow(ctx, `SELECT `+r.qcol("rebuild_requested_at")+` IS NOT NULL FROM exchange_connections WHERE id = $1`, connID).Scan(&requested); err != nil {
		return false, fmt.Errorf("read rebuild request: %w", err)
	}
	return requested, nil
}
