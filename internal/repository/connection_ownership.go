package repository

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrOwnershipUnavailable is returned when the schema has no ownership columns
// (migration 023 not applied), so no proof can be stored.
var ErrOwnershipUnavailable = errors.New("ownership proof storage not available")

// HasOwnershipCols reports whether the schema includes the ownership proof
// columns (migration 023). Without them every wallet venue reads as unproven.
func (r *ConnectionRepo) HasOwnershipCols(ctx context.Context) bool {
	r.getCapabilityFlags(ctx)
	r.capMu.Lock()
	defer r.capMu.Unlock()
	return r.hasOwnershipCols
}

// ListOwnershipByUser returns the user's connections with what deciding their
// ownership needs: the encrypted api key (a Lighter token proves ownership by
// its form) and the stored proof. Paused and disconnected rows are included
// unless activeOnly, since their snapshots can still sit in a report.
func (r *ConnectionRepo) ListOwnershipByUser(ctx context.Context, userUID string, activeOnly bool) ([]*ExchangeConnection, error) {
	r.getCapabilityFlags(ctx)
	r.capMu.Lock()
	isTS := r.isTSSchema
	hasOwnership := r.hasOwnershipCols
	r.capMu.Unlock()

	query := listOwnershipQuery(isTS, hasOwnership, activeOnly)
	rows, err := r.pool.Query(ctx, query, userUID)
	if err != nil {
		return nil, fmt.Errorf("list connection ownership: %w", err)
	}
	defer rows.Close()

	var out []*ExchangeConnection
	for rows.Next() {
		conn := &ExchangeConnection{UserUID: userUID}
		var method *string
		if err := rows.Scan(&conn.ID, &conn.Exchange, &conn.Label, &conn.IsActive, &conn.CreatedAt,
			&conn.EncryptedAPIKey, &conn.APIKeyIV, &conn.APIKeyAuthTag,
			&conn.OwnershipProvedAt, &method); err != nil {
			return nil, fmt.Errorf("scan connection ownership: %w", err)
		}
		if method != nil {
			conn.OwnershipMethod = *method
		}
		out = append(out, conn)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate connection ownership: %w", err)
	}
	return out, nil
}

func listOwnershipQuery(isTS, hasOwnership, activeOnly bool) string {
	user, active, created := "user_uid", "is_active", "created_at"
	apiKey, keyIV, keyTag := "encrypted_api_key", "COALESCE(api_key_iv, '')", "COALESCE(api_key_auth_tag, '')"
	provedAt, method := "ownership_proved_at", "ownership_method"
	if isTS {
		user, active, created = `"userUid"`, `"isActive"`, `"createdAt"`
		apiKey, keyIV, keyTag = `"encryptedApiKey"`, "''", "''"
		provedAt, method = `"ownershipProvedAt"`, `"ownershipMethod"`
	}
	if !hasOwnership {
		provedAt, method = "NULL::timestamptz", "NULL::text"
	}
	where := user + ` = $1`
	if activeOnly {
		where += ` AND ` + active + ` = true`
	}
	return `SELECT id, exchange, COALESCE(label, ''), ` + active + `, ` + created + `,
			` + apiKey + `, ` + keyIV + `, ` + keyTag + `, ` + provedAt + `, ` + method + `
		FROM exchange_connections
		WHERE ` + where + `
		ORDER BY ` + created
}

// SetOwnershipProof stamps an accepted ownership proof on an active
// connection, only while its api key is still the one the proof was checked
// against: credentials replaced in between leave the row unproven and the
// call returns ErrNotFound.
func (r *ConnectionRepo) SetOwnershipProof(ctx context.Context, connID, expectEncryptedAPIKey string, at time.Time, method string) error {
	if !r.HasOwnershipCols(ctx) {
		return ErrOwnershipUnavailable
	}
	query := `UPDATE exchange_connections SET ` + r.qcol("ownership_proved_at") + ` = $1, ` + r.qcol("ownership_method") + ` = $2
		WHERE id = $3 AND ` + r.qcol("encrypted_api_key") + ` = $4 AND ` + r.qcol("is_active") + ` = true`
	tag, err := r.pool.Exec(ctx, query, at.UTC(), method, connID, expectEncryptedAPIKey)
	if err != nil {
		return fmt.Errorf("set ownership proof: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ClearOwnershipProof drops a connection's ownership proof. No-op when the
// schema has no ownership columns.
func (r *ConnectionRepo) ClearOwnershipProof(ctx context.Context, connID string) error {
	if !r.HasOwnershipCols(ctx) {
		return nil
	}
	query := `UPDATE exchange_connections SET ` + r.qcol("ownership_proved_at") + ` = NULL, ` + r.qcol("ownership_method") + ` = NULL WHERE id = $1`
	tag, err := r.pool.Exec(ctx, query, connID)
	if err != nil {
		return fmt.Errorf("clear ownership proof: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
