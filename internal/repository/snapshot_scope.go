package repository

import (
	"context"
	"fmt"
	"time"
)

// GetConnectionKeysInRange lists the connections (exchange, label) holding at
// least one snapshot of the user between start and end, inclusive.
func (r *SnapshotRepo) GetConnectionKeysInRange(ctx context.Context, userUID string, start, end time.Time) ([]ConnectionRef, error) {
	hasLabel := r.hasLabelColumn(ctx)
	r.capMu.Lock()
	isTS := r.isTSSchema
	r.capMu.Unlock()

	rows, err := r.pool.Query(ctx, connectionKeysInRangeQuery(isTS, hasLabel), userUID, start, end)
	if err != nil {
		return nil, fmt.Errorf("list report connections: %w", err)
	}
	defer rows.Close()

	var out []ConnectionRef
	for rows.Next() {
		var ref ConnectionRef
		if err := rows.Scan(&ref.Exchange, &ref.Label); err != nil {
			return nil, fmt.Errorf("scan report connection: %w", err)
		}
		out = append(out, ref)
	}
	return out, rows.Err()
}

func connectionKeysInRangeQuery(isTS, hasLabel bool) string {
	user, label := "user_uid", "''"
	if hasLabel {
		label = "COALESCE(label, '')"
	}
	if isTS {
		user = `"userUid"`
	}
	return `SELECT DISTINCT exchange, ` + label + `
		FROM snapshot_data
		WHERE ` + user + ` = $1 AND timestamp >= $2 AND timestamp <= $3`
}
