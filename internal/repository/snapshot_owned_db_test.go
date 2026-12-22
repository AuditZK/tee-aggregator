package repository_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/trackrecord/enclave/internal/repository"
)

var ownedDay = time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)

func ownedRow(conn *repository.ExchangeConnection, day time.Time) *repository.Snapshot {
	return &repository.Snapshot{
		UserUID: placesUser, Exchange: conn.Exchange, Label: conn.Label, ConnectionID: conn.ID,
		Timestamp: day, TotalEquity: 100, RealizedBalance: 100,
	}
}

func countDays(t *testing.T, pool *pgxpool.Pool, label string) (n int) {
	t.Helper()
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM snapshot_data WHERE label = $1`, label).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDBUpsertOwned_LeavesOutDeletedConnections(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		kept, paused, deleted := placeConn("binance", "kept"), placeConn("binance", "paused"), placeConn("binance", "deleted")
		for _, c := range []*repository.ExchangeConnection{kept, paused, deleted} {
			if err := conns.Create(ctx, c); err != nil {
				t.Fatal(err)
			}
		}
		col := "is_active"
		if conns.IsTSSchema(ctx) {
			col = `"isActive"`
		}
		if _, err := pool.Exec(ctx, `UPDATE exchange_connections SET `+col+` = false WHERE label = 'paused'`); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM exchange_connections WHERE label = 'deleted'`); err != nil {
			t.Fatal(err)
		}
		if err := conns.Create(ctx, placeConn("binance", "deleted")); err != nil {
			t.Fatal(err)
		}
		snaps := repository.NewSnapshotRepo(pool)
		unowned := ownedRow(kept, ownedDay)
		unowned.Label, unowned.ConnectionID = "unowned", ""
		gone, err := snaps.UpsertOwned(ctx, []*repository.Snapshot{
			ownedRow(kept, ownedDay), ownedRow(paused, ownedDay), ownedRow(deleted, ownedDay), unowned,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(gone) != 2 || !slices.Contains(gone, deleted.ID) || !slices.Contains(gone, "") {
			t.Fatalf("gone %v, want the deleted connection and the row without one", gone)
		}
		for label, want := range map[string]int{"kept": 1, "paused": 1, "deleted": 0, "unowned": 0} {
			if got := countDays(t, pool, label); got != want {
				t.Errorf("%s: %d days, want %d", label, got, want)
			}
		}
	})
}

// The deletion is open when the days are written. In the first order it holds
// a stored day the write needs before it reaches the connection.
func TestDBUpsertOwned_DeletionAtTheMomentOfTheWrite(t *testing.T) {
	const days, connection = `DELETE FROM snapshot_data WHERE label = 'main'`, `DELETE FROM exchange_connections WHERE label = 'main'`
	for _, tc := range []struct {
		name          string
		first, second string
		commit        bool
	}{
		{"days then connection", days, connection, true},
		{"connection then days", connection, days, true},
		{"rolled back", connection, days, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				conn := placeConn("binance", "main")
				if err := conns.Create(ctx, conn); err != nil {
					t.Fatal(err)
				}
				snaps := repository.NewSnapshotRepo(pool)
				if err := snaps.Upsert(ctx, ownedRow(conn, ownedDay)); err != nil {
					t.Fatal(err)
				}
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback(context.Background()) }()
				if _, err := tx.Exec(ctx, tc.first); err != nil {
					t.Fatal(err)
				}

				type outcome struct {
					gone []string
					err  error
				}
				done := make(chan outcome, 1)
				go func() {
					gone, err := snaps.UpsertOwned(ctx, []*repository.Snapshot{ownedRow(conn, ownedDay), ownedRow(conn, ownedDay.AddDate(0, 0, 1))})
					done <- outcome{gone, err}
				}()
				select {
				case o := <-done:
					t.Fatalf("written before the deletion was settled: %+v", o)
				case <-time.After(500 * time.Millisecond):
				}
				if _, err := tx.Exec(ctx, tc.second); err != nil {
					t.Fatalf("the deletion was broken by the write: %v", err)
				}
				wantDays := 0
				if tc.commit {
					err = tx.Commit(ctx)
				} else {
					wantDays, err = 2, tx.Rollback(ctx)
				}
				if err != nil {
					t.Fatal(err)
				}
				o := <-done
				if o.err != nil || (len(o.gone) == 1) != tc.commit {
					t.Fatalf("gone %v, error %v", o.gone, o.err)
				}
				if got := countDays(t, pool, "main"); got != wantDays {
					t.Fatalf("%d days, want %d", got, wantDays)
				}
			})
		})
	}
}

func TestDBRewriteStored_RecreatesNothing(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		conn := placeConn("binance", "main")
		if err := conns.Create(ctx, conn); err != nil {
			t.Fatal(err)
		}
		snaps := repository.NewSnapshotRepo(pool)
		for i := range 2 {
			if err := snaps.Upsert(ctx, ownedRow(conn, ownedDay.AddDate(0, 0, i))); err != nil {
				t.Fatal(err)
			}
		}
		stored, err := snaps.GetByUserAndDateRange(ctx, placesUser, ownedDay, ownedDay.AddDate(0, 0, 2))
		if err != nil || len(stored) != 2 {
			t.Fatalf("%d rows, error %v", len(stored), err)
		}
		for _, s := range stored {
			s.TotalEquity = 200
		}
		if err := snaps.RewriteStored(ctx, stored); err != nil {
			t.Fatal(err)
		}
		var rewritten int
		equity := "total_equity"
		if conns.IsTSSchema(ctx) {
			equity = `"totalEquity"`
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM snapshot_data WHERE `+equity+` = 200`).Scan(&rewritten); err != nil || rewritten != 2 {
			t.Fatalf("%d rows rewritten, error %v, want 2", rewritten, err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM snapshot_data WHERE id::text = $1`, stored[0].ID); err != nil {
			t.Fatal(err)
		}
		if err := snaps.RewriteStored(ctx, stored); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("error %v, want ErrNotFound", err)
		}
		if got := countDays(t, pool, "main"); got != 1 {
			t.Fatalf("%d days, want the one left", got)
		}
	})
}

func TestDBHasPausedUnpinned(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		if !conns.HasBrokerAccountsCol(ctx) {
			t.Fatal("no column for the pinned accounts")
		}
		conn := placeConn("ctrader", "main")
		if err := conns.Create(ctx, conn); err != nil {
			t.Fatal(err)
		}
		want := func(step, exchange, label string, want bool) {
			t.Helper()
			if got, err := conns.HasPausedUnpinned(ctx, placesUser, exchange, label); err != nil || got != want {
				t.Errorf("%s: %v, error %v, want %v", step, got, err, want)
			}
		}
		want("active", "ctrader", "second", false)
		col := "is_active"
		if conns.IsTSSchema(ctx) {
			col = `"isActive"`
		}
		if _, err := pool.Exec(ctx, `UPDATE exchange_connections SET `+col+` = false`); err != nil {
			t.Fatal(err)
		}
		want("paused", "ctrader", "second", true)
		want("its own label", "ctrader", " main ", false)
		want("another exchange", "binance", "second", false)
		if err := conns.SetBrokerAccounts(ctx, conn.ID, "pin"); err != nil {
			t.Fatal(err)
		}
		want("pinned", "ctrader", "second", false)
	})
}
