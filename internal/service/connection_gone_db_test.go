package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func (h *dbHarness) observe() *observer.ObservedLogs {
	core, logs := observer.New(zapcore.InfoLevel)
	h.sync.logger = zap.New(core)
	return logs
}

func wantDroppedOnce(t *testing.T, logs *observer.ObservedLogs) {
	t.Helper()
	if n := logs.FilterMessage("days not written: their connection was deleted while it was read").Len(); n != 1 {
		t.Errorf("%d lines for the dropped days, want 1", n)
	}
	if n := logs.FilterLevelExact(zapcore.ErrorLevel).Len(); n != 0 {
		t.Errorf("%d error lines: %v", n, logs.FilterLevelExact(zapcore.ErrorLevel).All())
	}
}

// One place, each connection deleted with its days while its import runs.
func TestDBGone_ImportsLeaveNoHistoryBeyondThePlaces(t *testing.T) {
	h := placesHarness(t)
	h.connectVia(nil)
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
	for _, label := range []string{"one", "two", "three"} {
		fake.onCall = func() {
			h.remove(t, "binance", label)
			if _, err := h.pool.Exec(h.ctx, `DELETE FROM snapshot_data`); err != nil {
				t.Error(err)
			}
		}
		req := createRequest("binance", label, 1)
		req.ExcludeFromReport, req.RebuildHistory = true, true
		if err := h.connSvc.Create(h.ctx, req); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", label)
	}
	if fake.calls.Load() != 3 {
		t.Fatalf("%d imports ran, want 3", fake.calls.Load())
	}
	for _, label := range []string{"one", "two", "three"} {
		if days := h.daysUnder(t, "binance", label); len(days) != 0 {
			t.Errorf("%s: days %v written after its deletion", label, days)
		}
	}
}

func TestDBGone_RebuilderPaths(t *testing.T) {
	recreate := func(t *testing.T, h *dbHarness) {
		h.remove(t, "binance", "main")
		h.seedConnection(t, "binance", "main", "synthetic-other-key", dbSecret)
	}
	for _, tc := range []struct {
		name   string
		during func(t *testing.T, h *dbHarness)
		kept   bool
	}{
		{"deleted", func(t *testing.T, h *dbHarness) { h.remove(t, "binance", "main") }, false},
		{"deleted then connected again", recreate, false},
		{"paused", func(t *testing.T, h *dbHarness) { h.pause(t, "binance", "main") }, true},
	} {
		for name, run := range map[string]func(h *dbHarness){
			"connect hook":           func(h *dbHarness) { h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main") },
			"operator reconstruct":   func(h *dbHarness) { h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "binance", "main", time.Time{}) },
			"midnight recalibration": func(h *dbHarness) { h.sync.RecalibrateRebuiltHistories(h.ctx) },
		} {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				h := newDBHarness(t)
				h.seedRecalibrationCandidate(t, true)
				logs := h.observe()
				fake := &fakeRebuilder{onCall: func() { tc.during(t, h) }}
				h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
				run(h)
				if fake.calls.Load() != 1 {
					t.Fatalf("%d rebuilder calls, want 1", fake.calls.Load())
				}
				days := h.daysUnder(t, "binance", "main")
				if tc.kept {
					if len(days) != 4 {
						t.Fatalf("days %v, want the import of a paused connection", days)
					}
					return
				}
				if len(days) != 1 || !days[startOfTodayUTC()] {
					t.Fatalf("days %v, want the row stored before the deletion alone", days)
				}
				wantDroppedOnce(t, logs)
				for _, l := range logs.FilterMessage("midnight recalibration: done").All() {
					if l.ContextMap()["failed"] != int64(0) {
						t.Errorf("counted as a failed recalibration: %v", l.ContextMap())
					}
				}
				if h.rowCount(t) == 1 && h.finalizedAt(t) != nil {
					t.Error("the new connection was marked as rebuilt")
				}
			})
		}
	}
}

type deletingHistory struct {
	fixedHistory
	onRead func()
}

func (d deletingHistory) GetHistoricalSnapshots(ctx context.Context, since time.Time) ([]*connector.HistoricalSnapshot, error) {
	d.onRead()
	return d.fixedHistory.GetHistoricalSnapshots(ctx, since)
}

func TestDBGone_InEnclaveRebuild(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", dbKey, dbSecret)
	conn := h.connection(t, "ctrader", "main")
	history := deletingHistory{
		fixedHistory{{Date: startOfTodayUTC().AddDate(0, 0, -2), TotalEquity: 1000, RealizedBalance: 1000}},
		func() { h.remove(t, "ctrader", "main") },
	}
	if err := h.sync.syncFromHistoricalProvider(h.ctx, conn, history, time.Time{}, reconstructOpts{}); err != errConnectionGone {
		t.Fatalf("error %v, want errConnectionGone", err)
	}
	if days := h.daysUnder(t, "ctrader", "main"); len(days) != 0 {
		t.Fatalf("days %v written after the deletion", days)
	}
}

type deletingStatements struct {
	*periodicStatementConnector
	onRead func()
}

func (d *deletingStatements) GetHistoricalSnapshotsForPeriod(ctx context.Context, from, to time.Time) ([]*connector.HistoricalSnapshot, error) {
	d.onRead()
	return d.periodicStatementConnector.GetHistoricalSnapshotsForPeriod(ctx, from, to)
}

func TestDBGone_StatementBackfill(t *testing.T) {
	withoutBackfillSpacing(t)
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	h.sync.SetFXSource(stubFX{})
	logs := h.observe()
	_, to := statementBackfillRange(time.Now())
	acct := &deletingStatements{newPeriodicAccount(to.AddDate(0, 0, -80), to), func() { h.remove(t, "ibkr", "main") }}

	h.sync.reconstructFromStatements(h.ctx, h.connection(t, "ibkr", "main"), acct, reconstructOpts{})

	if days := h.daysUnder(t, "ibkr", "main"); len(days) != 0 {
		t.Fatalf("%d days written after the deletion", len(days))
	}
	wantDroppedOnce(t, logs)
}

type hookedConnector struct {
	scriptedConnector
	onRead func()
}

func (c *hookedConnector) GetBalance(ctx context.Context) (*connector.Balance, error) {
	c.onRead()
	return c.scriptedConnector.GetBalance(ctx)
}

func (h *dbHarness) statusCount(t *testing.T) (n int) {
	t.Helper()
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM sync_statuses`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDBGone_LiveRow(t *testing.T) {
	paths := append([]syncPath{{"deferred retry", func(h *dbHarness, exchange, label string) *SyncResult {
		conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, exchange, label)
		if err != nil {
			return &SyncResult{Error: err.Error()}
		}
		h.sync.retryConnectionDeferred(conn)
		return nil
	}}}, syncPaths...)
	for _, p := range paths {
		for _, deleted := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/deleted=%v", p.name, deleted), func(t *testing.T) {
				h := newDBHarness(t)
				h.seedConnection(t, "binance", "main", dbKey, dbSecret)
				logs := h.observe()
				c := &hookedConnector{onRead: func() { h.pause(t, "binance", "main") }}
				if deleted {
					c.onRead = func() { h.remove(t, "binance", "main") }
				}
				c.exchange, c.balances = "binance", []connector.Balance{{Equity: 1000, Available: 1000}}
				h.plant(dbKey, dbSecret, c)
				res := p.run(h, "binance", "main")
				rows, statuses := len(h.daysUnder(t, "binance", "main")), h.statusCount(t)
				if !deleted {
					if rows != 1 || statuses != 1 {
						t.Fatalf("paused: %d rows and %d statuses, want one of each", rows, statuses)
					}
					return
				}
				if rows != 0 || statuses != 0 {
					t.Fatalf("%d rows and %d statuses for a deleted connection", rows, statuses)
				}
				if res != nil && (res.Success || !res.Skipped || res.Error != "") {
					t.Errorf("result %+v, want a skipped sync", res)
				}
				wantDroppedOnce(t, logs)
			})
		}
	}
}

func TestDBGone_ScheduledPassSavesTheOthers(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "binance", "kept", dbKey, dbSecret)
	h.seedConnection(t, "binance", "deleted", "synthetic-other-key", dbSecret)
	for key, hook := range map[string]func(){dbKey: func() {}, "synthetic-other-key": func() { h.remove(t, "binance", "deleted") }} {
		c := &hookedConnector{onRead: hook}
		c.exchange, c.balances = "binance", []connector.Balance{{Equity: 1000, Available: 1000}}
		h.plant(key, dbSecret, c)
	}
	results, err := h.sync.SyncUserScheduledDueAtomic(h.ctx, dbUser, time.Now().UTC())
	if err != nil || len(results) != 2 {
		t.Fatalf("%d results, error %v", len(results), err)
	}
	for _, r := range results {
		if r.Success != (r.Label == "kept") || r.Error != "" {
			t.Errorf("%s: %+v", r.Label, r)
		}
	}
	if len(h.daysUnder(t, "binance", "kept")) != 1 || len(h.daysUnder(t, "binance", "deleted")) != 0 || h.statusCount(t) != 1 {
		t.Fatal("want the kept connection's row and status alone")
	}
}

func TestDBFloor_LiveRowReadsNoOlderActivity(t *testing.T) {
	today := startOfTodayUTC()
	for _, tc := range []struct {
		name  string
		floor time.Time
		want  float64
	}{
		{"floor today", today, 0},
		{"older floor", today.AddDate(0, 0, -30), 300},
		{"no floor", time.Time{}, 300},
	} {
		for _, p := range syncPaths {
			t.Run(tc.name+"/"+p.name, func(t *testing.T) {
				h := newDBHarness(t)
				h.seedConnection(t, "binance", "main", dbKey, dbSecret)
				h.storeDay(t, "binance", "main", today.AddDate(0, 0, -10))
				if !tc.floor.IsZero() {
					h.setFloor(t, "binance", "main", tc.floor)
				}
				h.plant(dbKey, dbSecret, &scriptedConnector{
					exchange: "binance", balances: []connector.Balance{{Equity: 1000, Available: 1000}},
					cashflows: []*connector.Cashflow{{Amount: 300, Currency: "USDT", Timestamp: today.AddDate(0, 0, -4)}},
				})
				if res := p.run(h, "binance", "main"); res.Error != "" {
					t.Fatalf("sync: %+v", res)
				}
				if got := h.snapshotToday(t, "binance", "main").Deposits; got != tc.want {
					t.Fatalf("deposits %v on today's row, want %v", got, tc.want)
				}
			})
		}
	}
}

func TestDBFloor_UnreadableWritesNoLiveRow(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "binance", "main", dbKey, dbSecret)
	h.floorOf(t, "binance", "main")
	if _, err := h.pool.Exec(h.ctx, `ALTER TABLE label_history_floors RENAME TO unreadable_floors`); err != nil {
		t.Fatal(err)
	}
	h.plant(dbKey, dbSecret, &scriptedConnector{exchange: "binance", balances: []connector.Balance{{Equity: 1000, Available: 1000}}})
	if res := syncPaths[1].run(h, "binance", "main"); res.Error == "" {
		t.Fatalf("sync: %+v, want a failure", res)
	}
	if days := h.daysUnder(t, "binance", "main"); len(days) != 0 {
		t.Fatalf("days %v", days)
	}
}
