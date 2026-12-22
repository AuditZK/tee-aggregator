package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

func (h *dbHarness) floorOf(t *testing.T, exchange, label string) time.Time {
	t.Helper()
	m, err := h.conns.LabelMemory(h.ctx, dbUser, exchange, label)
	if err != nil {
		t.Fatal(err)
	}
	return m.Floor
}

func (h *dbHarness) setFloor(t *testing.T, exchange, label string, floor time.Time) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `INSERT INTO label_history_floors (user_uid, exchange, label, floor) VALUES ($1, $2, $3, $4)
		ON CONFLICT (user_uid, exchange, label) DO UPDATE SET floor = EXCLUDED.floor`, dbUser, exchange, label, floor); err != nil {
		t.Fatal(err)
	}
}

func (h *dbHarness) daysUnder(t *testing.T, exchange, label string) map[time.Time]bool {
	t.Helper()
	rows, err := h.pool.Query(h.ctx, `SELECT timestamp FROM snapshot_data WHERE exchange = $1 AND label = $2`, exchange, label)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	days := map[time.Time]bool{}
	for rows.Next() {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			t.Fatal(err)
		}
		days[calendarDay(at.UTC())] = true
	}
	return days
}

func TestDBFloor_ReusedLabel(t *testing.T) {
	today := startOfTodayUTC()
	for _, tc := range []struct {
		name      string
		newKey    bool
		snapshots bool
		floor     time.Time
		want      time.Time
	}{
		{"another key", true, true, time.Time{}, today},
		{"another key, nothing stored", true, false, time.Time{}, time.Time{}},
		{"another key, nothing stored, older floor", true, false, today.AddDate(0, 0, -20), today.AddDate(0, 0, -20)},
		{"same key", false, true, time.Time{}, time.Time{}},
		{"same key keeps an older floor", false, true, today.AddDate(0, 0, -20), today.AddDate(0, 0, -20)},
		{"another key moves an older floor up", true, true, today.AddDate(0, 0, -20), today},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := placesHarness(t)
			h.connectVia(nil)
			rebuilds := make(chan struct{}, 4)
			h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) { rebuilds <- struct{}{} })

			if err := h.connSvc.Create(h.ctx, createRequest("binance", "main", 1)); err != nil {
				t.Fatal(err)
			}
			if got := h.floorOf(t, "binance", "main"); !got.IsZero() {
				t.Fatalf("floor %v on a label never used before", got)
			}
			if tc.snapshots {
				h.storeDay(t, "binance", "main", today.AddDate(0, 0, -5))
			}
			if !tc.floor.IsZero() {
				h.setFloor(t, "binance", "main", tc.floor)
			}
			h.remove(t, "binance", "main")

			req := createRequest("binance", "main", 1)
			req.RebuildHistory = true
			if tc.newKey {
				req.APIKey = "synthetic-other-key"
			}
			if err := h.connSvc.Create(h.ctx, req); err != nil {
				t.Fatal(err)
			}
			if got := h.floorOf(t, "binance", "main"); !got.Equal(tc.want) {
				t.Errorf("floor %v, want %v", got, tc.want)
			}
			wantRebuild := !tc.want.Equal(today)
			if req.RebuildHistory != wantRebuild {
				t.Errorf("rebuild kept = %v, want %v", req.RebuildHistory, wantRebuild)
			}
			var consented bool
			if err := h.pool.QueryRow(h.ctx, `SELECT "rebuildRequestedAt" IS NOT NULL FROM exchange_connections`).Scan(&consented); err != nil {
				t.Fatal(err)
			}
			if consented != wantRebuild {
				t.Errorf("rebuild consent stored = %v, want %v", consented, wantRebuild)
			}
			select {
			case <-rebuilds:
				if !wantRebuild {
					t.Error("the rebuild ran on a label with nothing to import")
				}
			case <-time.After(300 * time.Millisecond):
				if wantRebuild {
					t.Error("the rebuild never ran")
				}
			}
		})
	}
}

// Snapshots without a memory row: the label was used before the table existed
// and its connection was already deleted.
func TestDBFloor_OrphanSnapshotsProveNothing(t *testing.T) {
	h := placesHarness(t)
	h.connectVia(nil)
	h.storeDay(t, "binance", "main", startOfTodayUTC().AddDate(0, 0, -5))
	if err := h.connSvc.Create(h.ctx, createRequest("binance", "main", 1)); err != nil {
		t.Fatal(err)
	}
	if got := h.floorOf(t, "binance", "main"); !got.Equal(startOfTodayUTC()) {
		t.Fatalf("floor %v, want today", got)
	}
}

func TestDBFloor_SameBrokerAccountUnderANewKey(t *testing.T) {
	for _, exchange := range []string{"ibkr", "ctrader"} {
		t.Run(exchange, func(t *testing.T) {
			h := placesHarness(t)
			h.connectScoped("U0000001")
			if err := h.connSvc.Create(h.ctx, createRequest(exchange, "main", 1)); err != nil {
				t.Fatal(err)
			}
			h.storeDay(t, exchange, "main", startOfTodayUTC().AddDate(0, 0, -30))
			h.remove(t, exchange, "main")

			again := createRequest(exchange, "main", 1)
			again.APIKey, again.RebuildHistory = "synthetic-other-key", true

			h.connectScoped("U0000002")
			if err := h.connSvc.Create(h.ctx, again); !errors.Is(err, ErrLabelHoldsOtherAccount) {
				t.Fatalf("another account: error %v, want ErrLabelHoldsOtherAccount", err)
			}
			h.connectScoped("U0000001")
			if err := h.connSvc.Create(h.ctx, again); err != nil {
				t.Fatal(err)
			}
			if got := h.floorOf(t, exchange, "main"); !got.IsZero() || !again.RebuildHistory {
				t.Fatalf("floor %v, rebuild %v: want the same account's history left open", got, again.RebuildHistory)
			}
		})
	}
}

// The test read no statement: no floor, because the first statement of any
// period is refused unless it is the label's account.
func TestDBFloor_AccountNotReadAtConnect(t *testing.T) {
	h := placesHarness(t)
	h.connectScoped("U0000001")
	if err := h.connSvc.Create(h.ctx, createRequest("ibkr", "main", 1)); err != nil {
		t.Fatal(err)
	}
	h.remove(t, "ibkr", "main")
	h.connectScoped()
	req := createRequest("ibkr", "main", 1)
	req.APIKey = "synthetic-other-key"
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	if got := h.floorOf(t, "ibkr", "main"); !got.IsZero() {
		t.Fatalf("floor %v, want none", got)
	}
	for _, past := range []bool{true, false} {
		if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000002"}, past); !errors.Is(err, ErrLabelHoldsOtherAccount) {
			t.Errorf("another account, past=%v: error %v, want ErrLabelHoldsOtherAccount", past, err)
		}
	}
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", []string{"U0000001"}, true); err != nil {
		t.Errorf("the label's account: %v", err)
	}
}

// A broker that answered without naming its account proves nothing; one that
// did not answer leaves the label's own history open to its owner.
func TestDBFloor_AccountNotNamed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		newKey bool
		days   bool
		outage error
		want   time.Time
	}{
		{"answered, another key", true, true, nil, startOfTodayUTC()},
		{"answered, same key", false, true, nil, time.Time{}},
		{"answered, nothing stored", true, false, nil, time.Time{}},
		{"unreachable, another key", true, true, connector.ErrTransient, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := placesHarness(t)
			h.connectScoped("U0000001")
			if err := h.connSvc.Create(h.ctx, createRequest("ibkr", "main", 1)); err != nil {
				t.Fatal(err)
			}
			if tc.days {
				h.storeDay(t, "ibkr", "main", startOfTodayUTC().AddDate(0, 0, -5))
			}
			h.remove(t, "ibkr", "main")
			h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
				return &testedScopedConnector{testedConnector: testedConnector{onTest: func() error { return tc.outage }}}, nil
			}
			req := createRequest("ibkr", "main", 1)
			req.RebuildHistory = true
			if tc.newKey {
				req.APIKey = "synthetic-other-key"
			}
			if err := h.connSvc.Create(h.ctx, req); err != nil {
				t.Fatal(err)
			}
			if got := h.floorOf(t, "ibkr", "main"); !got.Equal(tc.want) || req.RebuildHistory != tc.want.IsZero() {
				t.Fatalf("floor %v, rebuild %v, want floor %v", got, req.RebuildHistory, tc.want)
			}
		})
	}
}

func TestDBFloor_TodayKeepsCredentialsInside(t *testing.T) {
	h := newDBHarness(t)
	h.seedRecalibrationCandidate(t, true)
	h.setFloor(t, "binance", "main", startOfTodayUTC())
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

	h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main")
	h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "binance", "main", utcDay(2026, 1, 1))
	h.sync.RecalibrateRebuiltHistories(h.ctx)

	if n := fake.calls.Load(); n != 0 {
		t.Fatalf("%d rebuilder calls for a history that may not be imported", n)
	}
	if days := h.daysUnder(t, "binance", "main"); len(days) != 1 {
		t.Fatalf("days %v, want today's live row alone", days)
	}
}

// Every path that imports past days goes through the floor.
func TestDBFloor_CutsEveryImport(t *testing.T) {
	today := startOfTodayUTC()
	floor := today.AddDate(0, 0, -2)
	for _, tc := range []struct {
		name string
		run  func(h *dbHarness)
	}{
		{"connect hook", func(h *dbHarness) { h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main") }},
		{"operator reconstruct", func(h *dbHarness) {
			h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "binance", "main", today.AddDate(0, 0, -30))
		}},
		{"midnight recalibration", func(h *dbHarness) { h.sync.RecalibrateRebuiltHistories(h.ctx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedRecalibrationCandidate(t, true)
			h.setFloor(t, "binance", "main", floor)
			fake := &fakeRebuilder{dates: []time.Time{today.AddDate(0, 0, -4), today.AddDate(0, 0, -3), floor, today.AddDate(0, 0, -1)}}
			h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
			tc.run(h)
			if fake.calls.Load() != 1 {
				t.Fatalf("%d rebuilder calls, want 1", fake.calls.Load())
			}
			days := h.daysUnder(t, "binance", "main")
			if !days[floor] || !days[today.AddDate(0, 0, -1)] || !days[today] || len(days) != 3 {
				t.Fatalf("days %v, want the floor's day and later", days)
			}
			if since, _ := fake.since.Load().(string); since != "" && since < floor.Format(time.DateOnly) {
				t.Errorf("rebuilder asked from %s, before the floor", since)
			}
		})
	}
}

func TestDBFloor_AskedStartIsRaised(t *testing.T) {
	h := newDBHarness(t)
	conn := h.seedRecalibrationCandidate(t, true)
	floor := startOfTodayUTC().AddDate(0, 0, -2)
	h.setFloor(t, "binance", "main", floor)
	if err := h.conns.SetRebuildFrom(h.ctx, conn.ID, utcDay(2025, 3, 1)); err != nil {
		t.Fatal(err)
	}
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
	h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main")
	if got, _ := fake.since.Load().(string); got != floor.Format(time.DateOnly) {
		t.Fatalf("since = %q, want the floor", got)
	}
}

// The first account's days sit before the floor and carry the rebuilt mark: a
// purge ending there must not take them.
func TestDBFloor_PurgeSparesTheDaysBefore(t *testing.T) {
	h := newDBHarness(t)
	h.seedRecalibrationCandidate(t, true)
	today := startOfTodayUTC()
	floor := today.AddDate(0, 0, -2)
	older := today.AddDate(0, 0, -3)
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "binance", Label: "main", Timestamp: older, TotalEquity: 700, RealizedBalance: 700,
		IsHistorical: true, FromExternalRebuilder: true,
	}); err != nil {
		t.Fatal(err)
	}
	h.setFloor(t, "binance", "main", floor)
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
	h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main")
	kept, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "binance", "main", older)
	if err != nil || kept.TotalEquity != 700 {
		t.Fatalf("day before the floor: %+v, error %v, want it untouched", kept, err)
	}
	if !h.daysUnder(t, "binance", "main")[floor] {
		t.Fatal("nothing was imported, the purge did not run")
	}
}

func TestDBFloor_StatementBackfillStopsThere(t *testing.T) {
	withoutBackfillSpacing(t)
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	h.sync.SetFXSource(stubFX{})
	_, to := statementBackfillRange(time.Now())
	floor := to.AddDate(0, 0, -20)
	h.setFloor(t, "ibkr", "main", floor)
	acct := newPeriodicAccount(to.AddDate(0, 0, -80), to)

	h.sync.reconstructFromStatements(h.ctx, h.connection(t, "ibkr", "main"), acct, reconstructOpts{})

	for _, p := range acct.periods {
		if p.from.Before(floor) {
			t.Errorf("statement asked from %s, before the floor %s", p.from.Format(time.DateOnly), floor.Format(time.DateOnly))
		}
	}
	days := h.daysUnder(t, "ibkr", "main")
	if len(days) == 0 {
		t.Fatal("nothing imported after the floor")
	}
	for d := range days {
		if d.Before(floor) {
			t.Errorf("%s written, before the floor", d.Format(time.DateOnly))
		}
	}
}

// Connected at 16:00 UTC on an account that traded before: the connection day
// may be rewritten, no day before it may appear.
func TestDBFloor_InEnclaveImportKeepsTheConnectionDay(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", dbKey, dbSecret)
	connected := startOfTodayUTC().AddDate(0, 0, -1)
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = $1`, connected.Add(16*time.Hour)); err != nil {
		t.Fatal(err)
	}
	h.setFloor(t, "ctrader", "main", connected)
	var history fixedHistory
	for i := range 10 {
		history = append(history, &connector.HistoricalSnapshot{Date: connected.AddDate(0, 0, i-9), TotalEquity: 1000, RealizedBalance: 1000})
	}
	if err := h.sync.syncFromHistoricalProvider(h.ctx, h.connection(t, "ctrader", "main"), history, time.Time{}, reconstructOpts{}); err != nil {
		t.Fatal(err)
	}
	if days := h.daysUnder(t, "ctrader", "main"); len(days) != 1 || !days[connected] {
		t.Fatalf("days %v, want the connection day alone", days)
	}
}
