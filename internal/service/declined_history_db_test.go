package service

import (
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

func businessDayBefore(d time.Time) time.Time {
	for d = d.AddDate(0, 0, -1); d.Weekday() == time.Saturday || d.Weekday() == time.Sunday; {
		d = d.AddDate(0, 0, -1)
	}
	return d
}

func newConnectedStatementAccount(t *testing.T) (*dbHarness, *periodicStatementConnector) {
	t.Helper()
	withoutBackfillSpacing(t)
	h := placesHarness(t)
	h.sync.SetFXSource(stubFX{})
	asOf := lastExpectedStatementDate(startOfTodayUTC())
	acct := newPeriodicAccount(asOf.AddDate(0, 0, -60), asOf)
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return acct, nil }
	return h, acct
}

func (h *dbHarness) connectIBKR(t *testing.T, acct *periodicStatementConnector, rebuild bool) {
	t.Helper()
	req := createRequest("ibkr", "main", 1)
	req.RebuildHistory = rebuild
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	h.plant(req.APIKey, req.APISecret, acct)
	if res := syncPaths[1].run(h, "ibkr", "main"); res.Error != "" || res.Skipped {
		t.Fatalf("first sync: %+v", res)
	}
	h.waitBackfilled(t, "ibkr", "main")
}

// The syncs of a statement broker read past statements on their own: declining
// the history has to hold them too, not only the connect hook.
func TestDBDeclinedHistoryImportsNoPastDay(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rebuild bool
	}{{"declined", false}, {"asked", true}} {
		t.Run(tc.name, func(t *testing.T) {
			h, acct := newConnectedStatementAccount(t)
			h.connectIBKR(t, acct, tc.rebuild)

			today := startOfTodayUTC()
			days := h.daysUnder(t, "ibkr", "main")
			if !days[today] {
				t.Fatal("no live row on the connection day")
			}
			if tc.rebuild {
				if !days[acct.firstDay()] {
					t.Fatalf("%d days stored, want the history back to the account's first", len(days))
				}
				return
			}
			if len(days) != 1 || len(acct.periods) != 0 {
				t.Fatalf("%d days stored, %d past statements read, want today alone and none", len(days), len(acct.periods))
			}
			live := h.snapshotToday(t, "ibkr", "main")
			if live.Deposits != live.TotalEquity {
				t.Fatalf("starting capital %v, want the equity %v", live.Deposits, live.TotalEquity)
			}

			if res := syncPaths[1].run(h, "ibkr", "main"); res.Error != "" || res.Skipped {
				t.Fatalf("second sync: %+v", res)
			}
			if days := h.daysUnder(t, "ibkr", "main"); len(days) != 1 {
				t.Fatalf("%d days after a second sync, want today alone", len(days))
			}
		})
	}
}

// The daily window reaches back a week. In the days after the connection it
// covers days before the start stored at connect, a declined history's or a
// chosen month's.
func TestDBDailyWindowStopsAtTheChosenStart(t *testing.T) {
	h, acct := newConnectedStatementAccount(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	h.plant(dbKey, dbSecret, acct)
	conn := h.connection(t, "ibkr", "main")
	start := businessDayBefore(businessDayBefore(acct.asOf))
	measured := acct.closes[businessDayBefore(start)]
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "ibkr", Label: "main", Timestamp: start,
		TotalEquity: measured, RealizedBalance: measured, Deposits: measured,
	}); err != nil {
		t.Fatal(err)
	}
	if err := h.conns.SetRebuildFrom(h.ctx, conn.ID, start); err != nil {
		t.Fatal(err)
	}
	if err := h.conns.MarkRebuildFinalized(h.ctx, conn.ID, time.Now()); err != nil {
		t.Fatal(err)
	}

	if res := syncPaths[1].run(h, "ibkr", "main"); res.Error != "" || res.Skipped {
		t.Fatalf("sync: %+v", res)
	}

	rows, err := h.snaps.GetByUserAndDateRange(h.ctx, dbUser, time.Unix(0, 0).UTC(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	var deposits float64
	for _, r := range rows {
		if r.Timestamp.Before(start) {
			t.Errorf("%s written, before the start %s", r.Timestamp.Format(time.DateOnly), start.Format(time.DateOnly))
		}
		if r.Timestamp.Equal(start) && r.TotalEquity != acct.closes[start] {
			t.Errorf("first day at %v, want its own close %v", r.TotalEquity, acct.closes[start])
		}
		deposits += r.Deposits
	}
	if len(rows) != 4 {
		t.Errorf("%d days, want the three statements from the start and today", len(rows))
	}
	if deposits != acct.closes[start] {
		t.Errorf("deposits %v, want the starting capital once, %v", deposits, acct.closes[start])
	}
}

// Declining on a label that already holds days, or when the site connects
// again a connection the enclave lost, fills the days since and nothing before.
func TestDBDeclinedHistoryResumesTheLabel(t *testing.T) {
	h, acct := newConnectedStatementAccount(t)
	last := acct.asOf.AddDate(0, 0, -20)
	for acct.closes[last] == 0 {
		last = last.AddDate(0, 0, -1)
	}
	if err := h.connSvc.Create(h.ctx, createRequest("ibkr", "main", 1)); err != nil {
		t.Fatal(err)
	}
	measured := acct.closes[businessDayBefore(last)]
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "ibkr", Label: "main", Timestamp: last,
		TotalEquity: measured, RealizedBalance: measured, Deposits: measured,
	}); err != nil {
		t.Fatal(err)
	}
	h.remove(t, "ibkr", "main")

	h.connectIBKR(t, acct, false)

	_, to := statementBackfillRange(time.Now())
	days := h.daysUnder(t, "ibkr", "main")
	for day := range acct.closes {
		if want := !day.Before(last) && !day.After(to); days[day] != want {
			t.Errorf("%s stored = %v, want %v", day.Format(time.DateOnly), days[day], want)
		}
	}
}

// The choice belongs to the connection, not to its label.
func TestDBHistoryAskedAfterADeclinedConnection(t *testing.T) {
	h, acct := newConnectedStatementAccount(t)
	h.connectIBKR(t, acct, false)
	h.remove(t, "ibkr", "main")

	h.connectIBKR(t, acct, true)

	if days := h.daysUnder(t, "ibkr", "main"); !days[acct.firstDay()] {
		t.Fatalf("%d days stored, want the history back to the account's first", len(days))
	}
}

// Reading the year because the chosen start could not be read would import
// days the holder refused.
func TestDBBackfillNeedsTheChosenStart(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	conn := h.connection(t, "ibkr", "main")
	h.remove(t, "ibkr", "main")
	if from, _, err := h.sync.statementBackfillWindow(h.ctx, conn, time.Now()); err == nil {
		t.Fatalf("backfill from %s without the connection's own start", from.Format(time.DateOnly))
	}
}
