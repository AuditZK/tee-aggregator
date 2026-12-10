package service

import (
	"testing"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// A demo account is topped up outside every transaction endpoint: only the
// balance shows it. A demo connection is stored as ig_demo, which was left
// out of the reconciled venues, so the top-up was read as a gain of its size.
func TestDBIGDemoTopUpIsADeposit(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig_demo", "paper", dbKey, dbSecret)
	today := startOfTodayUTC()
	for back, deposits := range map[int]float64{2: 10000, 1: 0} {
		if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
			UserUID: dbUser, Exchange: "ig_demo", Label: "paper", Timestamp: today.AddDate(0, 0, -back),
			TotalEquity: 10000, RealizedBalance: 10000, Deposits: deposits,
		}); err != nil {
			t.Fatalf("store day: %v", err)
		}
	}
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange: "ig_demo",
		balances: []connector.Balance{{Equity: 60000, Available: 60000}},
	})

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig_demo", "paper"); !res.Success {
		t.Fatalf("sync: %+v", res)
	}
	row := h.snapshotToday(t, "ig_demo", "paper")
	if row.Deposits != 50000 || row.Withdrawals != 0 {
		t.Fatalf("today's flows = +%v / -%v, want the 50000 top-up as a deposit", row.Deposits, row.Withdrawals)
	}
	if !instantLedgerExchanges["ig_demo"] {
		t.Fatal("ig_demo dates its flows like ig and must resume its window the same way")
	}
}
