package service

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

func (h *dbHarness) storeEquity(t *testing.T, exchange string, day time.Time, equity float64) {
	t.Helper()
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: exchange, Label: "main", Timestamp: day,
		TotalEquity: equity, RealizedBalance: equity,
	}); err != nil {
		t.Fatalf("store %s: %v", day.Format(time.DateOnly), err)
	}
}

var errLedgerDown = errors.New("synthetic: ledger timed out")

// 500 came in while the ledger could not be read, one night or several. Booked
// as no flow, the day showed it as a gain for good.
func TestDBUnreadFlowsDeferTheDay(t *testing.T) {
	today := startOfTodayUTC()
	for _, exchange := range []string{"mt5", "binance", "kucoin"} {
		for _, nightsMissed := range []int{0, 2} {
			for _, p := range syncPaths {
				t.Run(fmt.Sprintf("%s/%d nights missed/%s", exchange, nightsMissed, p.name), func(t *testing.T) {
					h := newDBHarness(t)
					h.seedConnection(t, exchange, "main", dbKey, dbSecret)
					retries := captureRetries(h)
					last := today.AddDate(0, 0, -1-nightsMissed)
					h.storeEquity(t, exchange, last, 1000)
					c := &scriptedConnector{
						exchange:    exchange,
						balances:    []connector.Balance{{Equity: 1500, Available: 1500}},
						cashflows:   []*connector.Cashflow{{Amount: 500, Currency: "USD", Timestamp: last.Add(5 * time.Hour)}},
						cashflowErr: errLedgerDown,
					}
					h.plant(dbKey, dbSecret, c)

					if res := p.run(h, exchange, "main"); !res.Skipped || res.Success || res.Error != "" {
						t.Fatalf("sync = %+v, want the day skipped", res)
					}
					if h.hasDay(exchange, "main", today) {
						t.Fatal("a row was written without its flows")
					}
					if st := h.status(t, exchange, "main"); st.Status != "pending" || st.ErrorMessage != "skipped_stale: ledger not read" {
						t.Errorf("status = %q %q, want pending with its reason", st.Status, st.ErrorMessage)
					}
					if retries.armed() != 1 {
						t.Fatalf("%d retries armed, want 1", retries.armed())
					}

					c.cashflowErr = nil
					retries.run(t, 0)
					snap := h.snapshotToday(t, exchange, "main")
					if snap.TotalEquity != 1500 || snap.Deposits != 500 || snap.Withdrawals != 0 {
						t.Errorf("row = %v +%v/-%v, want 1500 with the 500 booked", snap.TotalEquity, snap.Deposits, snap.Withdrawals)
					}
					if st := h.status(t, exchange, "main"); st.Status != "completed" {
						t.Errorf("status after the retry = %q, want completed", st.Status)
					}
				})
			}
		}
	}
}

func TestDBUnreadFlowsLeaveARetryThatFailsToTheNextPass(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "mt5", "main", dbKey, dbSecret)
	retries := captureRetries(h)
	h.storeEquity(t, "mt5", startOfTodayUTC().AddDate(0, 0, -1), 1000)
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange: "mt5", balances: []connector.Balance{{Equity: 1500, Available: 1500}}, cashflowErr: errLedgerDown,
	})

	for pass := 1; pass <= 2; pass++ {
		if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "mt5", "main"); !res.Skipped {
			t.Fatalf("pass %d = %+v, want the day skipped", pass, res)
		}
		if retries.armed() != pass {
			t.Fatalf("pass %d: %d retries armed, want %d", pass, retries.armed(), pass)
		}
		retries.run(t, pass-1)
		if h.hasDay("mt5", "main", startOfTodayUTC()) {
			t.Fatalf("pass %d: a row was written without its flows", pass)
		}
	}
}

// The day is already stored with its deposit when a second sync cannot read
// the ledger: rewritten without it, the deposit would turn into a gain.
func TestDBUnreadFlowsKeepTheRowAlreadyWritten(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "mt5", "main", dbKey, dbSecret)
	captureRetries(h)
	yesterday := startOfTodayUTC().AddDate(0, 0, -1)
	h.storeEquity(t, "mt5", yesterday, 1000)
	c := &scriptedConnector{
		exchange:  "mt5",
		balances:  []connector.Balance{{Equity: 1500, Available: 1500}, {Equity: 1600, Available: 1600}},
		cashflows: []*connector.Cashflow{{Amount: 500, Currency: "USD", Timestamp: yesterday.Add(5 * time.Hour)}},
	}
	h.plant(dbKey, dbSecret, c)
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "mt5", "main"); !res.Success {
		t.Fatalf("first sync: %+v", res)
	}
	before := h.status(t, "mt5", "main").LastSyncTime

	c.cashflowErr = errLedgerDown
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "mt5", "main"); !res.Skipped {
		t.Fatalf("second sync = %+v, want a skip", res)
	}
	if snap := h.snapshotToday(t, "mt5", "main"); snap.TotalEquity != 1500 || snap.Deposits != 500 {
		t.Errorf("row = %v +%v, want the first sync's 1500 +500", snap.TotalEquity, snap.Deposits)
	}
	if after := h.status(t, "mt5", "main").LastSyncTime; before == nil || after == nil || !after.Equal(*before) {
		t.Errorf("read stamp moved from %v to %v by a sync that wrote nothing", before, after)
	}
}

// A first row books the balance it finds as its deposit: it needs no ledger,
// and holding it back would leave a new account empty for hours.
func TestDBUnreadFlowsStillWriteTheFirstRow(t *testing.T) {
	for _, p := range syncPaths {
		t.Run(p.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "mt5", "main", dbKey, dbSecret)
			h.plant(dbKey, dbSecret, &scriptedConnector{
				exchange: "mt5", balances: []connector.Balance{{Equity: 1000, Available: 1000}}, cashflowErr: errLedgerDown,
			})

			if res := p.run(h, "mt5", "main"); !res.Success {
				t.Fatalf("first sync: %+v", res)
			}
			if snap := h.snapshotToday(t, "mt5", "main"); snap.Deposits != 1000 {
				t.Errorf("deposits = %v, want the starting equity", snap.Deposits)
			}
		})
	}
}

// No retry cures a key without the right, and its holder is told by the
// marker: waiting would stop the account for good.
func TestDBRefusedCashflowsStillWriteTheRow(t *testing.T) {
	for _, p := range syncPaths {
		t.Run(p.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "mexc", "main", dbKey, dbSecret)
			retries := captureRetries(h)
			h.storeEquity(t, "mexc", startOfTodayUTC().AddDate(0, 0, -1), 1000)
			h.plant(dbKey, dbSecret, &scriptedConnector{
				exchange:        "mexc",
				balances:        []connector.Balance{{Equity: 1010, Available: 1010}},
				cashflowErr:     fmt.Errorf("read deposits: %w", connector.ErrCashflowsRefused),
				cashflowWarning: "cashflow_permission_missing",
			})

			if res := p.run(h, "mexc", "main"); !res.Success {
				t.Fatalf("sync: %+v", res)
			}
			if snap := h.snapshotToday(t, "mexc", "main"); snap.TotalEquity != 1010 {
				t.Errorf("equity = %v, want 1010", snap.TotalEquity)
			}
			if st := h.status(t, "mexc", "main"); st.Status != "completed" || st.ErrorMessage != "warning: cashflow_permission_missing" {
				t.Errorf("status = %q %q, want completed with the warning", st.Status, st.ErrorMessage)
			}
			if retries.armed() != 0 {
				t.Errorf("%d retries armed, want none", retries.armed())
			}
		})
	}
}
