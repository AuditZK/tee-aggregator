package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// ledgerConnector is a scriptedConnector whose trades honour the window asked
// for and whose funding read can fail.
type ledgerConnector struct {
	*scriptedConnector
	trades     []*connector.Trade
	funding    []*connector.FundingFee
	fundingErr error
}

func (c *ledgerConnector) GetTrades(_ context.Context, from, to time.Time) ([]*connector.Trade, error) {
	if c.tradesErr != nil {
		return nil, c.tradesErr
	}
	var out []*connector.Trade
	for _, tr := range c.trades {
		if !tr.Timestamp.Before(from) && !tr.Timestamp.After(to) {
			out = append(out, tr)
		}
	}
	return out, nil
}

func (c *ledgerConnector) GetFundingFees(context.Context, []string, time.Time) ([]*connector.FundingFee, error) {
	return c.funding, c.fundingErr
}

func closedDeal(at time.Time, pnl float64) *connector.Trade {
	return &connector.Trade{ID: "d1", Symbol: "IDX", Side: "sell", Price: 100, Quantity: 1, RealizedPnL: pnl, Timestamp: at, MarketType: connector.MarketSwap}
}

// A balance-reconciled venue explains its balance with the ledger. With one
// read of that ledger failing, what it holds would be booked as a deposit or
// a withdrawal on a row marked complete: no row is written, and the next
// attempt, with the ledger read, books no flow.
func TestDBReconciledVenueWritesNoRowOnAPartialLedger(t *testing.T) {
	today := startOfTodayUTC()
	at := today.Add(-6 * time.Hour)
	down := errors.New("synthetic read failure")
	for _, tc := range []struct {
		name    string
		equity  float64
		fail    func(*ledgerConnector)
		heal    func(*ledgerConnector)
		deposit float64
	}{
		{
			name: "trades", equity: 1800,
			fail: func(c *ledgerConnector) { c.tradesErr = down },
			heal: func(c *ledgerConnector) { c.tradesErr = nil; c.trades = []*connector.Trade{closedDeal(at, 800)} },
		},
		{
			name: "funding", equity: 988,
			fail: func(c *ledgerConnector) { c.fundingErr = down },
			heal: func(c *ledgerConnector) {
				c.fundingErr = nil
				c.funding = []*connector.FundingFee{{Amount: -12, Symbol: "IDX", Timestamp: at}}
			},
		},
		{
			name: "flows", equity: 1800, deposit: 800,
			fail: func(c *ledgerConnector) { c.cashflowErr = down },
			heal: func(c *ledgerConnector) {
				c.cashflowErr = nil
				c.cashflows = []*connector.Cashflow{{Amount: 800, Currency: "$", Timestamp: at}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "ig", "usd", dbKey, dbSecret)
			h.sync.SetFXSource(stubFX{})
			h.storeIGDay(t, "usd", today.AddDate(0, 0, -2), 1000, 1000)
			h.storeIGDay(t, "usd", today.AddDate(0, 0, -1), 1000, 0)
			conn := &ledgerConnector{scriptedConnector: &scriptedConnector{
				exchange: "ig",
				balances: []connector.Balance{{Equity: tc.equity, Available: tc.equity, Currency: "USD"}},
			}}
			tc.fail(conn)
			h.plant(dbKey, dbSecret, conn)

			res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd")
			if !res.Skipped || res.Success || res.Error != "" {
				t.Fatalf("partial ledger: skipped=%v success=%v error=%q, want a skip", res.Skipped, res.Success, res.Error)
			}
			if r := h.igDays(t, "usd")[dayKey(today)]; r != nil {
				t.Fatalf("a row was written on a partial ledger: +%v / -%v", r.Deposits, r.Withdrawals)
			}
			if st := h.status(t, "ig", "usd"); st.Status != "pending" || st.LastSyncTime != nil {
				t.Fatalf("status = %q stamped %v, want pending and no stamp", st.Status, st.LastSyncTime)
			}

			tc.heal(conn)
			if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd"); !res.Success {
				t.Fatalf("retry: %+v", res)
			}
			r := h.igDays(t, "usd")[dayKey(today)]
			if r == nil || !approx(r.TotalEquity, tc.equity) || !approx(r.Deposits, tc.deposit) || r.Withdrawals != 0 {
				t.Fatalf("retry row = %+v, want equity %v, +%v / -0", r, tc.equity, tc.deposit)
			}
		})
	}
}

// A first sync has no previous balance to reconcile against: a failed trade
// read costs it the day's trade count, not its row.
func TestDBReconciledVenueFirstSyncSurvivesAFailedTradeRead(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "usd", dbKey, dbSecret)
	h.sync.SetFXSource(stubFX{})
	conn := &ledgerConnector{scriptedConnector: &scriptedConnector{
		exchange:  "ig",
		balances:  []connector.Balance{{Equity: 1000, Available: 1000, Currency: "USD"}},
		tradesErr: errors.New("synthetic read failure"),
	}}
	h.plant(dbKey, dbSecret, conn)

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd"); !res.Success || res.Skipped {
		t.Fatalf("first sync: %+v", res)
	}
	if r := h.igDays(t, "usd")[dayKey(startOfTodayUTC())]; r == nil || !approx(r.Deposits, 1000) {
		t.Fatalf("first row = %+v, want the starting equity booked as its deposit", r)
	}
}

// Row X was read at X 10:00 and holds a deal closed at X 09:00. An attempt
// that writes nothing must leave that read stamp alone: stamped, it sent the
// next read back to X 00:00, the deal was read a second time against a
// balance that already held it, and its P&L came out as a withdrawal.
func TestDBSkippedAttemptKeepsTheReadStamp(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "usd", dbKey, dbSecret)
	h.sync.SetFXSource(stubFX{})
	today := startOfTodayUTC()
	x := today.AddDate(0, 0, -1)
	h.storeIGDay(t, "usd", x.AddDate(0, 0, -1), 950, 950)
	h.storeIGDay(t, "usd", x, 1000, 0)
	read, ws := x.Add(10*time.Hour), x.AddDate(0, 0, -1)
	if err := h.statuses.Upsert(h.ctx, &repository.SyncStatus{
		UserUID: dbUser, Exchange: "ig", Label: "usd",
		LastSyncTime: &read, LastWindowStart: &ws, Status: "completed",
	}); err != nil {
		t.Fatalf("seed status: %v", err)
	}
	conn := &ledgerConnector{
		scriptedConnector: &scriptedConnector{
			exchange: "ig",
			balances: []connector.Balance{{Equity: 1000, Available: 1000, Currency: "USD"}},
		},
		trades:     []*connector.Trade{closedDeal(x.Add(9*time.Hour), 50)},
		fundingErr: errors.New("synthetic read failure"),
	}
	h.plant(dbKey, dbSecret, conn)

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd"); !res.Skipped {
		t.Fatalf("first attempt: %+v, want a skip", res)
	}
	st := h.status(t, "ig", "usd")
	if st.Status != "pending" || st.LastSyncTime == nil || !st.LastSyncTime.Equal(read) || st.LastWindowStart == nil || !st.LastWindowStart.Equal(ws) {
		t.Fatalf("after the skip: status %q, stamp %v, window start %v; want pending with %s and %s kept",
			st.Status, st.LastSyncTime, st.LastWindowStart, read.Format(time.RFC3339), ws.Format(time.RFC3339))
	}

	conn.fundingErr = nil
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd"); !res.Success {
		t.Fatalf("retry: %+v", res)
	}
	if r := h.igDays(t, "usd")[dayKey(today)]; r == nil || r.Deposits != 0 || r.Withdrawals != 0 {
		t.Fatalf("retry row = %+v, want no flow: the deal was booked by row X", r)
	}
}

// The midnight pass hands every connection the instant the pass began. On an
// instant ledger the next window resumes at the stamp, so it is the instant
// this connection was read: minutes of activity between the two were read by
// both rows.
func TestDBScheduledPassStampsTheConnectionsOwnRead(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "binance", "main", dbKey, dbSecret)
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange: "binance",
		balances: []connector.Balance{{Equity: 1000, Available: 1000}},
	})

	began := time.Now().UTC().Truncate(time.Millisecond)
	if _, err := h.sync.SyncUserScheduledDueAtomic(h.ctx, dbUser, began.Add(-10*time.Minute)); err != nil {
		t.Fatalf("scheduled pass: %v", err)
	}
	st := h.status(t, "binance", "main")
	if st.Status != "completed" || st.LastSyncTime == nil || st.LastSyncTime.Before(began) {
		t.Fatalf("status %q stamped %v, want the read instant, not before %s", st.Status, st.LastSyncTime, began.Format(time.RFC3339Nano))
	}
}
