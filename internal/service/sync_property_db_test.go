package service

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// ledgerAtConnector serves a fixed ledger as the venue shows it at clock.
type ledgerAtConnector struct {
	scriptedConnector
	ledger []*connector.Cashflow
	clock  time.Time
}

func (c *ledgerAtConnector) GetCashflows(_ context.Context, since time.Time) ([]*connector.Cashflow, error) {
	var out []*connector.Cashflow
	for _, cf := range c.ledger {
		if !cf.Timestamp.Before(since) && !cf.Timestamp.After(c.clock) {
			out = append(out, cf)
		}
	}
	return out, nil
}

// Whatever the order of midnight passes, manual syncs, failures and missed
// days, the rows together carry each flow exactly once.
func TestDBPropertyEveryFlowIsBookedOnce(t *testing.T) {
	h := newDBHarness(t)
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatalf("create user: %v", err)
	}
	day0 := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
	run := 0

	rapid.Check(t, func(t *rapid.T) {
		run++
		conn := &repository.ExchangeConnection{
			UserUID:  dbUser,
			Exchange: rapid.SampledFrom([]string{"binance", "bybit", "okx", "bitget", "mt5"}).Draw(t, "exchange"),
			Label:    fmt.Sprintf("run-%d", run),
		}
		const days = 12

		venue := &ledgerAtConnector{scriptedConnector: scriptedConnector{exchange: conn.Exchange}}
		for range rapid.IntRange(1, 8).Draw(t, "flows") {
			at := day0.AddDate(0, 0, rapid.IntRange(0, days-1).Draw(t, "flowDay"))
			if rapid.Bool().Draw(t, "aroundMidnight") {
				at = at.Add(time.Duration(rapid.IntRange(-3, 3).Draw(t, "flowSecond")) * time.Second)
			} else {
				at = at.Add(time.Duration(rapid.IntRange(0, 86399).Draw(t, "flowSecond")) * time.Second)
			}
			amount := float64(rapid.IntRange(1, 1000).Draw(t, "amount"))
			if rapid.Bool().Draw(t, "withdrawal") {
				amount = -amount
			}
			venue.ledger = append(venue.ledger, &connector.Cashflow{Amount: amount, Currency: "USDT", Timestamp: at})
		}

		rows := map[time.Time]*repository.Snapshot{}
		var tracked time.Time
		pass := func(now time.Time, fails bool) {
			startOfDay := calendarDay(now)
			if fails {
				h.sync.recordSyncStatus(h.ctx, conn, &SyncResult{Error: "get balance: sync failed"}, now)
				return
			}
			venue.clock = now
			from := h.sync.activityWindowStart(h.ctx, conn, startOfDay)
			act := h.sync.readActivity(h.ctx, venue, conn, from, now, nil)
			snap := &repository.Snapshot{
				UserUID: dbUser, Exchange: conn.Exchange, Label: conn.Label, Timestamp: startOfDay,
				TotalEquity: 1000, RealizedBalance: 1000, Deposits: act.deposits, Withdrawals: act.withdrawals,
			}
			if err := h.snaps.Upsert(h.ctx, snap); err != nil {
				t.Fatalf("write row: %v", err)
			}
			h.sync.recordSyncStatus(h.ctx, conn, &SyncResult{
				Success: true, snapshot: snap, readAt: now, windowStart: from,
			}, now)
			rows[startOfDay] = snap
			if tracked.IsZero() {
				tracked = from
			}

			wantIn, wantOut := 0.0, 0.0
			for _, cf := range venue.ledger {
				if cf.Timestamp.Before(tracked) || cf.Timestamp.After(now) {
					continue
				}
				wantIn += math.Max(cf.Amount, 0)
				wantOut += math.Max(-cf.Amount, 0)
			}
			gotIn, gotOut := 0.0, 0.0
			for _, r := range rows {
				gotIn += r.Deposits
				gotOut += r.Withdrawals
			}
			if gotIn != wantIn || gotOut != wantOut {
				t.Fatalf("after the pass of %s (read from %s): rows carry +%v/-%v, the ledger +%v/-%v",
					now.Format(time.RFC3339), from.Format(time.RFC3339), gotIn, gotOut, wantIn, wantOut)
			}
		}

		for d := range days {
			midnight := day0.AddDate(0, 0, d)
			if rapid.IntRange(0, 3).Draw(t, "midnightPass") > 0 {
				// Half a second off the ledger's whole seconds: two windows
				// touch at the read instant.
				pass(midnight.Add(20*time.Second+500*time.Millisecond), rapid.IntRange(0, 4).Draw(t, "fails") == 0)
			}
			second := 60
			for range rapid.IntRange(0, 2).Draw(t, "manualPasses") {
				second = rapid.IntRange(second, 86398).Draw(t, "manualSecond")
				pass(midnight.Add(time.Duration(second)*time.Second+500*time.Millisecond), rapid.IntRange(0, 4).Draw(t, "fails") == 0)
			}
		}
	})
}
