package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeMTDealsBridge serves the given deals from /history-deals, filtered by the
// from/to query the way mt-bridge filters them, and records each "to" asked.
// It refuses more than 400 days at once, as mt-bridge does.
func fakeMTDealsBridge(t *testing.T, deals []map[string]any) (*httptest.Server, func() []time.Time) {
	t.Helper()
	var mu sync.Mutex
	var asked []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var data any
		switch {
		case r.URL.Path == "/api/v1/connect":
			data = map[string]any{"session_id": "s1"}
		case strings.HasSuffix(r.URL.Path, "/account-info"):
			data = map[string]any{"currency": "USD"}
		case strings.HasSuffix(r.URL.Path, "/history-deals"):
			from, _ := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
			to, _ := strconv.ParseInt(r.URL.Query().Get("to"), 10, 64)
			mu.Lock()
			asked = append(asked, time.Unix(to, 0))
			mu.Unlock()
			if to-from > 400*86400 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"success":false,"error":{"code":"INVALID_QUERY","message":"history window longer than 400 days"}}`))
				return
			}
			kept := []map[string]any{}
			for _, d := range deals {
				ts, _ := time.Parse(time.RFC3339, d["close_time"].(string))
				if !ts.Before(time.Unix(from, 0)) && !ts.After(time.Unix(to, 0)) {
					kept = append(kept, d)
				}
			}
			data = kept
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	return srv, func() []time.Time {
		mu.Lock()
		defer mu.Unlock()
		return append([]time.Time(nil), asked...)
	}
}

// A bridge that guesses a server's UTC offset under-reads it, so a deal made
// just before a read can come back dated hours after it. A read ending now
// still keeps it: the next pass resumes at this read's start and would never
// see it again.
func TestMetaTraderKeepsDealsDatedAheadOfTheClock(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ahead := now.Add(2 * time.Hour).Format(time.RFC3339)
	bridge, asked := fakeMTDealsBridge(t, []map[string]any{
		{"ticket": 1, "symbol": "BALANCE", "side": "deposit", "realized_pnl": 500.0, "close_time": ahead},
		{"ticket": 2, "symbol": "EURUSD", "side": "buy", "size": 1.0, "close_price": 1.1, "realized_pnl": 3.0, "close_time": ahead},
	})
	defer bridge.Close()
	mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")
	ctx := context.Background()

	flows, err := mt.GetCashflows(ctx, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("cashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 500 {
		t.Errorf("cashflows = %+v, want the 500 deposit dated ahead", flows)
	}

	trades, err := mt.GetTrades(ctx, now.Add(-time.Hour), now)
	if err != nil {
		t.Fatalf("trades: %v", err)
	}
	if !hasTradeID(trades, "2") {
		t.Errorf("trades = %+v, want the trade dated ahead", trades)
	}

	for _, to := range asked() {
		if to.Before(now.Add(mtDealClockSlack - time.Minute)) {
			t.Errorf("asked the bridge for deals up to %s, want about %s past now", to.Format(time.RFC3339), mtDealClockSlack)
		}
	}
}

// A deposit is a BALANCE deal: GetCashflows books it, GetTrades must not count
// it as a zero-volume buy carrying the deposit as realized P&L.
func TestMetaTraderBalanceDealsAreNotTrades(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	at := now.Add(-30 * time.Minute).Format(time.RFC3339)
	bridge, _ := fakeMTDealsBridge(t, []map[string]any{
		{"ticket": 1, "symbol": "BALANCE", "side": "deposit", "realized_pnl": 500.0, "close_time": at},
		{"ticket": 2, "symbol": "BALANCE", "side": "withdrawal", "realized_pnl": -200.0, "close_time": at},
		{"ticket": 3, "symbol": "EURUSD", "side": "sell", "size": 1.0, "close_price": 1.1, "realized_pnl": 3.0, "close_time": at},
	})
	defer bridge.Close()
	mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")

	trades, err := mt.GetTrades(context.Background(), now.Add(-time.Hour), now)
	if err != nil {
		t.Fatalf("trades: %v", err)
	}
	if len(trades) != 1 || trades[0].ID != "3" {
		t.Errorf("trades = %+v, want only the EURUSD deal", trades)
	}
}

func hasTradeID(trades []*Trade, id string) bool {
	for _, tr := range trades {
		if tr.ID == id {
			return true
		}
	}
	return false
}

// A read over a past range keeps its own end: widening it would file a deal
// made after the range under it.
func TestMetaTraderPastTradeRangeKeepsItsEnd(t *testing.T) {
	end := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Second)
	bridge, _ := fakeMTDealsBridge(t, []map[string]any{
		{"ticket": 1, "symbol": "EURUSD", "side": "buy", "size": 1.0, "close_price": 1.1, "close_time": end.Add(-time.Hour).Format(time.RFC3339)},
		{"ticket": 2, "symbol": "EURUSD", "side": "sell", "size": 1.0, "close_price": 1.1, "close_time": end.Add(time.Hour).Format(time.RFC3339)},
	})
	defer bridge.Close()
	mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")

	trades, err := mt.GetTrades(context.Background(), end.Add(-24*time.Hour), end)
	if err != nil {
		t.Fatalf("trades: %v", err)
	}
	if len(trades) != 1 || trades[0].ID != "1" {
		t.Errorf("trades = %+v, want only the trade inside the range", trades)
	}
}

// A lot is a hundred thousand euros or a hundred ounces: price times lots says
// nothing of the value traded. The commission is the trade's fee, a cost read
// positive, and the swap is funding.
func TestMetaTraderTradesStateTheirNotionalAndCost(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	at := now.Add(-30 * time.Minute).Format(time.RFC3339)
	bridge, _ := fakeMTDealsBridge(t, []map[string]any{
		{"ticket": 1, "symbol": "EURUSD", "kind": "trade", "side": "buy", "size": 0.5, "open_price": 1.1, "commission": -3.5, "contract_size": 100000.0, "rate_profit": 1.0, "close_time": at},
		{"ticket": 2, "symbol": "USDJPY", "kind": "trade", "side": "sell", "size": 0.2, "open_price": 149.0, "close_price": 150.0, "swap": -1.25, "contract_size": 100000.0, "rate_profit": 1.0 / 150, "close_time": at},
		{"ticket": 3, "symbol": "XAUUSD", "kind": "trade", "side": "buy", "size": 1.0, "open_price": 2000.0, "commission": 0.4, "contract_size": 100.0, "rate_profit": 1.0, "close_time": at},
		{"ticket": 4, "symbol": "EURUSD", "side": "buy", "size": 0.5, "open_price": 1.1, "commission": -2.0, "swap": -1.0, "close_time": at},
	})
	defer bridge.Close()

	trades, err := newTestMetaTrader(t, bridge.URL, "Broker-Live").GetTrades(context.Background(), now.Add(-time.Hour), now)
	if err != nil {
		t.Fatalf("trades: %v", err)
	}
	if len(trades) != 4 {
		t.Fatalf("%d trades, want 4", len(trades))
	}
	for i, want := range []struct {
		notional, fee float64
		note          string
	}{
		{55000, 3.5, "commission charged"},
		{20000, 0, "yen notional in dollars, swap left to the funding"},
		{200000, -0.4, "rebate"},
		{0.55, 2, "an older bridge states no contract"},
	} {
		if got := trades[i]; !near(got.Notional(), want.notional) || !near(got.Fee, want.fee) || got.FeeCurrency != "USD" {
			t.Errorf("%s: notional %v fee %v %s, want %v and %v USD", want.note, got.Notional(), got.Fee, got.FeeCurrency, want.notional, want.fee)
		}
	}
}

func TestMetaTraderFundingIsWhatTradesDoNotExplain(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	at := now.Add(-30 * time.Minute)
	deal := func(ticket int, kind, symbol, side string, profit, commission, swap float64) map[string]any {
		return map[string]any{"ticket": ticket, "kind": kind, "symbol": symbol, "side": side, "size": 0.1, "open_price": 1.1,
			"realized_pnl": profit, "commission": commission, "swap": swap, "close_time": at.Format(time.RFC3339)}
	}
	early := deal(9, "trade", "EURUSD", "sell", 10, 0, -7)
	early["close_time"] = now.Add(-3 * time.Hour).Format(time.RFC3339)
	bridge, _ := fakeMTDealsBridge(t, []map[string]any{
		early,
		deal(1, "trade", "EURUSD", "sell", 25, -3.5, -1.25),
		deal(2, "trade", "GBPUSD", "sell", 5, -1, 0.5),
		deal(3, "trade", "EURUSD", "buy", 0, -3.5, 0),
		deal(4, "balance", "BALANCE", "deposit", 1000, 0, 0),
		deal(5, "credit", "BALANCE", "withdrawal", -50, 0, 0),
		deal(6, "other", "", "buy", -5, 0, 0),
		deal(7, "other", "", "buy", 0, -2, 0),
		deal(8, "other", "", "buy", 3, 0, 0),
	})
	defer bridge.Close()

	mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")
	// The bridge is asked in whole seconds: the deals of the one since falls in
	// belong to the read before.
	if fees, err := mt.GetFundingFees(context.Background(), nil, at.Add(time.Millisecond)); err != nil || len(fees) != 0 {
		t.Errorf("funding since just after the deals = %v (%v), want none", fees, err)
	}

	fees, err := mt.GetFundingFees(context.Background(), nil, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("funding: %v", err)
	}
	var got []float64
	for _, f := range fees {
		if !f.Timestamp.Equal(at) {
			t.Errorf("funding dated %s, want %s", f.Timestamp, at)
		}
		got = append(got, f.Amount)
	}
	if want := []float64{-1.25, 0.5, -5, -2, 3}; !slices.Equal(got, want) {
		t.Errorf("funding = %v, want the swaps, the charges and the interest: %v", got, want)
	}
	if len(fees) > 0 && fees[0].Symbol != "EURUSD" {
		t.Errorf("symbol = %q, want EURUSD", fees[0].Symbol)
	}
}

// The bridge serves at most 400 days per call: a longer range is read in
// parts that neither drop nor repeat a deal.
func TestMetaTraderReadsALongRangeInParts(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	since := now.Add(-900 * 24 * time.Hour)
	var deals []map[string]any
	add := func(at time.Time) {
		deals = append(deals, map[string]any{"ticket": len(deals) + 1, "symbol": "BALANCE", "kind": "balance", "side": "deposit", "realized_pnl": 1.0, "close_time": at.Format(time.RFC3339)})
	}
	for at := since; at.Before(now); at = at.Add(12 * time.Hour) {
		add(at)
	}
	for _, seam := range []time.Duration{mtDealsWindow - time.Second, mtDealsWindow, mtDealsWindow + time.Second} {
		add(since.Add(seam))
	}
	bridge, asked := fakeMTDealsBridge(t, deals)
	defer bridge.Close()

	flows, err := newTestMetaTrader(t, bridge.URL, "Broker-Live").GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("cashflows: %v", err)
	}
	if len(flows) != len(deals) {
		t.Errorf("%d flows, want each of the %d deposits once", len(flows), len(deals))
	}
	if n := len(asked()); n != 3 {
		t.Errorf("%d calls, want 3", n)
	}
}
