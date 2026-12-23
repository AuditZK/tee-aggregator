package connector

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMTAccountUnit(t *testing.T) {
	for _, tc := range []struct {
		raw   string
		unit  string
		scale float64
	}{
		{"USD", "USD", 1},
		{"", "USD", 1},
		{" eur ", "EUR", 1},
		{"USC", "USD", 0.01},
		{"usc", "USD", 0.01},
		{"EUC", "EUR", 0.01},
		{"USD Cent", "USD", 0.01},
		{"Cent", "CENT", 1},
	} {
		unit, scale := mtAccountUnit(tc.raw)
		if unit != tc.unit || scale != tc.scale {
			t.Errorf("mtAccountUnit(%q) = %q, %v, want %q, %v", tc.raw, unit, scale, tc.unit, tc.scale)
		}
	}
}

// A cent account states its amounts in hundredths of its base currency: read
// as dollars they were a hundred times the account.
func TestMetaTraderCentAccountLiveReadsInDollars(t *testing.T) {
	closeTime := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data any
		switch {
		case r.URL.Path == "/api/v1/connect":
			data = map[string]any{"session_id": "s1"}
		case strings.HasSuffix(r.URL.Path, "/account-info"):
			data = map[string]any{"balance": 250000.0, "credit": 0.0, "unrealized_pnl": -1500.0, "equity": 248500.0, "currency": "USC"}
		case strings.HasSuffix(r.URL.Path, "/positions"):
			data = []map[string]any{{"symbol": "EURUSD", "side": "long", "size": 0.5, "unrealized_pnl": -1400.0, "swap": -100.0}}
		case strings.HasSuffix(r.URL.Path, "/history-deals"):
			data = []map[string]any{
				{"symbol": "BALANCE", "kind": "balance", "side": "deposit", "realized_pnl": 200000.0, "close_time": closeTime},
				{"ticket": 7, "symbol": "EURUSD", "kind": "trade", "side": "sell", "size": 0.5, "close_price": 1.1, "realized_pnl": 3000.0, "commission": -700.0, "close_time": closeTime},
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	defer bridge.Close()
	mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")
	ctx := context.Background()

	bal, err := mt.GetBalance(ctx)
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if bal.Currency != "USD" || !near(bal.Equity, 2485) || !near(bal.Available, 2500) || !near(bal.UnrealizedPnL, -15) {
		t.Errorf("balance = %+v, want USD 2485 equity, 2500 available, -15 unrealized", bal)
	}

	pos, err := mt.GetPositions(ctx)
	if err != nil || len(pos) != 1 || !near(pos[0].UnrealizedPnL, -15) || pos[0].Size != 0.5 {
		t.Errorf("positions = %+v (%v), want one of size 0.5 at -15", pos, err)
	}

	flows, err := mt.GetCashflows(ctx, time.Now().Add(-24*time.Hour))
	if err != nil || len(flows) != 1 || !near(flows[0].Amount, 2000) {
		t.Errorf("cashflows = %+v (%v), want one deposit of 2000", flows, err)
	}

	trades, err := mt.GetTrades(ctx, time.Now().Add(-24*time.Hour), time.Now())
	if err != nil || len(trades) != 1 || !near(trades[0].RealizedPnL, 30) || !near(trades[0].Fee, 7) || trades[0].Quantity != 0.5 {
		t.Errorf("trades = %+v (%v), want pnl 30, fee 7, quantity 0.5", trades, err)
	}
}

// The reconstruction walks a cent account in its own units and states every
// amount in dollars: the same deals in USC read as the USD account divided by
// a hundred. Days with the yen position are left out, its rate comes from the
// deal instead of a USD pair.
func TestMetaTraderCentAccountHistoryReadsInDollars(t *testing.T) {
	usd, err := syntheticMTAccount().serve(t).GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("USD history: %v", err)
	}
	centAccount := syntheticMTAccount()
	centAccount.currency = "USC"
	cent, err := centAccount.serve(t).GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("USC history: %v", err)
	}
	if len(cent) != len(usd) {
		t.Fatalf("%d USC rows, %d USD rows", len(cent), len(usd))
	}
	for i, u := range usd {
		c := cent[i]
		if c.Currency != "USD" {
			t.Errorf("%s: currency %q, want USD", c.Date.Format(time.DateOnly), c.Currency)
		}
		if !c.Date.Before(utc(3, 17, 0)) {
			continue
		}
		for _, pair := range [][2]float64{
			{c.TotalEquity, u.TotalEquity}, {c.RealizedBalance, u.RealizedBalance},
			{c.Deposits, u.Deposits}, {c.Withdrawals, u.Withdrawals}, {c.TotalFees, u.TotalFees},
		} {
			if math.Abs(pair[0]-pair[1]/100) > 1e-9 {
				t.Errorf("%s: USC row %+v is not the USD row %+v divided by 100", c.Date.Format(time.DateOnly), c, u)
				break
			}
		}
		if c.TotalVolume != u.TotalVolume {
			t.Errorf("%s: volume %v, want %v: lots times price carry no account unit", c.Date.Format(time.DateOnly), c.TotalVolume, u.TotalVolume)
		}
	}
}
