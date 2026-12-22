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
				{"ticket": 7, "symbol": "EURUSD", "kind": "trade", "side": "sell", "size": 0.5, "close_price": 1.1, "realized_pnl": 3000.0, "commission": -700.0, "swap": -120.0, "contract_size": 1000.0, "rate_profit": 100.0, "close_time": closeTime},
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
	if err != nil || len(flows) != 1 || !near(flows[0].Amount, 2000) || flows[0].Currency != "USD" {
		t.Errorf("cashflows = %+v (%v), want one deposit of 2000 USD", flows, err)
	}

	trades, err := mt.GetTrades(ctx, time.Now().Add(-24*time.Hour), time.Now())
	if err != nil || len(trades) != 1 || !near(trades[0].RealizedPnL, 30) || !near(trades[0].Fee, 7) || trades[0].Quantity != 0.5 || !near(trades[0].Notional(), 550) {
		t.Errorf("trades = %+v (%v), want pnl 30, fee 7, quantity 0.5, notional 550", trades, err)
	}

	funding, err := mt.GetFundingFees(ctx, nil, time.Now().Add(-24*time.Hour))
	if err != nil || len(funding) != 1 || !near(funding[0].Amount, -1.2) {
		t.Errorf("funding = %+v (%v), want a swap of -1.20", funding, err)
	}
}

// Fees and flows are labelled with the currency the account is held in.
func TestMetaTraderLabelsAmountsWithTheAccountCurrency(t *testing.T) {
	closeTime := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	for account, want := range map[string]string{"EUR": "EUR", "EUC": "EUR", "USD": "USD", "": "USD"} {
		bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var data any = map[string]any{"session_id": "s1", "currency": account}
			if strings.HasSuffix(r.URL.Path, "/history-deals") {
				data = []map[string]any{
					{"symbol": "BALANCE", "kind": "balance", "side": "deposit", "realized_pnl": 100.0, "close_time": closeTime},
					{"ticket": 7, "symbol": "EURUSD", "kind": "trade", "side": "sell", "size": 0.5, "close_price": 1.1, "close_time": closeTime},
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
		}))
		mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")
		since := time.Now().Add(-24 * time.Hour)
		flows, ferr := mt.GetCashflows(context.Background(), since)
		trades, terr := mt.GetTrades(context.Background(), since, time.Now())
		bridge.Close()
		if ferr != nil || terr != nil || len(flows) != 1 || len(trades) != 1 {
			t.Fatalf("%q: flows %v (%v), trades %v (%v)", account, flows, ferr, trades, terr)
		}
		if flows[0].Currency != want || trades[0].FeeCurrency != want {
			t.Errorf("%q: flow in %q, fee in %q, want %q", account, flows[0].Currency, trades[0].FeeCurrency, want)
		}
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
			{c.FundingFees, u.FundingFees}, {c.TotalVolume, u.TotalVolume}, {c.LongVolume, u.LongVolume}, {c.ShortVolume, u.ShortVolume},
			{c.AvailableMargin, u.AvailableMargin},
		} {
			if math.Abs(pair[0]-pair[1]/100) > 1e-9 {
				t.Errorf("%s: USC row %+v is not the USD row %+v divided by 100", c.Date.Format(time.DateOnly), c, u)
				break
			}
		}
	}
}
