package connector

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// mtMarginAsked is a state as mt-bridge reads it from the body of /margin.
type mtMarginAsked struct {
	Balance   float64 `json:"balance"`
	Credit    float64 `json:"credit"`
	Positions []struct {
		Symbol        string  `json:"symbol"`
		Side          string  `json:"side"`
		Size          float64 `json:"size"`
		EntryPrice    float64 `json:"entry_price"`
		RateMargin    float64 `json:"rate_margin"`
		UnrealizedPnL float64 `json:"unrealized_pnl"`
		Swap          float64 `json:"swap"`
	} `json:"positions"`
}

// fakeMTMargins margins 100 per lot, and keeps what each request asked.
type fakeMTMargins struct {
	unknown  string // a symbol whose margin the bridge does not cover
	requests [][]mtMarginAsked
	bytes    []int
}

func (f *fakeMTMargins) answer(t *testing.T, r *http.Request) any {
	t.Helper()
	body, _ := io.ReadAll(r.Body)
	var req struct {
		States []mtMarginAsked `json:"states"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		t.Errorf("margin request: %v", err)
	}
	f.requests = append(f.requests, req.States)
	f.bytes = append(f.bytes, len(body))

	out := []map[string]any{}
	for _, s := range req.States {
		used, floating, known := 0.0, 0.0, true
		for _, p := range s.Positions {
			used += 100 * p.Size
			floating += p.UnrealizedPnL + p.Swap
			known = known && p.Symbol != f.unknown
		}
		if !known {
			out = append(out, map[string]any{"margin_used": 0, "margin_free": 0, "margin_known": false})
			continue
		}
		out = append(out, map[string]any{"margin_used": used, "margin_free": s.Balance + s.Credit + floating - used, "margin_known": true})
	}
	return out
}

func TestMetaTraderLiveFreeMargin(t *testing.T) {
	for name, tc := range map[string]struct {
		info map[string]any
		want float64
	}{
		"stated by the bridge": {map[string]any{"balance": 5000, "equity": 4600, "unrealized_pnl": -400, "margin_free": 3100, "margin_known": true}, 3100},
		"below zero":           {map[string]any{"balance": 5000, "equity": 900, "unrealized_pnl": -4100, "margin_free": -250, "margin_known": true}, -250},
		"cent account":         {map[string]any{"balance": 500000, "equity": 460000, "unrealized_pnl": -40000, "margin_free": 310000, "margin_known": true, "currency": "USC"}, 3100},
		"not computed":         {map[string]any{"balance": 5000, "equity": 4600, "unrealized_pnl": -400, "margin_free": 4600, "margin_known": false}, 5000},
		"older bridge":         {map[string]any{"balance": 5000, "equity": 4600, "unrealized_pnl": -400, "margin_free": 4100}, 5000},
	} {
		t.Run(name, func(t *testing.T) {
			bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data := map[string]any{"session_id": "s1"}
				if strings.HasSuffix(r.URL.Path, "/account-info") {
					data = tc.info
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
			}))
			defer bridge.Close()

			bal, err := newTestMetaTrader(t, bridge.URL, "Broker-Live").GetBalance(context.Background())
			if err != nil {
				t.Fatalf("GetBalance: %v", err)
			}
			if !near(bal.Available, tc.want) {
				t.Errorf("available = %v, want %v", bal.Available, tc.want)
			}
		})
	}
}

func TestMetaTraderHistoryStatesTheFreeMargin(t *testing.T) {
	a := syntheticMTAccount()
	m := a.serve(t)
	days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	for _, want := range []struct {
		day  int
		free float64
		note string
	}{
		{3, 11000, "flat: all of the balance and the credit"},
		{4, 11494.5 - 100, "one lot"},
		{6, 11985, "closed"},
		{13, 11180 - 200, "both sides of a hedge"},
		{20, 11180 + 100000*0.5/149 - 6 - 50, "half a lot, its swap counted"},
	} {
		if d := mtDay(t, days, 3, want.day); math.Abs(d.AvailableMargin-want.free) > 1e-6 {
			t.Errorf("03-%02d (%s): free margin %.4f, want %.4f", want.day, want.note, d.AvailableMargin, want.free)
		}
	}
	for _, d := range days {
		if d.Breakdown != nil {
			t.Fatalf("%s files %v under a market: the row would read as measured live", d.Date.Format(time.DateOnly), d.Breakdown)
		}
	}
	if diag := m.HistoryDiagnostics().(*MTHistoryDiagnostics); diag.MarginUnknownDays != 0 {
		t.Errorf("%d days without a margin, want none", diag.MarginUnknownDays)
	}

	if len(a.margins.requests) != 1 {
		t.Fatalf("%d margin requests, want one for the whole history", len(a.margins.requests))
	}
	asked := a.margins.requests[0]
	if len(asked) != 7 {
		t.Fatalf("%d states asked, want the 7 midnights with a position", len(asked))
	}
	first := asked[0]
	if first.Balance != 9996.5 || first.Credit != 1000 || len(first.Positions) != 1 {
		t.Fatalf("first state = %+v", first)
	}
	if p := first.Positions[0]; p.Symbol != "EURUSD" || p.Side != "long" || p.Size != 1 || p.EntryPrice != 1.1 || p.RateMargin != 1.1 ||
		math.Abs(p.UnrealizedPnL-500) > 1e-6 || math.Abs(p.Swap+2) > 1e-9 {
		t.Errorf("first position = %+v", p)
	}
}

// The margin counts a symbol by side, not by position: an account that holds
// hundreds of tickets states a line per symbol and side.
func TestMTMarginStateSumsASide(t *testing.T) {
	lots := func(v float64) int64 { return int64(math.Round(v * mtLotUnit)) }
	st := &mtDayState{balance: 1000, credit: 50, open: []mtOpenPosition{
		{key: "1", symbol: "EURUSD", side: 1, units: lots(1), openPrice: 1.10, rateMargin: 1.10, profit: 40, swap: -1},
		{key: "2", symbol: "EURUSD", side: 1, units: lots(3), openPrice: 1.20, rateMargin: 1.18, profit: -10, swap: -2},
		{key: "3", symbol: "EURUSD", side: -1, units: lots(2), openPrice: 1.15, rateMargin: 1.12, profit: 5},
		{key: "4", symbol: "XAUUSD", side: 1, units: lots(1), openPrice: 2000, rateMargin: 1},
		{key: "5", symbol: "XAUUSD", side: 1, units: lots(1), openPrice: 2100},
	}}
	got := st.marginState()
	if got.Balance != 1000 || got.Credit != 50 || len(got.Positions) != 3 {
		t.Fatalf("state = %+v, want three lines", got)
	}
	long, short, gold := got.Positions[0], got.Positions[1], got.Positions[2]
	if long.Side != "long" || !near(long.Size, 4) || !near(long.EntryPrice, 1.175) || !near(long.RateMargin, 1.16) || !near(long.UnrealizedPnL, 30) || !near(long.Swap, -3) {
		t.Errorf("long EURUSD = %+v", long)
	}
	if short.Side != "short" || !near(short.Size, 2) || !near(short.EntryPrice, 1.15) || !near(short.RateMargin, 1.12) {
		t.Errorf("short EURUSD = %+v", short)
	}
	if !near(gold.EntryPrice, 2050) || gold.RateMargin != 0 {
		t.Errorf("XAUUSD = %+v, want no rate when one of its positions states none", gold)
	}
}

// A midnight whose margin is not known says so with a zero, and the others
// keep theirs. Nothing about the margin costs the rebuilt equity.
func TestMetaTraderHistoryWithoutAMargin(t *testing.T) {
	want, err := syntheticMTAccount().serve(t).GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("reference history: %v", err)
	}
	for name, tc := range map[string]struct {
		change  func(*fakeMTAccount)
		unknown int
		known   []int // days of March with a position whose margin is still stated
	}{
		"older bridge":                  {func(a *fakeMTAccount) { a.margins = nil }, 7, nil},
		"a symbol it does not cover":    {func(a *fakeMTAccount) { a.margins.unknown = "XAUUSD" }, 1, []int{4, 5, 17, 20}},
		"the broker stops answering it": {func(a *fakeMTAccount) { a.marginStatus = http.StatusInternalServerError }, 7, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a := syntheticMTAccount()
			tc.change(a)
			m := a.serve(t)
			days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
			if err != nil {
				t.Fatalf("GetHistoricalSnapshots: %v", err)
			}
			for i, d := range days {
				if d.TotalEquity != want[i].TotalEquity || d.RealizedBalance != want[i].RealizedBalance {
					t.Errorf("%s: equity %v settled %v, want %v and %v", d.Date.Format(time.DateOnly), d.TotalEquity, d.RealizedBalance, want[i].TotalEquity, want[i].RealizedBalance)
				}
			}
			if d := mtDay(t, days, 3, 13); d.AvailableMargin != 0 {
				t.Errorf("free margin %v on a day it is not known, want 0", d.AvailableMargin)
			}
			if d := mtDay(t, days, 3, 6); d.AvailableMargin != 11985 {
				t.Errorf("free margin %v on a flat day, want 11985", d.AvailableMargin)
			}
			for _, day := range tc.known {
				if d := mtDay(t, days, 3, day); d.AvailableMargin == 0 {
					t.Errorf("03-%02d lost its free margin", day)
				}
			}
			if got := m.HistoryDiagnostics().(*MTHistoryDiagnostics).MarginUnknownDays; got != tc.unknown {
				t.Errorf("%d days without a margin, want %d", got, tc.unknown)
			}
		})
	}
}

// The proxy in front of the bridge refuses a body over 64 KB, and the bridge
// more than 400 states.
func TestMetaTraderHistorySplitsTheMarginRequests(t *testing.T) {
	for name, tc := range map[string]struct {
		symbols int
		days    int
	}{
		"many symbols":   {40, 80},
		"smallest state": {1, 900},
	} {
		t.Run(name, func(t *testing.T) {
			offset := 3 * 3600
			a := &fakeMTAccount{offset: &offset, margins: &fakeMTMargins{}}
			for ago := tc.days; ago > 0; ago -= 300 {
				a.deal(mtHistoryNow.AddDate(0, 0, -ago), mtDeal{Type: mtDealBalance, Profit: 3})
				a.balance += 3
			}
			opened := mtHistoryNow.AddDate(0, 0, -tc.days)
			for i := range tc.symbols {
				a.deal(opened, mtDeal{Type: mtDealBuy, Entry: mtEntryIn, Symbol: string(rune('A' + i)), PositionID: int64(900 + i), Price: 1, Volume: 1, ContractSize: 1, RateProfit: 1})
			}
			days, err := a.serve(t).GetHistoricalSnapshots(context.Background(), time.Time{})
			if err != nil {
				t.Fatalf("GetHistoricalSnapshots: %v", err)
			}
			states := 0
			for i, asked := range a.margins.requests {
				states += len(asked)
				if a.margins.bytes[i] > 64<<10 || len(asked) > 400 {
					t.Errorf("request %d holds %d states in %d bytes", i, len(asked), a.margins.bytes[i])
				}
			}
			if len(a.margins.requests) < 2 || states != len(days) || len(days) < tc.days-1 {
				t.Errorf("%d states over %d requests for %d days", states, len(a.margins.requests), len(days))
			}
			for _, d := range days {
				if !near(d.AvailableMargin, d.RealizedBalance-float64(100*tc.symbols)) {
					t.Fatalf("%s: free margin %v", d.Date.Format(time.DateOnly), d.AvailableMargin)
				}
			}
		})
	}
}

func TestMetaTraderHistoryAsksNoMarginBeforeSince(t *testing.T) {
	a := syntheticMTAccount()
	if _, err := a.serve(t).GetHistoricalSnapshots(context.Background(), utc(3, 13, 15)); err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	if len(a.margins.requests) != 1 || len(a.margins.requests[0]) != 5 {
		t.Errorf("asked %v, want the 5 kept midnights with a position", a.margins.requests)
	}
}
