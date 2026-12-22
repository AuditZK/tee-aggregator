package connector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// mtHistoryNow is the instant the synthetic history is read at. The history
// starts before the US clocks change on 2026-03-08 and ends after.
var mtHistoryNow = time.Date(2026, 3, 20, 12, 0, 0, 0, time.UTC)

var mtTestClock = mtClock{model: mtClockUS, standard: 2 * 3600}

type fakeMTAccount struct {
	balance, credit float64
	currency        string
	offset          *int
	positions       []map[string]any
	deals           []mtDeal
	specs           []mtSymbolSpec
	bars            map[string][]map[string]any
	// margins is nil for a bridge that has no margin route.
	margins      *fakeMTMargins
	marginStatus int
}

func utc(month time.Month, day, hour int) time.Time {
	return time.Date(2026, month, day, hour, 0, 0, 0, time.UTC)
}

func (a *fakeMTAccount) deal(at time.Time, d mtDeal) {
	d.Ticket = int64(1000 + len(a.deals))
	d.Time = mtTestClock.toServer(at)
	a.deals = append(a.deals, d)
}

func (a *fakeMTAccount) bar(symbol string, at time.Time, open, closing float64) {
	if a.bars == nil {
		a.bars = map[string][]map[string]any{}
	}
	a.bars[symbol] = append(a.bars[symbol], map[string]any{
		"time": mtTestClock.toServer(at), "open": open, "close": closing,
	})
}

func (a *fakeMTAccount) serve(t *testing.T) *MetaTrader {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
		to, _ := strconv.ParseInt(q.Get("to"), 10, 64)
		var data any
		switch {
		case r.URL.Path == "/api/v1/connect":
			data = map[string]any{"session_id": "s1"}
		case strings.HasSuffix(r.URL.Path, "/account-info"):
			currency := a.currency
			if currency == "" {
				currency = "USD"
			}
			info := map[string]any{"balance": a.balance, "credit": a.credit, "currency": currency}
			if a.offset != nil {
				info["server_offset_seconds"] = *a.offset
			}
			data = info
		case strings.HasSuffix(r.URL.Path, "/positions"):
			data = append([]map[string]any{}, a.positions...)
		case strings.HasSuffix(r.URL.Path, "/deals"):
			kept := []mtDeal{}
			for _, d := range a.deals {
				if d.Time >= from && d.Time <= to {
					kept = append(kept, d)
				}
			}
			data = map[string]any{"deals": kept}
		case strings.HasSuffix(r.URL.Path, "/symbols"):
			kept := []mtSymbolSpec{}
			for _, name := range q["name"] {
				for _, s := range a.specs {
					if s.Name == name {
						kept = append(kept, s)
					}
				}
			}
			data = kept
		case strings.HasSuffix(r.URL.Path, "/rates"):
			kept := []map[string]any{}
			for _, b := range a.bars[q.Get("symbol")] {
				if at := b["time"].(int64); at >= from && at <= to {
					kept = append(kept, b)
				}
			}
			data = kept
		case strings.HasSuffix(r.URL.Path, "/margin") && a.marginStatus != 0:
			w.WriteHeader(a.marginStatus)
			_, _ = w.Write([]byte(`{"success":false,"error":{"code":"INTERNAL_ERROR","message":"cmd 18 refused: code=1"}}`))
			return
		case strings.HasSuffix(r.URL.Path, "/margin") && r.Method == http.MethodPost && a.margins != nil:
			data = a.margins.answer(t, r)
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("MT_BRIDGE_URL", srv.URL)
	m, err := NewMetaTrader(&Credentials{Exchange: "mt5", APIKey: "4000001", APISecret: "synthetic-password", Passphrase: "Synthetic-Server"})
	if err != nil {
		t.Fatalf("NewMetaTrader: %v", err)
	}
	m.clock = func() time.Time { return mtHistoryNow }
	return m
}

// syntheticMTAccount is an account with a deposit, a credit grant, a bonus
// and a credit removal, a withdrawal, a charge, a position held two nights
// and closed with swap, a hedged pair closed against each other, and a
// position in another profit currency still open.
func syntheticMTAccount() *fakeMTAccount {
	offset := 3 * 3600
	a := &fakeMTAccount{
		balance: 9980, credit: 1200, offset: &offset, margins: &fakeMTMargins{},
		positions: []map[string]any{{"ticket": 701, "swap": -6.0}},
		specs: []mtSymbolSpec{
			{Name: "EURUSD", BaseCurrency: "EUR", ProfitCurrency: "USD", ContractSize: 100000, SwapWeekdays: mtDefaultSwapWeekdays},
			{Name: "XAUUSD", BaseCurrency: "XAU", ProfitCurrency: "USD", ContractSize: 100, CalcMode: 2, SwapWeekdays: mtDefaultSwapWeekdays},
			{Name: "USDJPY", BaseCurrency: "USD", ProfitCurrency: "JPY", ContractSize: 100000, SwapWeekdays: mtDefaultSwapWeekdays},
		},
	}
	a.deal(utc(3, 2, 10), mtDeal{Type: mtDealBalance, Profit: 10000})
	a.deal(utc(3, 2, 11), mtDeal{Type: mtDealCredit, Profit: 1000})
	a.deal(utc(3, 3, 9), mtDeal{Type: mtDealBuy, Entry: mtEntryIn, Symbol: "EURUSD", PositionID: 501, Price: 1.1, Volume: 1, Commission: -3.5, ContractSize: 100000, RateProfit: 1, RateMargin: 1.1})
	a.deal(utc(3, 5, 15), mtDeal{Type: mtDealSell, Entry: mtEntryOut, Symbol: "EURUSD", PositionID: 501, Price: 1.11, Volume: 1, Profit: 1000, Swap: -8, Commission: -3.5, ContractSize: 100000, RateProfit: 1})
	a.deal(utc(3, 6, 10), mtDeal{Type: mtDealBonus, Profit: 500})
	a.deal(utc(3, 9, 12), mtDeal{Type: mtDealCredit, Profit: -300})
	a.deal(utc(3, 10, 8), mtDeal{Type: mtDealBalance, Profit: -2000})
	a.deal(utc(3, 11, 8), mtDeal{Type: 4, Profit: -5})
	a.deal(utc(3, 12, 10), mtDeal{Type: mtDealBuy, Entry: mtEntryIn, Symbol: "XAUUSD", PositionID: 601, Price: 2000, Volume: 1, ContractSize: 100, RateProfit: 1, RateMargin: 1})
	a.deal(utc(3, 12, 11), mtDeal{Type: mtDealSell, Entry: mtEntryIn, Symbol: "XAUUSD", PositionID: 602, Price: 2010, Volume: 1, ContractSize: 100, RateProfit: 1, RateMargin: 1})
	a.deal(utc(3, 13, 9), mtDeal{Type: mtDealSell, Entry: mtEntryOutBy, Symbol: "XAUUSD", PositionID: 601, Price: 2010, Volume: 1, Profit: 1000, ContractSize: 100, RateProfit: 1})
	a.deal(utc(3, 13, 9), mtDeal{Type: mtDealBuy, Entry: mtEntryOutBy, Symbol: "XAUUSD", PositionID: 602, Price: 2000, Volume: 1, ContractSize: 100, RateProfit: 1})
	a.deal(utc(3, 16, 10), mtDeal{Type: mtDealSell, Entry: mtEntryIn, Symbol: "USDJPY", PositionID: 701, Price: 150, Volume: 0.5, ContractSize: 100000, RateProfit: 1.0 / 150, RateMargin: 1})

	a.bar("EURUSD", utc(3, 4, 0), 1.105, 1.106)
	a.bar("EURUSD", utc(3, 5, 0), 1.108, 1.109)
	// The gold market is shut at these midnights: the last close prices them.
	a.bar("XAUUSD", utc(3, 12, 20), 2019, 2020)
	a.bar("USDJPY", utc(3, 17, 0), 151, 151.2)
	a.bar("USDJPY", utc(3, 18, 0), 150.5, 150.6)
	a.bar("USDJPY", utc(3, 19, 0), 150, 150.1)
	a.bar("USDJPY", utc(3, 20, 0), 149, 149.1)
	return a
}

func mtDay(t *testing.T, days []*HistoricalSnapshot, month time.Month, day int) *HistoricalSnapshot {
	t.Helper()
	for _, d := range days {
		if d.Date.Equal(utc(month, day, 0)) {
			return d
		}
	}
	t.Fatalf("no row dated 2026-%02d-%02d", month, day)
	return nil
}

func TestMetaTraderHistoryWalksTheDeals(t *testing.T) {
	m := syntheticMTAccount().serve(t)

	days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	if len(days) != 18 || !days[0].Date.Equal(utc(3, 3, 0)) || !days[len(days)-1].Date.Equal(utc(3, 20, 0)) {
		t.Fatalf("got %d rows from %s to %s, want 18 from 03-03 to 03-20", len(days), days[0].Date, days[len(days)-1].Date)
	}

	jpy := 100000 * 0.5
	for _, want := range []struct {
		month                 time.Month
		day                   int
		equity, settled       float64
		deposits, withdrawals float64
		trades                int
		note                  string
	}{
		{3, 3, 11000, 11000, 11000, 0, 0, "deposit and credit grant are both capital"},
		{3, 4, 11494.5, 10996.5, 0, 0, 1, "position marked at the midnight open, one night of swap accrued"},
		{3, 5, 11788.5, 10996.5, 0, 0, 0, "the triple night brings the accrual to the swap the close will charge"},
		{3, 6, 11985, 11985, 0, 0, 1, "closed: profit, swap and commission are in the balance"},
		{3, 7, 12485, 12485, 500, 0, 0, "a bonus feeding the credit is capital"},
		{3, 10, 12185, 12185, 0, 300, 0, "a credit removal dated after the clock change is a withdrawal"},
		{3, 11, 10185, 10185, 0, 2000, 0, "client withdrawal"},
		{3, 12, 10180, 10180, 0, 0, 0, "a charge is a cost, not a flow"},
		{3, 13, 11180, 10180, 0, 0, 2, "hedged pair marked on the last close before the midnight"},
		{3, 14, 11180, 11180, 0, 0, 2, "closed against each other"},
		{3, 17, 11180 - jpy/151 - 1, 11180, 0, 0, 1, "profit in another currency converted on the pair's own bar"},
		{3, 19, 11180 - 5, 11180, 0, 0, 0, "flat on the mark, five of six nights of the live swap accrued"},
		{3, 20, 11180 + jpy/149 - 6, 11180, 0, 0, 0, "short in profit, the whole live swap accrued"},
	} {
		d := mtDay(t, days, want.month, want.day)
		if math.Abs(d.TotalEquity-want.equity) > 1e-6 || math.Abs(d.RealizedBalance-want.settled) > 1e-6 {
			t.Errorf("03-%02d (%s): equity %.4f settled %.4f, want %.4f and %.4f", want.day, want.note, d.TotalEquity, d.RealizedBalance, want.equity, want.settled)
		}
		if math.Abs(d.Deposits-want.deposits) > 1e-9 || math.Abs(d.Withdrawals-want.withdrawals) > 1e-9 {
			t.Errorf("03-%02d (%s): deposits %.2f withdrawals %.2f, want %.2f and %.2f", want.day, want.note, d.Deposits, d.Withdrawals, want.deposits, want.withdrawals)
		}
		if d.TotalTrades != want.trades {
			t.Errorf("03-%02d: %d trades, want %d", want.day, d.TotalTrades, want.trades)
		}
		if d.Currency != "USD" || !d.MeasuredOn.Equal(d.Date.Add(-24*time.Hour)) || d.Breakdown != nil {
			t.Errorf("03-%02d: currency %q measured on %s breakdown %v", want.day, d.Currency, d.MeasuredOn, d.Breakdown)
		}
	}

	diag, _ := m.HistoryDiagnostics().(*MTHistoryDiagnostics)
	if diag == nil || !diag.Accepted || diag.CreditTypes != "credit+bonus" {
		t.Fatalf("diagnostics = %+v, want accepted with the bonus feeding the credit", diag)
	}
	if diag.Deals != 13 || diag.TradesByEntry["3"] != 2 || diag.DealsByType["6"] != 1 {
		t.Errorf("deal counts = %d %v %v", diag.Deals, diag.DealsByType, diag.TradesByEntry)
	}
	if diag.ClockModel != mtClockUS || diag.UnpricedPositionDays != 0 || diag.RateFallbackPositionDays != 0 {
		t.Errorf("clock %q unpriced %d rate fallbacks %d", diag.ClockModel, diag.UnpricedPositionDays, diag.RateFallbackPositionDays)
	}
	if math.Abs(diag.BalanceResidual) > mtIdentityTolerance || math.Abs(diag.CreditResidual) > mtIdentityTolerance {
		t.Errorf("residuals %.4f %.4f", diag.BalanceResidual, diag.CreditResidual)
	}
}

// The volume is the value traded in the account currency, and a rebuilt day
// states its costs as the live sync does: commissions as trading fees, swap
// and charges as funding, positive when paid.
func TestMetaTraderHistoryStatesNotionalAndCosts(t *testing.T) {
	days, err := syntheticMTAccount().serve(t).GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	for _, want := range []struct {
		day                    int
		volume, long, short    float64
		tradingFees, financing float64
		note                   string
	}{
		{3, 0, 0, 0, 0, 0, "a deposit and a credit grant"},
		{4, 110000, 110000, 0, 3.5, 0, "one lot bought at 1.1"},
		{6, 111000, 0, 111000, 3.5, 8, "sold at 1.11, its swap charged"},
		{12, 0, 0, 0, 0, 5, "a charge without a trade"},
		{13, 401000, 200000, 201000, 0, 0, "a hedged pair of a hundred ounces a side"},
		{17, 50000, 0, 50000, 0, 0, "half a lot of dollars sold for yen"},
	} {
		d := mtDay(t, days, 3, want.day)
		if !near(d.TotalVolume, want.volume) || !near(d.LongVolume, want.long) || !near(d.ShortVolume, want.short) {
			t.Errorf("03-%02d (%s): volume %v long %v short %v, want %v, %v, %v", want.day, want.note, d.TotalVolume, d.LongVolume, d.ShortVolume, want.volume, want.long, want.short)
		}
		if !near(d.TotalFees, want.tradingFees) || !near(d.FundingFees, want.financing) {
			t.Errorf("03-%02d (%s): trading fees %v funding %v, want %v and %v", want.day, want.note, d.TotalFees, d.FundingFees, want.tradingFees, want.financing)
		}
	}
}

func TestMTWalkDealsSignsWhatIsPaidBack(t *testing.T) {
	at := func(hour int) time.Time { return utc(3, 2, hour) }
	deals := []*mtDeal{
		{Ticket: 1, at: at(8), Type: mtDealBalance, Profit: 1000},
		{Ticket: 2, at: at(9), Type: mtDealBuy, Entry: mtEntryIn, Symbol: "EURUSD", PositionID: 1, Price: 1.2, Volume: 0.1, Commission: 0.5},
		{Ticket: 3, at: at(10), Type: mtDealSell, Entry: mtEntryOut, Symbol: "EURUSD", PositionID: 1, Price: 1.3, Volume: 0.1, Swap: 2, Fee: -0.1},
		{Ticket: 4, at: at(11), Type: 12, Profit: 3},
	}
	days := mtWalkDeals(deals, 1005.4, 0, mtCreditTypes{}, utc(3, 3, 0))
	if len(days) != 1 {
		t.Fatalf("%d days, want 1", len(days))
	}
	st := days[0]
	if !near(st.fees, -0.4) || !near(st.funding, -5) {
		t.Errorf("fees %v funding %v, want a rebate of 0.4 and 5 received", st.fees, st.funding)
	}
	if !near(st.volume, 0.25) {
		t.Errorf("volume %v, want lots times price for deals that state no contract", st.volume)
	}
}

func TestMetaTraderHistorySinceKeepsTheWalkWhole(t *testing.T) {
	m := syntheticMTAccount().serve(t)
	days, err := m.GetHistoricalSnapshots(context.Background(), utc(3, 13, 15))
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	if len(days) != 8 || !days[0].Date.Equal(utc(3, 13, 0)) {
		t.Fatalf("got %d rows from %s, want 8 from 03-13", len(days), days[0].Date)
	}
	if math.Abs(days[0].TotalEquity-11180) > 1e-6 {
		t.Errorf("first row equity %.4f, want 11180: the balance still comes from the whole history", days[0].TotalEquity)
	}
}

func TestMetaTraderHistoryRefusedWhenTheDealsDoNotAddUp(t *testing.T) {
	for name, change := range map[string]func(*fakeMTAccount){
		"balance":                            func(a *fakeMTAccount) { a.balance += 0.02 },
		"credit":                             func(a *fakeMTAccount) { a.credit -= 50 },
		"a deal the broker no longer serves": func(a *fakeMTAccount) { a.deals = a.deals[1:] },
	} {
		t.Run(name, func(t *testing.T) {
			a := syntheticMTAccount()
			change(a)
			m := a.serve(t)
			days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
			if !errors.Is(err, ErrMTHistoryRefused) || days != nil {
				t.Fatalf("got %d rows and %v, want none and ErrMTHistoryRefused", len(days), err)
			}
			diag, _ := m.HistoryDiagnostics().(*MTHistoryDiagnostics)
			if diag == nil || diag.Accepted || diag.Deals == 0 {
				t.Errorf("diagnostics = %+v, want a refusal that still counts the deals", diag)
			}
		})
	}
}

func TestMetaTraderHistoryNeedsTheServerClock(t *testing.T) {
	a := syntheticMTAccount()
	a.offset = nil
	if _, err := a.serve(t).GetHistoricalSnapshots(context.Background(), time.Time{}); err == nil {
		t.Fatal("a bridge that does not state the server clock was accepted")
	}
}

func TestMetaTraderHistoryWithoutBarsLeavesThePositionUnmarked(t *testing.T) {
	a := syntheticMTAccount()
	delete(a.bars, "EURUSD")
	m := a.serve(t)
	days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	if d := mtDay(t, days, 3, 4); math.Abs(d.TotalEquity-(10996.5-2)) > 1e-6 {
		t.Errorf("equity %.4f, want the settled balance and the accrued swap only", d.TotalEquity)
	}
	if diag := m.HistoryDiagnostics().(*MTHistoryDiagnostics); diag.UnpricedPositionDays != 2 || diag.SymbolsWithoutBars != 1 {
		t.Errorf("unpriced %d, symbols without bars %d, want 2 and 1", diag.UnpricedPositionDays, diag.SymbolsWithoutBars)
	}
}

func TestMTAcceptDealsPrefersCreditOnly(t *testing.T) {
	deals := []*mtDeal{{Type: mtDealBalance, Profit: 100}, {Type: mtDealCredit, Profit: 40}, {Type: mtDealBonus, Profit: 10}}
	if types, ok := mtAcceptDeals(deals, 110, 40); !ok || types.bonus {
		t.Errorf("bonus paid to the balance: got %v %v, want credit only", types, ok)
	}
	if types, ok := mtAcceptDeals(deals, 100, 50); !ok || !types.bonus {
		t.Errorf("bonus paid to the credit: got %v %v, want credit+bonus", types, ok)
	}
	if _, ok := mtAcceptDeals(deals, 100, 40); ok {
		t.Error("deals that fit neither reading were accepted")
	}
}

func TestMTApplyTradeReversesAndNets(t *testing.T) {
	positions := map[string]*mtOpenPosition{}
	in := func(dealType, entry int, price, volume float64) {
		mtApplyTrade(positions, &mtDeal{Type: dealType, Entry: entry, Symbol: "EURUSD", PositionID: 9, Price: price, Volume: volume, RateMargin: price})
	}
	in(mtDealBuy, mtEntryIn, 1.10, 0.3)
	in(mtDealBuy, mtEntryIn, 1.20, 0.1)
	p := positions["9"]
	if p != nil && math.Abs(p.rateMargin-1.125) > 1e-12 {
		t.Errorf("margin rate %v, want the average of the two buys", p.rateMargin)
	}
	if p == nil || p.side != 1 || math.Abs(p.lots()-0.4) > 1e-12 || math.Abs(p.openPrice-1.125) > 1e-12 {
		t.Fatalf("after two buys: %+v", p)
	}
	in(mtDealSell, mtEntryOut, 1.15, 0.1)
	if p := positions["9"]; math.Abs(p.lots()-0.3) > 1e-12 || math.Abs(p.openPrice-1.125) > 1e-12 {
		t.Fatalf("after a partial close: %+v", p)
	}
	in(mtDealSell, mtEntryInOut, 1.30, 0.5)
	if p := positions["9"]; p == nil || p.side != -1 || math.Abs(p.lots()-0.2) > 1e-12 || p.openPrice != 1.30 {
		t.Fatalf("after a reversal: %+v", p)
	}
	in(mtDealBuy, mtEntryOut, 1.25, 0.2)
	if len(positions) != 0 {
		t.Fatalf("after the close: %v", positions)
	}
}

func hourlyBars(c mtClock, from, to time.Time) []int64 {
	var out []int64
	for at := from; at.Before(to); at = at.Add(time.Hour) {
		ny := at.Add(-5 * time.Hour)
		if usDST(at) {
			ny = ny.Add(time.Hour)
		}
		wd, h := ny.Weekday(), ny.Hour()
		shut := wd == time.Saturday || (wd == time.Friday && h >= 17) || (wd == time.Sunday && h < 17)
		if !shut {
			out = append(out, c.toServer(at))
		}
	}
	return out
}

func TestMTChooseClockFromWeeklyOpens(t *testing.T) {
	from, to := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	now := to
	for _, server := range []mtClock{
		{model: mtClockUS, standard: 2 * 3600},
		{model: mtClockEU, standard: 2 * 3600},
		{model: mtClockFixed, standard: 2 * 3600},
		{model: mtClockFixed, standard: 0},
	} {
		got, weeks, deviations, settled := mtChooseClock(server.offsetAt(now), now, hourlyBars(server, from, to))
		if got != server || deviations != 0 || !settled || weeks < 40 {
			t.Errorf("server %+v: chose %+v over %d weeks, %d deviations, settled %v", server, got, weeks, deviations, settled)
		}
	}

	if got, _, _, settled := mtChooseClock(2*3600, now, nil); got.model != mtClockUS || settled {
		t.Errorf("no bars on a New York close server: chose %+v settled %v, want the US dates, unsettled", got, settled)
	}
	if got, _, _, _ := mtChooseClock(0, now, nil); got.model != mtClockFixed {
		t.Errorf("no bars on a UTC server: chose %+v, want a fixed offset", got)
	}
	winter := hourlyBars(mtClock{model: mtClockUS, standard: 2 * 3600}, time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC), to)
	if got, _, _, settled := mtChooseClock(2*3600, now, winter); got.model != mtClockUS || settled {
		t.Errorf("one season of bars: chose %+v settled %v, want the US dates, unsettled", got, settled)
	}
}

func TestMTClockRoundTrip(t *testing.T) {
	for _, c := range []mtClock{{mtClockUS, 7200}, {mtClockEU, 7200}, {mtClockFixed, 10800}} {
		for at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC); at.Year() == 2026; at = at.Add(7 * time.Hour) {
			if back := c.toUTC(c.toServer(at)); !back.Equal(at) {
				// The hour repeated when the clocks go back has no single answer.
				if c.dst(at.Add(-time.Hour)) != c.dst(at) || c.dst(at.Add(time.Hour)) != c.dst(at) {
					continue
				}
				t.Fatalf("%s: %s came back as %s", c.model, at, back)
			}
		}
	}
	if !usDST(utc(3, 8, 7)) || usDST(utc(3, 8, 6)) || usDST(utc(11, 1, 6)) || !usDST(utc(11, 1, 5)) {
		t.Error("US dates of 2026 are wrong")
	}
	if !euDST(utc(3, 29, 1)) || euDST(utc(3, 29, 0)) || euDST(utc(10, 25, 1)) || !euDST(utc(10, 25, 0)) {
		t.Error("EU dates of 2026 are wrong")
	}
}

func TestMetaTraderLiveReadsFollowTheDealKind(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)
	deal := func(symbol, side, kind string, amount float64) map[string]any {
		return map[string]any{"ticket": 1, "symbol": symbol, "side": side, "kind": kind, "realized_pnl": amount, "size": 0.1, "open_price": 1.1, "close_time": at}
	}
	bridge, _ := fakeMTDealsBridge(t, []map[string]any{
		deal("BALANCE", "deposit", "balance", 1000),
		deal("BALANCE", "deposit", "credit", 400),
		deal("BALANCE", "withdrawal", "credit", -100),
		deal("", "buy", "other", -5),
		deal("EURUSD", "buy", "trade", 12),
		deal("BALANCE", "deposit", "", 50),
		deal("GBPUSD", "sell", "", 7),
	})
	defer bridge.Close()
	t.Setenv("MT_BRIDGE_URL", bridge.URL)
	m, err := NewMetaTrader(&Credentials{Exchange: "mt5", APIKey: "4000001", APISecret: "synthetic-password", Passphrase: "Synthetic-Server"})
	if err != nil {
		t.Fatalf("NewMetaTrader: %v", err)
	}
	since := time.Now().UTC().Add(-24 * time.Hour)

	flows, err := m.GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	var net float64
	for _, f := range flows {
		net += f.Amount
	}
	if len(flows) != 4 || net != 1350 {
		t.Errorf("%d flows netting %.2f, want 4 netting 1350: the charge is not capital", len(flows), net)
	}

	trades, err := m.GetTrades(context.Background(), since, time.Now().UTC())
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 2 {
		t.Errorf("%d trades, want the two market deals", len(trades))
	}
}
