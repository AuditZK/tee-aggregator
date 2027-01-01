package connector

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

var mtEURUSD = mtSymbolSpec{Name: "EURUSD", BaseCurrency: "EUR", ProfitCurrency: "USD", ContractSize: 100000}

// mtReads is what the live sync reads of an account's deals since an instant.
type mtReads struct {
	trades  []*Trade
	funding []*FundingFee
	flows   []*Cashflow
}

func readMTDeals(t *testing.T, m *MetaTrader, since time.Time) mtReads {
	t.Helper()
	ctx := context.Background()
	trades, err := m.GetTrades(ctx, since, m.now())
	if err != nil {
		t.Fatalf("trades: %v", err)
	}
	funding, err := m.GetFundingFees(ctx, nil, since)
	if err != nil {
		t.Fatalf("funding: %v", err)
	}
	flows, err := m.GetCashflows(ctx, since)
	if err != nil {
		t.Fatalf("cashflows: %v", err)
	}
	return mtReads{trades, funding, flows}
}

// A server dates its deals on its own clock. Read as UTC, a deal made before
// the window falls into it and one made just now falls hours ahead of it.
func TestMetaTraderDatesDealsOnTheServerClock(t *testing.T) {
	now := utc(6, 17, 12)
	since := now.Add(-2 * time.Hour)
	for _, offset := range []int64{0, 2 * 3600, 3 * 3600, 5*3600 + 1800, -5 * 3600} {
		a := quotedMTAccount(mtClock{model: mtClockFixed, standard: offset}, now)
		for _, at := range []time.Time{since.Add(-time.Second), since, now} {
			a.deal(at, mtDeal{Type: mtDealBalance, Profit: 500})
			a.deal(at, mtDeal{Type: mtDealSell, Entry: mtEntryOut, Symbol: "EURUSD", Price: 1.1, Volume: 1, Swap: -2})
		}
		got := readMTDeals(t, a.serve(t), since)
		if len(got.trades) != 2 || len(got.funding) != 2 || len(got.flows) != 2 {
			t.Errorf("server at %+d s: %d trades, %d charges, %d flows, want the two of each made in the window", offset, len(got.trades), len(got.funding), len(got.flows))
			continue
		}
		for i, at := range []time.Time{since, now} {
			if !got.trades[i].Timestamp.Equal(at) || !got.funding[i].Timestamp.Equal(at) || !got.flows[i].Timestamp.Equal(at) {
				t.Errorf("server at %+d s: read %s, %s, %s, want %s", offset, got.trades[i].Timestamp, got.funding[i].Timestamp, got.flows[i].Timestamp, at)
			}
		}
		if len(a.asked) != 3 || a.quotes != 0 {
			t.Errorf("server at %+d s: %d deal requests and %d for bars, want one a read and none", offset, len(a.asked), a.quotes)
		}
	}
}

// A deal's type says what it is: brokers label a deposit as they please.
func TestMetaTraderReadsDealsByTheirType(t *testing.T) {
	a := &fakeMTAccount{}
	a.moveTo(utc(6, 17, 12))
	at := a.now.Add(-time.Hour)
	a.deal(at, mtDeal{Type: mtDealBalance, Profit: 1000, Fee: -4})
	a.deal(at, mtDeal{Type: mtDealBalance, Profit: -200})
	a.deal(at, mtDeal{Type: mtDealCredit, Profit: 400})
	a.deal(at, mtDeal{Type: mtDealBonus, Profit: -100})
	a.deal(at, mtDeal{Type: mtDealBalance})
	a.deal(at, mtDeal{Type: 4, Profit: -5})
	a.deal(at, mtDeal{Type: 7, Commission: -2})
	a.deal(at, mtDeal{Type: 12, Profit: 3})
	a.deal(at, mtDeal{Type: mtDealAgentDaily, Commission: 6})
	a.deal(at, mtDeal{Type: mtDealAgentMonthly, Commission: 8})
	a.deal(at, mtDeal{Type: mtDealBuy, Symbol: "EURUSD", Price: 1.1, Volume: 0.1, Commission: -3.5})
	a.deal(at, mtDeal{Type: mtDealSell, Entry: mtEntryOut, Symbol: "GBPUSD", Price: 1.3, Volume: 0.1, Profit: 25, Swap: -1.25})

	got := readMTDeals(t, a.serve(t), a.now.Add(-24*time.Hour))
	var flows, funding []float64
	for _, f := range got.flows {
		flows = append(flows, f.Amount)
	}
	for _, f := range got.funding {
		funding = append(funding, f.Amount)
	}
	if want := []float64{996, -200, 400, -100, 6, 8}; !slices.Equal(flows, want) {
		t.Errorf("flows = %v, want what each deposit, withdrawal, credit and agent commission moved: %v", flows, want)
	}
	if want := []float64{-5, -2, 3, -1.25}; !slices.Equal(funding, want) {
		t.Errorf("funding = %v, want the charges, the interest and the swap: %v", funding, want)
	}
	if len(got.trades) != 2 || got.trades[0].Side != "buy" || got.trades[1].Side != "sell" || got.trades[1].RealizedPnL != 25 {
		t.Errorf("trades = %+v, want the two market deals", got.trades)
	}
}

// A read over a past range keeps its own end: widening it would file a deal
// made after the range under it. Read after the clocks changed, it still
// reaches its last hour.
func TestMetaTraderPastTradeRangeKeepsItsEnd(t *testing.T) {
	end := utc(9, 16, 0)
	for _, now := range []time.Time{utc(9, 18, 12), utc(12, 9, 14)} {
		a := quotedMTAccount(mtTestClock, now)
		for _, at := range []time.Time{end.Add(-25 * time.Hour), end.Add(-24 * time.Hour), end.Add(-time.Minute), end, end.Add(time.Second)} {
			a.deal(at, mtDeal{Type: mtDealBuy, Symbol: "EURUSD", Price: 1.1, Volume: 1})
		}
		trades, err := a.serve(t).GetTrades(context.Background(), end.Add(-24*time.Hour), end)
		if err != nil {
			t.Fatalf("trades: %v", err)
		}
		var got []string
		for _, tr := range trades {
			got = append(got, tr.ID)
		}
		if want := []string{"1001", "1002", "1003"}; !slices.Equal(got, want) {
			t.Errorf("read on %s: trades %v, want the ones made in the range: %v", now.Format(time.DateOnly), got, want)
		}
	}
}

// A lot is a hundred thousand euros or a hundred ounces: price times lots says
// nothing of the value traded. The commission is the trade's fee, a cost read
// positive, and the swap is funding.
func TestMetaTraderTradesStateTheirNotionalAndCost(t *testing.T) {
	a := &fakeMTAccount{}
	a.moveTo(utc(6, 17, 12))
	at := a.now.Add(-time.Hour)
	a.deal(at, mtDeal{Type: mtDealBuy, Symbol: "EURUSD", Price: 1.1, Volume: 0.5, Commission: -3, Fee: -0.5, ContractSize: 100000, RateProfit: 1})
	a.deal(at, mtDeal{Type: mtDealSell, Symbol: "USDJPY", Price: 150, Volume: 0.2, Swap: -1.25, ContractSize: 100000, RateProfit: 1.0 / 150})
	a.deal(at, mtDeal{Type: mtDealBuy, Symbol: "XAUUSD", Price: 2000, Volume: 1, Commission: 0.4, ContractSize: 100, RateProfit: 1})
	a.deal(at, mtDeal{Type: mtDealBuy, Symbol: "EURUSD", Price: 1.1, Volume: 0.5, Commission: -2, Swap: -1})

	trades := readMTDeals(t, a.serve(t), a.now.Add(-24*time.Hour)).trades
	if len(trades) != 4 {
		t.Fatalf("%d trades, want 4", len(trades))
	}
	for i, want := range []struct {
		notional, fee float64
		note          string
	}{
		{55000, 3.5, "commission and fee charged"},
		{20000, 0, "yen notional in dollars, swap left to the funding"},
		{200000, -0.4, "rebate"},
		{0.55, 2, "a deal that states no contract"},
	} {
		if got := trades[i]; !near(got.Notional(), want.notional) || !near(got.Fee, want.fee) || got.FeeCurrency != "USD" {
			t.Errorf("%s: notional %v fee %v %s, want %v and %v USD", want.note, got.Notional(), got.Fee, got.FeeCurrency, want.notional, want.fee)
		}
	}
}

// A long range is read in parts that neither drop nor repeat a deal.
func TestMetaTraderReadsALongRangeInParts(t *testing.T) {
	a := &fakeMTAccount{server: mtClock{model: mtClockFixed}}
	a.moveTo(utc(6, 17, 12))
	since := a.now.Add(-90 * 24 * time.Hour)
	first := since.Add(-24 * time.Hour)
	for part := range 4 {
		for _, by := range []time.Duration{-time.Second, 0, time.Second, 12 * time.Hour} {
			if at := first.Add(time.Duration(part)*mtHistoryWindow + by); !at.Before(since) && !at.After(a.now) {
				a.deal(at, mtDeal{Type: mtDealBalance, Profit: 1})
			}
		}
	}
	got := readMTDeals(t, a.serve(t), since).flows
	if len(got) != len(a.deals) {
		t.Errorf("%d flows, want each of the %d deposits once", len(got), len(a.deals))
	}
	for i, w := range a.asked {
		if w[1]-w[0] >= int64(mtHistoryWindow/time.Second) {
			t.Errorf("request %d spans %d days", i, (w[1]-w[0])/86400)
		}
	}
}

// Without the server's clock no deal can be dated: a read that filed them
// anyway would book a deposit on the wrong day, or on none.
func TestMetaTraderLiveReadsNeedTheServerClock(t *testing.T) {
	implausible := 100
	for name, offset := range map[string]*int{"not stated": nil, "implausible": &implausible} {
		a := &fakeMTAccount{offset: offset}
		a.deal(mtHistoryNow.Add(-time.Hour), mtDeal{Type: mtDealBalance, Profit: 1})
		m := a.serve(t)
		if flows, err := m.GetCashflows(context.Background(), mtHistoryNow.Add(-24*time.Hour)); err == nil {
			t.Errorf("%s: read %v", name, flows)
		}
	}
}

// quotedMTAccount is an account on a server that quotes EURUSD every hour the
// currency market is open.
func quotedMTAccount(server mtClock, now time.Time) *fakeMTAccount {
	a := &fakeMTAccount{server: server}
	a.moveTo(now)
	a.quote(mtEURUSD)
	return a
}

// quote has the server price a currency pair every hour its market was open
// over the past year.
func (a *fakeMTAccount) quote(spec mtSymbolSpec) {
	a.specs = append(a.specs, spec)
	if a.bars == nil {
		a.bars = map[string][]map[string]any{}
	}
	for _, at := range hourlyBars(a.clock(), a.now.AddDate(-1, 0, 0), a.now) {
		a.bars[spec.Name] = append(a.bars[spec.Name], map[string]any{"time": at, "open": 1.1, "close": 1.1})
	}
}

// quoteCoin has the server price a coin it computes as a currency pair, around
// the clock.
func (a *fakeMTAccount) quoteCoin(name string) {
	a.specs = append(a.specs, mtSymbolSpec{Name: name, BaseCurrency: "BTC", ProfitCurrency: "USD", ContractSize: 1})
	for at := a.now.AddDate(-1, 0, 0); at.Before(a.now); at = at.Add(time.Hour) {
		a.bar(name, at, 60000, 60000)
	}
}

// quoteIndex has the server price an index during the hours of Frankfurt, which
// changes its clocks on the EU dates.
func (a *fakeMTAccount) quoteIndex(name string) {
	a.specs = append(a.specs, mtSymbolSpec{Name: name, BaseCurrency: "EUR", ProfitCurrency: "EUR", ContractSize: 1, CalcMode: 2})
	frankfurt := mtClock{model: mtClockEU, standard: 3600}
	for at := a.now.AddDate(-1, 0, 0).Truncate(time.Hour); at.Before(a.now); at = at.Add(time.Hour) {
		there := at.Add(time.Duration(frankfurt.offsetAt(at)) * time.Second)
		if d, h := there.Weekday(), there.Hour(); d != time.Saturday && d != time.Sunday && h >= 8 && h < 22 {
			a.bar(name, at, 20000, 20000)
		}
	}
}

func mtPair(name string) mtSymbolSpec {
	return mtSymbolSpec{Name: name, BaseCurrency: name[:3], ProfitCurrency: name[3:6], ContractSize: 100000}
}

// A deal read back after the clocks changed keeps the instant it was made at,
// or a recount would move the evening's deals to the next day.
func TestMetaTraderDatesPastDealsAcrossAClockChange(t *testing.T) {
	newYork, brussels := mtClock{model: mtClockUS, standard: 2 * 3600}, mtClock{model: mtClockEU, standard: 2 * 3600}
	still := mtClock{model: mtClockFixed, standard: 2 * 3600}
	pairOnly := func(name string) func(*fakeMTAccount) {
		return func(a *fakeMTAccount) { a.specs = nil; a.quote(mtPair(name)) }
	}
	coinsAnd := func(pair string, coins ...string) func(*fakeMTAccount) {
		return func(a *fakeMTAccount) {
			a.specs = nil
			for _, coin := range coins {
				a.quoteCoin(coin)
			}
			a.quote(mtPair(pair))
		}
	}
	for _, tc := range []struct {
		name   string
		server mtClock
		// traded is what the account trades, gold unless set.
		traded []string
		quotes func(*fakeMTAccount)
	}{
		{"New York dates", newYork, nil, nil},
		{"EU dates", brussels, nil, nil},
		{"no change", still, nil, nil},
		{"no change, three hours ahead", mtClock{model: mtClockFixed, standard: 3 * 3600}, nil, nil},
		{"New York dates, no pair quoted", newYork, nil, func(a *fakeMTAccount) { a.specs = nil }},
		{"UTC, no pair quoted", mtClock{model: mtClockFixed}, nil, func(a *fakeMTAccount) { a.specs = nil }},
		{"no change, names with a suffix", still, []string{"XAUUSD.r"}, pairOnly("EURUSD.r")},
		{"EU dates, names with a letter more", brussels, []string{"GOLDm"}, pairOnly("EURUSDm")},
		{"EU dates, names with a word more", brussels, []string{"XAUUSDPRO"}, pairOnly("EURUSDPRO")},
		{"no change, an index with a suffix", still, []string{"US30.pro"}, pairOnly("EURUSD.pro")},
		{"EU dates, a suffix on the metals only", brussels, []string{"XAUUSD+"}, pairOnly("EURUSD")},
		{"no change, coins computed as pairs", still, []string{"ADAUSD", "BTCUSD", "ETHUSD"}, coinsAnd("EURUSD", "ADAUSD", "BTCUSD", "ETHUSD")},
		{"no change, a coin and the only pair", still, []string{"BTCUSD", "GBPJPY"}, coinsAnd("GBPJPY", "BTCUSD")},
		{"EU dates, EURUSD without prices and a coin before the pair that tells", brussels, []string{"BTCUSD", "EURUSD", "GBPJPY"}, func(a *fakeMTAccount) {
			delete(a.bars, "EURUSD")
			a.quoteCoin("BTCUSD")
			a.quote(mtPair("GBPJPY"))
		}},
		{"EU dates, an index and the only pair", brussels, []string{"DE40", "GBPJPY"}, func(a *fakeMTAccount) {
			a.specs = nil
			a.quoteIndex("DE40")
			a.quote(mtPair("GBPJPY"))
		}},
	} {
		// The EU changes its clocks on 10-25, the US on 11-01.
		a := quotedMTAccount(tc.server, utc(12, 9, 14))
		if tc.quotes != nil {
			tc.quotes(a)
		}
		if tc.traded == nil {
			tc.traded = []string{"XAUUSD"}
		}
		var want []time.Time
		for _, day := range []time.Time{utc(9, 15, 0), utc(10, 26, 0), utc(10, 30, 0), utc(11, 3, 0), utc(12, 8, 0)} {
			for _, at := range []time.Time{day.Add(30 * time.Minute), day.Add(23*time.Hour + 30*time.Minute)} {
				for _, symbol := range tc.traded {
					a.deal(at, mtDeal{Type: mtDealBuy, Symbol: symbol, Price: 2000, Volume: 1})
					want = append(want, at)
				}
			}
		}
		got := readMTDeals(t, a.serve(t), utc(9, 14, 0)).trades
		if len(got) != len(want) {
			t.Errorf("%s: %d trades, want %d", tc.name, len(got), len(want))
			continue
		}
		for i, tr := range got {
			if !tr.Timestamp.Equal(want[i]) {
				t.Errorf("%s: a deal made %s is dated %s", tc.name, want[i], tr.Timestamp)
			}
		}
	}
}

// Between a clock change and the reopening of the market no weekly open tells
// what the server did that morning: the past year does.
func TestMetaTraderDatesDealsBeforeTheMarketReopens(t *testing.T) {
	for _, sunday := range []time.Time{utc(3, 8, 0), utc(3, 29, 0), utc(10, 25, 0), utc(11, 1, 0)} {
		for name, server := range map[string]mtClock{
			"New York dates": {model: mtClockUS, standard: 2 * 3600},
			"EU dates":       {model: mtClockEU, standard: 2 * 3600},
			"UTC+2":          {model: mtClockFixed, standard: 2 * 3600},
			"UTC+3":          {model: mtClockFixed, standard: 3 * 3600},
			"UTC":            {model: mtClockFixed},
		} {
			a := quotedMTAccount(server, sunday.Add(14*time.Hour))
			var want []time.Time
			for at := sunday.Add(-36 * time.Hour); at.Before(a.now); at = at.Add(time.Hour) {
				// The hour repeated when the clocks go back has no single answer.
				if server.toUTC(server.toServer(at)).Equal(at) {
					a.deal(at, mtDeal{Type: mtDealBalance, Profit: 1})
					want = append(want, at)
				}
			}
			got := readMTDeals(t, a.serve(t), sunday.Add(-36*time.Hour)).flows
			if len(got) != len(want) {
				t.Errorf("%s, %s: %d deposits, want %d", name, sunday.Format(time.DateOnly), len(got), len(want))
				continue
			}
			for i, f := range got {
				if !f.Timestamp.Equal(want[i]) {
					t.Errorf("%s: a deposit made %s is dated %s", name, want[i], f.Timestamp)
					break
				}
			}
		}
	}
}

// Nothing tells the clock of a server without its bars. The nightly read falls
// back on the usual convention, an hour off at worst; a read that rewrites
// stored days fails instead, unless no clock changed over them.
func TestMetaTraderExactDatesNeedEvidence(t *testing.T) {
	unreadable := func(end string) func(*fakeMTAccount) {
		return func(a *fakeMTAccount) {
			a.failing = func(path string, _ int64) bool { return strings.HasSuffix(path, end) }
		}
	}
	for name, tc := range map[string]struct {
		blind func(*fakeMTAccount)
		told  bool
	}{
		"no pair quoted":            {blind: func(a *fakeMTAccount) { a.specs = nil }},
		"specifications unreadable": {blind: unreadable("/symbols")},
		"bars unreadable":           {blind: unreadable("/rates")},
		"nothing missing":           {blind: func(*fakeMTAccount) {}, told: true},
		"past month unreadable": {blind: func(a *fakeMTAccount) {
			a.failing = func(path string, to int64) bool {
				return strings.HasSuffix(path, "/deals") && to == a.clock().toServer(a.now)
			}
		}, told: true},
	} {
		a := quotedMTAccount(mtTestClock, utc(12, 9, 14))
		for _, at := range []time.Time{utc(10, 20, 23), utc(12, 8, 23)} {
			a.deal(at, mtDeal{Type: mtDealBalance, Profit: 500})
			a.deal(at, mtDeal{Type: mtDealSell, Entry: mtEntryOut, Symbol: "XAUUSD", Price: 2000, Volume: 1, Swap: -2})
		}
		tc.blind(a)
		m := a.serve(t)
		across, after := utc(10, 20, 0), utc(12, 1, 0)
		if got := readMTDeals(t, m, across); len(got.trades) != 2 || len(got.funding) != 2 || len(got.flows) != 2 {
			t.Errorf("%s: the nightly read holds %d trades, %d charges, %d flows, want 2 of each", name, len(got.trades), len(got.funding), len(got.flows))
		} else if made := utc(10, 20, 23); !got.flows[0].Timestamp.Equal(made) {
			t.Errorf("%s: a deposit made %s is dated %s, want the New York dates most servers follow", name, made, got.flows[0].Timestamp)
		}
		exact := WithExactDates(context.Background())
		for since, fails := range map[time.Time]bool{across: !tc.told, after: false} {
			_, trades := m.GetTrades(exact, since, a.now)
			_, funding := m.GetFundingFees(exact, nil, since)
			_, flows := m.GetCashflows(exact, since)
			for read, err := range map[string]error{"trades": trades, "funding": funding, "cashflows": flows} {
				if (err != nil) != fails {
					t.Errorf("%s: exact %s since %s: %v, want a failure: %v", name, read, since.Format(time.DateOnly), err, fails)
				}
			}
		}
	}
}

// The nightly reads around a clock change book each deposit of the weekend
// once, on the connector the service keeps from one night to the next. No pair
// trades over a weekend: its deals do not say how the server names EURUSD.
func TestMetaTraderBooksADepositOnceAroundAClockChange(t *testing.T) {
	servers := map[string]mtClock{
		"New York dates": {model: mtClockUS, standard: 2 * 3600},
		"EU dates":       {model: mtClockEU, standard: 2 * 3600},
		"UTC+2":          {model: mtClockFixed, standard: 2 * 3600},
		"UTC+3":          {model: mtClockFixed, standard: 3 * 3600},
		"UTC":            {model: mtClockFixed},
	}
	for _, sunday := range []time.Time{utc(3, 8, 0), utc(3, 29, 0), utc(10, 25, 0), utc(11, 1, 0)} {
		for name, server := range servers {
			for _, suffix := range []string{"", ".r"} {
				night := func(n int) time.Time { return sunday.AddDate(0, 0, n).Add(5 * time.Minute) }
				at := func(n int) *fakeMTAccount {
					a := &fakeMTAccount{server: server}
					a.moveTo(night(n))
					a.quote(mtPair("EURUSD" + suffix))
					return a
				}
				a := at(-1)
				a.deal(sunday.AddDate(0, 0, -4), mtDeal{Type: mtDealBuy, Symbol: "XAUUSD" + suffix, Price: 2000, Volume: 1})
				deposits := map[float64]time.Time{}
				for made := night(-1).Add(10 * time.Minute); made.Before(night(2)); made = made.Add(15 * time.Minute) {
					deposits[float64(len(deposits)+1)] = made
					a.deal(made, mtDeal{Type: mtDealBalance, Profit: float64(len(deposits))})
				}
				m := a.serve(t)
				booked := map[float64]int{}
				for n := range 3 {
					// The bars of the pair as they stand on that night.
					tonight := at(n)
					a.now, a.offset, a.bars = tonight.now, tonight.offset, tonight.bars
					flows, err := m.GetCashflows(context.Background(), night(n-1))
					if err != nil {
						t.Fatalf("%s, %s: %v", name, a.now, err)
					}
					for _, f := range flows {
						booked[f.Amount]++
						if f.Timestamp.Sub(deposits[f.Amount]).Abs() > time.Hour {
							t.Errorf("%s%s, %s: a deposit made %s is dated %s", name, suffix, sunday.Format(time.DateOnly), deposits[f.Amount], f.Timestamp)
						}
					}
				}
				for amount, made := range deposits {
					if n := booked[amount]; n != 1 {
						t.Errorf("%s%s, %s: the deposit made %s is booked %d times", name, suffix, sunday.Format(time.DateOnly), made, n)
					}
				}
			}
		}
	}
}

// The live reads and the reconstruction state the same day the same way, the
// clock change of 03-08 included.
func TestMetaTraderLiveReadsAgreeWithTheRebuild(t *testing.T) {
	m := syntheticMTAccount().serve(t)
	days, err := m.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	live := map[time.Time]*HistoricalSnapshot{}
	on := func(at time.Time) *HistoricalSnapshot {
		row := truncUTCDay(at).Add(24 * time.Hour)
		if live[row] == nil {
			live[row] = &HistoricalSnapshot{}
		}
		return live[row]
	}
	got := readMTDeals(t, m, utc(3, 2, 0))
	for _, tr := range got.trades {
		d := on(tr.Timestamp)
		d.TotalTrades++
		d.TotalFees += tr.Fee
		d.TotalVolume += tr.Notional()
	}
	for _, f := range got.funding {
		on(f.Timestamp).FundingFees -= f.Amount
	}
	for _, f := range got.flows {
		on(f.Timestamp).Deposits += math.Max(f.Amount, 0)
		on(f.Timestamp).Withdrawals += math.Max(-f.Amount, 0)
	}
	state := func(d *HistoricalSnapshot) string {
		return fmt.Sprintf("%d trades, volume %.4f, fees %.4f, funding %.4f, in %.4f, out %.4f", d.TotalTrades, d.TotalVolume, d.TotalFees, d.FundingFees, d.Deposits, d.Withdrawals)
	}
	for _, d := range days {
		if read := state(on(d.Date.Add(-time.Second))); read != state(d) {
			t.Errorf("%s: read live %s; rebuilt %s", d.Date.Format(time.DateOnly), read, state(d))
		}
	}
}
