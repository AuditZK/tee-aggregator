package service

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// mt5Deal is one line of a synthetic account's ledger. A zero lots is a
// movement of cash.
type mt5Deal struct {
	at         time.Time
	kind       string
	side       string
	position   int64
	closes     bool
	price      float64
	lots       float64
	profit     float64
	commission float64
	swap       float64
}

// mt5Bridge answers the live sync and the reconstruction from the same ledger,
// one EURUSD position being open at the end. A lot holds 1000 of margin.
type mt5Bridge struct {
	deals           []mt5Deal
	balance, credit float64
	floating, swap  float64
	openPosition    int64
	openLots        float64
	midnight        map[time.Time]float64
}

func (b *mt5Bridge) equity() float64 { return b.balance + b.credit + b.floating + b.swap }

func (b *mt5Bridge) between(from, to int64) []map[string]any {
	out := []map[string]any{}
	for i, d := range b.deals {
		if ts := d.at.Unix(); ts >= from && ts <= to {
			out = append(out, ledgerDeal(1000+i, d))
		}
	}
	return out
}

// ledgerDeal is a deal as /deals states it, with the types of the server.
func ledgerDeal(ticket int, d mt5Deal) map[string]any {
	types := map[string]int{"buy": 0, "sell": 1, "deposit": 2, "withdrawal": 2}
	kind, ok := types[d.side]
	switch {
	case d.kind == "credit":
		kind = 3
	case !ok:
		kind = 4
	}
	out := map[string]any{
		"ticket": ticket, "time": d.at.Unix(), "type": kind, "profit": d.profit,
		"commission": d.commission, "swap": d.swap,
	}
	if d.lots > 0 {
		out["symbol"], out["volume"], out["price"], out["position_id"] = "EURUSD", d.lots, d.price, d.position
		out["contract_size"], out["rate_profit"], out["rate_margin"] = 100000, 1, d.price
		if d.closes {
			out["entry"] = 1
		}
	}
	return out
}

// bars quotes the pair while the currency market is open. The price of a given
// midnight holds around it, so an hour more or less on the server clock marks
// the position the same.
func (b *mt5Bridge) bars(t *testing.T, from, to int64) []map[string]any {
	t.Helper()
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Errorf("New York time: %v", err)
	}
	out := []map[string]any{}
	for at := time.Unix(from+3599, 0).UTC().Truncate(time.Hour); at.Unix() <= to; at = at.Add(time.Hour) {
		midnight := at.Round(24 * time.Hour)
		price, given := b.midnight[midnight]
		if !given || at.Sub(midnight).Abs() > 3*time.Hour {
			ny := at.In(newYork)
			switch day, hour := ny.Weekday(), ny.Hour(); {
			case day == time.Saturday, day == time.Friday && hour >= 17, day == time.Sunday && hour < 17:
				continue
			}
			price = 1.1
		}
		out = append(out, map[string]any{"time": at.Unix(), "open": price, "close": price})
	}
	return out
}

func (b *mt5Bridge) margins(t *testing.T, r *http.Request) []map[string]any {
	t.Helper()
	var asked struct {
		States []struct {
			Balance, Credit float64
			Positions       []struct {
				Size       float64
				Unrealized float64 `json:"unrealized_pnl"`
				Swap       float64
			}
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&asked); err != nil {
		t.Errorf("margin request: %v", err)
	}
	out := []map[string]any{}
	for _, s := range asked.States {
		free := s.Balance + s.Credit
		for _, p := range s.Positions {
			free += p.Unrealized + p.Swap - 1000*p.Size
		}
		out = append(out, map[string]any{"margin_free": free, "margin_known": true})
	}
	return out
}

func (b *mt5Bridge) connect(t *testing.T) connector.Connector {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		from, _ := strconv.ParseInt(r.URL.Query().Get("from"), 10, 64)
		to, _ := strconv.ParseInt(r.URL.Query().Get("to"), 10, 64)
		var data any
		switch path := r.URL.Path; {
		case path == "/api/v1/connect":
			data = map[string]any{"session_id": "s1"}
		case strings.HasSuffix(path, "/account-info"):
			data = map[string]any{
				"balance": b.balance, "credit": b.credit, "equity": b.equity(), "unrealized_pnl": b.floating + b.swap,
				"currency": "USD", "account_type": "real", "server": "Synthetic-Live", "server_offset_seconds": 0,
				"margin_free": b.equity() - 1000*b.openLots, "margin_known": true,
			}
		case strings.HasSuffix(path, "/positions"):
			data = []map[string]any{{"ticket": b.openPosition, "symbol": "EURUSD", "side": "long", "size": b.openLots, "unrealized_pnl": b.floating, "swap": b.swap}}
		case strings.HasSuffix(path, "/deals"):
			data = map[string]any{"deals": b.between(from, to)}
		case strings.HasSuffix(path, "/symbols"):
			data = []map[string]any{{"name": "EURUSD", "base_currency": "EUR", "profit_currency": "USD", "contract_size": 100000, "swap_weekdays": [7]float64{1, 1, 1, 1, 1, 1, 1}}}
		case strings.HasSuffix(path, "/rates"):
			data = b.bars(t, from, to)
		case strings.HasSuffix(path, "/margin"):
			data = b.margins(t, r)
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("MT_BRIDGE_URL", srv.URL)
	conn, err := connector.NewMetaTrader(&connector.Credentials{Exchange: "mt5", APIKey: "4000001", APISecret: "synthetic-password", Passphrase: "Synthetic-Live"})
	if err != nil {
		t.Fatalf("NewMetaTrader: %v", err)
	}
	return conn
}

// One MT5 account from its funding to the report: five days the enclave rebuilds,
// two the live sync measured, and today's sync. Deposits, a withdrawal and a
// credit move the equity and not the return; commission, swap and the broker's
// charges cost it. Every day states its free margin.
func TestDBMetaTraderAccountFromRebuildToReport(t *testing.T) {
	today := startOfTodayUTC()
	// day(-9) is the first day of the account, and its row is dated the midnight
	// that ends it.
	day := func(n int, hour time.Duration) time.Time { return today.AddDate(0, 0, n).Add(hour * time.Hour) }
	bridge := &mt5Bridge{
		balance: 17036, credit: 1000, floating: 150, swap: -7, openPosition: 703, openLots: 1,
		midnight: map[time.Time]float64{day(-6, 0): 1.102, day(-5, 0): 1.098, day(-4, 0): 1.103},
		deals: []mt5Deal{
			{at: day(-9, 12), kind: "balance", side: "deposit", profit: 10000},
			{at: day(-8, 12), kind: "trade", side: "buy", position: 701, price: 1.1, lots: 1, commission: -3},
			{at: day(-8, 14), kind: "trade", side: "sell", position: 701, closes: true, price: 1.101, lots: 1, profit: 100, commission: -3},
			{at: day(-7, 10), kind: "balance", side: "deposit", profit: 5000},
			{at: day(-7, 12), kind: "trade", side: "buy", position: 702, price: 1.1, lots: 1, commission: -3},
			{at: day(-4, 12), kind: "trade", side: "sell", position: 702, closes: true, price: 1.105, lots: 1, profit: 500, commission: -3, swap: -21},
			{at: day(-4, 15), kind: "balance", side: "withdrawal", profit: -2000},
			{at: day(-3, 16), kind: "credit", side: "deposit", profit: 1000},
			{at: day(-2, 12), kind: "trade", side: "buy", position: 704, price: 1.1, lots: 0.5, commission: -1.5},
			{at: day(-2, 14), kind: "trade", side: "sell", position: 704, closes: true, price: 1.11, lots: 0.5, profit: 500, commission: -1.5},
			{at: day(-1, 9), kind: "balance", side: "deposit", profit: 3000},
			{at: day(-1, 12), kind: "trade", side: "buy", position: 703, price: 1.1, lots: 1, commission: -3},
			{at: day(-1, 13), kind: "charge", profit: -25},
		},
	}

	h := newDBHarness(t)
	h.seedConnection(t, "mt5", "main", dbKey, dbSecret)
	h.plant(dbKey, dbSecret, bridge.connect(t))
	measured := func(ts time.Time, equity, deposits float64) *repository.Snapshot {
		r := markedLiveRow(ts, equity, deposits)
		r.Breakdown.Global.AvailableMargin, r.Breakdown.CFD.AvailableMargin = equity, equity
		return r
	}
	if err := h.snaps.UpsertBatch(h.ctx, []*repository.Snapshot{
		// Connected during day -3: stamped with the whole equity.
		measured(day(-3, 0), 13567, 13567),
		measured(day(-2, 0), 14567, 1000),
		measured(day(-1, 0), 15064, 0),
	}); err != nil {
		t.Fatalf("seed the live days: %v", err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "mt5", "main"); !res.Success {
		t.Fatalf("today's sync: %+v", res)
	}
	h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "mt5", "main", time.Time{})

	stored := h.markedRows(t)
	if len(stored) != 9 {
		t.Fatalf("%d rows, want 5 rebuilt and 4 live", len(stored))
	}
	var rows []*repository.Snapshot
	eachDay(day(-8, 0), today, func(d time.Time) {
		r := stored[d]
		if r == nil {
			t.Fatalf("no row dated %s", d.Format(time.DateOnly))
		}
		if live := !d.Before(day(-3, 0)); isLiveMeasurement(r) != live {
			t.Errorf("%s: live = %v, want %v", d.Format(time.DateOnly), !live, live)
		}
		rows = append(rows, r)
	})

	// The first day only opens the account; each of the others is worked out by
	// hand from the ledger above.
	want := []struct {
		what                 string
		gain, base           float64
		held, equity         float64
		trades               int
		volume, fee, funding float64
	}{
		{"a closed trade", 94, 10000, 0, 10094, 2, 220100, 6, 0},
		{"a deposit, a position opened", 190, 15094, 1000, 15284, 1, 110000, 3, 0},
		{"the position held at a loss", -407, 15284, 1000, 14877, 0, 0, 0, 0},
		{"the position held at a gain", 493, 14877, 1000, 15370, 0, 0, 0, 0},
		{"the position closed, a withdrawal", 197, 15370, 0, 13567, -1, 0, 0, 0},
		{"a credit", 0, 14567, 0, 14567, -1, 0, 0, 0},
		{"a trade on the credit", 497, 14567, 0, 15064, -1, 0, 0, 0},
		{"a deposit, a charge, a position opened", 115, 18064, 1000, 18179, 1, 110000, 3, 25},
	}
	returns := convertSnapshotsToDailyReturns(onMeasuredDays(rows))
	if len(returns) != len(want) {
		t.Fatalf("%d returns, want %d", len(returns), len(want))
	}
	twr := 1.0
	for i, w := range want {
		got := returns[i]
		twr *= 1 + w.gain/w.base
		if got.date != dayKey(day(i-8, 0)) || !near(got.netReturn, w.gain/w.base, 1e-9) {
			t.Errorf("%s: %s returned %v, want %s and %v", w.what, got.date, got.netReturn, dayKey(day(i-8, 0)), w.gain/w.base)
		}
		a := got.activity
		if a.committed == nil || !near(*a.committed, w.held/w.equity, 1e-9) {
			t.Errorf("%s: committed %v, want %v", w.what, a.committed, w.held/w.equity)
		}
		if w.trades < 0 {
			continue // seeded without its activity
		}
		if *a.trades != w.trades || !near(*a.volume, w.volume, 1e-6) || !near(*a.tradingFees, w.fee, 1e-9) || !near(*a.fundingFees, w.funding, 1e-9) {
			t.Errorf("%s: %d trades, volume %v, fees %v, funding %v, want %d, %v, %v, %v", w.what,
				*a.trades, *a.volume, *a.tradingFees, *a.fundingFees, w.trades, w.volume, w.fee, w.funding)
		}
	}
	if got := returns[len(returns)-1].cumulativeReturn; math.Abs(got-(twr-1)) > 1e-9 {
		t.Errorf("return over the whole account = %v, want %v", got, twr-1)
	}
	if last := rows[len(rows)-1]; last.TotalEquity != 18179 || last.Deposits != 3000 || last.Breakdown.Global.AvailableMargin != 17179 {
		t.Errorf("today: equity %v, deposits %v, free margin %v, want 18179, 3000 and 17179",
			last.TotalEquity, last.Deposits, last.Breakdown.Global.AvailableMargin)
	}

	// A recount fills the live days seeded without their activity, leaves the
	// one the sync wrote as it is, and touches nothing but activity.
	if _, err := h.sync.RecountActivity(h.ctx, dbUser, "mt5", "main", day(-8, 0), today, true); err != nil {
		t.Fatalf("recount: %v", err)
	}
	recounted := h.markedRows(t)
	for _, w := range []struct {
		day                  int
		trades               int
		volume, fee, funding float64
	}{
		{-8, 0, 0, 0, 0}, {-7, 2, 220100, 6, 0}, {-3, 1, 110500, 3, 21}, {-2, 0, 0, 0, 0}, {-1, 2, 110500, 3, 0}, {0, 1, 110000, 3, 25},
	} {
		is, was := recounted[day(w.day, 0)], stored[day(w.day, 0)]
		g := is.Breakdown.Global
		if g.Trades != w.trades || !near(g.Volume, w.volume, 1e-6) || !near(g.TradingFees, w.fee, 1e-9) || !near(g.FundingFees, w.funding, 1e-9) {
			t.Errorf("day %d recounted to %d trades, volume %v, fees %v, funding %v, want %+v", w.day, g.Trades, g.Volume, g.TradingFees, g.FundingFees, w)
		}
		if is.TotalEquity != was.TotalEquity || is.Deposits != was.Deposits || is.Withdrawals != was.Withdrawals ||
			g.AvailableMargin != was.Breakdown.Global.AvailableMargin || isLiveMeasurement(is) != isLiveMeasurement(was) {
			t.Errorf("day %d: the recount moved more than its activity: %+v, was %+v", w.day, is, was)
		}
	}
}
