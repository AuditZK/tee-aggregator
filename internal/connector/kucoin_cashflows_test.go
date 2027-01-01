package connector

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type kucoinLedgerFixture struct {
	ID          string
	Currency    string
	Amount      string
	Fee         string
	AccountType string
	BizType     string
	Direction   string
	CreatedAt   time.Time
}

// kucoinLedgerSite answers /api/v1/accounts/ledgers the way KuCoin documents
// it: the lines in [startAt, endAt], newest first, a page at a time. Its pages
// hold two lines whatever pageSize asks, so paging is always exercised.
type kucoinLedgerSite struct {
	srv    *httptest.Server
	mu     sync.Mutex
	ranges []time.Duration
	ledger int
}

func newKuCoinLedgerSite(t *testing.T, lines []kucoinLedgerFixture, tickers map[string]string) *kucoinLedgerSite {
	t.Helper()
	const pageSize = 2
	s := &kucoinLedgerSite{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/market/allTickers":
			var ts []map[string]string
			for sym, last := range tickers {
				ts = append(ts, map[string]string{"symbol": sym, "last": last})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "200000", "data": map[string]any{"ticker": ts}})
		case "/api/v1/accounts/ledgers":
			if r.Header.Get("KC-API-SIGN") == "" {
				http.Error(w, "unsigned", http.StatusUnauthorized)
				return
			}
			q := r.URL.Query()
			startAt, _ := strconv.ParseInt(q.Get("startAt"), 10, 64)
			endAt, _ := strconv.ParseInt(q.Get("endAt"), 10, 64)
			page, _ := strconv.Atoi(q.Get("currentPage"))
			s.mu.Lock()
			s.ledger++
			s.ranges = append(s.ranges, time.Duration(endAt-startAt)*time.Millisecond)
			s.mu.Unlock()
			if endAt-startAt > (24 * time.Hour).Milliseconds() {
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "400100", "msg": "time range exceeds 24 hours"})
				return
			}
			var in []kucoinLedgerFixture
			for _, l := range lines {
				ms := l.CreatedAt.UnixMilli()
				if ms >= startAt && ms <= endAt {
					in = append(in, l)
				}
			}
			sort.Slice(in, func(i, j int) bool { return in[i].CreatedAt.After(in[j].CreatedAt) })
			totalPage := (len(in) + pageSize - 1) / pageSize
			items := []map[string]any{}
			for i := (page - 1) * pageSize; i < len(in) && i < page*pageSize; i++ {
				l := in[i]
				fee := l.Fee
				if fee == "" {
					fee = "0"
				}
				items = append(items, map[string]any{
					"id": l.ID, "currency": l.Currency, "amount": l.Amount, "fee": fee, "balance": "0",
					"accountType": l.AccountType, "bizType": l.BizType, "direction": l.Direction,
					"createdAt": l.CreatedAt.UnixMilli(), "context": "",
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "200000", "data": map[string]any{
				"currentPage": page, "pageSize": pageSize, "totalNum": len(in), "totalPage": totalPage, "items": items,
			}})
		default:
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *kucoinLedgerSite) connector() *KuCoin {
	k := NewKuCoin(&Credentials{Exchange: "kucoin", APIKey: "key", APISecret: "secret", Passphrase: "pass"})
	k.base.BaseURL = s.srv.URL
	k.fallbacks = nil
	return k
}

func kucoinFlowSum(flows []*Cashflow) float64 {
	sum := 0.0
	for _, f := range flows {
		sum += f.Amount
	}
	return sum
}

func TestKuCoinCashflowsBookWhatCrossesTheEquity(t *testing.T) {
	now := time.Now().UTC()
	at := func(h int) time.Time { return now.Add(-time.Duration(h) * time.Hour) }
	cases := []struct {
		name  string
		lines []kucoinLedgerFixture
		want  []float64
	}{
		{"external deposit", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "500", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: at(3)},
		}, []float64{500}},
		{"withdrawal takes its fee with it", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "100", Fee: "1", AccountType: "MAIN", BizType: "Withdrawal", Direction: "out", CreatedAt: at(3)},
		}, []float64{-101}},
		{"main to trade is internal", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "200", AccountType: "MAIN", BizType: "Transfer", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "200", AccountType: "TRADE", BizType: "Transfer", Direction: "in", CreatedAt: at(3)},
		}, nil},
		{"trade to main is internal", []kucoinLedgerFixture{
			{ID: "1", Currency: "BTC", Amount: "0.5", AccountType: "TRADE", BizType: "TRANSFER", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "BTC", Amount: "0.5", AccountType: "MAIN", BizType: "TRANSFER", Direction: "in", CreatedAt: at(3).Add(time.Second)},
		}, nil},
		{"trade to futures leaves the equity", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "50", AccountType: "TRADE", BizType: "Transfer", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "50", AccountType: "CONTRACT", BizType: "Transfer", Direction: "in", CreatedAt: at(3)},
		}, []float64{-50}},
		{"margin back to main enters the equity", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "30", AccountType: "MARGIN", BizType: "Transfer", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "30", AccountType: "MAIN", BizType: "Transfer", Direction: "in", CreatedAt: at(3)},
		}, []float64{30}},
		{"sub-account transfer in", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDC", Amount: "75", AccountType: "MAIN", BizType: "SUB_TRANSFER", Direction: "in", CreatedAt: at(3)},
		}, []float64{75}},
		{"non-stable coin valued in USD", []kucoinLedgerFixture{
			{ID: "1", Currency: "BTC", Amount: "0.1", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: at(3)},
		}, []float64{6000}},
		{"trades and fees are not flows", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "600", AccountType: "TRADE", BizType: "Trade_Exchange", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "BTC", Amount: "0.01", AccountType: "TRADE", BizType: "Trade_Exchange", Direction: "in", CreatedAt: at(3)},
			{ID: "3", Currency: "KCS", Amount: "0.2", AccountType: "TRADE", BizType: "KCS Pay Fees", Direction: "out", CreatedAt: at(3)},
		}, nil},
		{"rewards from KuCoin enter the equity", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "10", AccountType: "MAIN", BizType: "KuCoin Bonus", Direction: "in", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "11", AccountType: "MAIN", BizType: "Referral Bonus", Direction: "in", CreatedAt: at(3)},
			{ID: "3", Currency: "USDT", Amount: "12", AccountType: "TRADE", BizType: "Rewards", Direction: "in", CreatedAt: at(3)},
			{ID: "4", Currency: "USDT", Amount: "13", AccountType: "MAIN", BizType: "Airdrop/Fork", Direction: "in", CreatedAt: at(3)},
			{ID: "5", Currency: "USDT", Amount: "14", AccountType: "MAIN", BizType: "Other rewards", Direction: "in", CreatedAt: at(3)},
			{ID: "6", Currency: "USDT", Amount: "15", AccountType: "MAIN", BizType: "Open red envelope", Direction: "in", CreatedAt: at(3)},
			{ID: "7", Currency: "USDT", Amount: "16", AccountType: "MAIN", BizType: "Send red envelope", Direction: "out", CreatedAt: at(3)},
		}, []float64{-16, 10, 11, 12, 13, 14, 15}},
		{"fee rebates and holders' distributions are not flows", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "2", AccountType: "TRADE", BizType: "Fee Rebate", Direction: "in", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "3", AccountType: "MAIN", BizType: "Distribution", Direction: "in", CreatedAt: at(3)},
		}, nil},
		{"a deposit never pairs with a transfer out", []kucoinLedgerFixture{
			{ID: "1", Currency: "USDT", Amount: "100", AccountType: "TRADE", BizType: "Transfer", Direction: "out", CreatedAt: at(3)},
			{ID: "2", Currency: "USDT", Amount: "100", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: at(3)},
		}, []float64{-100, 100}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			site := newKuCoinLedgerSite(t, c.lines, map[string]string{"BTC-USDT": "60000"})
			flows, err := site.connector().GetCashflows(context.Background(), now.Add(-24*time.Hour))
			if err != nil {
				t.Fatalf("GetCashflows: %v", err)
			}
			var got []float64
			for _, f := range flows {
				got = append(got, math.Round(f.Amount*1e6)/1e6)
			}
			sort.Float64s(got)
			want := append([]float64(nil), c.want...)
			sort.Float64s(want)
			if len(got) != len(want) {
				t.Fatalf("flows = %v, want %v", got, want)
			}
			for i := range got {
				if math.Abs(got[i]-want[i]) > 1e-6 {
					t.Fatalf("flows = %v, want %v", got, want)
				}
			}
		})
	}
}

// The ledger answers 24 hours per call. A window wider than that is walked in
// chunks, every one of them paged, and a line on a boundary counted once.
func TestKuCoinCashflowsWalkAWideWindowInDayChunks(t *testing.T) {
	now := time.Now().UTC()
	since := now.Add(-60 * time.Hour)
	lines := []kucoinLedgerFixture{
		{ID: "a", Currency: "USDT", Amount: "100", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: now.Add(-55 * time.Hour)},
		{ID: "b", Currency: "USDT", Amount: "1", AccountType: "TRADE", BizType: "Trade_Exchange", Direction: "out", CreatedAt: now.Add(-50 * time.Hour)},
		{ID: "c", Currency: "USDT", Amount: "1", AccountType: "TRADE", BizType: "Trade_Exchange", Direction: "out", CreatedAt: now.Add(-49 * time.Hour)},
		{ID: "d", Currency: "USDT", Amount: "1", AccountType: "TRADE", BizType: "Trade_Exchange", Direction: "out", CreatedAt: now.Add(-48 * time.Hour)},
		// Exactly on the first chunk's end, so both chunks return it.
		{ID: "e", Currency: "USDT", Amount: "40", AccountType: "MAIN", BizType: "Withdrawal", Direction: "out", CreatedAt: since.Add(24 * time.Hour)},
		{ID: "f", Currency: "USDT", Amount: "7", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: now.Add(-2 * time.Hour)},
	}
	site := newKuCoinLedgerSite(t, lines, nil)
	flows, err := site.connector().GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got := kucoinFlowSum(flows); math.Abs(got-67) > 1e-9 || len(flows) != 3 {
		t.Fatalf("flows %+v sum %.2f, want 3 flows summing to 67 (100 - 40 + 7)", flows, got)
	}
	for _, r := range site.ranges {
		if r > 24*time.Hour {
			t.Fatalf("a call asked for %s, the ledger refuses more than 24h", r)
		}
	}
	if site.ledger < 4 {
		t.Fatalf("%d ledger calls, want at least 3 chunks and a second page", site.ledger)
	}
}

// A failed read is an error, not an empty answer: an empty answer books the
// window's deposits as gains.
func TestKuCoinCashflowsFailedReadIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":"400007","msg":"Access denied, require more permission."}`))
	}))
	t.Cleanup(srv.Close)
	k := NewKuCoin(&Credentials{Exchange: "kucoin", APIKey: "key", APISecret: "secret", Passphrase: "pass"})
	k.base.BaseURL = srv.URL
	k.fallbacks = nil

	flows, err := k.GetCashflows(context.Background(), time.Now().Add(-24*time.Hour))
	if err == nil {
		t.Fatalf("want an error, got flows %+v", flows)
	}
	if !strings.Contains(err.Error(), "400007") {
		t.Fatalf("error %q should carry the KuCoin code", err)
	}
}

// A coin with no ticker is left out of the flows and named for support.
func TestKuCoinCashflowsNameAnUnpricedCoin(t *testing.T) {
	now := time.Now().UTC()
	site := newKuCoinLedgerSite(t, []kucoinLedgerFixture{
		{ID: "1", Currency: "ZZZ", Amount: "5", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: now.Add(-time.Hour)},
		{ID: "2", Currency: "USDT", Amount: "10", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: now.Add(-time.Hour)},
	}, map[string]string{"BTC-USDT": "60000"})
	k := site.connector()
	flows, err := k.GetCashflows(context.Background(), now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 10 {
		t.Fatalf("flows = %+v, want only the USDT deposit", flows)
	}
	if w := k.CapabilityWarnings(); len(w) != 1 || w[0] != "kucoin_cashflow_unpriced:ZZZ" {
		t.Fatalf("warnings = %v, want kucoin_cashflow_unpriced:ZZZ", w)
	}
}

// A KuCoin EU key is found on api.kucoin.eu, and the ledger is read there.
func TestKuCoinCashflowsFollowTheKeysSite(t *testing.T) {
	global := newKuCoinFakeSite(t, http.StatusUnauthorized, kucoinBodyKeyUnknown)
	now := time.Now().UTC()
	eu := newKuCoinLedgerSite(t, []kucoinLedgerFixture{
		{ID: "1", Currency: "USDT", Amount: "250", AccountType: "MAIN", BizType: "Deposit", Direction: "in", CreatedAt: now.Add(-time.Hour)},
	}, nil)
	k := NewKuCoin(&Credentials{Exchange: "kucoin", APIKey: "key", APISecret: "secret", Passphrase: "pass"})
	k.base.BaseURL = global.srv.URL
	k.fallbacks = []string{eu.srv.URL}

	flows, err := k.GetCashflows(context.Background(), now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 250 {
		t.Fatalf("flows = %+v, want the deposit of 250 read on the EU site", flows)
	}
}
