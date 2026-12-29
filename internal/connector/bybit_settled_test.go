package connector

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// bybitDemoBook is a demo account on a fake venue: what it holds now, what it
// traded since the instant under test, and the prices of that instant. Its
// transaction log is never asked.
type bybitDemoBook struct {
	coins                     string
	linear, inverse, spot     string
	option, optionOpen        string
	closedLinear, closedInv   string
	pastBTC, pastETH          string
	refuse                    string
	minuteAsked, baseCoinSeen []string
}

const bybitTestPairs = `{"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT"},{"symbol":"ETHBTC","baseCoin":"ETH","quoteCoin":"BTC"}`

func (k *bybitDemoBook) connector(t *testing.T) *Bybit {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if k.refuse != "" && strings.HasSuffix(r.URL.Path, k.refuse) {
			_, _ = io.WriteString(w, `{"retCode":10016,"retMsg":"Service error"}`)
			return
		}
		list := ""
		switch r.URL.Path {
		case "/v5/account/wallet-balance":
			list = `{"coin":[` + k.coins + `]}`
		case "/v5/position/list":
			list = k.optionOpen
		case "/v5/execution/list":
			switch q.Get("category") {
			case "linear":
				list = k.linear
			case "inverse":
				list = k.inverse
			case "spot":
				list = k.spot
			case "option":
				k.baseCoinSeen = append(k.baseCoinSeen, q.Get("baseCoin"))
				if q.Get("baseCoin") == "SOL" {
					list = k.option
				}
			}
		case "/v5/position/closed-pnl":
			list = k.closedLinear
			if q.Get("category") == "inverse" {
				list = k.closedInv
			}
		case "/v5/market/instruments-info":
			list = bybitTestPairs
		case "/v5/market/kline":
			k.minuteAsked = append(k.minuteAsked, q.Get("start"))
			switch q.Get("symbol") {
			case "BTCUSDT":
				list = `["0","` + k.pastBTC + `","1","1","1","1","1"]`
			case "ETHUSDT":
				list = `["0","` + k.pastETH + `","1","1","1","1","1"]`
			default:
				_, _ = io.WriteString(w, `{"retCode":10001,"retMsg":"Not supported symbols"}`)
				return
			}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"retCode":0,"result":{"nextPageCursor":"","list":[`+list+`]}}`)
	}))
	t.Cleanup(srv.Close)
	b := NewBybit(&Credentials{APIKey: "k", APISecret: "synthetic-secret", Demo: true, DemoStored: true})
	b.demoURL = srv.URL
	b.baseURL = "http://live-host-must-not-be-asked.invalid"
	return b
}

func bybitCoin(coin string, equity, price, upl float64) string {
	return fmt.Sprintf(`{"coin":%q,"equity":"%v","usdValue":"%v","unrealisedPnl":"%v"}`, coin, equity, equity*price, upl)
}

func bybitExec(id, order, symbol, side, typ string, qty, value, fee, closed float64, feeCoin string) string {
	return fmt.Sprintf(`{"execId":%q,"orderId":%q,"symbol":%q,"side":%q,"execType":%q,"execQty":"%v","execValue":"%v","execFee":"%v","closedSize":"%v","feeCurrency":%q,"execTime":"1"}`,
		id, order, symbol, side, typ, qty, value, fee, closed, feeCoin)
}

// The account held 1000 USDT, 500 USDC and 1 BTC at 2000. Whatever it traded
// since, and wherever BTC went, the restated balance is that day's; only money
// added or taken moves it.
func TestBybitSettledBalanceAt(t *testing.T) {
	const before = 1000 + 500 + 2000
	usdc := bybitCoin("USDC", 500, 1, 0)
	for _, tc := range []struct {
		name string
		book bybitDemoBook
		want float64
	}{
		{"nothing happened, BTC fell by half", bybitDemoBook{
			coins: bybitCoin("USDT", 1000, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 1000, 0),
		}, before},
		{"USDT added", bybitDemoBook{
			coins: bybitCoin("USDT", 1700, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 1000, 0),
		}, before + 700},
		{"BTC taken out", bybitDemoBook{
			coins: bybitCoin("USDT", 1000, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 0.25, 3000, 0),
		}, before - 1500},
		{"unrealised PnL is not a flow", bybitDemoBook{
			coins:  bybitCoin("USDT", 1399, 1, 400) + "," + usdc + "," + bybitCoin("BTC", 1, 2000, 0),
			linear: bybitExec("1", "o1", "BTCUSDT", "Buy", "Trade", 0.5, 1000, 1, 0, ""),
		}, before},
		{"long closed in two fills, funding paid, fees", bybitDemoBook{
			// +0.2*(2100-2000) +0.3*(2200-2000) = +80, fees 3, funding 5.
			coins: bybitCoin("USDT", 1072, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 2200, 0),
			linear: strings.Join([]string{
				bybitExec("1", "o1", "BTCUSDT", "Buy", "Trade", 0.5, 1000, 1, 0, ""),
				bybitExec("2", "", "BTCUSDT", "Sell", "Funding", 0.5, 1000, 5, 0, ""),
				bybitExec("3", "o2", "BTCUSDT", "Sell", "Trade", 0.2, 420, 1, 0.2, ""),
				bybitExec("4", "o2", "BTCUSDT", "Sell", "Trade", 0.3, 660, 1, 0.3, ""),
			}, ","),
			closedLinear: `{"orderId":"o2","closedSize":"0.5","cumEntryValue":"1000"}`,
		}, before},
		{"short liquidated, then funds added", bybitDemoBook{
			coins:        bybitCoin("USDT", 1000-200-1+900, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 2200, 0),
			linear:       bybitExec("1", "liq", "BTCUSDT", "Buy", "BustTrade", 1, 2200, 1, 1, ""),
			closedLinear: `{"orderId":"liq","closedSize":"1","cumEntryValue":"2000"}`,
		}, before + 900},
		{"reversal order: half closes, half opens", bybitDemoBook{
			// Long 1 from 2000, sells 2 at 2100: +100 on the one closed.
			coins:        bybitCoin("USDT", 1099, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 2100, 0),
			linear:       bybitExec("1", "o", "BTCUSDT", "Sell", "Trade", 2, 4200, 1, 1, ""),
			closedLinear: `{"orderId":"o","closedSize":"1","cumEntryValue":"2000"}`,
		}, before},
		{"inverse long closed higher pays in its coin", bybitDemoBook{
			// 1000 contracts from 2000 to 2500: 0.5 - 0.4 = +0.1 BTC, fee 0.01.
			coins:     bybitCoin("USDT", 1000, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1.09, 2500, 0),
			inverse:   bybitExec("1", "o", "BTCUSD", "Sell", "Trade", 1000, 0.4, 0.01, 1000, ""),
			closedInv: `{"orderId":"o","closedSize":"1000","cumEntryValue":"0.5"}`,
		}, before},
		{"all BTC sold on the spot market", bybitDemoBook{
			coins: bybitCoin("USDT", 1000+2500-2, 1, 0) + "," + usdc,
			spot:  bybitExec("1", "o", "BTCUSDT", "Sell", "Trade", 1, 2500, 2, 0, "USDT"),
		}, before},
		{"spot purchase, fee in the coin bought", bybitDemoBook{
			coins: bybitCoin("USDT", 1000-300, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1.099, 3000, 0),
			spot:  bybitExec("1", "o", "BTCUSDT", "Buy", "Trade", 0.1, 300, 0.001, 0, ""),
		}, before},
		{"spot pair quoted in BTC", bybitDemoBook{
			coins: bybitCoin("USDT", 1000, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 0.5, 2000, 0) + "," + bybitCoin("ETH", 10, 90, 0),
			spot:  bybitExec("1", "o", "ETHBTC", "Buy", "Trade", 10, 0.5, 0, 0, "ETH"),
		}, before},
		{"USDT off its peg", bybitDemoBook{
			coins: bybitCoin("USDT", 1000, 0.99, 0) + "," + usdc + "," + bybitCoin("BTC", 1, 1000, 0),
		}, 990 + 500 + 1980},
		{"borrowed USDT", bybitDemoBook{
			coins: bybitCoin("USDT", -500, 1, 0) + "," + usdc + "," + bybitCoin("BTC", 1.75, 2000, 0),
			spot:  bybitExec("1", "o", "BTCUSDT", "Buy", "Trade", 0.75, 1500, 0, 0, "BTC"),
		}, before},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.book.pastBTC, tc.book.pastETH = "2000", "100"
			at := time.Now().Add(-24 * time.Hour)
			got, err := tc.book.connector(t).SettledBalanceAt(context.Background(), at)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(got-tc.want) > 1e-6 {
				t.Fatalf("restated balance = %v, want %v", got, tc.want)
			}
			minute := strconv.FormatInt(at.Truncate(time.Minute).UnixMilli(), 10)
			for _, m := range tc.book.minuteAsked {
				if m != minute {
					t.Fatalf("priced at %s, want the minute of the previous read %s", m, minute)
				}
			}
		})
	}
}

// Half an account undone would read as a deposit or a withdrawal.
func TestBybitSettledBalanceAt_RefusesWhatItCannotUndo(t *testing.T) {
	coins := bybitCoin("USDT", 1000, 1, 0)
	closing := bybitExec("1", "o", "BTCUSDT", "Sell", "Trade", 1, 2100, 1, 1, "")
	for name, book := range map[string]bybitDemoBook{
		"option held":                   {coins: coins, optionOpen: `{"symbol":"SOL-29JAN27-62-C-USDT"}`},
		"option traded and closed":      {coins: coins, option: bybitExec("1", "o", "SOL-29JAN27-62-C-USDT", "Buy", "Trade", 1, 5, 0, 0, "")},
		"USDC perpetual held":           {coins: coins, linear: bybitExec("1", "", "BTCPERP", "Buy", "Funding", 1, 2000, 1, 0, "")},
		"delivery":                      {coins: coins, linear: bybitExec("1", "o", "BTCUSDT-29JAN27", "Sell", "Delivery", 1, 2100, 1, 1, "")},
		"closing fill without a record": {coins: coins, linear: closing},
		"fill without its closed size":  {coins: coins, linear: strings.Replace(closing, `"closedSize":"1"`, `"closedSize":""`, 1)},
		"spot pair not listed":          {coins: coins, spot: bybitExec("1", "o", "OLDUSDT", "Sell", "Trade", 1, 5, 0, 0, "USDT")},
		"coin without a price":          {coins: coins + "," + bybitCoin("OLD", 3, 1, 0)},
		"coin without a balance":        {coins: `{"coin":"USDT","equity":""}`},
		"fills not readable":            {coins: coins, refuse: "/execution/list"},
		"closed PnL not readable":       {coins: coins, linear: closing, refuse: "/closed-pnl"},
		"past price not readable":       {coins: bybitCoin("BTC", 1, 2000, 0), refuse: "/kline"},
	} {
		t.Run(name, func(t *testing.T) {
			book.pastBTC = "2000"
			if got, err := book.connector(t).SettledBalanceAt(context.Background(), time.Now().Add(-time.Hour)); err == nil {
				t.Fatalf("restated to %v, want an error", got)
			}
		})
	}
	book := bybitDemoBook{coins: coins}
	if _, err := book.connector(t).SettledBalanceAt(context.Background(), time.Now().Add(-8*24*time.Hour)); err == nil {
		t.Fatal("restated past what the venue keeps")
	}
	if _, err := book.connector(t).SettledBalanceAt(context.Background(), time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(book.baseCoinSeen, ","), strings.Join(bybitOptionBases, ","); got != want {
		t.Fatalf("option coins asked = %s, want %s", got, want)
	}
}

func TestBybitHidesCapitalFlows_DemoOnly(t *testing.T) {
	for _, demo := range []bool{true, false} {
		if got := NewBybit(&Credentials{Demo: demo, DemoStored: true}).HidesCapitalFlows(); got != demo {
			t.Errorf("demo=%v: HidesCapitalFlows = %v", demo, got)
		}
	}
}
