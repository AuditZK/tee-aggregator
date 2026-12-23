package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const (
	predictFunTestIndexKey = "synthetic-index-key"
	predictFunTestFunder   = "0x00000000000000000000000000000000000e0e00"
	predictFunTestUnlisted = "0x00000000000000000000000000000000000d0d00"
	predictFunTestExchange = "0x6beb5a40c032afc305961162d8204cda16decfa5"
)

// predictFunIndexFake answers the transfer index: pages keyed by direction,
// then by the page key asked for.
type predictFunIndexFake struct {
	t     *testing.T
	pages map[string]string
}

func (f *predictFunIndexFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/"+predictFunTestIndexKey {
		f.t.Errorf("index path = %s", r.URL.Path)
	}
	var call struct {
		Method string           `json:"method"`
		Params []map[string]any `json:"params"`
	}
	raw, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(raw, &call); err != nil || call.Method != "nr_getAssetTransfers" || len(call.Params) != 1 {
		f.t.Errorf("index call = %s", raw)
		return
	}
	key := "fromAddress"
	if call.Params[0]["toAddress"] == predictFunTestWallet {
		key = "toAddress"
	} else if call.Params[0]["fromAddress"] != predictFunTestWallet {
		f.t.Errorf("index call names no side of the wallet: %s", raw)
	}
	if k, _ := call.Params[0]["pageKey"].(string); k != "" {
		key += "?" + k
	}
	body, ok := f.pages[key]
	if !ok {
		f.t.Errorf("unexpected index page %s", key)
	}
	_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":` + body + `}`))
}

func withPredictFunIndex(t *testing.T, p *PredictFun, pages map[string]string) {
	t.Helper()
	srv := httptest.NewServer(&predictFunIndexFake{t: t, pages: pages})
	t.Cleanup(srv.Close)
	p.transfersURL = srv.URL + "/v1/" + predictFunTestIndexKey
}

func usdtWei(amount int64) string {
	return new(big.Int).Mul(big.NewInt(amount), new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)).Text(16)
}

func predictFunTransferJSON(from, to string, amount int64, at time.Time) string {
	return fmt.Sprintf(`{"from":%q,"to":%q,"value":"0x%s","hash":"0x%x","blockTimeStamp":%d}`, from, to, usdtWei(amount), at.Unix(), at.Unix())
}

// predictFunHistoryFixture is an account funded with 1000, which buys for 400,
// redeems 700 and takes 200 out. today is the midnight that opens the day.
func predictFunHistoryFixture(t *testing.T, today time.Time, redeemer, liveMark string) *PredictFun {
	t.Helper()
	day := func(back int, hour int) time.Time {
		return today.Add(time.Duration(-24*back+hour) * time.Hour)
	}
	p, fake := newPredictFunFake(t, map[string]string{
		"/account/" + predictFunTestWallet + "/pnl?period=all": `{"success":true,"data":{"points":[
			{"x":` + epoch(day(3, 0)) + `,"y":-20},
			{"x":` + epoch(day(2, 0)) + `,"y":300},
			{"x":` + epoch(day(1, 0)) + `,"y":310},
			{"x":` + epoch(day(0, 0)) + `,"y":305}
		]}}`,
		"/account/" + predictFunTestWallet + "/pnl?period=1d": `{"success":true,"data":{"points":[
			{"x":` + epoch(day(0, 0)) + `,"y":310},
			{"x":` + epoch(day(0, 1)) + `,"y":305},
			{"x":` + epoch(day(0, 2)) + `,"y":` + liveMark + `}
		]}}`,
		predictFunTestPositions: `{"success":true,"cursor":null,"data":[
			{"amount":"10000000000000000000","averageBuyPriceUsd":"0.40","pnlUsd":"1","valueUsd":"5","market":{"categorySlug":"rain-tomorrow"},"outcome":{"name":"Yes"}}
		]}`,
		"/orders/matches": `{"success":true,"cursor":null,"data":[
			{"market":{"title":"Rain tomorrow"},"executedAt":"` + day(3, 12).Format(time.RFC3339) + `",
			 "taker":{"quoteType":"Bid","amount":"1000000000000000000000","price":"400000000000000000","signer":"` + predictFunTestWallet + `","hash":"0xt","outcome":{"name":"Yes"},"fee":{"amount":"5000000000000000000","type":"SHARES"}},
			 "makers":[]}
		]}`,
	})
	fake.cashWei = usdtWei(1100)
	withPredictFunIndex(t, p, map[string]string{
		"toAddress":    `{"transfers":[` + predictFunTransferJSON(predictFunTestFunder, predictFunTestWallet, 1000, day(3, 10)) + `],"pageKey":"p2"}`,
		"toAddress?p2": `{"transfers":[` + predictFunTransferJSON(redeemer, predictFunTestWallet, 700, day(2, 9)) + `]}`,
		"fromAddress": `{"transfers":[` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestExchange, 400, day(3, 12)) + `,` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestFunder, 200, day(1, 8)) + `]}`,
	})
	return p
}

func TestPredictFunHistory_RowsFromTransfersAndPnL(t *testing.T) {
	today := truncUTCDay(time.Now().UTC())
	p := predictFunHistoryFixture(t, today, predictFunTestExchange, "305")

	rows, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	want := []struct {
		back                          int
		equity, deposits, withdrawals float64
		free                          float64
		trades                        int
		volume, fees                  float64
	}{
		// The point dated three days back closes that day: it marks this midnight.
		{2, 980, 1000, 0, 600, 1, 400, 2},
		{1, 1300, 0, 0, 1300, 0, 0, 0},
		{0, 1110, 0, 200, 1100, 0, 0, 0},
	}
	if len(rows) != len(want) {
		t.Fatalf("rows = %d, want %d", len(rows), len(want))
	}
	for i, w := range want {
		r := rows[i]
		if !r.Date.Equal(today.Add(time.Duration(-24*w.back) * time.Hour)) {
			t.Errorf("row %d dated %s", i, r.Date)
		}
		if !approxEq(r.TotalEquity, w.equity) || !approxEq(r.Deposits, w.deposits) || !approxEq(r.Withdrawals, w.withdrawals) {
			t.Errorf("row %d equity, deposits, withdrawals = %v, %v, %v", i, r.TotalEquity, r.Deposits, r.Withdrawals)
		}
		if spot := r.Breakdown[MarketSpot]; spot == nil || !approxEq(spot.AvailableMargin, w.free) {
			t.Errorf("row %d free balance = %+v, want %v", i, spot, w.free)
		}
		if r.TotalTrades != w.trades || r.LongTrades != w.trades || !approxEq(r.TotalVolume, w.volume) || !approxEq(r.TotalFees, w.fees) {
			t.Errorf("row %d trades, volume, fees = %d, %v, %v", i, r.TotalTrades, r.TotalVolume, r.TotalFees)
		}
	}

	recent, err := p.GetHistoricalSnapshots(context.Background(), today.Add(-24*time.Hour))
	if err != nil || len(recent) != 2 || !approxEq(recent[0].TotalEquity, 1300) {
		t.Errorf("since yesterday = %d rows, %v", len(recent), err)
	}
}

// USDT from a contract the venue does not list would be booked as a deposit
// the PnL also counts: the account then misses its own equity.
func TestPredictFunHistory_RefusesAnAccountItCannotReconcile(t *testing.T) {
	p := predictFunHistoryFixture(t, truncUTCDay(time.Now().UTC()), predictFunTestUnlisted, "305")
	rows, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
	if !errors.Is(err, ErrPredictFunUnreconciled) || rows != nil {
		t.Fatalf("GetHistoricalSnapshots = %d rows, %v", len(rows), err)
	}
}

func TestPredictFunHistory_NeedsTheTransferIndex(t *testing.T) {
	p, _ := newPredictFunFake(t, nil)
	if p.transfersURL != "" {
		t.Fatalf("transfer index set without a key")
	}
	if _, err := p.GetHistoricalSnapshots(context.Background(), time.Time{}); !errors.Is(err, ErrPredictFunNoTransferIndex) {
		t.Fatalf("GetHistoricalSnapshots = %v", err)
	}

	t.Setenv(PredictFunTransferIndexKeyEnv, predictFunTestIndexKey)
	if got := NewPredictFun(&Credentials{APIKey: predictFunTestWallet}).transfersURL; got != predictFunTransferIndex+predictFunTestIndexKey {
		t.Errorf("transfer index does not carry the configured key")
	}
}

// The index key is part of its URL, which a transport error quotes.
func TestPredictFunHistory_ErrorsNeverCarryTheIndexKey(t *testing.T) {
	p, _ := newPredictFunFake(t, nil)

	down := httptest.NewServer(http.NotFoundHandler())
	p.transfersURL = down.URL + "/v1/" + predictFunTestIndexKey
	down.Close()
	_, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
	if !errors.Is(err, ErrTransient) || strings.Contains(err.Error(), predictFunTestIndexKey) {
		t.Errorf("unreachable index = %v", err)
	}

	for name, answer := range map[string]http.HandlerFunc{
		"refusal": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) },
		"rpc error": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"error":{"message":"bad ` + predictFunTestIndexKey + `"}}`))
		},
	} {
		srv := httptest.NewServer(answer)
		p.transfersURL = srv.URL + "/v1/" + predictFunTestIndexKey
		_, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
		srv.Close()
		if !errors.Is(err, ErrTransient) || strings.Contains(err.Error(), predictFunTestIndexKey) {
			t.Errorf("%s = %v", name, err)
		}
	}
}

func TestPredictFunDailyRows_NegativeEquityIsUnreconciled(t *testing.T) {
	today := truncUTCDay(time.Now().UTC())
	moves := []predictFunMove{{at: today.Add(-60 * time.Hour), amount: 100, capital: true}}
	points := []predictFunPoint{{X: today.Add(-72 * time.Hour).Unix(), Y: -150}}
	if _, err := predictFunDailyRows(moves, points, time.Time{}, today); !errors.Is(err, ErrPredictFunUnreconciled) {
		t.Fatalf("predictFunDailyRows = %v", err)
	}
}

func TestPredictFunStampActivity_CutFeedStatesOnlyWholeDays(t *testing.T) {
	today := truncUTCDay(time.Now().UTC())
	fill := func(at time.Time) *Trade {
		return &Trade{Side: "buy", Price: 0.5, Quantity: 10, Fee: 0.1, Timestamp: at}
	}
	rows := []*HistoricalSnapshot{{Date: today.Add(-24 * time.Hour)}, {Date: today}}
	fills := []*Trade{fill(today.Add(-5 * time.Hour)), fill(today.Add(-30 * time.Hour))}

	predictFunStampActivity(rows, fills, false)
	if rows[0].TotalTrades != 0 || rows[1].TotalTrades != 1 || !approxEq(rows[1].TotalFees, 0.1) {
		t.Errorf("cut feed: trades = %d, %d", rows[0].TotalTrades, rows[1].TotalTrades)
	}

	rows[1].TotalFees = 0
	predictFunStampActivity(rows, fills, true)
	if rows[0].TotalTrades != 1 || !approxEq(rows[0].TotalVolume, 5) {
		t.Errorf("whole feed: first row trades, volume = %d, %v", rows[0].TotalTrades, rows[0].TotalVolume)
	}
}

// A fee module pays a maker in two ways. With a sale, in the sale's own
// transaction, it returns the fee withheld from the proceeds, which the PnL
// counts. Alone, it is a rebate the PnL leaves out.
func TestPredictFunHistory_MakerRebatesAddToTheEquity(t *testing.T) {
	today := truncUTCDay(time.Now().UTC())
	const module = "0xdcffeb0c30263888a48485a664ec9563a54891a1"
	sale, rebate := today.Add(-40*time.Hour), today.Add(-30*time.Hour)
	p, fake := newPredictFunFake(t, map[string]string{
		"/account/" + predictFunTestWallet + "/pnl?period=all": `{"success":true,"data":{"points":[
			{"x":` + epoch(today.Add(-72*time.Hour)) + `,"y":0},
			{"x":` + epoch(today.Add(-48*time.Hour)) + `,"y":50},
			{"x":` + epoch(today.Add(-24*time.Hour)) + `,"y":50},
			{"x":` + epoch(today) + `,"y":50}
		]}}`,
		"/account/" + predictFunTestWallet + "/pnl?period=1d": `{"success":true,"data":{"points":[]}}`,
		predictFunTestPositions:                               `{"success":true,"cursor":null,"data":[]}`,
		"/orders/matches":                                     `{"success":true,"cursor":null,"data":[]}`,
	})
	// 500 in, 300 spent, 348 and its 2 of fee back on the sale, 3 of rebate.
	fake.cashWei = usdtWei(553)
	withPredictFunIndex(t, p, map[string]string{
		"toAddress": `{"transfers":[` +
			predictFunTransferJSON(predictFunTestFunder, predictFunTestWallet, 500, today.Add(-50*time.Hour)) + `,` +
			predictFunTransferJSON(predictFunTestExchange, predictFunTestWallet, 348, sale) + `,` +
			predictFunTransferJSON(module, predictFunTestWallet, 2, sale) + `,` +
			predictFunTransferJSON(module, predictFunTestWallet, 3, rebate) + `]}`,
		"fromAddress": `{"transfers":[` + predictFunTransferJSON(predictFunTestWallet, predictFunTestExchange, 300, today.Add(-49*time.Hour)) + `]}`,
	})
	rows, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	last := rows[len(rows)-1]
	if !approxEq(last.TotalEquity, 553) || !approxEq(last.TotalFees, 0) {
		t.Errorf("today equity, fees = %v, %v", last.TotalEquity, last.TotalFees)
	}
	if day := rows[len(rows)-2]; !approxEq(day.TotalEquity, 553) || !approxEq(day.TotalFees, -3) {
		t.Errorf("rebate day equity, fees = %v, %v", day.TotalEquity, day.TotalFees)
	}
}

func TestPredictFunFetchMoves_LeavesOutWhatCameAfterTheRead(t *testing.T) {
	asOf := time.Now().UTC().Add(-time.Hour)
	p, _ := newPredictFunFake(t, nil)
	withPredictFunIndex(t, p, map[string]string{
		"toAddress": `{"transfers":[` + predictFunTransferJSON(predictFunTestFunder, predictFunTestWallet, 100, asOf.Add(-time.Minute)) + `]}`,
		"fromAddress": `{"transfers":[` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestExchange, 40, asOf.Add(-time.Second)) + `,` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestExchange, 25, asOf.Add(time.Minute)) + `]}`,
	})
	moves, err := p.fetchMoves(context.Background(), asOf)
	if err != nil || len(moves) != 2 || !approxEq(moves[0].amount+moves[1].amount, 60) {
		t.Fatalf("fetchMoves = %+v, %v", moves, err)
	}
}

// The newest mark leaves out winnings not paid yet and is restated later: an
// account that misses it still reconciles on the mark before.
func TestPredictFunHistory_ReconcilesOnAnEarlierMark(t *testing.T) {
	p := predictFunHistoryFixture(t, truncUTCDay(time.Now().UTC()), predictFunTestExchange, "120")
	rows, err := p.GetHistoricalSnapshots(context.Background(), time.Time{})
	if err != nil || len(rows) != 3 {
		t.Fatalf("GetHistoricalSnapshots = %d rows, %v", len(rows), err)
	}
}

func TestPredictFunReconciles_OnlyTheLatestMarks(t *testing.T) {
	marks := []predictFunPoint{{Y: 100}, {Y: 10}, {Y: 20}, {Y: 30}}
	if predictFunReconciles(900, 1000, marks) {
		t.Errorf("reconciled on a mark older than the latest three")
	}
	if !predictFunReconciles(975, 1000, marks) {
		t.Errorf("did not reconcile on the latest marks")
	}
	if !predictFunReconciles(1000, 1000, nil) {
		t.Errorf("an account without a mark has no pnl")
	}
}

func TestPredictFunGetCashflows_CapitalSinceAMoment(t *testing.T) {
	since := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Second)
	p, _ := newPredictFunFake(t, nil)
	if _, err := p.GetCashflows(context.Background(), since); !errors.Is(err, ErrNoCashflowLedger) {
		t.Fatalf("without an index = %v", err)
	}
	// Newest first: the read stops at the first transfer older than the moment.
	withPredictFunIndex(t, p, map[string]string{
		"toAddress": `{"transfers":[` +
			predictFunTransferJSON(predictFunTestExchange, predictFunTestWallet, 70, since.Add(5*time.Hour)) + `,` +
			predictFunTransferJSON(predictFunTestFunder, predictFunTestWallet, 500, since.Add(2*time.Hour)) + `,` +
			predictFunTransferJSON(predictFunTestFunder, predictFunTestWallet, 900, since.Add(-time.Hour)) + `],"pageKey":"older"}`,
		"fromAddress": `{"transfers":[` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestFunder, 120, since.Add(4*time.Hour)) + `,` +
			predictFunTransferJSON(predictFunTestWallet, predictFunTestExchange, 40, since) + `],"pageKey":"p2"}`,
		"fromAddress?p2": `{"transfers":[` + predictFunTransferJSON(predictFunTestWallet, predictFunTestFunder, 300, since.Add(-2*time.Hour)) + `]}`,
	})
	flows, err := p.GetCashflows(context.Background(), since)
	if err != nil || len(flows) != 2 {
		t.Fatalf("GetCashflows = %d flows, %v", len(flows), err)
	}
	if !approxEq(flows[0].Amount, 500) || !approxEq(flows[1].Amount, -120) || !flows[0].Timestamp.Before(flows[1].Timestamp) {
		t.Errorf("flows = %+v, %+v", flows[0], flows[1])
	}
}
