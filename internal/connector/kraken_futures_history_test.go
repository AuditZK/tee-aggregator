package connector

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// kfDay is midnight UTC of a synthetic day.
func kfDay(n int) time.Time {
	return time.Date(2025, 3, 10+n, 0, 0, 0, 0, time.UTC)
}

type kfExecRow struct {
	uid, symbol, direction string
	at                     time.Time
	qty, price, usd        float64
	fee, pnl               float64
}

func (r kfExecRow) element() map[string]any {
	return map[string]any{
		"uid":       "el-" + r.uid,
		"timestamp": r.at.UnixMilli(),
		"event": map[string]any{
			"execution": map[string]any{
				"execution": map[string]any{
					"uid":       r.uid,
					"timestamp": r.at.UnixMilli(),
					"quantity":  strconv.FormatFloat(r.qty, 'f', -1, 64),
					"price":     strconv.FormatFloat(r.price, 'f', -1, 64),
					"markPrice": strconv.FormatFloat(r.price, 'f', -1, 64),
					"usdValue":  strconv.FormatFloat(r.usd, 'f', -1, 64),
					"order": map[string]any{
						"uid":       "order-" + r.uid,
						"tradeable": r.symbol,
						"direction": r.direction,
						"quantity":  strconv.FormatFloat(r.qty, 'f', -1, 64),
					},
					"executionType": "taker",
					"orderData": map[string]any{
						"fee":          strconv.FormatFloat(r.fee, 'f', -1, 64),
						"positionSize": "1",
						"realizedPnl":  strconv.FormatFloat(r.pnl, 'f', -1, 64),
					},
				},
				"takerReducedQuantity": "",
			},
		},
	}
}

func kfExecPage(t *testing.T, rows ...kfExecRow) string {
	elements := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		elements = append(elements, r.element())
	}
	return kfJSON(t, map[string]any{"accountUid": "synthetic", "len": len(rows), "elements": elements})
}

var (
	kfFillPerp     = kfExecRow{uid: "ex-1", symbol: "PF_XBTUSD", direction: "Buy", at: kfDay(0).Add(1 * time.Hour), qty: 0.1, price: 60000, usd: 6000, fee: 1.5, pnl: 0}
	kfFillInverse  = kfExecRow{uid: "ex-2", symbol: "PI_XBTUSD", direction: "Sell", at: kfDay(0).Add(2 * time.Hour), qty: 1000, price: 62000, usd: 1000, fee: 0.00001, pnl: 0.0003}
	kfFillDated    = kfExecRow{uid: "ex-3", symbol: "FF_ETHUSD_261225", direction: "Buy", at: kfDay(0).Add(3 * time.Hour), qty: 2, price: 3100, usd: 6200, fee: 3.1, pnl: -4}
	kfWindowStart  = kfDay(0)
	kfWindowEnd    = kfDay(1)
	kfTokenSpecial = "tok+en/with=chars=="
)

func TestKrakenFuturesGetTrades_ReadsEveryPageAndTypesTheFills(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("continuation_token") == "" {
				// The first page names the next one in the header, with the
				// characters base64 carries.
				w.Header().Set("Next-Continuation-Token", kfTokenSpecial)
				_, _ = w.Write([]byte(kfExecPage(t, kfFillInverse, kfFillPerp)))
				return
			}
			_, _ = w.Write([]byte(kfExecPage(t, kfFillDated)))
		},
	})
	k := f.connector()
	k.historyPageSize = 2

	trades, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 3 {
		t.Fatalf("got %d trades, want 3: %+v", len(trades), trades)
	}

	// Oldest first, whatever order the pages came in.
	for i, want := range []string{"ex-1", "ex-2", "ex-3"} {
		if trades[i].ID != want {
			t.Fatalf("trade %d = %s, want %s", i, trades[i].ID, want)
		}
	}

	perp := trades[0]
	if perp.Symbol != "PF_XBTUSD" || perp.Side != "buy" || perp.MarketType != MarketSwap {
		t.Errorf("perpetual fill = %+v", perp)
	}
	assertNear(t, "perp fee in dollars", perp.Fee, 1.5)
	assertNear(t, "perp notional", perp.Notional(), 6000)
	if perp.FeeCurrency != "USD" {
		t.Errorf("fee currency = %q, want USD", perp.FeeCurrency)
	}

	// The inverse contract counts dollars, and its fee and profit arrive in
	// coin: converted at the fill price. Price times quantity would be 62M.
	inverse := trades[1]
	if inverse.Side != "sell" || inverse.MarketType != MarketSwap {
		t.Errorf("inverse fill = %+v", inverse)
	}
	assertNear(t, "inverse notional", inverse.Notional(), 1000)
	assertNear(t, "inverse fee converted", inverse.Fee, 0.00001*62000)
	assertNear(t, "inverse realized converted", inverse.RealizedPnL, 0.0003*62000)

	dated := trades[2]
	if dated.MarketType != MarketFutures {
		t.Errorf("a dated contract is %s, want %s", dated.MarketType, MarketFutures)
	}
	assertNear(t, "dated realized", dated.RealizedPnL, -4)

	// The request carried the window, the order and the page size; the second
	// carried the token back intact (the fake checks the signature covered it).
	qs := f.queriesOn(kfExecPath)
	if len(qs) != 2 {
		t.Fatalf("%d requests, want 2", len(qs))
	}
	first := qs[0]
	if first.Get("sort") != "asc" || first.Get("count") != "2" ||
		first.Get("since") != strconv.FormatInt(kfWindowStart.UnixMilli(), 10) ||
		first.Get("before") != strconv.FormatInt(kfWindowEnd.UnixMilli(), 10) {
		t.Errorf("first request = %v", first)
	}
	if got := qs[1].Get("continuation_token"); got != kfTokenSpecial {
		t.Errorf("second request token = %q, want %q", got, kfTokenSpecial)
	}
}

// The token is in the header per the parameter documentation and in the body
// per the response schema; either one continues the listing.
func TestKrakenFuturesGetTrades_FollowsATokenInTheBody(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("continuation_token") == "" {
				page := strings.Replace(kfExecPage(t, kfFillPerp), `"len":1`, `"len":1,"continuationToken":"body-token"`, 1)
				_, _ = w.Write([]byte(page))
				return
			}
			_, _ = w.Write([]byte(kfExecPage(t, kfFillDated)))
		},
	})
	k := f.connector()
	k.historyPageSize = 2

	trades, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 2 {
		t.Fatalf("got %d trades, want 2", len(trades))
	}
	if got := f.queriesOn(kfExecPath)[1].Get("continuation_token"); got != "body-token" {
		t.Fatalf("second request token = %q", got)
	}
}

// The page cap is an error, never a short list: a window the cap cannot cover
// looks exactly like a quiet period otherwise.
func TestKrakenFuturesGetTrades_PageCapIsAnErrorNotATruncation(t *testing.T) {
	var served int32
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, _ *http.Request) {
			n := atomic.AddInt32(&served, 1)
			w.Header().Set("Next-Continuation-Token", "next-"+strconv.Itoa(int(n)))
			row := kfFillPerp
			row.uid = "ex-" + strconv.Itoa(int(n))
			_, _ = w.Write([]byte(kfExecPage(t, row)))
		},
	})
	k := f.connector()
	k.historyPageSize = 1

	trades, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err == nil {
		t.Fatalf("the cap was reached and %d trades came back as if complete", len(trades))
	}
	if !strings.Contains(err.Error(), strconv.Itoa(krakenFuturesMaxHistoryPages)+" pages") {
		t.Fatalf("the error should name the cap: %v", err)
	}
	if got := atomic.LoadInt32(&served); int(got) != krakenFuturesMaxHistoryPages {
		t.Fatalf("%d requests, want exactly the cap of %d", got, krakenFuturesMaxHistoryPages)
	}
}

func TestKrakenFuturesGetTrades_ACursorThatDoesNotMoveIsAnError(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Next-Continuation-Token", "same")
			row := kfFillPerp
			if r.URL.Query().Get("continuation_token") != "" {
				row = kfFillDated
			}
			_, _ = w.Write([]byte(kfExecPage(t, row)))
		},
	})
	k := f.connector()
	k.historyPageSize = 1
	if _, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd); err == nil {
		t.Fatal("a token that names itself again must not loop to the cap or end quietly")
	}
}

// Without a token the listing is complete, unless the page is as full as was
// asked: then it may have been cut, and a quiet short list is the worse answer.
func TestKrakenFuturesGetTrades_FullPageWithoutATokenIsAnError(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(kfExecPage(t, kfFillPerp, kfFillDated)))
		},
	})
	k := f.connector()
	k.historyPageSize = 2
	if _, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd); err == nil {
		t.Fatal("a full page with no way on was taken for the whole list")
	}

	k.historyPageSize = 3
	trades, err := k.GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil || len(trades) != 2 {
		t.Fatalf("a short page is the end: %d trades, err %v", len(trades), err)
	}
}

func TestKrakenFuturesGetTrades_DropsRepeatsAndWhatLiesOutsideTheWindow(t *testing.T) {
	early := kfFillPerp
	early.uid, early.at = "ex-early", kfWindowStart.Add(-time.Minute)
	late := kfFillPerp
	late.uid, late.at = "ex-late", kfWindowEnd.Add(time.Minute)

	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(kfExecPage(t, early, kfFillPerp, kfFillPerp, late)))
		},
	})
	trades, err := f.connector().GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 || trades[0].ID != "ex-1" {
		t.Fatalf("trades = %+v, want only ex-1 once", trades)
	}
}

func TestKrakenFuturesGetTrades_EmptyWindow(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: kfBody(`{"accountUid":"synthetic","len":0,"elements":[]}`),
	})
	trades, err := f.connector().GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if trades == nil || len(trades) != 0 {
		t.Fatalf("trades = %#v, want an empty non-nil slice", trades)
	}
}

// A direction the venue could not decode keeps the fill in the volume and the
// fees; only the long/short split loses it.
func TestKrakenFuturesGetTrades_UnknownDirectionKeepsTheTrade(t *testing.T) {
	row := kfFillPerp
	row.direction = "Unknown"
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(kfExecPage(t, row))) },
	})
	trades, err := f.connector().GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err != nil || len(trades) != 1 {
		t.Fatalf("trades=%d err=%v", len(trades), err)
	}
	if trades[0].Side != "" {
		t.Fatalf("side = %q, want none", trades[0].Side)
	}
}

// A row without what a trade is made of is not skipped: a smaller volume with
// nothing to say so is what a recount would later have to find.
func TestKrakenFuturesGetTrades_RefusesARowWithoutAPrice(t *testing.T) {
	bad := kfFillPerp
	bad.price = 0
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(kfExecPage(t, kfFillDated, bad))) },
	})
	trades, err := f.connector().GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err == nil {
		t.Fatalf("a row with no price produced %d trades", len(trades))
	}
}

func TestKrakenFuturesGetTrades_AFailedCallSurfaces(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: kfBody(`{"result":"error","error":"authenticationError"}`),
	})
	_, err := f.connector().GetTrades(context.Background(), kfWindowStart, kfWindowEnd)
	if err == nil || ClassifyConnectFailure(err) != ConnectFailureCredentials {
		t.Fatalf("want a credential failure, got %v", err)
	}
	if errors.Is(err, ErrTransient) {
		t.Fatal("a refused key is not transient")
	}
}

// A zero start reads from the beginning, and must not send a negative time.
func TestKrakenFuturesGetTrades_ZeroBoundsAreNotSent(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfExecPath: kfBody(`{"accountUid":"synthetic","len":0,"elements":[]}`),
	})
	if _, err := f.connector().GetTrades(context.Background(), time.Time{}, time.Time{}); err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	q := f.queriesOn(kfExecPath)[0]
	if q.Has("since") || q.Has("before") {
		t.Fatalf("zero bounds were sent: %v", q)
	}
}

// The shape the venue serves: numbers spelled as strings, len included, and the
// event keyed Execution. The decoder is not case sensitive, so either spelling
// of the key reads.
func TestKrakenFuturesGetTrades_ReadsTheVenueSpelling(t *testing.T) {
	body := `{"accountUid":"s","len":"1","elements":[{"uid":"e1","timestamp":"1741568400000","event":{"Execution":{"execution":{` +
		`"uid":"x1","timestamp":"1741568400000","quantity":"0.002","price":"60000","markPrice":"59990","limitFilled":false,"usdValue":"119.98",` +
		`"executionType":"taker","order":{"uid":"o1","tradeable":"PF_XBTUSD","direction":"Sell","quantity":"0.002"},` +
		`"orderData":{"fee":"0.06","positionSize":"0.002","realizedPnl":"0"}},"takerReducedQuantity":""}}}]}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfExecPath: kfBody(body)})

	trades, err := f.connector().GetTrades(context.Background(), time.UnixMilli(1741560000000), time.UnixMilli(1741570000000))
	if err != nil || len(trades) != 1 {
		t.Fatalf("trades=%d err=%v", len(trades), err)
	}
	tr := trades[0]
	if tr.ID != "x1" || tr.Side != "sell" || tr.Quantity != 0.002 || tr.Price != 60000 {
		t.Fatalf("trade = %+v", tr)
	}
	assertNear(t, "notional is the venue's usdValue", tr.Notional(), 119.98)
	assertNear(t, "fee", tr.Fee, 0.06)
}
