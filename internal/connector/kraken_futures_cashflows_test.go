package connector

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Every `info` the account-log documentation lists, as published at
// futures-history-rest.yaml (AccountLogEntry.info). A type the venue adds must
// be classified deliberately; until then it books nothing and warns.
var kfDocumentedLogInfos = []string{
	"deposit", "withdrawal", "futures partial liquidation", "futures assignment",
	"futures assignor", "futures assignee", "futures liquidation", "futures_unwind",
	"settlement", "futures trade", "admin transfer", "transfer", "subaccount transfer",
	"fee credit", "legacy", "transfers fee", "referral", "funding rate change",
	"revenue share", "cross-exchange transfer", "cross-exchange transfer failed",
	"spot trade", "spot fee credit", "margin trade", "margin position settlement",
	"conversion credit", "loan transfer", "conversion", "interest payment",
	"interest payment credit", "futures unwind bankrupt", "futures unwind counterparty",
	"kfee applied", "covered liquidation", "position transfer", "portfolio auctioning",
	"external custody delegation", "external custody undelegation", "external custody unbind",
	"futures tax withheld", "futures tax refund", "tax conversion", "options trade",
	"hedging trade", "rfq", "funding rate payment - cash dividend",
	"funding rate payment - spin off", "funding rate payment - rights distribution",
	"funding rate payment - cashflow",
}

func TestKrakenFuturesLogKinds_EveryDocumentedTypeIsClassifiedOnPurpose(t *testing.T) {
	if len(krakenFuturesLogKinds) != len(kfDocumentedLogInfos) {
		t.Errorf("the table has %d types, the documentation lists %d", len(krakenFuturesLogKinds), len(kfDocumentedLogInfos))
	}
	for _, info := range kfDocumentedLogInfos {
		if _, ok := krakenFuturesLogKinds[info]; !ok {
			t.Errorf("%q is documented and has no entry", info)
		}
	}

	group := func(kind krakenFuturesLogKind) []string {
		var out []string
		for info, k := range krakenFuturesLogKinds {
			if k == kind {
				out = append(out, info)
			}
		}
		sort.Strings(out)
		return out
	}
	// These three lists are the judgement call, spelled out where a change to
	// one is seen in review.
	wantCrossing := []string{"admin transfer", "cross-exchange transfer", "cross-exchange transfer failed", "deposit", "referral", "revenue share", "subaccount transfer", "withdrawal"}
	wantInternal := []string{"conversion", "conversion credit", "tax conversion", "transfer"}
	wantUnclassified := []string{"external custody delegation", "external custody unbind", "external custody undelegation", "legacy", "loan transfer", "position transfer"}
	for name, pair := range map[string][2][]string{
		"crossing":     {group(krakenFuturesLogCrossing), wantCrossing},
		"internal":     {group(krakenFuturesLogInternal), wantInternal},
		"unclassified": {group(krakenFuturesLogUnclassified), wantUnclassified},
	} {
		if strings.Join(pair[0], "|") != strings.Join(pair[1], "|") {
			t.Errorf("%s types = %v, want %v", name, pair[0], pair[1])
		}
	}

	for _, info := range []string{"funding rate change", "futures trade", "spot fee credit", "fee credit", "interest payment"} {
		if krakenFuturesLogKindOf(info) != krakenFuturesLogPerformance {
			t.Errorf("%q must be performance", info)
		}
	}
	if krakenFuturesLogKindOf("a type nobody has heard of") != krakenFuturesLogUnclassified {
		t.Error("an unknown type must be unclassified, not booked")
	}
}

type kfLogRow struct {
	id       int64
	at       time.Time
	info     string
	asset    string
	old, new float64
	funding  *float64
	contract string
}

func kfPtr(v float64) *float64 { return &v }

func (r kfLogRow) entry() map[string]any {
	m := map[string]any{
		"id":                      r.id,
		"booking_uid":             "booking-" + strconv.FormatInt(r.id, 10),
		"date":                    r.at.Format("2006-01-02T15:04:05.000Z"),
		"info":                    r.info,
		"asset":                   r.asset,
		"collateral":              r.asset,
		"margin_account":          "flex",
		"old_balance":             r.old,
		"new_balance":             r.new,
		"fee":                     0.0,
		"realized_pnl":            0.0,
		"funding_rate":            nil,
		"execution":               "",
		"trade_price":             0.0,
		"mark_price":              0.0,
		"liquidation_fee":         nil,
		"new_average_entry_price": nil,
		"old_average_entry_price": nil,
	}
	if r.funding != nil {
		m["realized_funding"] = *r.funding
	}
	if r.contract != "" {
		m["contract"] = r.contract
	}
	return m
}

func kfLogPage(t *testing.T, rows []kfLogRow) string {
	logs := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		logs = append(logs, r.entry())
	}
	return kfJSON(t, map[string]any{"accountUid": "synthetic", "logs": logs})
}

// kfLogServer answers the way the venue's contract reads: rows from the asked
// id on, oldest first, at most count of them. It deliberately ignores `since`
// when ignoreSince is set, the way a venue that disregards a parameter would.
func kfLogServer(t *testing.T, all []kfLogRow, ignoreSince bool) http.HandlerFunc {
	sorted := append([]kfLogRow(nil), all...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].id < sorted[j].id })
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		count, _ := strconv.Atoi(q.Get("count"))
		from, _ := strconv.ParseInt(q.Get("from"), 10, 64)
		since, _ := strconv.ParseInt(q.Get("since"), 10, 64)
		var out []kfLogRow
		for _, row := range sorted {
			if row.id < from || (!ignoreSince && since > 0 && row.at.UnixMilli() < since) {
				continue
			}
			if info := q.Get("info"); info != "" && row.info != info {
				continue
			}
			out = append(out, row)
			if len(out) == count {
				break
			}
		}
		_, _ = w.Write([]byte(kfLogPage(t, out)))
	}
}

func kfLogRows(at time.Time, rows ...kfLogRow) []kfLogRow {
	for i := range rows {
		if rows[i].id == 0 {
			rows[i].id = int64(i + 1)
		}
		if rows[i].at.IsZero() {
			rows[i].at = at.Add(time.Duration(i+1) * time.Minute)
		}
	}
	return rows
}

func TestKrakenFuturesGetCashflows_BooksOnlyWhatCrossesThePerimeter(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "deposit", asset: "usd", old: 0, new: 1000},
		kfLogRow{info: "withdrawal", asset: "xbt", old: 0.5, new: 0}, // out: 0.5 XBT at 60000
		kfLogRow{info: "cross-exchange transfer", asset: "eur", old: 0, new: 200},
		kfLogRow{info: "subaccount transfer", asset: "usdt", old: 100, new: 50},
		kfLogRow{info: "referral", asset: "usd", old: 92, new: 95},
		kfLogRow{info: "revenue share", asset: "usd", old: 95, new: 99},
		// Inside the perimeter, none of these is a flow:
		kfLogRow{info: "transfer", asset: "usd", old: 0, new: 300},       // holding wallet to flex
		kfLogRow{info: "conversion", asset: "usd", old: 300, new: 100},   // a currency swap
		kfLogRow{info: "futures trade", asset: "usd", old: 100, new: 90}, // fees and PnL
		kfLogRow{info: "funding rate change", asset: "usd", old: 90, new: 92, funding: kfPtr(2)},
		kfLogRow{info: "fee credit", asset: "usd", old: 92, new: 93},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 6 {
		t.Fatalf("got %d flows, want 6: %+v", len(flows), flows)
	}

	want := []struct {
		amount   float64
		currency string
	}{
		{1000, "USD"},
		{-0.5 * 60000, "XBT"},
		{200 * 1.1, "EUR"},
		{-50, "USDT"},
		{3, "USD"},
		{4, "USD"},
	}
	for i, w := range want {
		assertNear(t, "flow "+strconv.Itoa(i), flows[i].Amount, w.amount)
		if flows[i].Currency != w.currency {
			t.Errorf("flow %d currency = %q, want %q", i, flows[i].Currency, w.currency)
		}
	}
	if !flows[0].Timestamp.Before(flows[1].Timestamp) {
		t.Error("flows are not oldest first")
	}
	if w := k.CapabilityWarnings(); len(w) != 0 {
		t.Fatalf("a clean read raised warnings: %v", w)
	}

	// Reads from the window start, oldest first, by id, and every type: one
	// nobody classified yet has to be seen to be reported.
	q := f.queriesOn(kfLogPath)[0]
	if q.Get("sort") != "asc" || q.Get("since") != strconv.FormatInt(kfDay(0).UnixMilli(), 10) || q.Has("info") {
		t.Errorf("first request = %v", q)
	}
}

func TestKrakenFuturesGetCashflows_StablesNeedNoTickers(t *testing.T) {
	rows := kfLogRows(kfDay(0), kfLogRow{info: "deposit", asset: "usdc", old: 0, new: 25})
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfLogServer(t, rows, false)})
	flows, err := f.connector().GetCashflows(context.Background(), kfDay(0))
	if err != nil || len(flows) != 1 {
		t.Fatalf("flows=%d err=%v", len(flows), err)
	}
	if f.hits(kfTickersPath) != 0 {
		t.Fatal("a stablecoin deposit fetched the ticker board")
	}
}

// A transfer in a coin with no price is left out WITH a warning, never valued
// at zero silently: a missed deposit books as fabricated performance.
func TestKrakenFuturesGetCashflows_UnpricedAssetIsLeftOutWithAWarning(t *testing.T) {
	var withOdd atomic.Bool
	withOdd.Store(true)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath: func(w http.ResponseWriter, r *http.Request) {
			rows := kfLogRows(kfDay(0),
				kfLogRow{info: "deposit", asset: "usd", old: 0, new: 10},
				kfLogRow{info: "deposit", asset: "xyzcoin", old: 0, new: 5},
			)
			if !withOdd.Load() {
				rows = rows[:1]
			}
			kfLogServer(t, rows, false)(w, r)
		},
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Currency != "USD" {
		t.Fatalf("flows = %+v, want only the USD deposit", flows)
	}
	warnings := k.CapabilityWarnings()
	if len(warnings) != 1 || warnings[0] != "kraken_futures_cashflow_unpriced:XYZCOIN" {
		t.Fatalf("warnings = %v, want the unpriced marker", warnings)
	}

	// The next read replaces the markers: a gap that closed stops being reported.
	withOdd.Store(false)
	if _, err := k.GetCashflows(context.Background(), kfDay(0)); err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if w := k.CapabilityWarnings(); len(w) != 0 {
		t.Fatalf("a stale warning survived the next read: %v", w)
	}
}

func TestKrakenFuturesGetCashflows_PriceOutageKeepsStablesAndWarnsOnTheRest(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "deposit", asset: "usd", old: 0, new: 10},
		kfLogRow{info: "withdrawal", asset: "xbt", old: 1, new: 0.9},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", http.StatusForbidden) },
	})
	k := f.connector()
	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Currency != "USD" {
		t.Fatalf("flows = %+v, want the stable deposit only", flows)
	}
	if w := k.CapabilityWarnings(); len(w) != 1 || w[0] != "kraken_futures_cashflow_unpriced:XBT" {
		t.Fatalf("warnings = %v", w)
	}
}

func TestKrakenFuturesGetCashflows_UnclassifiedEntriesBookNothingAndWarn(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "position transfer", asset: "pf_xbtusd", old: 0, new: 1},
		kfLogRow{info: "Brand New Type!", asset: "usd", old: 0, new: 40},
		kfLogRow{info: "deposit", asset: "usd", old: 0, new: 7},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfLogServer(t, rows, false)})
	k := f.connector()
	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 7 {
		t.Fatalf("flows = %+v, want only the deposit", flows)
	}
	want := []string{"kraken_futures_log_unclassified:brand_new_type", "kraken_futures_log_unclassified:position_transfer"}
	if got := k.CapabilityWarnings(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("warnings = %v, want %v", got, want)
	}
}

// Paged by id: several rows can share a millisecond, and a boundary inside
// them loses or repeats some when paging by time.
func TestKrakenFuturesGetCashflows_PagesByIDUntilAShortPage(t *testing.T) {
	same := kfDay(0).Add(time.Hour)
	var rows []kfLogRow
	for i := int64(1); i <= 5; i++ {
		rows = append(rows, kfLogRow{id: i, at: same, info: "deposit", asset: "usd", old: 0, new: float64(i)})
	}
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfLogServer(t, rows, false)})
	k := f.connector()
	k.historyPageSize = 2

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 5 {
		t.Fatalf("got %d flows, want all 5 rows sharing one millisecond", len(flows))
	}
	var sum float64
	for _, fl := range flows {
		sum += fl.Amount
	}
	assertNear(t, "sum", sum, 15)

	qs := f.queriesOn(kfLogPath)
	var froms []string
	for _, q := range qs {
		froms = append(froms, q.Get("from"))
	}
	if strings.Join(froms, ",") != ",3,5" {
		t.Fatalf("paging params = %q, want first page, then from=3, then from=5", froms)
	}
}

func TestKrakenFuturesGetCashflows_PageCapIsAnErrorNotATruncation(t *testing.T) {
	var served int32
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath: func(w http.ResponseWriter, r *http.Request) {
			n := int64(atomic.AddInt32(&served, 1))
			rows := []kfLogRow{
				{id: 2*n - 1, at: kfDay(0).Add(time.Hour), info: "futures trade", asset: "usd", old: 1, new: 1},
				{id: 2 * n, at: kfDay(0).Add(time.Hour), info: "futures trade", asset: "usd", old: 1, new: 1},
			}
			_, _ = w.Write([]byte(kfLogPage(t, rows)))
		},
	})
	k := f.connector()
	k.historyPageSize = 2

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err == nil {
		t.Fatalf("the cap was reached and %d flows came back as if complete", len(flows))
	}
	if !strings.Contains(err.Error(), strconv.Itoa(krakenFuturesMaxHistoryPages)+" pages") {
		t.Fatalf("the error should name the cap: %v", err)
	}
	if got := atomic.LoadInt32(&served); int(got) != krakenFuturesMaxHistoryPages {
		t.Fatalf("%d requests, want exactly the cap of %d", got, krakenFuturesMaxHistoryPages)
	}
}

func TestKrakenFuturesGetCashflows_PagingThatDoesNotMoveIsAnError(t *testing.T) {
	rows := []kfLogRow{
		{id: 7, at: kfDay(0).Add(time.Hour), info: "deposit", asset: "usd", old: 0, new: 1},
		{id: 7, at: kfDay(0).Add(time.Hour), info: "deposit", asset: "usd", old: 0, new: 1},
	}
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath: func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(kfLogPage(t, rows))) },
	})
	k := f.connector()
	k.historyPageSize = 2
	if _, err := k.GetCashflows(context.Background(), kfDay(0)); err == nil {
		t.Fatal("a full page that repeats its own ids must not loop or end quietly")
	}
}

// A venue that disregards `since` must not hand a daily sync the account's
// whole history to book as today's flows.
func TestKrakenFuturesGetCashflows_DropsRowsBeforeTheWindow(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{id: 1, at: kfDay(-30), info: "deposit", asset: "usd", old: 0, new: 99999},
		kfLogRow{id: 2, at: kfDay(0).Add(time.Hour), info: "deposit", asset: "usd", old: 0, new: 5},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfLogServer(t, rows, true)})
	flows, err := f.connector().GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 5 {
		t.Fatalf("flows = %+v, want only the deposit inside the window", flows)
	}
}

func TestKrakenFuturesGetCashflows_RefusesWhatItCannotRead(t *testing.T) {
	cases := map[string]string{
		"a deposit with no balances": `{"accountUid":"s","logs":[{"id":1,"date":"2025-03-10T01:00:00.000Z","info":"deposit","asset":"usd"}]}`,
		"a deposit with no asset":    `{"accountUid":"s","logs":[{"id":1,"date":"2025-03-10T01:00:00.000Z","info":"deposit","old_balance":0,"new_balance":1}]}`,
		"a row with no id":           `{"accountUid":"s","logs":[{"date":"2025-03-10T01:00:00.000Z","info":"deposit","asset":"usd","old_balance":0,"new_balance":1}]}`,
		"a row with no date":         `{"accountUid":"s","logs":[{"id":1,"info":"deposit","asset":"usd","old_balance":0,"new_balance":1}]}`,
		"not an object":              `[]`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfBody(body)})
			if flows, err := f.connector().GetCashflows(context.Background(), kfDay(0)); err == nil {
				t.Fatalf("an unreadable log produced %d flows", len(flows))
			}
		})
	}
}

func TestKrakenFuturesGetFundingFees_RefusesAFundingRowWithNoAsset(t *testing.T) {
	body := `{"accountUid":"s","logs":[{"id":1,"date":"2025-03-10T01:00:00.000Z","info":"funding rate change","realized_funding":0.5,"old_balance":1,"new_balance":1.5}]}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfBody(body)})
	if fees, err := f.connector().GetFundingFees(context.Background(), nil, kfDay(0)); err == nil {
		t.Fatalf("funding in an unnamed asset produced %d rows", len(fees))
	}
}

func TestKrakenFuturesGetCashflows_AFailedCallSurfaces(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfBody(`{"result":"error","error":"apiLimitExceeded"}`)})
	_, err := f.connector().GetCashflows(context.Background(), kfDay(0))
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("a throttle must stay transient through the wrapping: %v", err)
	}
}

// --- funding -------------------------------------------------------------

func TestKrakenFuturesGetFundingFees_SignedAsContractAndPricedInDollars(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		// Received 0.0001 BCH (no index price on the board: the mark is used).
		kfLogRow{info: "funding rate change", asset: "bch", old: 1, new: 1.0001, funding: kfPtr(0.0001)},
		// Paid 2.5 USD.
		kfLogRow{info: "funding rate change", asset: "usd", old: 100, new: 97.5, funding: kfPtr(-2.5)},
		// No realized_funding: the wallet's change stands for it.
		kfLogRow{info: "funding rate change", asset: "xbt", old: 0.2, new: 0.19999, contract: "pf_xbtusd"},
		// A trade's own entries carry realized_funding too; they are not funding
		// rows, and counting them would count that funding twice.
		kfLogRow{info: "futures trade", asset: "usd", old: 97.5, new: 90, funding: kfPtr(-0.3)},
		kfLogRow{info: "futures trade", asset: "pf_xbtusd", old: 0, new: 1, funding: kfPtr(-0.3)},
		kfLogRow{info: "deposit", asset: "usd", old: 90, new: 190},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()

	fees, err := k.GetFundingFees(context.Background(), []string{"ignored"}, kfDay(0))
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	if got := f.queriesOn(kfLogPath)[0].Get("info"); got != "funding rate change" {
		t.Errorf("funding read asked for info=%q, want only funding rate change", got)
	}
	if len(fees) != 3 {
		t.Fatalf("got %d funding rows, want 3: %+v", len(fees), fees)
	}
	assertNear(t, "received coin", fees[0].Amount, 0.0001*250)
	assertNear(t, "paid dollars", fees[1].Amount, -2.5)
	assertNear(t, "wallet change fallback", fees[2].Amount, (0.19999-0.2)*60000)
	if fees[2].Symbol != "PF_XBTUSD" {
		t.Errorf("symbol = %q, want the contract the row names", fees[2].Symbol)
	}
	if fees[0].Timestamp.IsZero() || !fees[0].Timestamp.Before(fees[1].Timestamp) {
		t.Error("funding is not stamped oldest first")
	}
}

func TestKrakenFuturesGetFundingFees_UnpricedFundingWarnsAndNoFundingIsEmpty(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "funding rate change", asset: "xyzcoin", old: 1, new: 1.1, funding: kfPtr(0.1)},
		kfLogRow{info: "funding rate change", asset: "usd", old: 1, new: 1, funding: kfPtr(0)},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()
	fees, err := k.GetFundingFees(context.Background(), nil, kfDay(0))
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	if len(fees) != 0 {
		t.Fatalf("fees = %+v, want none (one unpriced, one zero)", fees)
	}
	if w := k.CapabilityWarnings(); len(w) != 1 || w[0] != "kraken_futures_funding_unpriced:XYZCOIN" {
		t.Fatalf("warnings = %v", w)
	}
}

// The two lists are independent: a cashflow read must not erase a gap the
// funding read found, nor the reverse.
func TestKrakenFuturesCapabilityWarnings_KeepBothReadsMarkers(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "deposit", asset: "xyzcoin", old: 0, new: 1},
		kfLogRow{info: "funding rate change", asset: "abccoin", old: 0, new: 1, funding: kfPtr(1)},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()
	if _, err := k.GetFundingFees(context.Background(), nil, kfDay(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := k.GetCashflows(context.Background(), kfDay(0)); err != nil {
		t.Fatal(err)
	}
	got := k.CapabilityWarnings()
	sort.Strings(got)
	want := []string{"kraken_futures_cashflow_unpriced:XYZCOIN", "kraken_futures_funding_unpriced:ABCCOIN"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("warnings = %v, want %v", got, want)
	}
}

// A trade writes a second row whose balances are a position's size and whose
// asset is the contract. It is not cash and is priced as nothing: read as cash
// it would be a quantity of contracts valued in dollars, or an unpriced asset.
func TestKrakenFuturesAccountLog_PositionLegsAreNotCash(t *testing.T) {
	rows := kfLogRows(kfDay(0),
		kfLogRow{info: "funding rate change", asset: "usd", contract: "pf_xbtusd", old: 10, new: 9, funding: kfPtr(-1)},
		kfLogRow{info: "funding rate change", asset: "pf_xbtusd", contract: "pf_xbtusd", old: 0.5, new: 0.5, funding: kfPtr(-1)},
		kfLogRow{info: "deposit", asset: "pf_xbtusd", contract: "pf_xbtusd", old: 0, new: 5},
		kfLogRow{info: "deposit", asset: "usd", old: 0, new: 20},
	)
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfLogPath:     kfLogServer(t, rows, false),
		kfTickersPath: kfBody(kfTickers),
	})
	k := f.connector()

	fees, err := k.GetFundingFees(context.Background(), nil, kfDay(0))
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	if len(fees) != 1 || fees[0].Amount != -1 || fees[0].Symbol != "PF_XBTUSD" {
		t.Fatalf("fees = %+v, want the cash leg only", fees)
	}

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 20 {
		t.Fatalf("flows = %+v, want the dollar deposit only", flows)
	}
	if w := k.CapabilityWarnings(); len(w) != 0 {
		t.Fatalf("a position leg raised a warning: %v", w)
	}
}

// Real payloads mix the two spellings of a number: the log's id is an integer
// in one place and the executions' len a string in another. Both are read.
func TestKrakenFuturesAccountLog_ReadsFiguresSpelledAsStrings(t *testing.T) {
	body := `{"accountUid":"s","logs":[` +
		`{"id":"7","date":"2025-03-10T01:00:00.000Z","info":"deposit","asset":"usd","old_balance":"0","new_balance":"12.5","realized_funding":null},` +
		`{"id":8,"date":"2025-03-10T02:00:00Z","info":"funding rate change","asset":"usd","contract":"pf_xbtusd","old_balance":12.5,"new_balance":"12.3","realized_funding":"-0.2"}]}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfLogPath: kfBody(body)})
	k := f.connector()

	flows, err := k.GetCashflows(context.Background(), kfDay(0))
	if err != nil || len(flows) != 1 || flows[0].Amount != 12.5 {
		t.Fatalf("flows=%+v err=%v", flows, err)
	}
	fees, err := k.GetFundingFees(context.Background(), nil, kfDay(0))
	if err != nil || len(fees) != 1 || fees[0].Amount != -0.2 {
		t.Fatalf("fees=%+v err=%v", fees, err)
	}
}
