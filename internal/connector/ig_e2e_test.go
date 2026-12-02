package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// igFakeServer stands in for IG's REST API: it holds a ledger, paginates it the
// way IG does, and can be told to expire the session or rate-limit. Driving the
// real connector against it exercises session handling, pagination, parsing and
// classification together, which is where the failures that unit tests miss
// actually live.
type igFakeServer struct {
	t       *testing.T
	ledger  []map[string]any
	balance map[string]any

	// omitTotalPages reproduces an upstream that paginates without reporting a
	// page count.
	omitTotalPages bool
	// expireAfter rejects session tokens once this many authed calls have been
	// served, forcing a re-login mid-sequence.
	expireAfter int32
	// rejectGenBelow rejects every token issued by a login older than this
	// generation, so all concurrent holders of the old pair are refused at once.
	rejectGenBelow int

	// positionsJSON, activities and bars feed the endpoints the history
	// reconstruction reads; positionsJSON replaces the default open position.
	positionsJSON string
	activities    []map[string]any
	// activityPaged serves the activities one per page, each page linking to
	// the next the way IG does: a date with a zone offset, its "+" unescaped.
	// activityLinkOffset is how the link writes that "+".
	activityPaged      bool
	activityLinkOffset string
	// activityThrottle refuses that many activity requests on the key's
	// per-minute allowance before serving again.
	activityThrottle atomic.Int32
	// activityThrottleAccount refuses on the account's allowance instead.
	activityThrottleAccount bool
	bars                    map[string][]map[string]any
	priceHits               atomic.Int32

	logins     atomic.Int32
	authedReqs atomic.Int32
	pageHits   atomic.Int32
	sessionGen atomic.Int32
}

func (f *igFakeServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", igContentType)

		if r.URL.Path == "/session" {
			gen := f.sessionGen.Add(1)
			f.logins.Add(1)
			f.authedReqs.Store(0)
			fmt.Fprintf(w, `{"accountId":"DEFAULT1","clientId":"C1","oauthToken":{"access_token":"tok-%d","token_type":"Bearer","expires_in":"60"}}`, gen)
			return
		}

		if r.Header.Get("Authorization") == "" || r.Header.Get("IG-ACCOUNT-ID") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"errorCode":"error.security.client-token-missing"}`)
			return
		}

		if n := f.authedReqs.Add(1); f.expireAfter > 0 && n > f.expireAfter {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"errorCode":"error.security.oauth-token-invalid"}`)
			return
		}

		if f.rejectGenBelow > 0 {
			var gen int
			_, _ = fmt.Sscanf(r.Header.Get("Authorization"), "Bearer tok-%d", &gen)
			if gen < f.rejectGenBelow {
				w.WriteHeader(http.StatusUnauthorized)
				fmt.Fprint(w, `{"errorCode":"error.security.oauth-token-invalid"}`)
				return
			}
		}

		switch r.URL.Path {
		case "/accounts":
			resp := map[string]any{"accounts": []any{
				map[string]any{"accountId": "OTHER", "accountType": "PHYSICAL", "currency": "GBP",
					"balance": map[string]any{"balance": 1, "profitLoss": 0, "available": 1}},
				f.balance,
			}}
			_ = json.NewEncoder(w).Encode(resp)

		case "/positions":
			if f.positionsJSON != "" {
				fmt.Fprint(w, f.positionsJSON)
				return
			}
			fmt.Fprint(w, `{"positions":[
				{"market":{"instrumentName":"EUR/USD","instrumentType":"CURRENCIES","bid":1.1050,"offer":1.1052},
				 "position":{"dealId":"D1","direction":"BUY","size":2,"level":1.1000,"contractSize":1}}
			]}`)

		case "/history/transactions":
			f.pageHits.Add(1)
			f.writeTransactionPage(w, r)

		case "/history/activity":
			if f.activityPaged {
				f.writeActivityPage(w, r)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"activities": f.activities, "metadata": map[string]any{"paging": map[string]any{"size": len(f.activities)}}})

		default:
			if epic, ok := strings.CutPrefix(r.URL.Path, "/prices/"); ok && f.bars != nil {
				f.priceHits.Add(1)
				if r.URL.Query().Get("resolution") != "DAY" {
					f.t.Errorf("price resolution = %q, want DAY", r.URL.Query().Get("resolution"))
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"prices": f.bars[epic], "metadata": map[string]any{"allowance": map[string]any{"remainingAllowance": 9000, "totalAllowance": 10000}}})
				return
			}
			f.t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func (f *igFakeServer) writeActivityPage(w http.ResponseWriter, r *http.Request) {
	if f.activityThrottle.Add(-1) >= 0 {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintf(w, `{"errorCode":"error.public-api.exceeded-%s-allowance"}`, map[bool]string{true: "account", false: "api-key"}[f.activityThrottleAccount])
		return
	}
	// IG refuses a bound that carries an offset, whatever the escaping.
	for _, bound := range []string{"from", "to"} {
		if v := r.URL.Query().Get(bound); len(v) != len("2006-01-02T15:04:05") {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprintf(w, `{"errorCode":"Unable to parse datetime=%s"}`, strings.ReplaceAll(v, "+", " "))
			return
		}
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	next := ""
	if page+1 < len(f.activities) {
		o := f.activityLinkOffset
		next = fmt.Sprintf("/history/activity?version=3&from=2031-07-16T00:00:00%s01:00&to=2031-07-20T00:00:00%s01:00&detailed=true&pageSize=1&page=%d", o, o, page+1)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"activities": f.activities[page : page+1],
		"metadata":   map[string]any{"paging": map[string]any{"size": 1, "next": next}},
	})
}

func (f *igFakeServer) writeTransactionPage(w http.ResponseWriter, r *http.Request) {
	size, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	if size <= 0 {
		size = 20
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("pageNumber"))
	if page <= 0 {
		page = 1
	}

	start := (page - 1) * size
	if start > len(f.ledger) {
		start = len(f.ledger)
	}
	end := start + size
	if end > len(f.ledger) {
		end = len(f.ledger)
	}

	totalPages := (len(f.ledger) + size - 1) / size
	body := map[string]any{"transactions": f.ledger[start:end]}
	if !f.omitTotalPages {
		body["metaData"] = map[string]any{
			"pageData": map[string]any{
				"pageNumber": page, "pageSize": size, "totalPages": totalPages,
			},
		}
	}
	_ = json.NewEncoder(w).Encode(body)
}

func igDeal(ref string, day int, size string, pnl string) map[string]any {
	return map[string]any{
		"transactionType": "DEAL",
		"cashTransaction": false,
		"reference":       ref,
		"instrumentName":  "EUR/USD",
		"size":            size,
		"openLevel":       "1.1000",
		"closeLevel":      "1.1050",
		"profitAndLoss":   pnl,
		"currency":        "EUR",
		"dateUtc":         fmt.Sprintf("2026-07-%02dT10:00:00", day),
	}
}

// igCash is a real capital transfer. Shaped like the live article: IG reports
// cashTransaction=false even for a bank transfer, writes size="-", and names
// the line after the transfer — which is what marks a WITH as a withdrawal
// rather than a charge.
func igCash(kind string, day int, pnl string) map[string]any {
	return map[string]any{
		"transactionType": kind,
		"cashTransaction": false,
		"reference":       kind + strconv.Itoa(day),
		"instrumentName":  "Virement bancaire",
		"size":            "-",
		"openLevel":       "-",
		"closeLevel":      "0",
		"profitAndLoss":   pnl,
		"currency":        "EUR",
		"dateUtc":         fmt.Sprintf("2026-07-%02dT09:00:00", day),
	}
}

// igCharge is a cost line. The live probe found IG books these under the
// withdrawal code WITH, indistinguishable from a real transfer on every field
// except the description — hence the fee wording here.
func igCharge(code string, day int, pnl string) map[string]any {
	return map[string]any{
		"transactionType": code,
		"cashTransaction": false,
		"reference":       code + "c" + strconv.Itoa(day),
		"instrumentName":  "Charge administrative journalière",
		"size":            "-",
		"openLevel":       "-",
		"closeLevel":      "0",
		"profitAndLoss":   pnl,
		"currency":        "EUR",
		"dateUtc":         fmt.Sprintf("2026-07-%02dT11:00:00", day),
	}
}

func newIGFake(t *testing.T, f *igFakeServer) *IG {
	t.Helper()
	f.t = t
	if f.balance == nil {
		f.balance = map[string]any{"accountId": "ACC1", "accountType": "CFD", "currency": "EUR",
			"balance": map[string]any{"balance": 10000.0, "profitLoss": 100.0, "available": 9000.0}}
	}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)

	ig := NewIG(&Credentials{APIKey: "key", APISecret: "pw", Passphrase: "user"}, true)
	ig.baseURL = srv.URL
	return ig
}

// A full daily-sync sequence against a realistic ledger: every call the
// scheduler makes, in order, on one connector instance.
func TestIGEndToEndDailySyncSequence(t *testing.T) {
	fake := &igFakeServer{ledger: []map[string]any{
		igCash("DEPO", 1, "E5000.00"),
		igDeal("D1", 2, "+2", "E150.00"),
		igDeal("D2", 3, "-1", "E-75.50"),
		igCash("DIVIDEND", 4, "E12.00"),
		igCash("WITH", 5, "E-1000.00"),
		igDeal("D3", 6, "+3", "E220.25"),
		igCash("CASHIN", 7, "E250.00"),
	}}
	ig := newIGFake(t, fake)
	ctx := context.Background()

	if err := ig.TestConnection(ctx); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}

	isPaper, err := ig.DetectIsPaper(ctx)
	if err != nil {
		t.Fatalf("DetectIsPaper: %v", err)
	}
	if !isPaper {
		t.Fatal("demo connector must report paper")
	}

	bal, err := ig.GetBalance(ctx)
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if bal.Equity != 10100 {
		t.Fatalf("Equity = %v, want 10100 (balance + profitLoss)", bal.Equity)
	}
	if bal.Currency != "EUR" {
		t.Fatalf("Currency = %q, want EUR", bal.Currency)
	}

	positions, err := ig.GetPositions(ctx)
	if err != nil {
		t.Fatalf("GetPositions: %v", err)
	}
	if len(positions) != 1 || positions[0].Side != "long" {
		t.Fatalf("positions = %+v, want one long", positions)
	}

	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 7, 8, 0, 0, 0, 0, time.UTC)

	trades, err := ig.GetTrades(ctx, start, end)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 3 {
		t.Fatalf("got %d trades, want 3 (cash lines excluded): %+v", len(trades), trades)
	}
	var realized float64
	for _, tr := range trades {
		realized += tr.RealizedPnL
	}
	if diff := realized - 294.75; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("realized P&L = %v, want 294.75", realized)
	}

	flows, err := ig.GetCashflows(ctx, start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 3 {
		t.Fatalf("got %d cashflows, want 3 (DEPO/WITH/CASHIN; dividend excluded): %+v", len(flows), flows)
	}
	var net float64
	for _, cf := range flows {
		net += cf.Amount
	}
	if diff := net - 4250; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("net capital = %v, want 4250 (5000 - 1000 + 250)", net)
	}

	// The dividend is P&L, not capital: it must not have leaked into the flows.
	for _, cf := range flows {
		if cf.Amount == 12 {
			t.Fatal("dividend booked as a deposit — phantom capital inflow")
		}
	}

	if got := fake.logins.Load(); got != 1 {
		t.Fatalf("logins = %d, want 1 across the whole sequence", got)
	}
}

// A ledger larger than one page must come back whole. Silent truncation here
// drops deposits, and a missing deposit reads as return: the exact failure that
// craters TWR.
func TestIGEndToEndPaginatesWholeLedger(t *testing.T) {
	var ledger []map[string]any
	for n := range igTransactionPageSize + 37 {
		ledger = append(ledger, igDeal(fmt.Sprintf("D%d", n), 1+(n%28), "+1", "E1.00"))
	}
	ledger = append(ledger, igCash("DEPO", 28, "E9999.00"))

	fake := &igFakeServer{ledger: ledger}
	ig := newIGFake(t, fake)

	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	trades, err := ig.GetTrades(context.Background(), start, start.AddDate(0, 1, 0))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != igTransactionPageSize+37 {
		t.Fatalf("got %d trades, want %d — ledger truncated", len(trades), igTransactionPageSize+37)
	}

	flows, err := ig.GetCashflows(context.Background(), start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 9999 {
		t.Fatalf("deposit on the last page was lost: %+v", flows)
	}
}

// Same ledger, but the upstream reports no page count. The walk must not stop
// at the first page just because the count is absent.
func TestIGEndToEndPaginatesWithoutTotalPages(t *testing.T) {
	var ledger []map[string]any
	for n := range igTransactionPageSize + 15 {
		ledger = append(ledger, igDeal(fmt.Sprintf("D%d", n), 1+(n%28), "+1", "E1.00"))
	}
	ledger = append(ledger, igCash("DEPO", 28, "E4242.00"))

	fake := &igFakeServer{ledger: ledger, omitTotalPages: true}
	ig := newIGFake(t, fake)

	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	flows, err := ig.GetCashflows(context.Background(), start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 4242 {
		t.Fatalf("deposit beyond page 1 lost when totalPages is absent: %+v", flows)
	}
}

// The from/to params carry no zone designator. An upstream reading them as
// account-local hands back lines from outside the window, and a deposit that
// leaks in was already booked by an earlier sync — counting it twice is the
// phantom capital inflow that craters TWR.
func TestIGEndToEndDropsLinesOutsideWindow(t *testing.T) {
	fake := &igFakeServer{ledger: []map[string]any{
		igCash("DEPO", 1, "E5000.00"),   // before the window
		igDeal("D0", 2, "+1", "E10.00"), // before the window
		igCash("DEPO", 10, "E750.00"),
		igDeal("D1", 11, "+2", "E99.00"),
		igCash("DEPO", 25, "E123.00"), // after the window
		igDeal("D2", 26, "+1", "E5.00"),
	}}
	ig := newIGFake(t, fake)
	ctx := context.Background()

	start := time.Date(2026, 7, 9, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 7, 20, 0, 0, 0, 0, time.UTC)

	trades, err := ig.GetTrades(ctx, start, end)
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 || trades[0].ID != "D1" {
		t.Fatalf("trades = %+v, want only D1 (out-of-window lines dropped)", trades)
	}

	flows, err := ig.GetCashflows(ctx, start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	// GetCashflows has no upper bound, so the later deposit legitimately counts;
	// only the one predating `since` must be dropped.
	if len(flows) != 2 {
		t.Fatalf("got %d cashflows, want 2 (pre-window deposit dropped): %+v", len(flows), flows)
	}
	for _, cf := range flows {
		if cf.Amount == 5000 {
			t.Fatal("deposit from before the window was re-booked — double-counted capital")
		}
	}
}

// IG books overnight funding, commission and interest as their own ledger rows
// rather than netting them into a deal's P&L. They are neither capital nor
// trades, so both parsed views skip them — without the funding fetcher the
// charge vanishes: equity falls and nothing records why.
func TestIGEndToEndFundingAndCostsAreReported(t *testing.T) {
	fake := &igFakeServer{ledger: []map[string]any{
		igCash("DEPO", 1, "E5000.00"),
		igDeal("D1", 2, "+2", "E150.00"),
		igCash("WITH", 3, "E-1000.00"),
		// Cost and income lines. The codes are deliberately not all ones the
		// connector knows: classification is by exclusion, so an unanticipated
		// fee code must still be counted rather than silently dropped.
		igCharge("INTEREST", 4, "E-3.20"),
		igCharge("DIVIDEND", 5, "E12.00"),
		igCharge("CHART", 6, "E-30.00"),
		igCharge("SOME_NEW_FEE_CODE", 7, "E-1.50"),
	}}
	ig := newIGFake(t, fake)
	ctx := context.Background()
	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

	fees, err := ig.GetFundingFees(ctx, nil, start)
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	if len(fees) != 4 {
		t.Fatalf("got %d cost lines, want 4 (capital and deals excluded, unknown codes kept): %+v", len(fees), fees)
	}

	var total float64
	for _, f := range fees {
		total += f.Amount
	}
	// -3.20 + 12.00 - 30.00 - 1.50, signed as IG reports them.
	if diff := total - -22.70; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("net cost = %v, want -22.70", total)
	}

	// The same rows must not leak into capital, which would corrupt TWR.
	flows, err := ig.GetCashflows(ctx, start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 2 {
		t.Fatalf("got %d cashflows, want 2 (only DEPO and WITH are capital): %+v", len(flows), flows)
	}
	for _, cf := range flows {
		if cf.Amount == -30 || cf.Amount == 12 {
			t.Fatalf("a cost line was booked as capital: %+v", cf)
		}
	}

	// Nor into trades.
	trades, err := ig.GetTrades(ctx, start, start.AddDate(0, 0, 10))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("got %d trades, want 1: %+v", len(trades), trades)
	}
}

// The live-demo probe found IG books funding and commission under the WITH
// code — the withdrawal code — with cashTransaction=false. Classifying by code
// alone read them as capital withdrawals, which is TWR-neutral and hid the
// cost, overstating performance. They must land as funding fees, never as
// cashflows.
func TestIGEndToEndChargesUnderWithdrawalCodeAreCostsNotCapital(t *testing.T) {
	fake := &igFakeServer{ledger: []map[string]any{
		igCash("DEPO", 1, "E5000.00"),  // real capital in (cashTransaction=true)
		igCharge("WITH", 2, "E-3.91"),  // daily interest, booked as WITH
		igCharge("WITH", 3, "E-11.83"), // commission, booked as WITH
		igCash("WITH", 4, "E-1000.00"), // real withdrawal (cashTransaction=true)
	}}
	ig := newIGFake(t, fake)
	ctx := context.Background()
	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

	flows, err := ig.GetCashflows(ctx, start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 2 {
		t.Fatalf("got %d cashflows, want 2 (WITH charges must not count as withdrawals): %+v", len(flows), flows)
	}
	var capital float64
	for _, f := range flows {
		capital += f.Amount
	}
	if diff := capital - 4000.0; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("net capital = %v, want 4000 (5000 in − 1000 out, charges excluded)", capital)
	}

	fees, err := ig.GetFundingFees(ctx, nil, start)
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	if len(fees) != 2 {
		t.Fatalf("got %d funding fees, want 2 (the two WITH charges): %+v", len(fees), fees)
	}
	var cost float64
	for _, f := range fees {
		cost += f.Amount
	}
	if diff := cost - -15.74; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("net charge = %v, want -15.74 (−3.91 − 11.83)", cost)
	}
}

// IG's 6h token life is a floor: a login elsewhere kills the pair early. A
// mid-sequence expiry must re-authenticate and complete, not fail the sync.
func TestIGEndToEndSurvivesSessionExpiryMidSequence(t *testing.T) {
	fake := &igFakeServer{
		expireAfter: 2,
		ledger: []map[string]any{
			igCash("DEPO", 1, "E1000.00"),
			igDeal("D1", 2, "+1", "E10.00"),
		},
	}
	ig := newIGFake(t, fake)
	ctx := context.Background()

	if _, err := ig.GetBalance(ctx); err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	if _, err := ig.GetPositions(ctx); err != nil {
		t.Fatalf("GetPositions after expiry: %v", err)
	}
	trades, err := ig.GetTrades(ctx, time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 7, 8, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("GetTrades after expiry: %v", err)
	}
	if len(trades) != 1 {
		t.Fatalf("got %d trades after re-auth, want 1", len(trades))
	}
	if got := fake.logins.Load(); got < 2 {
		t.Fatalf("logins = %d, want at least 2 (re-auth happened)", got)
	}
}

// Concurrency and rejection together — the case each existing test covers only
// half of. Every caller holds the pair IG just killed; retiring the session
// blindly would let one caller wipe the pair another had just logged in for,
// sending that caller's single retry out with a dead token. It comes back as a
// bare 401, which connection create reads as bad credentials.
func TestIGEndToEndConcurrentReAuthDoesNotStampede(t *testing.T) {
	fake := &igFakeServer{
		rejectGenBelow: 2,
		ledger:         []map[string]any{igCash("DEPO", 1, "E1000.00")},
	}
	ig := newIGFake(t, fake)

	errs := make(chan error, 8)
	done := make(chan struct{})
	for range 6 {
		go func() {
			defer func() { done <- struct{}{} }()
			if _, err := ig.GetBalance(context.Background()); err != nil {
				errs <- err
			}
		}()
	}
	for range 6 {
		<-done
	}
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent caller saw a rejected session as a hard failure: %v", err)
	}

	// One login to open, one to replace the pair IG rejected. More means callers
	// are wiping each other's fresh sessions and burning IG's login allowance.
	if got := fake.logins.Load(); got != 2 {
		t.Fatalf("logins = %d, want 2 (initial + one shared re-auth)", got)
	}
}

// The scheduler drives balance, positions and history off one cached connector.
// A cold connection opens concurrently, and IG meters logins per account.
func TestIGEndToEndConcurrentColdStart(t *testing.T) {
	fake := &igFakeServer{ledger: []map[string]any{igCash("DEPO", 1, "E1000.00")}}
	ig := newIGFake(t, fake)

	errs := make(chan error, 12)
	done := make(chan struct{})
	for range 4 {
		go func() {
			defer func() { done <- struct{}{} }()
			ctx := context.Background()
			if _, err := ig.GetBalance(ctx); err != nil {
				errs <- err
			}
			if _, err := ig.GetPositions(ctx); err != nil {
				errs <- err
			}
			if _, err := ig.GetCashflows(ctx, time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)); err != nil {
				errs <- err
			}
		}()
	}
	for range 4 {
		<-done
	}
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent sync call failed: %v", err)
	}

	if got := fake.logins.Load(); got != 1 {
		t.Fatalf("logins = %d, want 1 — concurrent cold start must not stampede IG's login allowance", got)
	}
}

// IG links an activity page to the next with bounds that carry a zone offset,
// which its own endpoint refuses however the "+" is escaped. The history of an
// account with more than one page of activity failed on the second page.
func TestIGActivityPagingKeepsTheZoneOffset(t *testing.T) {
	activity := func(name, epic string) map[string]any {
		return map[string]any{"epic": epic, "details": map[string]any{"marketName": name}}
	}
	for name, offset := range map[string]string{"bare plus": "+", "space": " ", "escaped space": "%20", "escaped plus": "%2B"} {
		t.Run(name, func(t *testing.T) {
			fake := &igFakeServer{activityPaged: true, activityLinkOffset: offset, activities: []map[string]any{
				activity("Market A", "EPIC.A"), activity("Market B", "EPIC.B"), activity("Market C", "EPIC.C"),
			}}
			ig := newIGFake(t, fake)
			from := time.Date(2031, 7, 16, 0, 0, 0, 0, time.UTC)
			epics, err := ig.fetchActivityEpics(context.Background(), from, from.AddDate(0, 0, 4))
			if err != nil {
				t.Fatalf("fetchActivityEpics: %v", err)
			}
			for _, market := range []string{"Market A", "Market B", "Market C"} {
				if len(epics[market]) != 1 {
					t.Errorf("%s: epics = %v, want the one of its page", market, epics[market])
				}
			}
		})
	}
}

// A long activity history runs past the key's per-minute allowance: the page
// IG refuses is asked again once the allowance resets, and a key that stays
// refused fails the read.
func TestIGActivityPagingWaitsForTheKeyAllowance(t *testing.T) {
	defer func(d time.Duration) { igAllowanceWait = d }(igAllowanceWait)
	igAllowanceWait = time.Millisecond
	activity := map[string]any{"epic": "EPIC.A", "details": map[string]any{"marketName": "Market A"}}
	from := time.Date(2031, 7, 16, 0, 0, 0, 0, time.UTC)

	fake := &igFakeServer{activityPaged: true, activityLinkOffset: "+", activities: []map[string]any{activity}}
	fake.activityThrottle.Store(2)
	epics, err := newIGFake(t, fake).fetchActivityEpics(context.Background(), from, from.AddDate(0, 0, 4))
	if err != nil || len(epics["Market A"]) != 1 {
		t.Fatalf("after two refusals: %v, %v", epics, err)
	}

	account := &igFakeServer{activityPaged: true, activityLinkOffset: "+", activityThrottleAccount: true, activities: []map[string]any{activity}}
	account.activityThrottle.Store(1)
	if epics, err := newIGFake(t, account).fetchActivityEpics(context.Background(), from, from.AddDate(0, 0, 4)); err != nil || len(epics["Market A"]) != 1 {
		t.Fatalf("after a refusal on the account allowance: %v, %v", epics, err)
	}

	stuck := &igFakeServer{activityPaged: true, activityLinkOffset: "+", activities: []map[string]any{activity}}
	stuck.activityThrottle.Store(100)
	if _, err := newIGFake(t, stuck).fetchActivityEpics(context.Background(), from, from.AddDate(0, 0, 4)); err == nil || !strings.Contains(err.Error(), "exceeded-api-key-allowance") {
		t.Fatalf("a key that stays refused = %v", err)
	}
}
