package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type wsTestMessage struct {
	ClientMsgID string                 `json:"clientMsgId"`
	PayloadType int                    `json:"payloadType"`
	Payload     map[string]interface{} `json:"payload"`
}

func TestCTraderGetAccounts_RefreshesTokenOnAccessTokenInvalid(t *testing.T) {
	var getAccountsCalls atomic.Int32
	var seenTokensMu sync.Mutex
	seenTokens := make([]string, 0, 2)

	wsServer := newCTraderWSServer(t, func(conn *websocket.Conn, msg wsTestMessage) {
		switch msg.PayloadType {
		case ctraderPayloadAppAuthReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAppAuthRes, map[string]any{})
		case ctraderPayloadGetAccountsReq:
			token, _ := msg.Payload["accessToken"].(string)
			seenTokensMu.Lock()
			seenTokens = append(seenTokens, token)
			seenTokensMu.Unlock()

			if getAccountsCalls.Add(1) == 1 {
				sendWSError(t, conn, msg.ClientMsgID, "CH_ACCESS_TOKEN_INVALID", "Access token expired")
				return
			}
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadGetAccountsRes, map[string]any{
				"ctidTraderAccount": []map[string]any{{
					"ctidTraderAccountId": 12345,
					"isLive":              true,
					"brokerName":          "TestBroker",
				}},
			})
		default:
			t.Fatalf("unexpected payloadType: %d", msg.PayloadType)
		}
	})
	defer wsServer.Close()

	var tokenCalls atomic.Int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			t.Fatalf("unexpected token path: %s", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected token method: %s", r.Method)
		}
		tokenCalls.Add(1)

		body, _ := io.ReadAll(r.Body)
		vals, err := url.ParseQuery(string(body))
		if err != nil {
			t.Fatalf("parse form: %v", err)
		}
		if got := vals.Get("refresh_token"); got != "refresh-token" {
			t.Fatalf("refresh token mismatch: %s", got)
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"new-token","expires_in":3600}`))
	}))
	defer tokenServer.Close()

	c := &CTrader{
		clientID:     "client-id",
		clientSecret: "client-secret",
		accessToken:  "old-token",
		refreshToken: "refresh-token",
		isLive:       true,
		wsLiveURL:    toWSURL(wsServer.URL),
		authURL:      tokenServer.URL,
		httpClient:   &http.Client{Timeout: 5 * time.Second},
	}

	accounts, err := c.getAccounts(context.Background())
	if err != nil {
		t.Fatalf("getAccounts returned error: %v", err)
	}
	if len(accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(accounts))
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("expected 1 token refresh call, got %d", tokenCalls.Load())
	}

	seenTokensMu.Lock()
	defer seenTokensMu.Unlock()
	if len(seenTokens) != 2 {
		t.Fatalf("expected 2 getAccounts calls, got %d", len(seenTokens))
	}
	if seenTokens[0] != "old-token" || seenTokens[1] != "new-token" {
		t.Fatalf("unexpected access tokens in requests: %+v", seenTokens)
	}
}

func TestCTraderAuthenticateAccount_RefreshesTokenOnAccessTokenInvalid(t *testing.T) {
	var accountAuthCalls atomic.Int32
	var seenTokensMu sync.Mutex
	seenTokens := make([]string, 0, 2)

	wsServer := newCTraderWSServer(t, func(conn *websocket.Conn, msg wsTestMessage) {
		switch msg.PayloadType {
		case ctraderPayloadAppAuthReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAppAuthRes, map[string]any{})
		case ctraderPayloadAccountAuthReq:
			token, _ := msg.Payload["accessToken"].(string)
			seenTokensMu.Lock()
			seenTokens = append(seenTokens, token)
			seenTokensMu.Unlock()

			if accountAuthCalls.Add(1) == 1 {
				sendWSError(t, conn, msg.ClientMsgID, "CH_ACCESS_TOKEN_INVALID", "Access token expired")
				return
			}
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAccountAuthRes, map[string]any{})
		case ctraderPayloadTraderReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadTraderRes, map[string]any{
				"trader": map[string]any{
					"ctidTraderAccountId": 12345,
					"balance":             1000000,
					"moneyDigits":         2,
				},
			})
		default:
			t.Fatalf("unexpected payloadType: %d", msg.PayloadType)
		}
	})
	defer wsServer.Close()

	var tokenCalls atomic.Int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"new-token","expires_in":3600}`))
	}))
	defer tokenServer.Close()

	c := &CTrader{
		clientID:     "client-id",
		clientSecret: "client-secret",
		accessToken:  "old-token",
		refreshToken: "refresh-token",
		isLive:       true,
		wsLiveURL:    toWSURL(wsServer.URL),
		authURL:      tokenServer.URL,
		httpClient:   &http.Client{Timeout: 5 * time.Second},
	}

	trader, err := c.getTraderInfo(context.Background(), 12345)
	if err != nil {
		t.Fatalf("getTraderInfo returned error: %v", err)
	}
	if trader == nil || trader.Balance != 1000000 {
		t.Fatalf("unexpected trader response: %+v", trader)
	}
	if tokenCalls.Load() != 1 {
		t.Fatalf("expected 1 token refresh call, got %d", tokenCalls.Load())
	}

	seenTokensMu.Lock()
	defer seenTokensMu.Unlock()
	if len(seenTokens) != 2 {
		t.Fatalf("expected 2 account auth calls, got %d", len(seenTokens))
	}
	if seenTokens[0] != "old-token" || seenTokens[1] != "new-token" {
		t.Fatalf("unexpected access tokens in account auth: %+v", seenTokens)
	}
}

func TestCTraderGetAccounts_TokenInvalidWithoutRefreshToken(t *testing.T) {
	wsServer := newCTraderWSServer(t, func(conn *websocket.Conn, msg wsTestMessage) {
		switch msg.PayloadType {
		case ctraderPayloadAppAuthReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAppAuthRes, map[string]any{})
		case ctraderPayloadGetAccountsReq:
			sendWSError(t, conn, msg.ClientMsgID, "CH_ACCESS_TOKEN_INVALID", "Access token expired")
		default:
			t.Fatalf("unexpected payloadType: %d", msg.PayloadType)
		}
	})
	defer wsServer.Close()

	c := &CTrader{
		clientID:     "client-id",
		clientSecret: "client-secret",
		accessToken:  "old-token",
		refreshToken: "",
		isLive:       true,
		wsLiveURL:    toWSURL(wsServer.URL),
		httpClient:   &http.Client{Timeout: 5 * time.Second},
	}

	_, err := c.getAccounts(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "CH_ACCESS_TOKEN_INVALID") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// GetCashflows must weekly-paginate: cTrader caps a single
// ProtoOACashFlowHistoryListReq to 7 days (INCORRECT_BOUNDARIES otherwise), so
// a single-shot request over a wider range silently returned nothing and the
// admin backfill tool was broken for its entire purpose.
func TestCTraderGetCashflows_PaginatesBeyondWeekLimit(t *testing.T) {
	now := time.Now().UTC()
	since := now.Add(-20 * 24 * time.Hour)
	target := since.Add(10 * 24 * time.Hour) // lands in the 2nd weekly chunk

	var cashflowReqs atomic.Int32
	var windowsMu sync.Mutex
	var windows [][2]int64

	wsServer := newCTraderWSServer(t, func(conn *websocket.Conn, msg wsTestMessage) {
		switch msg.PayloadType {
		case ctraderPayloadAppAuthReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAppAuthRes, map[string]any{})
		case ctraderPayloadGetAccountsReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadGetAccountsRes, map[string]any{
				"ctidTraderAccount": []map[string]any{{"ctidTraderAccountId": 12345, "isLive": true}},
			})
		case ctraderPayloadAccountAuthReq:
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadAccountAuthRes, map[string]any{})
		case ctraderPayloadCashFlowHistoryReq:
			cashflowReqs.Add(1)
			fromTS := int64(msg.Payload["fromTimestamp"].(float64))
			toTS := int64(msg.Payload["toTimestamp"].(float64))
			windowsMu.Lock()
			windows = append(windows, [2]int64{fromTS, toTS})
			windowsMu.Unlock()

			var entries []map[string]any
			if tms := target.UnixMilli(); fromTS <= tms && tms < toTS {
				entries = []map[string]any{{
					"operationType":          ctraderOpDeposit,
					"delta":                  100000, // $1000 at moneyDigits 2
					"balance":                100000,
					"changeBalanceTimestamp": tms,
					"moneyDigits":            2,
				}}
			}
			sendWSResponse(t, conn, msg.ClientMsgID, ctraderPayloadCashFlowHistoryRes, map[string]any{
				"depositWithdraw": entries,
			})
		default:
			t.Fatalf("unexpected payloadType: %d", msg.PayloadType)
		}
	})
	defer wsServer.Close()

	c := newTestCTrader(wsServer.URL)

	cashflows, err := c.GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}

	// 20 days over 7-day windows = 3 requests. A single-shot request would be 1
	// (and cTrader rejects that with INCORRECT_BOUNDARIES in prod).
	if got := cashflowReqs.Load(); got != 3 {
		t.Fatalf("expected 3 weekly cash-flow requests, got %d", got)
	}
	windowsMu.Lock()
	for _, w := range windows {
		if span := w[1] - w[0]; span > int64(ctraderCashflowWindow/time.Millisecond) {
			t.Fatalf("window span %dms exceeds the 7-day cap", span)
		}
	}
	windowsMu.Unlock()
	if len(cashflows) != 1 {
		t.Fatalf("expected the middle-week deposit returned once, got %d", len(cashflows))
	}
	if cashflows[0].Amount != 1000 {
		t.Fatalf("deposit amount: got %v, want 1000", cashflows[0].Amount)
	}
}

func newTestCTrader(wsURL string) *CTrader {
	return &CTrader{
		clientID:     "client-id",
		clientSecret: "client-secret",
		accessToken:  "token",
		isLive:       true,
		wsLiveURL:    toWSURL(wsURL),
		wsDemoURL:    toWSURL(wsURL),
		httpClient:   &http.Client{Timeout: 5 * time.Second},
	}
}

func toWSURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func newCTraderWSServer(t *testing.T, onMessage func(conn *websocket.Conn, msg wsTestMessage)) *httptest.Server {
	t.Helper()

	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade websocket: %v", err)
		}

		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}

			var msg wsTestMessage
			if err := json.Unmarshal(raw, &msg); err != nil {
				t.Fatalf("unmarshal ws message: %v", err)
			}
			// The connector heartbeats on its own timer from a background
			// goroutine, so one can land after the subtest returned. Handling
			// it here keeps it out of every per-test switch, whose default
			// branch would t.Fatalf from this goroutine — a panic, not a
			// failure, once the test has completed.
			if msg.PayloadType == ctraderPayloadHeartbeatEvent {
				continue
			}
			onMessage(conn, msg)
		}
	}))

	return server
}

func sendWSResponse(t *testing.T, conn *websocket.Conn, clientMsgID string, payloadType int, payload any) {
	t.Helper()
	msg := map[string]any{
		"clientMsgId": clientMsgID,
		"payloadType": payloadType,
		"payload":     payload,
	}
	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal ws response: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write ws response: %v", err)
	}
}

func sendWSError(t *testing.T, conn *websocket.Conn, clientMsgID, code, description string) {
	t.Helper()
	sendWSResponse(t, conn, clientMsgID, ctraderPayloadErrorRes, map[string]any{
		"errorCode":   code,
		"description": description,
	})
}

func TestTradeSideUnmarshal_StringAndEnum(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want tradeSide
	}{
		{"string buy", `"BUY"`, "BUY"},
		{"string sell", `"SELL"`, "SELL"},
		{"enum buy", `1`, "BUY"},
		{"enum sell", `2`, "SELL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got tradeSide
			if err := json.Unmarshal([]byte(tc.raw), &got); err != nil {
				t.Fatalf("unmarshal %s: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCTraderReconcileUnmarshal_WireShape(t *testing.T) {
	// A reconcile payload in cTrader's own shape, one open EURUSD position.
	// Reproduces two prod decode failures at once:
	//   - tradeSide arrives as the ProtoOATradeSide enum integer (1 = BUY)
	//   - price arrives as a double (1.1001), not a scaled integer
	raw := `{"ctidTraderAccountId":10000001,"position":[{"positionId":80000001,"tradeData":{"symbolId":1,"volume":5000000,"tradeSide":1,"openTimestamp":1773103500000,"guaranteedStopLoss":false,"comment":"","measurementUnits":"EUR"},"positionStatus":1,"swap":0,"price":1.1001,"utcLastUpdateTimestamp":1773103500000,"commission":-250,"marginRate":1.0,"mirroringCommission":0,"guaranteedStopLoss":false,"usedMargin":100000,"moneyDigits":2}]}`
	var resp struct {
		Position []cTraderPosition `json:"position"`
	}
	if err := json.Unmarshal([]byte(raw), &resp); err != nil {
		t.Fatalf("unmarshal reconcile: %v", err)
	}
	if len(resp.Position) != 1 {
		t.Fatalf("got %d positions, want 1", len(resp.Position))
	}
	p := resp.Position[0]
	if p.TradeData.TradeSide != "BUY" {
		t.Fatalf("tradeSide: got %q, want BUY", p.TradeData.TradeSide)
	}
	if p.Price != 1.1001 {
		t.Fatalf("price: got %v, want 1.1001", p.Price)
	}
}

func TestParseCTraderCashflows_WireShape(t *testing.T) {
	// A ProtoOACashFlowHistoryListRes in cTrader's own shape: one $1000 deposit
	// (operationType 0 = BALANCE_DEPOSIT, delta 100000, moneyDigits 2).
	cfs, err := parseCTraderCashflows([]byte(cTraderDepositJSON))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(cfs) != 1 {
		t.Fatalf("got %d cashflows, want 1", len(cfs))
	}
	if cfs[0].Amount != 1000.0 {
		t.Fatalf("deposit amount: got %v, want 1000", cfs[0].Amount)
	}
}

func TestParseCTraderCashflows_WithdrawAndNonCashflowFiltered(t *testing.T) {
	// A withdrawal (op 1) -> negative amount; a swap (op 21) -> excluded.
	raw := []byte(`{"depositWithdraw":[{"operationType":1,"delta":50000,"moneyDigits":2},{"operationType":21,"delta":-12,"moneyDigits":2}]}`)
	cfs, err := parseCTraderCashflows(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(cfs) != 1 {
		t.Fatalf("got %d cashflows, want 1 (swap must be excluded)", len(cfs))
	}
	if cfs[0].Amount != -500.0 {
		t.Fatalf("withdraw amount: got %v, want -500", cfs[0].Amount)
	}
}

func TestCTraderDealUnmarshal_WireShape(t *testing.T) {
	// A deal in the deal list's shape: dealStatus as enum int (2 = FILLED) and
	// executionPrice as a double (1.1001). Both previously broke GetTrades.
	raw := `{"deal":[{"dealId":90000001,"positionId":80000001,"volume":5000000,"filledVolume":5000000,"symbolId":1,"executionTimestamp":1773103500000,"executionPrice":1.1001,"tradeSide":1,"dealStatus":2,"commission":-250,"moneyDigits":2}]}`
	var resp struct {
		Deal []cTraderDeal `json:"deal"`
	}
	if err := json.Unmarshal([]byte(raw), &resp); err != nil {
		t.Fatalf("unmarshal deal list: %v", err)
	}
	if len(resp.Deal) != 1 {
		t.Fatalf("got %d deals, want 1", len(resp.Deal))
	}
	d := resp.Deal[0]
	if d.DealStatus != "FILLED" {
		t.Fatalf("dealStatus: got %q, want FILLED", d.DealStatus)
	}
	if d.TradeSide != "BUY" {
		t.Fatalf("tradeSide: got %q, want BUY", d.TradeSide)
	}
	if d.ExecutionPrice != 1.1001 {
		t.Fatalf("executionPrice: got %v, want 1.1001", d.ExecutionPrice)
	}
}

func TestBuildCTraderHistoricalSnapshots_RoundTrip(t *testing.T) {
	// The deposit and the round trip of 03-10 land on the 03-11 row: the balance
	// at the midnight that opens it, with the flows and trades of the day before.
	closing, opening := cTraderRoundTrip(t)
	cfs, err := parseCTraderDepositWithdraws([]byte(cTraderDepositJSON))
	if err != nil {
		t.Fatalf("parse cashflows: %v", err)
	}

	now := time.Date(2026, 3, 12, 10, 0, 0, 0, time.UTC)
	snaps := buildCTraderHistoricalSnapshots([]cTraderDeal{closing, opening}, cfs, now)

	if len(snaps) != 1 {
		t.Fatalf("got %d snapshots, want 1", len(snaps))
	}
	s := snaps[0]
	if s.Date.Format("20060102") != "20260311" {
		t.Fatalf("date: got %s, want 20260311", s.Date.Format("20060102"))
	}
	// cTrader signs the commission negative; the fee is the cost paid.
	if !floatNear(s.TotalFees, 5, 1e-9) {
		t.Fatalf("fees: got %v, want 5 paid", s.TotalFees)
	}
	if !floatNear(s.TotalEquity, 998.5, 0.01) {
		t.Fatalf("equity: got %v, want 998.50", s.TotalEquity)
	}
	if s.Deposits != 1000 {
		t.Fatalf("deposits: got %v, want 1000", s.Deposits)
	}
	if s.Withdrawals != 0 {
		t.Fatalf("withdrawals: got %v, want 0", s.Withdrawals)
	}
	if s.TotalTrades != 2 {
		t.Fatalf("trades: got %d, want 2", s.TotalTrades)
	}
	if !floatNear(s.TotalVolume, 110020, 0.5) {
		t.Fatalf("volume: got %v, want ~110020", s.TotalVolume)
	}
	if s.LongTrades != 1 || s.ShortTrades != 1 {
		t.Fatalf("long/short split: got %d/%d, want 1/1", s.LongTrades, s.ShortTrades)
	}
	if !floatNear(s.LongVolume, 55020, 0.5) || !floatNear(s.ShortVolume, 55000, 0.5) {
		t.Fatalf("long/short volume: got %v/%v, want ~55020/~55000", s.LongVolume, s.ShortVolume)
	}
}

func TestBuildCTraderHistoricalSnapshots_CarryForwardAndWithdraw(t *testing.T) {
	day1 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	day3 := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 6, 5, 9, 0, 0, 0, time.UTC)

	cashflows := []ctraderDepositWithdraw{
		{OperationType: 0, Balance: 100000, Delta: 100000, Timestamp: day1.UnixMilli(), MoneyDigits: 2}, // +$1000 -> 1000
		{OperationType: 1, Balance: 80000, Delta: -20000, Timestamp: day3.UnixMilli(), MoneyDigits: 2},  // -$200  -> 800
	}
	snaps := buildCTraderHistoricalSnapshots(nil, cashflows, now)

	if len(snaps) != 3 {
		t.Fatalf("got %d snapshots, want 3 (06-02..06-04)", len(snaps))
	}
	// 06-02 opens on the 06-01 deposit.
	if snaps[0].Date.Format("20060102") != "20260602" || snaps[0].TotalEquity != 1000 || snaps[0].Deposits != 1000 {
		t.Fatalf("06-02: %+v", snaps[0])
	}
	// 06-03: nothing happened on 06-02, equity carried forward.
	if snaps[1].Date.Format("20060102") != "20260603" || snaps[1].TotalEquity != 1000 || snaps[1].Deposits != 0 || snaps[1].Withdrawals != 0 {
		t.Fatalf("06-03 (carry-forward): %+v", snaps[1])
	}
	// 06-04 opens on the 06-03 withdrawal.
	if snaps[2].Date.Format("20060102") != "20260604" || snaps[2].TotalEquity != 800 || snaps[2].Withdrawals != 200 {
		t.Fatalf("06-04: %+v", snaps[2])
	}
}

// A cTrader demo reset logs a BALANCE_DEPOSIT with delta == balanceAfter
// (ledger balanceBefore 0) even though the account held a real balance. The
// reconstruction must record the NET capital added (new balance minus the
// balance just before), not the raw delta — recording the full amount would
// push cumulative deposits above equity and show a phantom loss.
// Synthetic account: 50k funded, traded to 51,234.56, then reset to 500k.
func TestBuildCTraderHistoricalSnapshots_DemoResetRecordsNetDeposit(t *testing.T) {
	inceptionDay := time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC)
	tradeDay := time.Date(2026, 2, 12, 12, 0, 0, 0, time.UTC)
	resetAt := time.Date(2026, 2, 13, 18, 0, 0, 0, time.UTC)

	dealJSON := fmt.Sprintf(`{"deal":[{"dealId":1,"positionId":1,"volume":10000000,"filledVolume":10000000,"symbolId":1,"executionTimestamp":%d,"executionPrice":1.1,"tradeSide":2,"dealStatus":2,"commission":-450,"closePositionDetail":{"grossProfit":123456,"balance":5123456,"moneyDigits":2},"moneyDigits":2}]}`, tradeDay.UnixMilli())
	var dr struct {
		Deal []cTraderDeal `json:"deal"`
	}
	if err := json.Unmarshal([]byte(dealJSON), &dr); err != nil {
		t.Fatalf("unmarshal deals: %v", err)
	}

	cfs := []ctraderDepositWithdraw{
		{OperationType: 0, Balance: 5000000, Delta: 5000000, Timestamp: inceptionDay.UnixMilli(), MoneyDigits: 2}, // 50k inception
		{OperationType: 0, Balance: 50000000, Delta: 50000000, Timestamp: resetAt.UnixMilli(), MoneyDigits: 2},    // 500k reset (delta == balance)
	}

	now := time.Date(2026, 2, 15, 10, 0, 0, 0, time.UTC)
	snaps := buildCTraderHistoricalSnapshots(dr.Deal, cfs, now)

	byDay := map[string]*HistoricalSnapshot{}
	var totalDeposits float64
	for _, s := range snaps {
		byDay[s.Date.Format("20060102")] = s
		totalDeposits += s.Deposits
	}

	// Inception is a real deposit (running balance was 0 -> not a reset). It
	// lands on the row whose midnight follows it.
	if d := byDay["20260203"]; d == nil || d.Deposits != 50000 {
		t.Fatalf("inception: want deposits=50000, got %+v", d)
	}
	// Row after the reset: NET capital (500,000 - 51,234.56), equity the new 500k.
	reset := byDay["20260214"]
	if reset == nil {
		t.Fatal("reset row missing")
	}
	if !floatNear(reset.Deposits, 448765.44, 0.5) {
		t.Fatalf("reset deposit: want ~448765.44 net, got %v (raw 500,000 double-counts the discarded balance)", reset.Deposits)
	}
	if !floatNear(reset.TotalEquity, 500000, 0.01) {
		t.Fatalf("reset equity: want 500,000, got %v", reset.TotalEquity)
	}
	// Cumulative deposits stay below equity — no phantom loss.
	if totalDeposits >= 500000 {
		t.Fatalf("cumulative deposits %v must stay below equity (raw capture would reach 550,000)", totalDeposits)
	}
}

func floatNear(a, b, tol float64) bool {
	d := a - b
	if d < 0 {
		d = -d
	}
	return d <= tol
}

// compile-time guard: cTrader must keep implementing the in-enclave
// reconstruction interface that gates every-sync reconstruction (sync.go
// reconstructsEverySync). If this breaks, cTrader silently stops backfilling.
var _ HistoricalSnapshotProvider = (*CTrader)(nil)

// The live sync runs at 00:00 UTC and stamps what it reads with that day: the
// equity at midnight, and the flows and trades of the 24 hours before. A
// rebuilt row must say the same thing under the same date, or the two series
// sit a day apart and the witness comparing them rejects every day that moved.
func TestBuildCTraderHistoricalSnapshots_RowIsWhatTheMidnightSyncReads(t *testing.T) {
	// The same deposit and round trip on 03-10, rebuilt on 03-14.
	closing, opening := cTraderRoundTrip(t)
	cfs, err := parseCTraderDepositWithdraws([]byte(cTraderDepositJSON))
	if err != nil {
		t.Fatalf("parse cashflows: %v", err)
	}
	// A 100 withdrawal late on 03-12: the 03-12 row opens before it, the 03-13
	// row after it.
	cfs = append(cfs, ctraderDepositWithdraw{
		OperationType: ctraderOpWithdraw, Delta: -10000, Balance: 89850,
		Timestamp: time.Date(2026, 3, 12, 23, 30, 0, 0, time.UTC).UnixMilli(), MoneyDigits: 2,
	})

	now := time.Date(2026, 3, 14, 10, 0, 0, 0, time.UTC)
	snaps := buildCTraderHistoricalSnapshots([]cTraderDeal{closing, opening}, cfs, now)

	byDay := map[string]*HistoricalSnapshot{}
	var total float64
	for _, s := range snaps {
		byDay[s.Date.Format("20060102")] = s
		total += s.Deposits
	}

	if _, ok := byDay["20260310"]; ok {
		t.Fatal("a row for 03-10 would hold the balance at 03-10 00:00, before the first balance known")
	}
	d11 := byDay["20260311"]
	if d11 == nil || d11.Deposits != 1000 || d11.TotalTrades != 2 || !floatNear(d11.TotalEquity, 998.5, 0.01) {
		t.Fatalf("03-11 must read what a 03-11 00:00 sync reads (998.50, the 1000 deposit, 2 trades), got %+v", d11)
	}
	d12 := byDay["20260312"]
	if d12 == nil || d12.Deposits != 0 || d12.Withdrawals != 0 || d12.TotalTrades != 0 || !floatNear(d12.TotalEquity, 998.5, 0.01) {
		t.Fatalf("03-12 opens on a quiet 03-11, before the withdrawal: got %+v", d12)
	}
	d13 := byDay["20260313"]
	if d13 == nil || d13.Withdrawals != 100 || !floatNear(d13.TotalEquity, 898.5, 0.01) {
		t.Fatalf("03-13 opens after the 03-12 withdrawal: got %+v", d13)
	}
	if _, ok := byDay["20260314"]; ok {
		t.Fatal("today's row belongs to the live sync")
	}
	if total != 1000 {
		t.Fatalf("total deposits across series: want 1000 (counted exactly once), got %v", total)
	}
}
