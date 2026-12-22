package connector

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// QUAL-001: extracted to remove a 3-way duplication of the bridge sessions path.
const metatraderPathSessions = "/api/v1/sessions/"

// mtServerName is what an MT5 server name or a bare hostname looks like. The
// name is typed by the account holder and decides where the bridge connects,
// so a port, a scheme or a path never leaves the enclave. The bridge applies
// the same rule.
var mtServerName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._ -]{0,63}$`)

// mtDealClockSlack is how far ahead of the clock a deal can come dated. A bridge
// that does not read the server's UTC offset guesses it from the latest deal or
// position, and the guess only comes out low for a server east of UTC.
const mtDealClockSlack = 6 * time.Hour

// mtDealsWindow is the span of deals asked per call. The bridge refuses more
// than 400 days.
const mtDealsWindow = 365 * 24 * time.Hour

// mtDealsUntil is where a deal read ending at end stops. A read ending now runs
// past it by mtDealClockSlack, since no deal dated later was made after now.
func mtDealsUntil(end, now time.Time) time.Time {
	if end.Before(now.Add(-time.Minute)) {
		return end
	}
	if ahead := now.Add(mtDealClockSlack); ahead.After(end) {
		return ahead
	}
	return end
}

// MetaTrader implements Connector for MT4/MT5 through mt-bridge service.
type MetaTrader struct {
	protocol string // mt4 or mt5
	login    int
	password string
	server   string

	bridgeURL  string
	hmacSecret string
	client     *http.Client

	mu        sync.Mutex
	sessionID string

	// What the bridge read from the broker's account-info frame, kept after the
	// first account-info call so DetectIsPaper does not have to ask again.
	// Empty when the bridge predates these fields.
	accountInfoRead bool
	reportedServer  string
	accountType     string
	company         string
	currency        string

	historyDiagnostics *MTHistoryDiagnostics
	// clock replaces time.Now in tests of the reconstruction.
	clock func() time.Time
}

// mtAccountInfo is the bridge's /account-info payload.
type mtAccountInfo struct {
	Balance       float64 `json:"balance"`
	Equity        float64 `json:"equity"`
	Credit        float64 `json:"credit"`
	UnrealizedPnL float64 `json:"unrealized_pnl"`
	Currency      string  `json:"currency"`
	MarginFree    float64 `json:"margin_free"`
	// MarginKnown says MarginFree is the free margin the terminal shows. False
	// when the bridge could not compute it, or predates the field.
	MarginKnown bool `json:"margin_known"`
	// Server is the server name the broker reports, not the one typed.
	Server string `json:"server"`
	// AccountType is "real" | "demo" | "contest" | "preliminary" | "unknown",
	// read by the bridge from byte 0 of the MT5 account-info frame.
	AccountType string `json:"account_type"`
	Company     string `json:"company"`
	// ServerOffsetSeconds is how far the server clock runs ahead of UTC now.
	// Nil from a bridge that does not state it.
	ServerOffsetSeconds *int `json:"server_offset_seconds"`
}

// mtBridgeMinSecretLen is the floor CFG-005 enforces at boot; repeated here
// because the connector is also reachable from tools that skip main.go.
const mtBridgeMinSecretLen = 24

// NewMetaTrader creates a MetaTrader connector.
// creds.APIKey=login, creds.APISecret=investor password, creds.Passphrase=server name.
//
// SEC-13: the bridge connect call carries the investor password in cleartext
// JSON, so production refuses to build the connector unless the link is
// https:// and the request signature is keyed on a real secret. Development
// keeps the loopback http default.
func NewMetaTrader(creds *Credentials) (*MetaTrader, error) {
	login, _ := strconv.Atoi(strings.TrimSpace(creds.APIKey))
	exchange := strings.ToLower(strings.TrimSpace(creds.Exchange))
	switch exchange {
	case "mt5", "exness":
		exchange = "mt5"
	default:
		exchange = "mt4"
	}

	bridgeURL := strings.TrimRight(strings.TrimSpace(os.Getenv("MT_BRIDGE_URL")), "/")
	hmacSecret := strings.TrimSpace(os.Getenv("MT_BRIDGE_HMAC_SECRET"))
	if isProductionEnv() {
		if !strings.HasPrefix(strings.ToLower(bridgeURL), "https://") {
			return nil, fmt.Errorf("mt-bridge unavailable: MT_BRIDGE_URL must be https:// in production")
		}
		if len(hmacSecret) < mtBridgeMinSecretLen {
			return nil, fmt.Errorf("mt-bridge unavailable: MT_BRIDGE_HMAC_SECRET must be at least %d characters in production", mtBridgeMinSecretLen)
		}
	} else if bridgeURL == "" {
		bridgeURL = "http://mt-bridge:8090"
	}

	return &MetaTrader{
		protocol:   exchange,
		login:      login,
		password:   creds.APISecret,
		server:     strings.TrimSpace(creds.Passphrase),
		bridgeURL:  bridgeURL,
		hmacSecret: hmacSecret,
		client:     &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (m *MetaTrader) Exchange() string {
	return m.protocol
}

func (m *MetaTrader) TestConnection(ctx context.Context) error {
	_, err := m.ensureSession(ctx)
	return err
}

// mtAccountUnit reads the account currency as the currency every amount is
// reported in and the factor that brings an amount to it. A cent account
// (USC, EUC, "USD Cent") keeps its amounts in hundredths of its base currency.
func mtAccountUnit(currency string) (string, float64) {
	c := strings.ToUpper(strings.TrimSpace(currency))
	switch {
	case c == "":
		return "USD", 1
	case c == "USC":
		return "USD", 0.01
	case c == "EUC":
		return "EUR", 0.01
	case strings.Contains(c, "CENT"):
		if base := strings.TrimSpace(strings.ReplaceAll(c, "CENT", "")); len(base) == 3 {
			return base, 0.01
		}
	}
	return c, 1
}

// accountUnit is mtAccountUnit for this account, read from the account-info
// frame once per connector.
func (m *MetaTrader) accountUnit(ctx context.Context) (string, float64, error) {
	m.mu.Lock()
	read, currency := m.accountInfoRead, m.currency
	m.mu.Unlock()
	if !read {
		info, err := m.fetchAccountInfo(ctx)
		if err != nil {
			return "", 0, err
		}
		currency = info.Currency
	}
	unit, scale := mtAccountUnit(currency)
	return unit, scale, nil
}

// DetectIsPaper reports a demo account. The name the holder typed is checked
// first; when it does not say demo, the broker's own account-info is read and
// its reported server name and account type are checked too. A failed read
// is an error: the caller then keeps whatever verdict is stored instead of
// writing "live" over a demo flag the bridge set on an earlier read.
func (m *MetaTrader) DetectIsPaper(ctx context.Context) (bool, error) {
	if mtServerNameLooksPaper(m.server) {
		return true, nil
	}
	m.mu.Lock()
	read := m.accountInfoRead
	m.mu.Unlock()
	if !read {
		if _, err := m.fetchAccountInfo(ctx); err != nil {
			return false, fmt.Errorf("mt5 account-info for paper check: %w", err)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return mtIsPaper(m.server, m.reportedServer, m.accountType), nil
}

// mtServerNameLooksPaper is the original name check: "demo" or "trial" in the
// server name, case-insensitive.
func mtServerNameLooksPaper(server string) bool {
	lower := strings.ToLower(server)
	return strings.Contains(lower, "demo") || strings.Contains(lower, "trial")
}

// mtIsPaper combines every demo signal, and only ever adds to the name check.
//
// The typed server name alone could be bypassed: the bridge also accepts a raw
// host or IP, which carries no "demo". The broker-reported server name closes
// that. The account type comes from byte 0 of the MT5 account-info frame, with
// the byte-to-name mapping taken from pymt5's reverse engineering of the Web
// Terminal (0 real, 1 demo, 2 contest, 3 preliminary), not from MetaQuotes
// documentation. Since 0 means real, a zeroed or misread frame also reads as
// real, so "real" (or "unknown", or empty from an older bridge) never clears a
// demo name: it can only add a demo verdict, never remove one.
func mtIsPaper(typedServer, reportedServer, accountType string) bool {
	if mtServerNameLooksPaper(typedServer) || mtServerNameLooksPaper(reportedServer) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(accountType)) {
	case "demo", "contest", "preliminary":
		return true
	}
	return false
}

// fetchAccountInfo reads /account-info and keeps the broker-reported fields.
func (m *MetaTrader) fetchAccountInfo(ctx context.Context) (*mtAccountInfo, error) {
	var info mtAccountInfo
	if err := m.sessionGet(ctx, "/account-info", &info); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.accountInfoRead = true
	m.reportedServer = strings.TrimSpace(info.Server)
	m.accountType = strings.TrimSpace(info.AccountType)
	m.company = strings.TrimSpace(info.Company)
	m.currency = info.Currency
	m.mu.Unlock()
	return &info, nil
}

func (m *MetaTrader) GetBalance(ctx context.Context) (*Balance, error) {
	info, err := m.fetchAccountInfo(ctx)
	if err != nil {
		return nil, err
	}

	unreal := info.UnrealizedPnL

	// Equity is rebuilt from the positions' floating P&L: the frame's own profit
	// field reads the wrong offset on some brokers. Credit stays in, as it does
	// in the equity of a flat account.
	var equity float64
	if unreal != 0 {
		equity = info.Balance + info.Credit + unreal
	} else {
		equity = info.Equity
	}

	currency, scale := mtAccountUnit(info.Currency)

	// The balance stands in for a free margin the bridge does not know.
	available := info.Balance
	if info.MarginKnown {
		available = info.MarginFree
	}
	return &Balance{
		Available:     available * scale,
		Equity:        equity * scale,
		UnrealizedPnL: unreal * scale,
		Currency:      currency,
	}, nil
}

func (m *MetaTrader) GetPositions(ctx context.Context) ([]*Position, error) {
	var rows []struct {
		Symbol        string  `json:"symbol"`
		Side          string  `json:"side"`
		Size          float64 `json:"size"`
		EntryPrice    float64 `json:"entry_price"`
		MarkPrice     float64 `json:"mark_price"`
		UnrealizedPnL float64 `json:"unrealized_pnl"`
		Swap          float64 `json:"swap"`
		Commission    float64 `json:"commission"`
	}
	if err := m.sessionGet(ctx, "/positions", &rows); err != nil {
		return nil, err
	}
	_, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]*Position, 0, len(rows))
	for _, p := range rows {
		side := strings.ToLower(strings.TrimSpace(p.Side))
		if side != "short" {
			side = "long"
		}
		out = append(out, &Position{
			Symbol:        p.Symbol,
			Side:          side,
			Size:          p.Size,
			EntryPrice:    p.EntryPrice,
			MarkPrice:     p.MarkPrice,
			UnrealizedPnL: (p.UnrealizedPnL + p.Swap + p.Commission) * scale,
			MarketType:    MarketCFD,
		})
	}

	return out, nil
}

// mtHistoryDeal is a deal as the bridge states it to the live sync, dated on
// UTC. Commission holds the fee too, and every amount is signed: negative when
// the account paid.
type mtHistoryDeal struct {
	Ticket      int64   `json:"ticket"`
	Symbol      string  `json:"symbol"`
	Side        string  `json:"side"`
	Size        float64 `json:"size"`
	OpenPrice   float64 `json:"open_price"`
	ClosePrice  float64 `json:"close_price"`
	RealizedPnL float64 `json:"realized_pnl"`
	Commission  float64 `json:"commission"`
	Swap        float64 `json:"swap"`
	CloseTime   string  `json:"close_time"`
	Kind        string  `json:"kind"`
	// ContractSize and RateProfit are zero from a bridge that predates them.
	ContractSize float64 `json:"contract_size"`
	RateProfit   float64 `json:"rate_profit"`
}

func (d *mtHistoryDeal) at() time.Time {
	ts, _ := time.Parse(time.RFC3339, d.CloseTime)
	return ts.UTC()
}

// financing is what the deal moved on the balance beside a trade's result and
// commission, and beside capital: swap, charges, interest, dividends, tax.
func (d *mtHistoryDeal) financing() float64 {
	switch {
	case mtIsTradeDeal(d.Kind, d.Symbol):
		return d.Swap
	case mtIsCapitalDeal(d.Kind, d.Symbol):
		return 0
	}
	return d.RealizedPnL + d.Commission + d.Swap
}

// mtNotional is the value traded in the account currency, 0 for a deal that
// does not state its contract or its rate.
func mtNotional(price, lots, contract, rate float64) float64 {
	return price * lots * contract * rate
}

// historyDeals reads the deals made from..until, both bounds included.
func (m *MetaTrader) historyDeals(ctx context.Context, from, until time.Time) ([]*mtHistoryDeal, error) {
	window := int64(mtDealsWindow / time.Second)
	var out []*mtHistoryDeal
	for lo, end := max(from.Unix(), 0), until.Unix(); lo <= end; lo += window {
		var part []*mtHistoryDeal
		if err := m.sessionGet(ctx, fmt.Sprintf("/history-deals?from=%d&to=%d", lo, min(lo+window-1, end)), &part); err != nil {
			return nil, err
		}
		out = append(out, part...)
	}
	return out, nil
}

func (m *MetaTrader) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	until := mtDealsUntil(end, time.Now())
	deals, err := m.historyDeals(ctx, start, until)
	if err != nil {
		return nil, err
	}
	unit, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]*Trade, 0, len(deals))
	for _, d := range deals {
		ts := d.at()
		if ts.IsZero() {
			ts = start.UTC()
		}
		if ts.Before(start) || ts.After(until) || !mtIsTradeDeal(d.Kind, d.Symbol) {
			continue
		}
		side := strings.ToLower(strings.TrimSpace(d.Side))
		if side != "sell" {
			side = "buy"
		}
		price := priceWithFallback(d.ClosePrice, d.OpenPrice)

		out = append(out, &Trade{
			ID:          strconv.FormatInt(d.Ticket, 10),
			Symbol:      d.Symbol,
			Side:        side,
			Price:       price,
			Quantity:    d.Size,
			USDNotional: mtNotional(price, d.Size, d.ContractSize, d.RateProfit) * scale,
			Fee:         -d.Commission * scale,
			FeeCurrency: unit,
			RealizedPnL: d.RealizedPnL * scale,
			Timestamp:   ts,
			MarketType:  MarketCFD,
		})
	}

	return out, nil
}

// GetFundingFees returns what holding the positions cost or paid, and what the
// broker charged or paid beside the trades: the swap each deal closes with, and
// the deals that are neither a trade nor capital. Signed as MT5 books them,
// negative when charged.
func (m *MetaTrader) GetFundingFees(ctx context.Context, _ []string, since time.Time) ([]*FundingFee, error) {
	deals, err := m.historyDeals(ctx, since, time.Now().Add(mtDealClockSlack))
	if err != nil {
		return nil, err
	}
	_, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	fees := make([]*FundingFee, 0)
	for _, d := range deals {
		amount, ts := d.financing(), d.at()
		if amount == 0 || ts.Before(since) {
			continue
		}
		fees = append(fees, &FundingFee{Amount: amount * scale, Symbol: d.Symbol, Timestamp: ts})
	}
	return fees, nil
}

func (m *MetaTrader) ensureSession(ctx context.Context) (string, error) {
	m.mu.Lock()
	if m.sessionID != "" {
		defer m.mu.Unlock()
		return m.sessionID, nil
	}
	m.mu.Unlock()

	if m.login <= 0 || m.password == "" || m.server == "" {
		return "", fmt.Errorf("metatrader requires login(api_key), investor password(api_secret), and server(passphrase)")
	}
	if !mtServerName.MatchString(m.server) {
		return "", fmt.Errorf("mt-bridge [UNKNOWN_SERVER]: not an MT5 server name")
	}

	payload := map[string]any{
		"protocol": m.protocol,
		"server":   m.server,
		"login":    m.login,
		"password": m.password,
	}

	var resp struct {
		SessionID string `json:"session_id"`
	}
	if err := m.callBridge(ctx, http.MethodPost, "/api/v1/connect", payload, &resp); err != nil {
		return "", err
	}
	if strings.TrimSpace(resp.SessionID) == "" {
		return "", fmt.Errorf("mt-bridge did not return session_id")
	}

	m.mu.Lock()
	m.sessionID = resp.SessionID
	m.mu.Unlock()
	return resp.SessionID, nil
}

// mtSessionDeadMarkers are the bridge errors of a session whose broker socket
// is gone. Each is a transport failure, never an answer about the account, so
// a new session is the whole remedy. The SANITY-001 re-read waits two minutes
// on the session it already holds; a broker can close it by then, the bridge
// answers "recv account info: response too short: 0", and a real collapse of
// the account could never be recorded. The bridge drops the socket itself after
// an answer that never came.
var mtSessionDeadMarkers = []string{
	"SESSION_NOT_FOUND",
	"not connected",
	"response too short",
	"use of closed network connection",
	"broken pipe",
	"connection reset",
	"EOF",
	"i/o timeout",
	"no answer to cmd",
}

// mtSessionDead reports a bridge error that a new session cures. Anything
// else, such as a symbol the broker does not know, is returned as it is.
func mtSessionDead(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, marker := range mtSessionDeadMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func (m *MetaTrader) callBridge(ctx context.Context, method, path string, body any, out any) error {
	var bodyBytes []byte
	var err error
	if body != nil {
		bodyBytes, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}

	ts := strconv.FormatInt(time.Now().Unix(), 10)
	sigPayload := ts + "." + string(bodyBytes)
	mac := hmac.New(sha256.New, []byte(m.hmacSecret))
	mac.Write([]byte(sigPayload))
	signature := hex.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequestWithContext(ctx, method, m.bridgeURL+path, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-MT-Bridge-Timestamp", ts)
	req.Header.Set("X-MT-Bridge-Signature", signature)

	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}

	// CONN-AUDIT-001 + 002: bounded read + truncated body in errors.
	raw, err := ReadCappedBody(resp.Body, DefaultMaxResponseBytes)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("mt-bridge status %d: %s", resp.StatusCode, TruncatedBody(raw))
	}

	var env struct {
		Success bool            `json:"success"`
		Data    json.RawMessage `json:"data"`
		Error   *struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return err
	}
	if !env.Success {
		if env.Error != nil {
			return fmt.Errorf("mt-bridge [%s]: %s", env.Error.Code, env.Error.Message)
		}
		return fmt.Errorf("mt-bridge unknown error")
	}
	if out == nil {
		return nil
	}
	if len(env.Data) == 0 {
		return nil
	}
	return json.Unmarshal(env.Data, out)
}

// The bridge reads each deal's type into a kind. Deposits, withdrawals and
// credit also carry the symbol "BALANCE", the only mark an older bridge left.
const (
	mtKindTrade   = "trade"
	mtKindBalance = "balance"
	mtKindCredit  = "credit"
)

func isBalanceSymbol(symbol string) bool {
	return symbol == "BALANCE"
}

func mtIsTradeDeal(kind, symbol string) bool {
	if kind == "" {
		return !isBalanceSymbol(symbol)
	}
	return kind == mtKindTrade
}

// mtIsCapitalDeal reports a deposit, a withdrawal or a credit movement. Credit
// counts: it is in the equity, so a grant left out of the flows would read as
// a gain. A charge, a correction, interest or a dividend is neither capital
// nor a trade and stays in the return.
func mtIsCapitalDeal(kind, symbol string) bool {
	if kind == "" {
		return isBalanceSymbol(symbol)
	}
	return kind == mtKindBalance || kind == mtKindCredit
}

func priceWithFallback(closePrice, openPrice float64) float64 {
	if closePrice != 0 {
		return closePrice
	}
	return openPrice
}

func mathAbs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// GetCashflows returns the deposits, the withdrawals and the credit movements.
func (m *MetaTrader) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	deals, err := m.historyDeals(ctx, since, time.Now().Add(mtDealClockSlack))
	if err != nil {
		return nil, err
	}
	unit, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	var cashflows []*Cashflow
	for _, deal := range deals {
		if !mtIsCapitalDeal(deal.Kind, deal.Symbol) {
			continue
		}
		ts := deal.at()
		if ts.IsZero() || ts.Before(since) {
			continue
		}
		// Bridge sets side based on profit sign for every balance deal.
		var amount float64
		switch deal.Side {
		case "deposit":
			amount = mathAbs(deal.RealizedPnL)
		case "withdrawal":
			amount = -mathAbs(deal.RealizedPnL)
		default:
			continue
		}
		if amount == 0 {
			continue
		}
		cashflows = append(cashflows, &Cashflow{
			Amount:    amount * scale,
			Currency:  unit,
			Timestamp: ts,
		})
	}

	return cashflows, nil
}
