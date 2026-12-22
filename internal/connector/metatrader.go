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
	"slices"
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

// mtClockFresh is how long the clock the account frame states is trusted before
// it is read again: a connector outlives a daylight saving switch.
const mtClockFresh = 10 * time.Minute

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

	// What the bridge read from the broker's account-info frame at the last
	// account-info call, kept so DetectIsPaper does not have to ask again.
	// Empty when the bridge predates these fields.
	accountInfoAt  time.Time
	reportedServer string
	accountType    string
	company        string
	currency       string
	offsetSeconds  *int

	historyDiagnostics *MTHistoryDiagnostics
	// clock replaces time.Now in tests.
	clock func() time.Time
}

func (m *MetaTrader) now() time.Time {
	if m.clock != nil {
		return m.clock().UTC()
	}
	return time.Now().UTC()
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
	at, currency := m.accountInfoAt, m.currency
	m.mu.Unlock()
	if at.IsZero() {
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
	at := m.accountInfoAt
	m.mu.Unlock()
	if at.IsZero() {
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
	m.accountInfoAt = m.now()
	m.reportedServer = strings.TrimSpace(info.Server)
	m.accountType = strings.TrimSpace(info.AccountType)
	m.company = strings.TrimSpace(info.Company)
	m.currency = info.Currency
	m.offsetSeconds = info.ServerOffsetSeconds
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

// dealsMade reads the deals made from..until, both bounds included, dated on
// UTC.
func (m *MetaTrader) dealsMade(ctx context.Context, from, until time.Time) ([]*mtDeal, error) {
	offset, statedAt, err := m.serverOffset(ctx)
	if err != nil {
		return nil, err
	}
	// A day wider on each side: the server dates deals on its own clock, which
	// daylight saving moves.
	const margin = 86400
	deals, err := m.readDeals(ctx, from.Unix()+offset-margin, until.Unix()+offset+margin)
	if err != nil {
		return nil, err
	}
	clock, err := m.dealClock(ctx, deals, from, offset, statedAt)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(deals, func(d *mtDeal) bool {
		d.at = clock.toUTC(d.Time)
		return d.at.Before(from) || d.at.After(until)
	}), nil
}

func (m *MetaTrader) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	deals, err := m.dealsMade(ctx, start, end)
	if err != nil {
		return nil, err
	}
	unit, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]*Trade, 0, len(deals))
	for _, d := range deals {
		if !d.isTrade() {
			continue
		}
		side := "buy"
		if d.Type == mtDealSell {
			side = "sell"
		}
		out = append(out, &Trade{
			ID:          strconv.FormatInt(d.Ticket, 10),
			Symbol:      d.Symbol,
			Side:        side,
			Price:       d.Price,
			Quantity:    d.Volume,
			USDNotional: d.notional() * scale,
			Fee:         -(d.Commission + d.Fee) * scale,
			FeeCurrency: unit,
			RealizedPnL: d.Profit * scale,
			Timestamp:   d.at,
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
	deals, err := m.dealsMade(ctx, since, m.now())
	if err != nil {
		return nil, err
	}
	_, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	fees := make([]*FundingFee, 0)
	for _, d := range deals {
		if amount := d.financing(); amount != 0 {
			fees = append(fees, &FundingFee{Amount: amount * scale, Symbol: d.Symbol, Timestamp: d.at})
		}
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

func (m *MetaTrader) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	deals, err := m.dealsMade(ctx, since, m.now())
	if err != nil {
		return nil, err
	}
	unit, scale, err := m.accountUnit(ctx)
	if err != nil {
		return nil, err
	}

	var cashflows []*Cashflow
	for _, d := range deals {
		if amount := d.cash(); d.isCapital() && amount != 0 {
			cashflows = append(cashflows, &Cashflow{Amount: amount * scale, Currency: unit, Timestamp: d.at})
		}
	}
	return cashflows, nil
}
