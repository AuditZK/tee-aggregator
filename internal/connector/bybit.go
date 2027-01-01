package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	bybitAPI     = "https://api.bybit.com"
	bybitDemoAPI = "https://api-demo.bybit.com"
)

// errBybitKeyRefused marks an answer that refuses the key itself. A live key
// is unknown to the demo host and a demo key to the live one.
var errBybitKeyRefused = errors.New("bybit refused the key")

// errBybitBadParameter marks a request the venue does not accept as written.
var errBybitBadParameter = errors.New("bybit refused a parameter")

const (
	bybitCodeBadParameter = 10001
	bybitCodeInvalidKey   = 10003
)

// Bybit implements Connector for Bybit exchange
type Bybit struct {
	apiKey    string
	apiSecret string
	client    *http.Client
	baseURL   string
	demoURL   string

	demo atomic.Bool
	// demoStored: demo is the connection's own, not the default of a key
	// being tested.
	demoStored bool

	mu               sync.Mutex
	cashflowWarnings []string
}

// NewBybit creates a new Bybit connector
func NewBybit(creds *Credentials) *Bybit {
	return NewBybitWithClient(creds, &http.Client{Timeout: 30 * time.Second})
}

// NewBybitWithClient creates a Bybit connector using the provided HTTP client.
// Used to route through the egress proxy: api.bybit.com sits behind CloudFront
// with a country block that returns 403 to the enclave's region (verified
// 2026-08-08) — reached directly, every call fails before authentication and
// used to be misreported as bad credentials.
func NewBybitWithClient(creds *Credentials, client *http.Client) *Bybit {
	b := &Bybit{
		apiKey:     creds.APIKey,
		apiSecret:  creds.APISecret,
		client:     client,
		baseURL:    bybitAPI,
		demoURL:    bybitDemoAPI,
		demoStored: creds.DemoStored,
	}
	b.demo.Store(creds.Demo)
	return b
}

func (b *Bybit) Exchange() string {
	return "bybit"
}

func (b *Bybit) sign(timestamp, params string) string {
	return signHMACHex(b.apiSecret, timestamp+b.apiKey+"5000"+params)
}

func (b *Bybit) doRequest(ctx context.Context, method, path, params string) ([]byte, error) {
	host := b.baseURL
	if b.demo.Load() {
		host = b.demoURL
	}
	return b.requestAt(ctx, host, method, path, params)
}

func (b *Bybit) requestAt(ctx context.Context, host, method, path, params string) ([]byte, error) {
	res, err := retryHTTPResult(b.client, func() (*http.Request, error) {
		timestamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
		signature := b.sign(timestamp, params)

		url := host + path
		if params != "" {
			url += "?" + params
		}

		req, err := http.NewRequestWithContext(ctx, method, url, nil)
		if err != nil {
			return nil, err
		}

		req.Header.Set("X-BAPI-API-KEY", b.apiKey)
		req.Header.Set("X-BAPI-TIMESTAMP", timestamp)
		req.Header.Set("X-BAPI-SIGN", signature)
		req.Header.Set("X-BAPI-RECV-WINDOW", "5000")
		return req, nil
	})
	if err != nil {
		// The account endpoints refuse a key with a bare 401, no retCode.
		if res.Status == http.StatusUnauthorized {
			return nil, fmt.Errorf("%w: %w", errBybitKeyRefused, err)
		}
		return nil, err
	}

	var result struct {
		RetCode int    `json:"retCode"`
		RetMsg  string `json:"retMsg"`
	}
	json.Unmarshal(res.Body, &result)
	if result.RetCode != 0 {
		err := fmt.Errorf("bybit API error: %s", vendorErrorDetail(result.RetMsg))
		switch result.RetCode {
		case bybitCodeInvalidKey:
			return nil, fmt.Errorf("%w: %w", errBybitKeyRefused, err)
		case bybitCodeBadParameter:
			return nil, fmt.Errorf("%w: %w", errBybitBadParameter, err)
		}
		return nil, err
	}

	return res.Body, nil
}

// TestConnection also settles which host a key being tested belongs to: the
// connector reads the demo account from then on when the key opens that one.
func (b *Bybit) TestConnection(ctx context.Context) error {
	if b.demo.Load() || b.demoStored {
		_, err := b.doRequest(ctx, "GET", "/v5/account/wallet-balance", "accountType=UNIFIED")
		return err
	}
	demo, err := b.keyOpensDemo(ctx)
	if err != nil {
		return err
	}
	b.demo.Store(demo)
	return nil
}

// DetectIsPaper reports a demo key. On a connection stored as live it answers
// without switching host: a sync never moves a series to another account.
func (b *Bybit) DetectIsPaper(ctx context.Context) (bool, error) {
	if b.demo.Load() {
		return true, nil
	}
	return b.keyOpensDemo(ctx)
}

// keyOpensDemo tries the demo host once the live one refused the key. The
// live refusal stands unless the demo host accepts it, so an unreachable demo
// host never turns a mistyped live key into an outage.
func (b *Bybit) keyOpensDemo(ctx context.Context) (bool, error) {
	const path, params = "/v5/account/wallet-balance", "accountType=UNIFIED"
	_, liveErr := b.requestAt(ctx, b.baseURL, "GET", path, params)
	if !errors.Is(liveErr, errBybitKeyRefused) {
		return false, liveErr
	}
	if _, err := b.requestAt(ctx, b.demoURL, "GET", path, params); err != nil {
		return false, liveErr
	}
	return true, nil
}

func (b *Bybit) GetBalance(ctx context.Context) (*Balance, error) {
	body, err := b.doRequest(ctx, "GET", "/v5/account/wallet-balance", "accountType=UNIFIED")
	if err != nil {
		return nil, err
	}

	var resp struct {
		Result struct {
			List []struct {
				TotalEquity           string `json:"totalEquity"`
				TotalWalletBalance    string `json:"totalWalletBalance"`
				TotalPerpUPL          string `json:"totalPerpUPL"`
				TotalAvailableBalance string `json:"totalAvailableBalance"`
			} `json:"list"`
		} `json:"result"`
	}

	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}

	if len(resp.Result.List) == 0 {
		return &Balance{Currency: "USDT"}, nil
	}

	account := resp.Result.List[0]
	equity, _ := strconv.ParseFloat(account.TotalEquity, 64)
	available, _ := strconv.ParseFloat(account.TotalAvailableBalance, 64)
	unrealized, _ := strconv.ParseFloat(account.TotalPerpUPL, 64)
	// totalEquity counts open options at their value, totalPerpUPL leaves them out.
	if optionUPL, err := b.optionUnrealized(ctx); err == nil {
		unrealized += optionUPL
	}

	return &Balance{
		Available:     available,
		Equity:        equity,
		UnrealizedPnL: unrealized,
		Currency:      "USDT",
	}, nil
}

const bybitMaxOptionPositionPages = 10

// optionUnrealized sums the venue's unrealised PnL over the open option
// positions. A key that cannot read positions returns an error, and the caller
// keeps the perpetual figure alone.
func (b *Bybit) optionUnrealized(ctx context.Context) (float64, error) {
	total := 0.0
	cursor := ""
	for page := 0; page < bybitMaxOptionPositionPages; page++ {
		params := "category=option&limit=200"
		if cursor != "" {
			params += "&cursor=" + cursor
		}
		body, err := b.doRequest(ctx, "GET", "/v5/position/list", params)
		if err != nil {
			return 0, err
		}
		var resp struct {
			Result struct {
				NextPageCursor string `json:"nextPageCursor"`
				List           []struct {
					UnrealisedPnl string `json:"unrealisedPnl"`
				} `json:"list"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return 0, fmt.Errorf("decode bybit option positions: %w", err)
		}
		for _, p := range resp.Result.List {
			upl, _ := strconv.ParseFloat(p.UnrealisedPnl, 64)
			total += upl
		}
		cursor = resp.Result.NextPageCursor
		if cursor == "" || len(resp.Result.List) == 0 {
			return total, nil
		}
	}
	return 0, fmt.Errorf("read bybit option positions: more than %d pages", bybitMaxOptionPositionPages)
}

func (b *Bybit) GetPositions(ctx context.Context) ([]*Position, error) {
	body, err := b.doRequest(ctx, "GET", "/v5/position/list", "category=linear&settleCoin=USDT")
	if err != nil {
		return nil, err
	}

	var resp struct {
		Result struct {
			List []struct {
				Symbol        string `json:"symbol"`
				Side          string `json:"side"`
				Size          string `json:"size"`
				AvgPrice      string `json:"avgPrice"`
				MarkPrice     string `json:"markPrice"`
				UnrealisedPnl string `json:"unrealisedPnl"`
			} `json:"list"`
		} `json:"result"`
	}

	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}

	var positions []*Position
	for _, p := range resp.Result.List {
		size, _ := strconv.ParseFloat(p.Size, 64)
		if size == 0 {
			continue
		}

		entry, _ := strconv.ParseFloat(p.AvgPrice, 64)
		mark, _ := strconv.ParseFloat(p.MarkPrice, 64)
		unrealized, _ := strconv.ParseFloat(p.UnrealisedPnl, 64)

		side := "long"
		if p.Side == "Sell" {
			side = "short"
		}

		positions = append(positions, &Position{
			Symbol:        p.Symbol,
			Side:          side,
			Size:          size,
			EntryPrice:    entry,
			MarkPrice:     mark,
			UnrealizedPnL: unrealized,
			MarketType:    "swap",
		})
	}

	return positions, nil
}

// One execution page holds at most 100 rows, and the endpoint refuses a range
// wider than seven days. bybitMinExecSplit is the narrowest range a full page
// is split into; below it the cursor is followed, within bybitMaxFillPages.
const (
	bybitFillPageLimit = 100
	bybitExecWindow    = 7 * 24 * time.Hour
	bybitMinExecSplit  = time.Second
	bybitMaxFillPages  = 50
)

// bybitExecFunding marks a funding settlement in the execution list: it
// carries the whole position as its quantity and never changes it.
const bybitExecFunding = "Funding"

type bybitExecution struct {
	ExecID      string `json:"execId"`
	OrderID     string `json:"orderId"`
	Symbol      string `json:"symbol"`
	Side        string `json:"side"`
	ExecType    string `json:"execType"`
	ExecPrice   string `json:"execPrice"`
	ExecQty     string `json:"execQty"`
	ExecValue   string `json:"execValue"`
	ExecFee     string `json:"execFee"`
	FeeCurrency string `json:"feeCurrency"`
	ExecTime    string `json:"execTime"`
	ClosedPnl   string `json:"closedPnl"`
	ClosedSize  string `json:"closedSize"`
}

// key identifies a row across overlapping reads, which return it unchanged.
// The execId alone is not unique: a funding settlement on a hedge-mode symbol
// gives its long and short legs the same id, time and symbol, and keeping
// one of them, a different one each read as the venue's order varies, moved
// the day's funding from one read to the next.
func (e bybitExecution) key() string {
	return e.ExecID + "|" + e.ExecTime + "|" + e.Symbol + "|" + e.ExecType + "|" + e.Side + "|" + e.ExecQty + "|" + e.ExecFee
}

type bybitExecReader struct {
	b        *Bybit
	category string
	filter   string
	seen     map[string]bool
	out      []bybitExecution
	requests int
}

// executions reads a category's execution list over [start, end], one window of
// at most seven days at a time, narrowed by the endpoint's own query filters,
// given as "&name=value" pairs.
func (b *Bybit) executions(ctx context.Context, category string, start, end time.Time, filter string) ([]bybitExecution, error) {
	r := &bybitExecReader{b: b, category: category, filter: filter, seen: map[string]bool{}}
	for winStart := start; winStart.Before(end); winStart = winStart.Add(bybitExecWindow) {
		winEnd := winStart.Add(bybitExecWindow)
		if winEnd.After(end) {
			winEnd = end
		}
		if err := r.read(ctx, winStart, winEnd); err != nil {
			return nil, err
		}
	}
	return r.out, nil
}

// read collects [start, end]. A full page is not paged through: Bybit's cursor
// can point back at the page it came with, and following it lost funding rows
// that share one settlement millisecond, a different few on every read. The
// range is halved instead until each half fits in one page; the halves share
// their midpoint and the dedupe drops the overlap.
func (r *bybitExecReader) read(ctx context.Context, start, end time.Time) error {
	rows, cursor, err := r.page(ctx, start, end, "")
	if err != nil {
		return err
	}
	if cursor == "" || len(rows) < bybitFillPageLimit {
		r.add(rows)
		return nil
	}
	if end.Sub(start) > bybitMinExecSplit {
		mid := start.Add(end.Sub(start) / 2)
		if err := r.read(ctx, start, mid); err != nil {
			return err
		}
		return r.read(ctx, mid, end)
	}
	return r.follow(ctx, start, end, rows, cursor)
}

// follow pages through a range too narrow to split, and fails rather than
// return part of it when the cursor stops moving.
func (r *bybitExecReader) follow(ctx context.Context, start, end time.Time, rows []bybitExecution, cursor string) error {
	r.add(rows)
	for page := 1; cursor != ""; page++ {
		if page >= bybitMaxFillPages {
			return fmt.Errorf("read bybit executions: more than %d pages in one second", bybitMaxFillPages)
		}
		next, nextCursor, err := r.page(ctx, start, end, cursor)
		if err != nil {
			return err
		}
		if len(next) == 0 {
			return nil
		}
		if nextCursor == cursor || (r.add(next) == 0 && nextCursor != "") {
			return errors.New("read bybit executions: cursor stalled")
		}
		cursor = nextCursor
	}
	return nil
}

func (r *bybitExecReader) page(ctx context.Context, start, end time.Time, cursor string) ([]bybitExecution, string, error) {
	if r.requests > 0 {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(bybitLogPagePace):
		}
	}
	r.requests++

	params := fmt.Sprintf("category=%s&startTime=%d&endTime=%d&limit=%d",
		r.category, start.UnixMilli(), end.UnixMilli(), bybitFillPageLimit) + r.filter
	if cursor != "" {
		params += "&cursor=" + cursor
	}

	body, err := r.b.doRequest(ctx, "GET", "/v5/execution/list", params)
	if err != nil {
		return nil, "", err
	}
	var resp struct {
		Result struct {
			NextPageCursor string           `json:"nextPageCursor"`
			List           []bybitExecution `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, "", fmt.Errorf("decode bybit executions: %w", err)
	}
	return resp.Result.List, resp.Result.NextPageCursor, nil
}

// add keeps the rows not seen yet and returns how many.
func (r *bybitExecReader) add(rows []bybitExecution) int {
	added := 0
	for _, e := range rows {
		k := e.key()
		if r.seen[k] {
			continue
		}
		r.seen[k] = true
		r.out = append(r.out, e)
		added++
	}
	return added
}

func (b *Bybit) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	execs, err := b.executions(ctx, "linear", start, end, "")
	if err != nil {
		return nil, err
	}

	var trades []*Trade
	for _, t := range execs {
		if t.ExecType == bybitExecFunding {
			continue
		}
		price, _ := strconv.ParseFloat(t.ExecPrice, 64)
		qty, _ := strconv.ParseFloat(t.ExecQty, 64)
		fee, _ := strconv.ParseFloat(t.ExecFee, 64)
		pnl, _ := strconv.ParseFloat(t.ClosedPnl, 64)
		execTime, _ := strconv.ParseInt(t.ExecTime, 10, 64)

		trades = append(trades, &Trade{
			ID:          t.ExecID,
			Symbol:      t.Symbol,
			Side:        strings.ToLower(t.Side),
			Price:       price,
			Quantity:    qty,
			Fee:         fee,
			FeeCurrency: "USDT",
			RealizedPnL: pnl,
			Timestamp:   time.UnixMilli(execTime),
			MarketType:  "swap",
		})
	}

	options, err := b.optionTrades(ctx, start, end)
	if err != nil {
		return nil, err
	}
	return append(trades, options...), nil
}

// optionTrades reads the option fills from the transaction log, as the
// history rebuild does: the execution list serves options one base coin at a
// time and defaults to BTC, so it cannot list them all. Fills share the swap
// bucket with the rebuilt days.
func (b *Bybit) optionTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	if reach := bybitMaxLogWindows * bybitLogWindow; end.Sub(start) > reach {
		start = end.Add(-reach)
	}
	rows, err := b.fetchTransactionLogFiltered(ctx, start, end, "&category=option&type=TRADE")
	if err != nil {
		return nil, fmt.Errorf("read bybit option fills: %w", err)
	}
	var trades []*Trade
	for _, r := range rows {
		if r.Category != "option" || r.Type != "TRADE" {
			continue
		}
		trades = append(trades, &Trade{
			ID:          r.ID,
			Symbol:      r.Symbol,
			Side:        strings.ToLower(r.Side),
			Price:       r.TradePrice,
			Quantity:    math.Abs(r.Qty),
			Fee:         r.Fee,
			FeeCurrency: r.Coin,
			Timestamp:   r.T,
			MarketType:  "swap",
		})
	}
	return trades, nil
}

// GetFundingFees reads the account's funding settlements. symbols is ignored:
// a position held through a day with no fill still pays funding on it.
func (b *Bybit) GetFundingFees(ctx context.Context, _ []string, since time.Time) ([]*FundingFee, error) {
	execs, err := b.executions(ctx, "linear", since, time.Now(), "&execType="+bybitExecFunding)
	if err != nil {
		return nil, err
	}

	var fees []*FundingFee
	for _, e := range execs {
		if e.ExecType != bybitExecFunding {
			continue
		}
		fee, _ := strconv.ParseFloat(e.ExecFee, 64)
		if fee == 0 {
			continue
		}
		ms, _ := strconv.ParseInt(e.ExecTime, 10, 64)
		// execFee is positive when the account paid; the contract is
		// negative when charged.
		fees = append(fees, &FundingFee{
			Amount:    -fee,
			Symbol:    e.Symbol,
			Timestamp: time.UnixMilli(ms).UTC(),
		})
	}
	return fees, nil
}

