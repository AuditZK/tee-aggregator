package connector

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	krakenFuturesAPI     = "https://futures.kraken.com"
	krakenFuturesDemoAPI = "https://demo-futures.kraken.com"

	krakenFuturesPathAccounts      = "/derivatives/api/v3/accounts"
	krakenFuturesPathOpenPositions = "/derivatives/api/v3/openpositions"
	krakenFuturesPathTickers       = "/derivatives/api/v3/tickers"
	krakenFuturesPathExecutions    = "/api/history/v3/executions"
	krakenFuturesPathAccountLog    = "/api/history/v3/account-log"

	// The venue silently caps a page at 1000 rows.
	krakenFuturesHistoryPageSize = 1000
	// Reaching the cap is an error, not a truncation: a silently short list is
	// indistinguishable from a quiet period. Same contract as
	// krakenMaxTradePages and igMaxTransactionPages.
	krakenFuturesMaxHistoryPages = 50
)

// KrakenFutures implements Connector for the Kraken Futures wallet: the
// holding (cash) wallet, the multi-collateral (flex) wallet and any legacy
// single-collateral margin account. Kraken Spot is a separate venue with
// separate keys; see Kraken. Every call is a GET, so a key with the General API
// permission at read-only is enough.
type KrakenFutures struct {
	apiKey    string
	apiSecret string
	client    *http.Client
	baseURL   string // krakenFuturesAPI in production; a fake server in tests

	historyPageSize int

	// cashflowNotes and fundingNotes carry the markers the last GetCashflows
	// and GetFundingFees raised.
	cashflowNotes noteList
	fundingNotes  noteList
}

// NewKrakenFutures creates a Kraken Futures connector.
func NewKrakenFutures(creds *Credentials) *KrakenFutures {
	return newKrakenFutures(creds, krakenFuturesAPI)
}

// NewKrakenFuturesDemo targets demo-futures.kraken.com, whose keys are
// separate from production's. Kraken announced that host's retirement for
// 14 July 2026.
func NewKrakenFuturesDemo(creds *Credentials) *KrakenFutures {
	return newKrakenFutures(creds, krakenFuturesDemoAPI)
}

func newKrakenFutures(creds *Credentials, baseURL string) *KrakenFutures {
	return &KrakenFutures{
		apiKey:    strings.TrimSpace(creds.APIKey),
		apiSecret: strings.TrimSpace(creds.APISecret),
		client: &http.Client{
			Timeout: 30 * time.Second,
			// An API never redirects, and following one would carry the key
			// and signature headers to wherever it points.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		baseURL:         baseURL,
		historyPageSize: krakenFuturesHistoryPageSize,
	}
}

func (k *KrakenFutures) Exchange() string {
	return "kraken_futures"
}

// DetectIsPaper follows the host: the factory only builds the production
// connector, and a demo key cannot authenticate there.
func (k *KrakenFutures) DetectIsPaper(_ context.Context) (bool, error) {
	return k.baseURL == krakenFuturesDemoAPI, nil
}

func (k *KrakenFutures) TestConnection(ctx context.Context) error {
	_, err := k.get(ctx, krakenFuturesPathAccounts, nil, true)
	return err
}

// CapabilityWarnings implements CapabilityWarner with the markers of the LAST
// GetCashflows and the LAST GetFundingFees.
func (k *KrakenFutures) CapabilityWarnings() []string {
	return append(k.cashflowNotes.get(), k.fundingNotes.get()...)
}

// krakenFuturesAuthent is the Authent header: base64(HMAC-SHA512(secret,
// SHA256(postData + nonce + path))). postData is the query string of a GET as
// it is sent, the body of a POST. The path is signed without the /derivatives
// prefix, and /api/history paths as they are.
// https://docs.kraken.com/api/docs/guides/futures-rest
func krakenFuturesAuthent(secret, path, postData, nonce string) (string, error) {
	key, err := base64.StdEncoding.DecodeString(secret)
	if err != nil {
		return "", fmt.Errorf("decode kraken futures api secret (must be base64): %w", err)
	}
	digest := sha256.Sum256([]byte(postData + nonce + strings.TrimPrefix(path, "/derivatives")))
	mac := hmac.New(sha512.New, key)
	mac.Write(digest[:])
	return base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// get sends one GET and returns the last response. It sends no Nonce header
// (optional): other processes read this key with nonces of their own, and one
// running ahead puts every other request under nonceBelowThreshold.
func (k *KrakenFutures) get(ctx context.Context, path string, params url.Values, signed bool) (httpResult, error) {
	query := params.Encode()
	endpoint := k.baseURL + path
	if query != "" {
		endpoint += "?" + query
	}

	var authent string
	if signed {
		var err error
		if authent, err = krakenFuturesAuthent(k.apiSecret, path, query, ""); err != nil {
			return httpResult{}, err
		}
	}

	res, err := retryHTTPResult(k.client, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		if signed {
			req.Header.Set("APIKey", k.apiKey)
			req.Header.Set("Authent", authent)
		}
		return req, nil
	})
	if err != nil {
		if apiErr := krakenFuturesRefusal(res); apiErr != nil {
			return res, apiErr
		}
		return res, err
	}
	if apiErr := krakenFuturesRefusal(res); apiErr != nil {
		return res, apiErr
	}
	if !json.Valid(res.Body) {
		return res, fmt.Errorf("%w: kraken futures answered with a body that is not JSON", ErrTransient)
	}
	return res, nil
}

// krakenFuturesRefusal reads the venue's own refusal out of a response:
// {"result":"error","error":"authenticationError"}, whatever the HTTP status.
// A 401 with no body is an authentication failure too (the history endpoints
// answer so). nil means the response carries no refusal.
func krakenFuturesRefusal(res httpResult) error {
	var env struct {
		Result string          `json:"result"`
		Error  json.RawMessage `json:"error"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if json.Unmarshal(res.Body, &env) == nil {
		code := krakenFuturesErrorCode(env.Error)
		if code == "" && len(env.Errors) > 0 {
			code = env.Errors[0].Message
		}
		if code == "" && env.Result == "error" {
			code = "unknownError"
		}
		if code != "" {
			return krakenFuturesAPIError(code)
		}
	}
	if res.Status == http.StatusUnauthorized {
		return krakenFuturesAPIError("authenticationError")
	}
	return nil
}

func krakenFuturesErrorCode(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(string(raw))
}

// krakenFuturesAPIError words each documented error code so the connect path
// (ClassifyConnectFailure) and the sync path (errsanitize) sort it the way the
// holder needs: a refused key is theirs to fix, a throttle or an outage is not.
// https://docs.kraken.com/openapi/futures-rest.yaml (schema Error)
func krakenFuturesAPIError(code string) error {
	switch code {
	case "authenticationError":
		return fmt.Errorf("kraken futures API error: invalid API key or signature (%s)", code)
	case "apiLimitExceeded":
		return fmt.Errorf("%w: kraken futures API error: rate limited (%s)", ErrTransient, code)
	case "nonceBelowThreshold", "nonceDuplicate":
		return fmt.Errorf("%w: kraken futures API error: request nonce rejected (%s)", ErrTransient, code)
	case "Server Error", "Unavailable", "marketUnavailable", "unknownError":
		return fmt.Errorf("%w: kraken futures API error: service unavailable (%s)", ErrTransient, code)
	case "accountInactive":
		return fmt.Errorf("kraken futures API error: no trading account, the futures account is inactive (%s)", code)
	default:
		return fmt.Errorf("kraken futures API error: %s", vendorErrorDetail(code))
	}
}

// krakenFuturesNum reads a figure the venue sends as a JSON number in some
// places and as a quoted decimal in others, and remembers whether it was there:
// an absent field and a zero are different answers.
type krakenFuturesNum struct {
	V       float64
	Present bool
}

func (n *krakenFuturesNum) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if s == "" || s == "null" {
		*n = krakenFuturesNum{}
		return nil
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return fmt.Errorf("kraken futures figure %q is not a number", vendorErrorDetail(s))
	}
	*n = krakenFuturesNum{V: v, Present: true}
	return nil
}

// krakenFuturesQuote is what the public tickers give for one contract.
type krakenFuturesQuote struct {
	mark  float64
	index float64
}

// krakenFuturesPrices holds the public tickers by contract symbol.
type krakenFuturesPrices map[string]krakenFuturesQuote

func (k *KrakenFutures) fetchPrices(ctx context.Context) (krakenFuturesPrices, error) {
	res, err := k.get(ctx, krakenFuturesPathTickers, nil, false)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Tickers []struct {
			Symbol     string           `json:"symbol"`
			MarkPrice  krakenFuturesNum `json:"markPrice"`
			IndexPrice krakenFuturesNum `json:"indexPrice"`
		} `json:"tickers"`
	}
	if err := json.Unmarshal(res.Body, &resp); err != nil {
		return nil, fmt.Errorf("decode kraken futures tickers: %w", err)
	}
	prices := make(krakenFuturesPrices, len(resp.Tickers))
	for _, t := range resp.Tickers {
		prices[strings.ToUpper(t.Symbol)] = krakenFuturesQuote{mark: t.MarkPrice.V, index: t.IndexPrice.V}
	}
	return prices, nil
}

// loadPrices is fetchPrices for a caller that cannot go on without them: an
// outage is ErrSpotPricingUnavailable, so the sync fails instead of valuing
// what it could not price at zero.
func (k *KrakenFutures) loadPrices(ctx context.Context) (krakenFuturesPrices, error) {
	prices, err := k.fetchPrices(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: kraken futures tickers: %v", ErrSpotPricingUnavailable, err)
	}
	return prices, nil
}

// pricesFor fetches the tickers only when something needs pricing: an account
// held entirely in USD costs no extra request.
func (k *KrakenFutures) pricesFor(ctx context.Context, assets []string) (krakenFuturesPrices, error) {
	if len(assets) == 0 {
		return nil, nil
	}
	return k.loadPrices(ctx)
}

func krakenFuturesAsset(s string) string {
	a := strings.ToUpper(strings.TrimSpace(s))
	if a == "BTC" {
		return "XBT"
	}
	return a
}

// usdPerUnit prices a collateral currency from the flexible perpetual on it
// (PF_ETHUSD, PF_EURUSD, ...), the inverse perpetual failing that. The index
// price is Kraken's own reference rate for the underlying; the mark price is
// the fallback.
func (p krakenFuturesPrices) usdPerUnit(asset string) (float64, bool) {
	a := krakenFuturesAsset(asset)
	if IsStablecoinUSD(a) {
		return 1, true
	}
	for _, prefix := range []string{"PF_", "PI_"} {
		q, ok := p[prefix+a+"USD"]
		if !ok {
			continue
		}
		if q.index > 0 {
			return q.index, true
		}
		if q.mark > 0 {
			return q.mark, true
		}
	}
	return 0, false
}

// Perpetuals are named P?_..., fixed-maturity contracts F?_...; the second
// letter is F for the flexible (linear) family and I for the inverse one.
func krakenFuturesMarketType(symbol string) string {
	s := strings.ToUpper(symbol)
	if len(s) >= 3 && s[0] == 'P' && s[2] == '_' {
		return MarketSwap
	}
	return MarketFutures
}

// krakenFuturesInverseBase returns the base coin an inverse contract settles
// in (PI_XBTUSD -> XBT, FI_ETHUSD_261225 -> ETH), or "" for any other contract.
func krakenFuturesInverseBase(symbol string) string {
	s := strings.ToUpper(symbol)
	if len(s) < 4 || s[1] != 'I' || s[2] != '_' || (s[0] != 'P' && s[0] != 'F') {
		return ""
	}
	pair, _, _ := strings.Cut(s[3:], "_")
	return strings.TrimSuffix(pair, "USD")
}

// krakenFuturesFlex is the multi-collateral wallet. The figures are USD.
type krakenFuturesFlex struct {
	portfolioValue  float64
	balanceValue    float64
	availableMargin float64
}

// krakenFuturesMargin is a legacy single-collateral margin account. Its
// figures are in the account's own currency.
type krakenFuturesMargin struct {
	name      string
	currency  string
	portfolio float64
	pnl       float64
	available float64
}

type krakenFuturesAccounts struct {
	cash    map[string]float64
	flex    *krakenFuturesFlex
	margins []krakenFuturesMargin
}

func (k *KrakenFutures) fetchAccounts(ctx context.Context) (*krakenFuturesAccounts, error) {
	res, err := k.get(ctx, krakenFuturesPathAccounts, nil, true)
	if err != nil {
		return nil, fmt.Errorf("fetch kraken futures accounts: %w", err)
	}
	return parseKrakenFuturesAccounts(res.Body)
}

// parseKrakenFuturesAccounts fails on anything it cannot value: an account of
// a type it does not know, or a wallet missing the figure equity is built from.
// Skipping either would persist an equity that looks measured and is not.
func parseKrakenFuturesAccounts(body []byte) (*krakenFuturesAccounts, error) {
	var resp struct {
		Accounts map[string]json.RawMessage `json:"accounts"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode kraken futures accounts: %w", err)
	}
	if resp.Accounts == nil {
		return nil, errors.New("decode kraken futures accounts: response carries no accounts")
	}

	names := make([]string, 0, len(resp.Accounts))
	for name := range resp.Accounts {
		names = append(names, name)
	}
	sort.Strings(names)

	out := &krakenFuturesAccounts{cash: map[string]float64{}}
	for _, name := range names {
		raw := resp.Accounts[name]
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return nil, fmt.Errorf("decode kraken futures account %s: %w", name, err)
		}
		kind := head.Type
		switch {
		case kind == "" && name == "cash":
			kind = "cashAccount"
		case kind == "" && name == "flex":
			kind = "multiCollateralMarginAccount"
		}

		switch kind {
		case "cashAccount":
			if err := out.readCash(raw); err != nil {
				return nil, err
			}
		case "multiCollateralMarginAccount":
			flex, err := readKrakenFuturesFlex(raw)
			if err != nil {
				return nil, err
			}
			out.flex = flex
		case "marginAccount":
			m, err := readKrakenFuturesMargin(name, raw)
			if err != nil {
				return nil, err
			}
			out.margins = append(out.margins, m)
		default:
			return nil, fmt.Errorf("decode kraken futures account %s: unrecognised type %q", name, vendorErrorDetail(kind))
		}
	}
	return out, nil
}

func (a *krakenFuturesAccounts) readCash(raw json.RawMessage) error {
	var c struct {
		Balances map[string]json.RawMessage `json:"balances"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return fmt.Errorf("decode kraken futures cash account: %w", err)
	}
	for ccy, v := range c.Balances {
		var n krakenFuturesNum
		if err := json.Unmarshal(v, &n); err != nil {
			return fmt.Errorf("decode kraken futures cash balance %s: %w", ccy, err)
		}
		if n.V != 0 {
			a.cash[krakenFuturesAsset(ccy)] += n.V
		}
	}
	return nil
}

func readKrakenFuturesFlex(raw json.RawMessage) (*krakenFuturesFlex, error) {
	var f struct {
		PortfolioValue  krakenFuturesNum `json:"portfolioValue"`
		BalanceValue    krakenFuturesNum `json:"balanceValue"`
		AvailableMargin krakenFuturesNum `json:"availableMargin"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("decode kraken futures flex account: %w", err)
	}
	for _, need := range []struct {
		name string
		n    krakenFuturesNum
	}{
		{"portfolioValue", f.PortfolioValue},
		{"balanceValue", f.BalanceValue},
		{"availableMargin", f.AvailableMargin},
	} {
		if !need.n.Present {
			return nil, fmt.Errorf("decode kraken futures flex account: %s is missing", need.name)
		}
	}

	return &krakenFuturesFlex{
		portfolioValue:  f.PortfolioValue.V,
		balanceValue:    f.BalanceValue.V,
		availableMargin: f.AvailableMargin.V,
	}, nil
}

func readKrakenFuturesMargin(name string, raw json.RawMessage) (krakenFuturesMargin, error) {
	var m struct {
		Currency  string `json:"currency"`
		Auxiliary *struct {
			PV  krakenFuturesNum `json:"pv"`
			PnL krakenFuturesNum `json:"pnl"`
			AF  krakenFuturesNum `json:"af"`
		} `json:"auxiliary"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return krakenFuturesMargin{}, fmt.Errorf("decode kraken futures margin account %s: %w", name, err)
	}
	if m.Auxiliary == nil || !m.Auxiliary.PV.Present {
		return krakenFuturesMargin{}, fmt.Errorf("decode kraken futures margin account %s: portfolio value is missing", name)
	}

	return krakenFuturesMargin{
		name:      name,
		currency:  krakenFuturesAsset(m.Currency),
		portfolio: m.Auxiliary.PV.V,
		pnl:       m.Auxiliary.PnL.V,
		available: m.Auxiliary.AF.V,
	}, nil
}

// assetsToPrice lists the currencies that hold value and are not USD.
func (a *krakenFuturesAccounts) assetsToPrice() []string {
	seen := map[string]bool{}
	var out []string
	add := func(ccy string) {
		if ccy == "" || IsStablecoinUSD(ccy) || seen[ccy] {
			return
		}
		seen[ccy] = true
		out = append(out, ccy)
	}
	for ccy := range a.cash {
		add(ccy)
	}
	for _, m := range a.margins {
		if m.portfolio != 0 || m.pnl != 0 || m.available != 0 {
			add(m.currency)
		}
	}
	sort.Strings(out)
	return out
}

// balance values the whole futures wallet in USD.
//
// The flex wallet states its own USD figures, so it needs no price. The
// portfolio value is taken as the venue states it, and the unrealised part is
// whatever it adds to the balance value: the documentation words
// portfolioValue both as "balance value plus unrealised PnL" and as "balance
// value plus total unrealised" (which includes unrealised funding), and this
// keeps equity less unrealised equal to the balance value under either.
// The cash and margin wallets hold bare quantities, priced off the tickers;
// what cannot be priced fails the balance rather than counting as zero.
func (a *krakenFuturesAccounts) balance(prices krakenFuturesPrices) (*Balance, error) {
	b := &Balance{Currency: "USD"}
	if a.flex != nil {
		b.Equity += a.flex.portfolioValue
		b.UnrealizedPnL += a.flex.portfolioValue - a.flex.balanceValue
		b.Available += a.flex.availableMargin
	}

	price := func(ccy string) (float64, error) {
		px, ok := prices.usdPerUnit(ccy)
		if !ok {
			return 0, fmt.Errorf("%w: kraken futures has no USD price for %s", ErrSpotPricingUnavailable, ccy)
		}
		return px, nil
	}

	for ccy, qty := range a.cash {
		px, err := price(ccy)
		if err != nil {
			return nil, err
		}
		b.Equity += qty * px
	}
	for _, m := range a.margins {
		if m.portfolio == 0 && m.pnl == 0 && m.available == 0 {
			continue
		}
		px, err := price(m.currency)
		if err != nil {
			return nil, err
		}
		b.Equity += m.portfolio * px
		b.UnrealizedPnL += m.pnl * px
		b.Available += m.available * px
	}
	return b, nil
}

func (k *KrakenFutures) GetBalance(ctx context.Context) (*Balance, error) {
	accounts, err := k.fetchAccounts(ctx)
	if err != nil {
		return nil, err
	}
	prices, err := k.pricesFor(ctx, accounts.assetsToPrice())
	if err != nil {
		return nil, err
	}
	return accounts.balance(prices)
}

// krakenFuturesOpenPosition is one row of /openpositions. size is signed on
// some contracts and side states the direction on all of them.
type krakenFuturesOpenPosition struct {
	Symbol        string           `json:"symbol"`
	Side          string           `json:"side"`
	Size          krakenFuturesNum `json:"size"`
	Price         krakenFuturesNum `json:"price"`
	UnrealizedPnl krakenFuturesNum `json:"unrealizedPnl"`
	PnlCurrency   string           `json:"pnlCurrency"`
}

func (p krakenFuturesOpenPosition) toPosition(prices krakenFuturesPrices) (*Position, error) {
	symbol := strings.ToUpper(p.Symbol)

	side := strings.ToLower(p.Side)
	if side != "long" && side != "short" {
		side = "long"
		if p.Size.V < 0 {
			side = "short"
		}
	}

	pnl := 0.0
	if p.UnrealizedPnl.V != 0 {
		ccy := p.pnlCurrency(symbol)
		px, ok := prices.usdPerUnit(ccy)
		if !ok {
			return nil, fmt.Errorf("%w: kraken futures has no USD price for %s", ErrSpotPricingUnavailable, ccy)
		}
		pnl = p.UnrealizedPnl.V * px
	}

	return &Position{
		Symbol:     symbol,
		Side:       side,
		Size:       math.Abs(p.Size.V),
		EntryPrice: p.Price.V,
		// A matured contract awaiting settlement has no ticker; the mark stays
		// zero rather than borrowing the entry price.
		MarkPrice:     prices[symbol].mark,
		UnrealizedPnL: pnl,
		MarketType:    krakenFuturesMarketType(symbol),
	}, nil
}

// pnlCurrency is the currency unrealizedPnl is stated in: the one chosen for a
// flex position (USD by default), the base coin for an inverse contract.
func (p krakenFuturesOpenPosition) pnlCurrency(symbol string) string {
	if ccy := krakenFuturesAsset(p.PnlCurrency); ccy != "" {
		return ccy
	}
	if base := krakenFuturesInverseBase(symbol); base != "" {
		return base
	}
	return "USD"
}

func (k *KrakenFutures) GetPositions(ctx context.Context) ([]*Position, error) {
	res, err := k.get(ctx, krakenFuturesPathOpenPositions, nil, true)
	if err != nil {
		return nil, fmt.Errorf("fetch kraken futures open positions: %w", err)
	}
	var resp struct {
		OpenPositions []krakenFuturesOpenPosition `json:"openPositions"`
	}
	if err := json.Unmarshal(res.Body, &resp); err != nil {
		return nil, fmt.Errorf("decode kraken futures open positions: %w", err)
	}

	positions := make([]*Position, 0, len(resp.OpenPositions))
	var prices krakenFuturesPrices
	for _, p := range resp.OpenPositions {
		if p.Size.V == 0 {
			continue
		}
		if prices == nil {
			if prices, err = k.loadPrices(ctx); err != nil {
				return nil, err
			}
		}
		position, err := p.toPosition(prices)
		if err != nil {
			return nil, err
		}
		positions = append(positions, position)
	}
	return positions, nil
}
