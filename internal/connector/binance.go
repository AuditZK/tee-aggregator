package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	binanceSpotAPI         = "https://api.binance.com"
	binanceFuturesAPI      = "https://fapi.binance.com"
	binanceCoinMFuturesAPI = "https://dapi.binance.com"
	binanceOptionsAPI      = "https://eapi.binance.com"

	// QUAL-001: extracted to remove duplication across signed-request sites.
	binancePathAccount = "/api/v3/account"
)

// Binance implements Connector for Binance exchange.
type Binance struct {
	apiKey    string
	apiSecret string
	client    *http.Client
	// mu guards the three fields below. GetBalance holds it throughout: the
	// instance is shared by every sync of the connection for an hour, and two
	// balance reads must not interleave their appends.
	mu sync.Mutex
	// cachedBreakdown carries the per-market split computed by the last
	// GetBalance, served by GetBalanceByMarket without extra API calls (the
	// midnight herd already rate-limits fapi; same pattern as IBKR).
	cachedBreakdown []*MarketBalance
	// capabilityWarnings carries key-scope gaps discovered by the last
	// GetBalance (CapabilityWarner) — e.g. -2015 on every fapi endpoint
	// while sapi reads fine means the key lacks the Futures scope and the
	// UM wallet is invisible.
	capabilityWarnings []string
	// coverage grades every wallet the last GetBalance tried to reach
	// (CoverageReporter). Scope note: it answers "did we reach what we
	// tried", not "did we try everything the account holds": the funding and
	// mining wallets are not fetched and therefore not listed.
	coverage []WalletCoverage
	// cashflowNotes carries the markers the last GetCashflows raised.
	cashflowNotes noteList
	// pmVerdict is whether the account runs in Portfolio Margin, as the last
	// GetBalance (or the first activity read, when none ran) found it. Every
	// activity read keys off it, so one sync probes papi at most once and an
	// account fapi answers never reaches papi at all.
	pmVerdict binancePMVerdict
	// pmBasis is the equity basis note of the last Portfolio Margin balance
	// read (EquityBasisReporter), handed out once.
	pmBasis EquityBasisNote
	// activityNotes carries the markers the last GetTrades/GetFundingFees
	// raised (pm_trades_unreadable).
	activityNotes noteList
	// pacer keeps the weight the paced reads (papi, and the Portfolio Margin
	// Pro reads on sapi, fapi and dapi) spend under
	// binancePacedBudgetPerMinute.
	pacer binanceWeightPacer
	// pmPro is what the last /sapi/v1/portfolio/account probe found: whether
	// the account is Portfolio Margin Pro (fapi answers, papi refuses), and
	// the pool's cross-check. Probed once per instance, never fatal.
	pmPro binancePMProState
	// umHeld is the initial margin the USDⓈ-M positions of the last balance
	// read held (binanceUMPositionMargin); umHeldKnown is false when that read
	// carried no position list (the /fapi/v2/balance fallback).
	umHeld      float64
	umHeldKnown bool
	// degradations are the causes the last GetBalance fell back to a coarser
	// split for (BalanceDegradationReporter).
	degradations []string
	// walletCheckTimeout bounds the one wallet-valuation call GetBalance
	// makes; zero means binanceWalletCheckTimeout.
	walletCheckTimeout time.Duration
}

// Binance wallet names. Their own vocabulary, not market types: cross and
// isolated margin are two wallets that both land in the margin market.
const (
	binanceWalletSpot     = "spot"
	binanceWalletUM       = "um_futures"
	binanceWalletCoinM    = "coinm_futures"
	binanceWalletCross    = "cross_margin"
	binanceWalletIsolated = "isolated_margin"
	binanceWalletEarn     = "simple_earn"
	binanceWalletOption   = "option"

	// Wallets GetBalance does not read: a transfer to one leaves the equity.
	binanceWalletFunding = "funding"
	binanceWalletMining  = "mining"
)

// Coverage implements CoverageReporter.
func (b *Binance) Coverage() []WalletCoverage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.coverage)
}

// noteWallet grades one wallet from the error its fetch returned. A nil error
// is a read whatever the balance held; anything else is a wallet we could not
// look into, which is not the same as one holding nothing.
func (b *Binance) noteWallet(wallet string, err error) {
	c := WalletCoverage{Wallet: wallet, Status: WalletRead}
	if err != nil {
		c.Status = WalletUnreadable
		c.Reason = vendorErrorDetail(err.Error())
	}
	b.coverage = append(b.coverage, c)
}

// NewBinance creates a new Binance connector
func NewBinance(creds *Credentials) *Binance {
	return &Binance{
		apiKey:    creds.APIKey,
		apiSecret: creds.APISecret,
		client:    &http.Client{Timeout: 30 * time.Second},
	}
}

// NewBinanceWithClient creates a Binance connector with a custom HTTP client.
// Used to inject a proxy-configured transport for geo-restricted regions.
func NewBinanceWithClient(creds *Credentials, client *http.Client) *Binance {
	if client.Timeout == 0 {
		client.Timeout = 30 * time.Second
	}
	return &Binance{
		apiKey:    creds.APIKey,
		apiSecret: creds.APISecret,
		client:    client,
	}
}

func (b *Binance) Exchange() string {
	return "binance"
}

func (b *Binance) sign(params url.Values) string {
	return signHMACHex(b.apiSecret, params.Encode())
}

func (b *Binance) doRequest(ctx context.Context, method, baseURL, path string, params url.Values, signed bool) ([]byte, error) {
	return retryHTTP(b.client, func() (*http.Request, error) {
		if signed {
			// Del before re-signing: on a retry attempt params still carries
			// the previous attempt's signature, which must not be part of the
			// next signed payload.
			params.Del("signature")
			// Binance's default recvWindow is 5000ms; through the egress proxy
			// a signed call regularly exceeds it and dies with -1021 (HTTP 400,
			// non-retryable) — observed as wallet reads silently dropping while
			// the rebuilder, which already sends 30000, read the same account
			// fine from the same IP.
			params.Set("recvWindow", "30000")
			params.Set("timestamp", strconv.FormatInt(time.Now().UnixMilli(), 10))
			params.Set("signature", b.sign(params))
		}

		reqURL := baseURL + path
		if len(params) > 0 {
			reqURL += "?" + params.Encode()
		}

		req, err := http.NewRequestWithContext(ctx, method, reqURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-MBX-APIKEY", b.apiKey)
		return req, nil
	})
}

func (b *Binance) TestConnection(ctx context.Context) error {
	params := url.Values{}
	_, err := b.doRequest(ctx, "GET", binanceSpotAPI, binancePathAccount, params, true)
	return err
}

func (b *Binance) GetBalance(ctx context.Context) (*Balance, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// One public ticker fetch, shared by every wallet that needs pricing (spot
	// alts, COIN-M collateral coins, margin BTC valuation). A transient failure
	// must fail the sync: a margin-heavy account valued without prices would
	// persist near-zero equity.
	// CONN-08: ANY failure class, not just ErrTransient. 451 (geo-block) and
	// 418 (IP ban) are absent from isRetryableStatus, so they arrived here
	// unwrapped and fell through to an empty map — which values every alt,
	// every COIN-M collateral coin and the whole margin BTC position at zero.
	priceMap, perr := FetchBinanceStylePriceMap(ctx, b.client, binanceSpotAPI)
	if perr != nil {
		return nil, fmt.Errorf("%w: binance spot tickers: %v", ErrSpotPricingUnavailable, perr)
	}

	b.cachedBreakdown = nil
	b.umHeld, b.umHeldKnown = 0, false
	b.degradations = nil

	earn, earnErr := b.getSimpleEarn(ctx)
	if errors.Is(earnErr, ErrTransient) {
		return nil, fmt.Errorf("simple earn balance: %w", earnErr)
	}

	spotBalance, err := b.getSpotBalance(ctx, priceMap, earn.flexibleAssets)
	if err != nil {
		return nil, fmt.Errorf("spot balance: %w", err)
	}
	total := spotBalance
	// total aliases spotBalance — snapshot the spot-only equity before the
	// wallet adds below mutate it through the shared pointer.
	nonUM := spotBalance.Equity

	// Non-spot wallets are best-effort ONLY for permission-style refusals (a
	// key without the futures/margin scope, a product never enabled). A
	// TRANSIENT failure (429/5xx/network — e.g. the midnight herd rate-limiting
	// fapi through the shared egress) must fail the whole sync instead:
	// silently dropping a wallet persisted snapshots short by the whole
	// wallet, and a failed sync is a retry while a wrong snapshot is a lie on
	// the curve.
	b.coverage = nil
	b.noteWallet(binanceWalletSpot, nil) // reached: getSpotBalance failing is fatal above

	var futures *Balance
	portfolioMargin := false
	b.capabilityWarnings = nil
	b.pmBasis = EquityBasisNote{}
	if fut, ferr := b.getFuturesBalance(ctx, priceMap); ferr == nil && fut != nil {
		total.Equity += fut.Equity
		total.UnrealizedPnL += fut.UnrealizedPnL
		futures = fut
		b.noteWallet(binanceWalletUM, nil)
	} else if errors.Is(ferr, ErrTransient) {
		return nil, fmt.Errorf("futures balance: %w", ferr)
	} else if pm, perr := b.portfolioMarginAfterRefusal(ctx, ferr, priceMap); errors.Is(perr, ErrTransient) {
		// A Portfolio Margin account read without papi one day would drop its
		// futures from that day's equity.
		return nil, fmt.Errorf("portfolio margin balance: %w", perr)
	} else if pm != nil {
		total.Equity += pm.Equity
		total.UnrealizedPnL += pm.UnrealizedPnL
		futures = pm
		portfolioMargin = true
		// The three wallets are one pool, read once: counting the sapi cross
		// margin read on top would book the same collateral twice.
		b.noteWallet(binanceWalletUM, nil)
		b.noteWallet(binanceWalletCoinM, nil)
		b.noteWallet(binanceWalletCross, nil)
	} else if isBinancePermissionRefusal(ferr) {
		// Permission-style refusal on the futures scope while the spot read
		// above succeeded with the same key: the UM wallet may hold value
		// (or debt) we cannot see. Not fatal — the sync proceeds on what the
		// key does cover — but surfaced so the frontend can ask the user to
		// tick "Enable Futures" on the key: an invisible UM wallet in debt
		// overstates the live equity by that debt.
		b.capabilityWarnings = append(b.capabilityWarnings, "futures_permission_missing")
		b.noteWallet(binanceWalletUM, ferr)
	} else {
		b.noteWallet(binanceWalletUM, ferr)
	}
	b.pmVerdict = binancePMNo
	if portfolioMargin {
		b.pmVerdict = binancePMYes
	}

	var crossEq, coinMEq float64
	var crossHeld bool
	if !portfolioMargin {
		if eq, cerr := b.getCoinMFuturesEquity(ctx, priceMap); cerr == nil {
			total.Equity += eq
			coinMEq = eq
			nonUM += eq
			b.noteWallet(binanceWalletCoinM, nil)
		} else if errors.Is(cerr, ErrTransient) {
			return nil, fmt.Errorf("coin-m balance: %w", cerr)
		} else {
			// Was dropped in silence: a permission-style refusal here removed the
			// wallet from the equity with no warning and no trace, and a
			// margin-heavy account can hold most of its capital in one of these.
			b.capabilityWarnings = append(b.capabilityWarnings, "coinm_unreadable")
			b.noteWallet(binanceWalletCoinM, cerr)
		}
		if eq, held, merr := b.getCrossMarginEquity(ctx, priceMap); merr == nil {
			total.Equity += eq
			crossEq, crossHeld = eq, held
			nonUM += eq
			b.noteWallet(binanceWalletCross, nil)
		} else if errors.Is(merr, ErrTransient) {
			return nil, fmt.Errorf("cross margin balance: %w", merr)
		} else {
			// Was dropped in silence: a permission-style refusal here removed the
			// wallet from the equity with no warning and no trace, and a
			// margin-heavy account can hold most of its capital in one of these.
			b.capabilityWarnings = append(b.capabilityWarnings, "cross_margin_unreadable")
			b.noteWallet(binanceWalletCross, merr)
		}
	}
	if eq, ierr := b.getIsolatedMarginEquity(ctx, priceMap); ierr == nil {
		total.Equity += eq
		nonUM += eq
		b.noteWallet(binanceWalletIsolated, nil)
	} else if errors.Is(ierr, ErrTransient) {
		return nil, fmt.Errorf("isolated margin balance: %w", ierr)
	} else {
		// Was dropped in silence: a permission-style refusal here removed the
		// wallet from the equity with no warning and no trace, and a
		// margin-heavy account can hold most of its capital in one of these.
		b.capabilityWarnings = append(b.capabilityWarnings, "isolated_margin_unreadable")
		b.noteWallet(binanceWalletIsolated, ierr)
	}

	if eq, oerr := b.getOptionsEquity(ctx, priceMap); oerr == nil {
		total.Equity += eq
		nonUM += eq
		b.noteWallet(binanceWalletOption, nil)
	} else if errors.Is(oerr, ErrTransient) {
		return nil, fmt.Errorf("options balance: %w", oerr)
	} else {
		// Coverage only, no capability warning: most accounts never opened
		// options, and the frontend turns any warning into "check your key".
		b.noteWallet(binanceWalletOption, oerr)
	}

	if earnErr == nil {
		eq := ValueSpotHoldingsUSD(earn.positions, priceMap)
		total.Equity += eq
		nonUM += eq
		b.noteWallet(binanceWalletEarn, nil)
	} else {
		b.capabilityWarnings = append(b.capabilityWarnings, "simple_earn_unreadable")
		b.noteWallet(binanceWalletEarn, earnErr)
	}

	// Options is left out: most accounts never opened it, and its refusal
	// would switch the total check off for nearly everyone.
	checkTotal := !slices.ContainsFunc(b.coverage, func(c WalletCoverage) bool {
		return c.Status == WalletUnreadable && c.Wallet != binanceWalletOption
	})
	b.capabilityWarnings = append(b.capabilityWarnings, b.walletCoverageMarkers(ctx, total.Equity, total.UnrealizedPnL, checkTotal)...)

	// Portfolio Margin Pro shows nothing above: fapi answers and the pool reads
	// as cross margin. Settled from /sapi/v1/portfolio/account, never fatal.
	if !portfolioMargin {
		pool := crossEq + coinMEq
		if futures != nil {
			pool += futures.Equity
		}
		b.settlePortfolioMarginPro(ctx, crossHeld, futures != nil, coinMEq, pool, priceMap)
		if split, ok := b.portfolioMarginProSplit(ctx, nonUM, crossEq, coinMEq, futures); ok {
			b.cachedBreakdown = split
			total.Available = 0
			for _, m := range split {
				total.Available += m.AvailableMargin
			}
			return total, nil
		}
	}

	// Per-market split, matching the history rebuilder's two-bucket convention
	// (its "spot" carries everything non-UM — spot, COIN-M, cross+iso margin —
	// with available=equity; "swap" is UM futures with the true free margin).
	// Diverging from that convention makes the margin curve jump at the seam
	// between rebuilt days and live days.
	if nonUM != 0 {
		b.cachedBreakdown = append(b.cachedBreakdown, &MarketBalance{
			MarketType: MarketSpot, Equity: nonUM, AvailableMargin: nonUM,
		})
	}
	if futures != nil && (futures.Equity != 0 || futures.Available != 0) {
		b.cachedBreakdown = append(b.cachedBreakdown, &MarketBalance{
			MarketType: MarketSwap, Equity: futures.Equity, AvailableMargin: futures.Available,
		})
	}

	// Available must mirror the buckets: the sync persists it as
	// breakdown.global.available_margin, which is the field the dashboard's
	// free-margin line reads. Left at the spot wallet's free stablecoins it
	// reads 0 for any account holding no loose stables (margin/futures-heavy
	// accounts), flattening the curve onto capital.
	total.Available = nonUM
	if futures != nil {
		total.Available += futures.Available
	}

	return total, nil
}

// GetBalanceByMarket returns the split cached by the last GetBalance call —
// no additional API calls (the midnight herd already rate-limits fapi).
func (b *Binance) GetBalanceByMarket(_ context.Context) ([]*MarketBalance, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.cachedBreakdown), nil
}

// CapabilityWarnings implements CapabilityWarner with the key-scope gaps the
// last GetBalance found and the flows the last GetCashflows could not value.
func (b *Binance) CapabilityWarnings() []string {
	b.mu.Lock()
	out := slices.Clone(b.capabilityWarnings)
	b.mu.Unlock()
	out = append(out, b.cashflowNotes.get()...)
	return append(out, b.activityNotes.get()...)
}

// getSpotBalance values the spot wallet. A flexible Earn position also shows
// in it as "LD" + its asset (LDUSDT); that line is left to the Earn read, which
// counts the position once. "LD" alone proves nothing: LDO is Lido's own coin.
func (b *Binance) getSpotBalance(ctx context.Context, priceMap map[string]float64, earnFlexible map[string]bool) (*Balance, error) {
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, binancePathAccount, params, true)
	if err != nil {
		return nil, err
	}

	var resp struct {
		Balances []struct {
			Asset  string `json:"asset"`
			Free   string `json:"free"`
			Locked string `json:"locked"`
		} `json:"balances"`
	}

	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}

	// Collect every non-zero holding, not just stablecoins. The old code summed
	// only USDT/BUSD/USD, so any account holding BTC/ETH/altcoins reported an
	// equity of ~0 (CONN-VALUE-001). ValueSpotHoldingsUSD prices them from the
	// shared ticker map (stablecoins 1:1).
	var holdings []SpotHolding
	var stableAvailable float64 // free stablecoins = liquid USD available
	for _, bal := range resp.Balances {
		free, _ := strconv.ParseFloat(bal.Free, 64)
		locked, _ := strconv.ParseFloat(bal.Locked, 64)
		total := free + locked
		if total <= 0 {
			continue
		}
		if a := strings.ToUpper(bal.Asset); strings.HasPrefix(a, "LD") && earnFlexible[a[2:]] {
			continue
		}
		holdings = append(holdings, SpotHolding{Asset: bal.Asset, Amount: total})
		if IsStablecoinUSD(bal.Asset) {
			stableAvailable += free
		}
	}

	return &Balance{
		Available: stableAvailable,
		Equity:    ValueSpotHoldingsUSD(holdings, priceMap),
		Currency:  "USDT",
	}, nil
}

// getCoinMFuturesEquity returns the COIN-M (coin-margined) futures equity in
// USD. Each collateral asset's margin balance (walletBalance + crossUnPnl, in
// the coin — e.g. BTC/ETH) is valued via priceMap. /dapi/v1/balance mirrors the
// USDⓈ-M /fapi/v2/balance shape. Best-effort: a key without COIN-M permission
// or an account that never enabled it returns an error the caller ignores.
func (b *Binance) getCoinMFuturesEquity(ctx context.Context, priceMap map[string]float64) (float64, error) {
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceCoinMFuturesAPI, "/dapi/v1/balance", params, true)
	if err != nil {
		return 0, err
	}

	var resp []struct {
		Asset      string `json:"asset"`
		Balance    string `json:"balance"`
		CrossUnPnl string `json:"crossUnPnl"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, err
	}

	var holdings []SpotHolding
	for _, a := range resp {
		bal, _ := strconv.ParseFloat(a.Balance, 64)
		upnl, _ := strconv.ParseFloat(a.CrossUnPnl, 64)
		if mb := bal + upnl; mb != 0 {
			holdings = append(holdings, SpotHolding{Asset: a.Asset, Amount: mb})
		}
	}
	return ValueSpotHoldingsUSD(holdings, priceMap), nil
}

// getOptionsEquity returns the options account equity in USD: per margin
// asset, its balance plus the mark value of the open options, so a long
// option's premium stays in the equity instead of reading as a loss.
func (b *Binance) getOptionsEquity(ctx context.Context, priceMap map[string]float64) (float64, error) {
	body, err := b.doRequest(ctx, "GET", binanceOptionsAPI, "/eapi/v1/marginAccount", url.Values{}, true)
	if err != nil {
		return 0, err
	}
	return parseBinanceOptionsEquity(body, priceMap)
}

func parseBinanceOptionsEquity(body []byte, priceMap map[string]float64) (float64, error) {
	var resp struct {
		Asset []struct {
			Asset  string `json:"asset"`
			Equity string `json:"equity"`
		} `json:"asset"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, fmt.Errorf("decode options account: %w", err)
	}
	var holdings []SpotHolding
	for _, a := range resp.Asset {
		if eq, _ := strconv.ParseFloat(a.Equity, 64); eq != 0 {
			holdings = append(holdings, SpotHolding{Asset: a.Asset, Amount: eq})
		}
	}
	return ValueSpotHoldingsUSD(holdings, priceMap), nil
}

// binanceEarnMaxPages bounds the Simple Earn position pages one balance read
// follows, at binanceEarnPageSize positions each.
const (
	binanceEarnPageSize = 100
	binanceEarnMaxPages = 20
)

// binanceEarn is the Simple Earn wallet: its flexible and locked positions,
// each in its own asset, and the assets held flexibly.
type binanceEarn struct {
	positions      []SpotHolding
	flexibleAssets map[string]bool
}

// getSimpleEarn reads the Simple Earn wallet. Money moved from spot into Earn
// is not a withdrawal: left out, an account parked in Earn read as empty.
func (b *Binance) getSimpleEarn(ctx context.Context) (binanceEarn, error) {
	flexible, err := b.simpleEarnPositions(ctx, "/sapi/v1/simple-earn/flexible/position")
	if err != nil {
		return binanceEarn{}, err
	}
	locked, err := b.simpleEarnPositions(ctx, "/sapi/v1/simple-earn/locked/position")
	if err != nil {
		return binanceEarn{}, err
	}
	out := binanceEarn{positions: append(flexible, locked...), flexibleAssets: map[string]bool{}}
	for _, h := range flexible {
		out.flexibleAssets[strings.ToUpper(h.Asset)] = true
	}
	return out, nil
}

// simpleEarnPositions reads every page of one Simple Earn position list. The
// flexible list states totalAmount, the locked one amount.
func (b *Binance) simpleEarnPositions(ctx context.Context, path string) ([]SpotHolding, error) {
	var out []SpotHolding
	for page := 1; page <= binanceEarnMaxPages; page++ {
		params := url.Values{"current": {strconv.Itoa(page)}, "size": {strconv.Itoa(binanceEarnPageSize)}}
		body, err := b.doRequest(ctx, "GET", binanceSpotAPI, path, params, true)
		if err != nil {
			return nil, err
		}
		var resp struct {
			Rows []struct {
				Asset       string `json:"asset"`
				TotalAmount string `json:"totalAmount"`
				Amount      string `json:"amount"`
			} `json:"rows"`
			Total int `json:"total"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("decode %s: %w", path, err)
		}
		for _, r := range resp.Rows {
			qty := r.TotalAmount
			if qty == "" {
				qty = r.Amount
			}
			if v, _ := strconv.ParseFloat(qty, 64); v > 0 {
				out = append(out, SpotHolding{Asset: r.Asset, Amount: v})
			}
		}
		if len(resp.Rows) < binanceEarnPageSize || page*binanceEarnPageSize >= resp.Total {
			return out, nil
		}
	}
	return nil, fmt.Errorf("%s: more than %d positions", path, binanceEarnPageSize*binanceEarnMaxPages)
}

// getCrossMarginEquity returns the cross margin wallet's net equity in USD:
// totalNetAssetOfBtc (assets − borrowed liabilities, in BTC) × BTCUSDT.
// held is whether the wallet holds or owes anything at all (gross), which a
// net of zero does not say.
func (b *Binance) getCrossMarginEquity(ctx context.Context, priceMap map[string]float64) (eq float64, held bool, err error) {
	return b.marginNetEquityUSD(ctx, "/sapi/v1/margin/account", priceMap)
}

// getIsolatedMarginEquity returns the isolated margin wallet's net equity in
// USD (same totalNetAssetOfBtc shape, aggregated across all isolated pairs).
func (b *Binance) getIsolatedMarginEquity(ctx context.Context, priceMap map[string]float64) (float64, error) {
	eq, _, err := b.marginNetEquityUSD(ctx, "/sapi/v1/margin/isolated/account", priceMap)
	return eq, err
}

// marginNetEquityUSD reads a SAPI margin account endpoint that reports
// totalNetAssetOfBtc (net of borrowed funds, in BTC) and converts it to USD via
// the BTCUSDT price. Best-effort: a key without margin permission errors and
// the caller skips it.
func (b *Binance) marginNetEquityUSD(ctx context.Context, path string, priceMap map[string]float64) (float64, bool, error) {
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, path, params, true)
	if err != nil {
		return 0, false, err
	}

	var resp struct {
		TotalAssetOfBtc     string `json:"totalAssetOfBtc"`
		TotalLiabilityOfBtc string `json:"totalLiabilityOfBtc"`
		TotalNetAssetOfBtc  string `json:"totalNetAssetOfBtc"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, false, err
	}

	held := !isZeroAmount(resp.TotalAssetOfBtc) || !isZeroAmount(resp.TotalLiabilityOfBtc) || !isZeroAmount(resp.TotalNetAssetOfBtc)
	netBtc, _ := strconv.ParseFloat(resp.TotalNetAssetOfBtc, 64)
	if netBtc == 0 {
		return 0, held, nil
	}
	return netBtc * priceMap["BTCUSDT"], held, nil
}

func (b *Binance) getFuturesBalance(ctx context.Context, priceMap map[string]float64) (*Balance, error) {
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceFuturesAPI, "/fapi/v2/account", params, true)
	if err != nil {
		// /fapi/v2/account is being retired by Binance and already errors for
		// some accounts while /fapi/v2/balance still answers (observed in the
		// field: a sub-account's USDⓈ-M wallet silently vanished from the
		// summed equity because the caller treats this read as best-effort). Fall back to the balance endpoint before giving up.
		return b.getFuturesBalanceFromBalanceEndpoint(ctx)
	}

	// totalMarginBalance already folds in unrealized PnL and every margin asset
	// in multi-asset mode, so it is the true USDⓈ-M futures equity — strictly
	// better than the previous "USDT wallet balance only" read, which dropped
	// non-USDT collateral. It never overlaps the spot wallet, so summing the two
	// in GetBalance does not double-count.
	var resp struct {
		TotalWalletBalance    string                      `json:"totalWalletBalance"`
		TotalMarginBalance    string                      `json:"totalMarginBalance"`
		TotalUnrealizedProfit string                      `json:"totalUnrealizedProfit"`
		AvailableBalance      string                      `json:"availableBalance"`
		Assets                []binanceFuturesAssetRow    `json:"assets"`
		Positions             []binanceFuturesPositionRow `json:"positions"`
	}

	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}

	equity, _ := strconv.ParseFloat(resp.TotalMarginBalance, 64)
	unrealized, _ := strconv.ParseFloat(resp.TotalUnrealizedProfit, 64)
	available, _ := strconv.ParseFloat(resp.AvailableBalance, 64)

	// In single-asset mode the totals count USDT alone: a USDC or BNFCR margin
	// wallet would read as its USDT leftover. Measured before shipping across
	// every connected Binance account: none held collateral outside its
	// totals, so no live equity jumps on the change.
	if binanceTotalsCoverUSDTOnly(resp.TotalWalletBalance, resp.Assets) {
		for _, a := range resp.Assets {
			if strings.EqualFold(a.Asset, "USDT") {
				continue
			}
			equity += binanceMarginAssetUSD(a.Asset, a.MarginBalance, priceMap)
			unrealized += binanceMarginAssetUSD(a.Asset, a.UnrealizedProfit, priceMap)
			available += binanceMarginAssetUSD(a.Asset, a.AvailableBalance, priceMap)
		}
	}

	// /fapi/v2/account is being retired and returns HTTP 200 with an empty
	// totalMarginBalance for some accounts — NOT an error, so the fallback
	// above never fires (observed in the field: a funded USDⓈ-M master account
	// read as zero while /fapi/v2/balance still answered its balance). A
	// genuine zero and a degraded-empty response are indistinguishable here, so
	// when the account endpoint reports nothing, cross-check the balance
	// endpoint and prefer it when it finds funds; a truly empty futures wallet
	// still reads 0 from both.
	if equity == 0 {
		if bal, berr := b.getFuturesBalanceFromBalanceEndpoint(ctx); berr == nil && bal.Equity > 0 {
			return bal, nil
		}
	}

	// The positions count only with the answer they came in: the balance
	// endpoint taken above carries none, and a Pro split on this degraded
	// answer's list would hold nothing and read the whole pool as free.
	b.umHeld, b.umHeldKnown = binanceUMPositionMargin(resp.Positions), true

	return &Balance{
		Available:     available,
		Equity:        equity,
		UnrealizedPnL: unrealized,
		Currency:      "USDT",
	}, nil
}

// getFuturesBalanceFromBalanceEndpoint sums the stable-asset wallet balances
// and cross unrealized PnL from /fapi/v2/balance — the same read the history
// rebuilder uses. Slightly narrower than /fapi/v2/account (non-stable
// collateral in multi-asset mode is not priced here) but proven to answer on
// accounts where the account endpoint fails.
func (b *Binance) getFuturesBalanceFromBalanceEndpoint(ctx context.Context) (*Balance, error) {
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceFuturesAPI, "/fapi/v2/balance", params, true)
	if err != nil {
		return nil, err
	}

	var rows []struct {
		Asset            string `json:"asset"`
		Balance          string `json:"balance"`
		CrossUnPnl       string `json:"crossUnPnl"`
		AvailableBalance string `json:"availableBalance"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, err
	}

	out := &Balance{Currency: "USDT"}
	for _, a := range rows {
		if !IsStablecoinUSD(a.Asset) {
			continue
		}
		bal, _ := strconv.ParseFloat(a.Balance, 64)
		upnl, _ := strconv.ParseFloat(a.CrossUnPnl, 64)
		avail, _ := strconv.ParseFloat(a.AvailableBalance, 64)
		out.Equity += bal + upnl
		out.UnrealizedPnL += upnl
		out.Available += avail
	}
	return out, nil
}

func (b *Binance) GetPositions(ctx context.Context) ([]*Position, error) {
	if b.portfolioMarginVerdict() == binancePMYes {
		// fapi refuses a Portfolio Margin key: asking it first is a wasted call.
		body, err := b.papiGet(ctx, "/papi/v1/um/positionRisk", url.Values{})
		if err != nil {
			return nil, err
		}
		return parseBinancePositions(body)
	}
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceFuturesAPI, "/fapi/v2/positionRisk", params, true)
	if isBinancePermissionRefusal(err) {
		if pmBody, pmErr := b.papiGet(ctx, "/papi/v1/um/positionRisk", url.Values{}); pmErr == nil {
			body, err = pmBody, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return parseBinancePositions(body)
}

// parseBinancePositions reads a positionRisk answer, fapi's and papi's UM one
// sharing the shape.
func parseBinancePositions(body []byte) ([]*Position, error) {
	var resp []struct {
		Symbol           string `json:"symbol"`
		PositionAmt      string `json:"positionAmt"`
		EntryPrice       string `json:"entryPrice"`
		MarkPrice        string `json:"markPrice"`
		UnRealizedProfit string `json:"unRealizedProfit"`
		PositionSide     string `json:"positionSide"`
	}

	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}

	var positions []*Position
	for _, p := range resp {
		size, _ := strconv.ParseFloat(p.PositionAmt, 64)
		if size == 0 {
			continue
		}

		entry, _ := strconv.ParseFloat(p.EntryPrice, 64)
		mark, _ := strconv.ParseFloat(p.MarkPrice, 64)
		unrealized, _ := strconv.ParseFloat(p.UnRealizedProfit, 64)

		side := "long"
		if size < 0 {
			side = "short"
			size = -size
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

// GetTrades reads the spot fills, then the UM fills from fapi or, on a
// Portfolio Margin account, the UM, COIN-M and margin fills from papi. On a
// Portfolio Margin Pro account it adds the pool's margin fills from sapi to
// the fapi UM fills. A failed papi or sapi read returns the fills read so
// far with the error, and raises pm_trades_unreadable: the sync keeps the
// day, and the gap is on record. A context scoped by WithTradeMarkets skips
// the markets it leaves out (the recount reads swap only).
func (b *Binance) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	var allTrades []*Trade
	b.activityNotes.set(nil)

	spotWanted := TradeMarketWanted(ctx, MarketSpot)

	// Spot trades
	if spotWanted {
		spotTrades, err := b.getSpotTrades(ctx, start, end)
		if err == nil {
			allTrades = append(allTrades, spotTrades...)
		}
	}

	verdict := b.portfolioMarginVerdict()
	if verdict != binancePMYes {
		// Futures trades
		futuresTrades, err := b.getFuturesTrades(ctx, start, end)
		if err == nil {
			allTrades = append(allTrades, futuresTrades...)
			if pro, _ := b.portfolioMarginProState(); pro == binancePMYes && spotWanted {
				// Portfolio Margin Pro: UM fills read on fapi above, the pool's
				// margin fills on sapi.
				marginTrades, merr := b.getPortfolioMarginProMarginTrades(ctx, start, end)
				allTrades = append(allTrades, marginTrades...)
				if merr != nil {
					b.activityNotes.add(binancePMTradesUnreadable)
					return allTrades, fmt.Errorf("portfolio margin pro trades: %w", merr)
				}
			}
			return allTrades, nil
		}
		if verdict == binancePMNo || !b.probePortfolioMargin(ctx, err) {
			return allTrades, nil
		}
	}

	pmTrades, err := b.getPortfolioMarginTrades(ctx, start, end)
	allTrades = append(allTrades, pmTrades...)
	if err != nil {
		b.activityNotes.add(binancePMTradesUnreadable)
		return allTrades, fmt.Errorf("portfolio margin trades: %w", err)
	}
	return allTrades, nil
}

func (b *Binance) getSpotTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	// Get active trading pairs first
	params := url.Values{}
	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, binancePathAccount, params, true)
	if err != nil {
		return nil, err
	}

	var account struct {
		Balances []struct {
			Asset string `json:"asset"`
			Free  string `json:"free"`
		} `json:"balances"`
	}
	json.Unmarshal(body, &account)

	// Get trades for USDT pairs of assets with balance
	var trades []*Trade
	for _, bal := range account.Balances {
		free, _ := strconv.ParseFloat(bal.Free, 64)
		if free < 0.001 || bal.Asset == "USDT" {
			continue
		}

		symbol := bal.Asset + "USDT"
		symbolTrades, err := b.getSpotTradesForSymbol(ctx, symbol, start, end)
		if err == nil {
			trades = append(trades, symbolTrades...)
		}
	}

	return trades, nil
}

func (b *Binance) getSpotTradesForSymbol(ctx context.Context, symbol string, start, end time.Time) ([]*Trade, error) {
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("startTime", strconv.FormatInt(start.UnixMilli(), 10))
	params.Set("endTime", strconv.FormatInt(end.UnixMilli(), 10))
	params.Set("limit", "1000")

	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, "/api/v3/myTrades", params, true)
	if err != nil {
		return nil, err
	}

	var resp []binanceSpotFill
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return binanceSpotFillTrades(resp), nil
}

// binanceSpotFill is one fill of /api/v3/myTrades, the shape papi's
// /papi/v1/margin/myTrades shares.
type binanceSpotFill struct {
	ID              int64  `json:"id"`
	Symbol          string `json:"symbol"`
	Price           string `json:"price"`
	Qty             string `json:"qty"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commissionAsset"`
	Time            int64  `json:"time"`
	IsBuyer         bool   `json:"isBuyer"`
}

// binanceSpotFillTrades maps spot-shaped fills into the spot market, the fee
// left in its commission asset as the spot path always has.
func binanceSpotFillTrades(resp []binanceSpotFill) []*Trade {
	var trades []*Trade
	for _, t := range resp {
		price, _ := strconv.ParseFloat(t.Price, 64)
		qty, _ := strconv.ParseFloat(t.Qty, 64)
		fee, _ := strconv.ParseFloat(t.Commission, 64)

		side := "sell"
		if t.IsBuyer {
			side = "buy"
		}

		trades = append(trades, &Trade{
			ID:          strconv.FormatInt(t.ID, 10),
			Symbol:      t.Symbol,
			Side:        side,
			Price:       price,
			Quantity:    qty,
			Fee:         fee,
			FeeCurrency: t.CommissionAsset,
			Timestamp:   time.UnixMilli(t.Time),
			MarketType:  "spot",
		})
	}

	return trades
}

// userTrades returns at most 1000 fills per call and refuses a range wider
// than seven days; binanceMinFillSplit is the narrowest range a full page is
// split into.
const (
	binanceFillPageLimit = 1000
	binanceFillWindow    = 7 * 24 * time.Hour
	binanceMinFillSplit  = time.Second
)

type binanceFuturesFill struct {
	ID              int64  `json:"id"`
	Symbol          string `json:"symbol"`
	Price           string `json:"price"`
	Qty             string `json:"qty"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commissionAsset"`
	Time            int64  `json:"time"`
	Side            string `json:"side"`
	RealizedPnl     string `json:"realizedPnl"`
}

// getFuturesTrades reads the UM fills over [start, end], seven days at a time.
// A page that comes back full is not the whole range: the call has no cursor
// to continue from, so the range is halved until each half fits, the halves
// sharing their midpoint and the fill id dropping the overlap.
func (b *Binance) getFuturesTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	fills, err := readBinanceWindows(start, end, binanceFillWindow, binanceFillPageLimit, "binance futures fills",
		func(from, to time.Time) ([]binanceFuturesFill, error) { return b.futuresFillPage(ctx, from, to) },
		func(f binanceFuturesFill) string { return strconv.FormatInt(f.ID, 10) })
	if err != nil {
		return nil, err
	}
	return binanceUMFillTrades(fills), nil
}

// readBinanceWindows reads [start, end] through a call that refuses a range
// wider than window and returns at most limit rows with no cursor. A page
// that comes back full is not the whole range: it is halved until each half
// fits, the halves sharing their midpoint and key dropping the overlap.
func readBinanceWindows[T any](start, end time.Time, window time.Duration, limit int, what string, page func(from, to time.Time) ([]T, error), key func(T) string) ([]T, error) {
	seen := map[string]bool{}
	var rows []T
	var read func(from, to time.Time) error
	read = func(from, to time.Time) error {
		got, err := page(from, to)
		if err != nil {
			return err
		}
		if len(got) >= limit && to.Sub(from) > binanceMinFillSplit {
			mid := from.Add(to.Sub(from) / 2)
			if err := read(from, mid); err != nil {
				return err
			}
			return read(mid, to)
		}
		if len(got) >= limit {
			return fmt.Errorf("read %s: more than %d in one second", what, limit)
		}
		for _, r := range got {
			if k := key(r); !seen[k] {
				seen[k] = true
				rows = append(rows, r)
			}
		}
		return nil
	}
	for winStart := start; winStart.Before(end); winStart = winStart.Add(window) {
		winEnd := winStart.Add(window)
		if winEnd.After(end) {
			winEnd = end
		}
		if err := read(winStart, winEnd); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// binanceUMFillTrades maps USDⓈ-M fills, fapi's or papi's, into the swap
// market.
func binanceUMFillTrades(fills []binanceFuturesFill) []*Trade {
	trades := make([]*Trade, 0, len(fills))
	for _, t := range fills {
		price, _ := strconv.ParseFloat(t.Price, 64)
		qty, _ := strconv.ParseFloat(t.Qty, 64)
		fee, _ := strconv.ParseFloat(t.Commission, 64)
		pnl, _ := strconv.ParseFloat(t.RealizedPnl, 64)

		trades = append(trades, &Trade{
			ID:          strconv.FormatInt(t.ID, 10),
			Symbol:      t.Symbol,
			Side:        strings.ToLower(t.Side),
			Price:       price,
			Quantity:    qty,
			Fee:         fee,
			FeeCurrency: t.CommissionAsset,
			RealizedPnL: pnl,
			Timestamp:   time.UnixMilli(t.Time),
			MarketType:  "swap",
		})
	}
	return trades
}

func (b *Binance) futuresFillPage(ctx context.Context, from, to time.Time) ([]binanceFuturesFill, error) {
	params := url.Values{}
	params.Set("startTime", strconv.FormatInt(from.UnixMilli(), 10))
	params.Set("endTime", strconv.FormatInt(to.UnixMilli(), 10))
	params.Set("limit", strconv.Itoa(binanceFillPageLimit))

	body, err := b.doRequest(ctx, "GET", binanceFuturesAPI, "/fapi/v1/userTrades", params, true)
	if err != nil {
		return nil, err
	}
	var page []binanceFuturesFill
	if err := json.Unmarshal(body, &page); err != nil {
		return nil, fmt.Errorf("decode binance futures fills: %w", err)
	}
	return page, nil
}

// binanceTransferWallets maps each universal-transfer type to the wallets it
// moves value between. Whether a type is a cashflow is not a property of the
// type: it depends on which wallets the equity measures (binanceTransferSign).
var binanceTransferWallets = map[string][2]string{
	"MAIN_UMFUTURE":         {binanceWalletSpot, binanceWalletUM},
	"UMFUTURE_MAIN":         {binanceWalletUM, binanceWalletSpot},
	"MAIN_CMFUTURE":         {binanceWalletSpot, binanceWalletCoinM},
	"CMFUTURE_MAIN":         {binanceWalletCoinM, binanceWalletSpot},
	"MAIN_MARGIN":           {binanceWalletSpot, binanceWalletCross},
	"MARGIN_MAIN":           {binanceWalletCross, binanceWalletSpot},
	"UMFUTURE_MARGIN":       {binanceWalletUM, binanceWalletCross},
	"MARGIN_UMFUTURE":       {binanceWalletCross, binanceWalletUM},
	"CMFUTURE_MARGIN":       {binanceWalletCoinM, binanceWalletCross},
	"MARGIN_CMFUTURE":       {binanceWalletCross, binanceWalletCoinM},
	"ISOLATEDMARGIN_MARGIN": {binanceWalletIsolated, binanceWalletCross},
	"MARGIN_ISOLATEDMARGIN": {binanceWalletCross, binanceWalletIsolated},
	"MAIN_ISOLATED_MARGIN":  {binanceWalletSpot, binanceWalletIsolated},
	"ISOLATED_MARGIN_MAIN":  {binanceWalletIsolated, binanceWalletSpot},
	"MAIN_FUNDING":          {binanceWalletSpot, binanceWalletFunding},
	"FUNDING_MAIN":          {binanceWalletFunding, binanceWalletSpot},
	"UMFUTURE_FUNDING":      {binanceWalletUM, binanceWalletFunding},
	"FUNDING_UMFUTURE":      {binanceWalletFunding, binanceWalletUM},
	"CMFUTURE_FUNDING":      {binanceWalletCoinM, binanceWalletFunding},
	"FUNDING_CMFUTURE":      {binanceWalletFunding, binanceWalletCoinM},
	"MARGIN_FUNDING":        {binanceWalletCross, binanceWalletFunding},
	"FUNDING_MARGIN":        {binanceWalletFunding, binanceWalletCross},
	"MAIN_OPTION":           {binanceWalletSpot, binanceWalletOption},
	"OPTION_MAIN":           {binanceWalletOption, binanceWalletSpot},
	"UMFUTURE_OPTION":       {binanceWalletUM, binanceWalletOption},
	"OPTION_UMFUTURE":       {binanceWalletOption, binanceWalletUM},
	"MARGIN_OPTION":         {binanceWalletCross, binanceWalletOption},
	"OPTION_MARGIN":         {binanceWalletOption, binanceWalletCross},
	"MAIN_MINING":           {binanceWalletSpot, binanceWalletMining},
	"MINING_MAIN":           {binanceWalletMining, binanceWalletSpot},
}

// binanceLiveWallets are the wallets GetBalance sums into the equity.
var binanceLiveWallets = []string{binanceWalletSpot, binanceWalletUM, binanceWalletCoinM, binanceWalletCross, binanceWalletIsolated, binanceWalletOption}

// binanceTransferSign is +1 when the transfer brings value into the measured
// wallets, -1 when it takes value out, 0 when it moves value between two of
// them or between two it does not measure.
func binanceTransferSign(typ string, measured map[string]bool) float64 {
	w, ok := binanceTransferWallets[typ]
	if !ok {
		return 0
	}
	from, to := measured[w[0]], measured[w[1]]
	switch {
	case to && !from:
		return +1
	case from && !to:
		return -1
	}
	return 0
}

// measuredWallets is what the last GetBalance actually read. A wallet the key
// cannot open is outside the equity, so money moved into it did leave. With no
// balance read yet (an operator dump of cashflows alone), every live wallet
// counts.
func (b *Binance) measuredWallets() map[string]bool {
	b.mu.Lock()
	coverage := slices.Clone(b.coverage)
	b.mu.Unlock()
	out := map[string]bool{}
	if len(coverage) == 0 {
		for _, w := range binanceLiveWallets {
			out[w] = true
		}
		return out
	}
	for _, c := range coverage {
		if c.Status == WalletRead {
			out[c.Wallet] = true
		}
	}
	return out
}

func (b *Binance) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	var flows []*Cashflow
	err := b.collectCashflows(ctx, since, func(string) func(time.Time, float64) {
		return func(t time.Time, usd float64) {
			flows = append(flows, &Cashflow{Amount: usd, Currency: "USDT", Timestamp: t})
		}
	}, nil)
	if err != nil {
		return nil, err
	}
	return flows, nil
}

// collectCashflows reads every ledger that books a Binance cashflow and hands
// each non-zero flow to sink(source). valued, when set, sees the asset of each
// flow just before its sink runs: every fetcher values the flow inline in the
// call that books it.
func (b *Binance) collectCashflows(ctx context.Context, since time.Time, sink func(source string) func(time.Time, float64), valued func(coin string)) error {
	now := time.Now().UTC()
	bind := func(source string) func(time.Time, float64) {
		emit := sink(source)
		return func(t time.Time, usd float64) {
			if usd != 0 {
				emit(t, usd)
			}
		}
	}

	// Price map only fetched lazily, on the first non-stable coin seen. A
	// flow no price can value is left out rather than booked at a guess, and
	// named in the warnings so its absence from the returns is visible.
	var priceMap map[string]float64
	unpriced := unpricedAssets{}
	usdValue := func(coin string, qty float64) float64 {
		if valued != nil {
			valued(coin)
		}
		if IsStablecoinUSD(coin) {
			return qty
		}
		if priceMap == nil {
			pm, perr := FetchBinanceStylePriceMap(ctx, b.client, binanceSpotAPI)
			if perr != nil {
				pm = map[string]float64{}
			}
			priceMap = pm
		}
		if p := priceMap[strings.ToUpper(coin)+"USDT"]; p > 0 {
			return qty * p
		}
		if qty != 0 {
			unpriced.add(coin)
		}
		return 0
	}
	rewardsRead := true
	defer func() {
		marks := unpriced.markers("binance")
		if !rewardsRead {
			marks = append(marks, binanceRewardsUnread)
		}
		b.cashflowNotes.set(marks)
	}()

	measured := b.measuredWallets()
	// On-chain flows are load-bearing: a broken deposit feed silently books
	// every inflow as trading gain, so their errors fail the fetch.
	if err := b.fetchOnChainDeposits(ctx, since, now, measured, bind("onchain_deposit"), usdValue); err != nil {
		return err
	}
	if err := b.fetchOnChainWithdrawals(ctx, since, now, measured, bind("onchain_withdrawal"), usdValue); err != nil {
		return err
	}
	// Universal transfers are best-effort per type: a key without a given
	// wallet product errors for that type, which must not zero the flows above.
	b.fetchExternalTransfers(ctx, since, now, measured, bind, usdValue)
	b.fetchSubAccountAndStrayFlows(ctx, since, now, bind, usdValue)
	rewardsRead = b.fetchRewardFlows(ctx, since, now, measured, bind("reward"), usdValue)
	b.fetchFiatFlows(ctx, since, now, bind("fiat"), usdValue)
	b.fetchPayFlows(ctx, since, now, measured, bind("pay"), usdValue)
	return nil
}

func (b *Binance) fetchOnChainDeposits(ctx context.Context, since, now time.Time, measured map[string]bool, add func(time.Time, float64), usdValue func(string, float64) float64) error {
	params := url.Values{}
	params.Set("startTime", strconv.FormatInt(since.UnixMilli(), 10))
	params.Set("endTime", strconv.FormatInt(now.UnixMilli(), 10))
	params.Set("status", "1") // success
	params.Set("limit", "1000")
	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, "/sapi/v1/capital/deposit/hisrec", params, true)
	if err != nil {
		return fmt.Errorf("deposit history: %w", err)
	}
	var deps []struct {
		Coin       string `json:"coin"`
		Amount     string `json:"amount"`
		InsertTime int64  `json:"insertTime"`
		WalletType int    `json:"walletType"`
	}
	if err := json.Unmarshal(body, &deps); err != nil {
		return fmt.Errorf("parse deposit history: %w", err)
	}
	for _, d := range deps {
		if !measured[binanceOnChainWallet(d.WalletType)] {
			continue
		}
		amt, _ := strconv.ParseFloat(d.Amount, 64)
		add(time.UnixMilli(d.InsertTime).UTC(), usdValue(d.Coin, amt))
	}
	return nil
}

// binanceOnChainWallet names the wallet an on-chain deposit landed in or a
// withdrawal left from. Money withdrawn from the funding wallet never sat in
// the equity, and money deposited there enters it through FUNDING_MAIN,
// which fetchExternalTransfers books (field case: an account topped up in
// funding and paid out from it read the payout as a gain the size of it).
func binanceOnChainWallet(walletType int) string {
	if walletType == 1 {
		return binanceWalletFunding
	}
	return binanceWalletSpot
}

func (b *Binance) fetchOnChainWithdrawals(ctx context.Context, since, now time.Time, measured map[string]bool, add func(time.Time, float64), usdValue func(string, float64) float64) error {
	params := url.Values{}
	params.Set("startTime", strconv.FormatInt(since.UnixMilli(), 10))
	params.Set("endTime", strconv.FormatInt(now.UnixMilli(), 10))
	params.Set("status", "6") // completed
	params.Set("limit", "1000")
	body, err := b.doRequest(ctx, "GET", binanceSpotAPI, "/sapi/v1/capital/withdraw/history", params, true)
	if err != nil {
		return fmt.Errorf("withdraw history: %w", err)
	}
	var wds []struct {
		Coin           string `json:"coin"`
		Amount         string `json:"amount"`
		TransactionFee string `json:"transactionFee"`
		CompleteTime   string `json:"completeTime"` // "2026-07-01 12:34:56" UTC
		WalletType     int    `json:"walletType"`
	}
	if err := json.Unmarshal(body, &wds); err != nil {
		return fmt.Errorf("parse withdraw history: %w", err)
	}
	for _, w := range wds {
		if !measured[binanceOnChainWallet(w.WalletType)] {
			continue
		}
		t, terr := time.Parse("2006-01-02 15:04:05", w.CompleteTime)
		if terr != nil {
			continue
		}
		amt, _ := strconv.ParseFloat(w.Amount, 64)
		fee, _ := strconv.ParseFloat(w.TransactionFee, 64)
		// The network fee left the account too.
		add(t.UTC(), -usdValue(w.Coin, amt+fee))
	}
	return nil
}

func (b *Binance) fetchExternalTransfers(ctx context.Context, since, now time.Time, measured map[string]bool, bind func(string) func(time.Time, float64), usdValue func(string, float64) float64) {
	for typ := range binanceTransferWallets {
		sign := binanceTransferSign(typ, measured)
		if sign == 0 {
			continue
		}
		add := bind("transfer:" + typ)
		params := url.Values{}
		params.Set("type", typ)
		params.Set("startTime", strconv.FormatInt(since.UnixMilli(), 10))
		params.Set("endTime", strconv.FormatInt(now.UnixMilli(), 10))
		params.Set("size", "100")
		body, err := b.doRequest(ctx, "GET", binanceSpotAPI, "/sapi/v1/asset/transfer", params, true)
		if err != nil {
			continue
		}
		var resp struct {
			Rows []struct {
				Asset     string `json:"asset"`
				Amount    string `json:"amount"`
				Timestamp int64  `json:"timestamp"`
				Status    string `json:"status"`
			} `json:"rows"`
		}
		if json.Unmarshal(body, &resp) != nil {
			continue
		}
		for _, row := range resp.Rows {
			if row.Status != "" && !strings.EqualFold(row.Status, "CONFIRMED") {
				continue
			}
			amt, _ := strconv.ParseFloat(row.Amount, 64)
			add(time.UnixMilli(row.Timestamp).UTC(), sign*usdValue(row.Asset, amt))
		}
	}
}
