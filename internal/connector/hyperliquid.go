package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

const hyperliquidAPI = "https://api.hyperliquid.xyz"

// Hyperliquid is a read-only DEX connector that uses wallet address only.
type Hyperliquid struct {
	walletAddress string
	client        *http.Client

	// cashflowNotes carries the markers the last GetCashflows raised.
	cashflowNotes noteList
}

// CapabilityWarnings implements CapabilityWarner with the movements the last
// GetCashflows could not value or did not recognise.
func (h *Hyperliquid) CapabilityWarnings() []string { return h.cashflowNotes.get() }

// NewHyperliquid creates a new Hyperliquid connector.
func NewHyperliquid(creds *Credentials) *Hyperliquid {
	addr := creds.WalletAddress
	if addr == "" {
		addr = creds.APIKey // Fallback: wallet address stored in APIKey field
	}
	return &Hyperliquid{
		walletAddress: addr,
		client:        &http.Client{Timeout: 30 * time.Second},
	}
}

func (h *Hyperliquid) Exchange() string { return "hyperliquid" }

// DetectIsPaper mirrors TS behavior: Hyperliquid connector targets mainnet.
func (h *Hyperliquid) DetectIsPaper(_ context.Context) (bool, error) {
	return false, nil
}

func (h *Hyperliquid) TestConnection(ctx context.Context) error {
	_, err := h.GetBalance(ctx)
	return err
}

func (h *Hyperliquid) GetBalance(ctx context.Context) (*Balance, error) {
	// Perps clearinghouse state
	resp, err := h.postInfo(ctx, map[string]interface{}{
		"type": "clearinghouseState",
		"user": h.walletAddress,
	})
	if err != nil {
		return nil, fmt.Errorf("get clearinghouse state: %w", err)
	}

	var state struct {
		MarginSummary struct {
			AccountValue    string `json:"accountValue"`
			TotalMarginUsed string `json:"totalMarginUsed"`
		} `json:"marginSummary"`
		AssetPositions []struct {
			Position struct {
				UnrealizedPnl string `json:"unrealizedPnl"`
			} `json:"position"`
		} `json:"assetPositions"`
	}
	if err := json.Unmarshal(resp, &state); err != nil {
		return nil, fmt.Errorf("parse clearinghouse state: %w", err)
	}

	equity, _ := strconv.ParseFloat(state.MarginSummary.AccountValue, 64)
	// HL exposes the actual margin tied up by open positions directly. Use it
	// to derive the live free margin (= equity − margin_used) — what the user
	// can actually deploy into new positions. This is the same number the HL
	// frontend shows as "Available". Previously this was conflated with
	// realized cash (equity − unrealizedPnL), which is a different concept.
	totalMarginUsed, _ := strconv.ParseFloat(state.MarginSummary.TotalMarginUsed, 64)

	// Sum unrealized PnL from open positions (used to derive realized cash
	// in the snapshot pipeline; not the same as free margin).
	var unrealizedPnL float64
	for _, ap := range state.AssetPositions {
		v, _ := strconv.ParseFloat(ap.Position.UnrealizedPnl, 64)
		unrealizedPnL += v
	}

	// Also check spot balances.
	//
	// Post the 2026-05-23 HL network upgrade, USDC that collateralizes perp
	// positions is exposed on BOTH endpoints: it sits in
	// spotClearinghouseState.balances[].total AND is already counted inside
	// clearinghouseState.marginSummary.accountValue. Adding spot.total raw
	// double-counts the collateral, inflating reported equity by exactly
	// totalMarginUsed (an idle account showed a phantom overnight gain).
	//
	// Fix: add only the spot portion NOT reserved as perp margin
	// (= total − hold). For pure-spot users (no perp positions, hold=0)
	// this is identical to the prior behavior.
	// A spot fetch/parse failure now FAILS the sync instead of silently
	// reporting perps-only equity — the same class of understatement CONN-12
	// documents, just triggered by a network blip instead of a filter.
	spotResp, err := h.postInfo(ctx, map[string]interface{}{
		"type": "spotClearinghouseState",
		"user": h.walletAddress,
	})
	if err != nil {
		return nil, fmt.Errorf("get spot clearinghouse state: %w", err)
	}
	var spotState struct {
		Balances []hlSpotBalance `json:"balances"`
	}
	if err := json.Unmarshal(spotResp, &spotState); err != nil {
		return nil, fmt.Errorf("parse spot clearinghouse state: %w", err)
	}
	spotVal, err := h.valueSpotBalancesUSD(ctx, spotState.Balances)
	if err != nil {
		return nil, err
	}
	equity += spotVal

	return &Balance{
		Equity:        equity,
		Available:     equity - totalMarginUsed,
		UnrealizedPnL: unrealizedPnL,
		Currency:      "USD",
	}, nil
}

func (h *Hyperliquid) GetPositions(ctx context.Context) ([]*Position, error) {
	resp, err := h.postInfo(ctx, map[string]interface{}{
		"type": "clearinghouseState",
		"user": h.walletAddress,
	})
	if err != nil {
		return nil, err
	}

	var state struct {
		AssetPositions []struct {
			Position struct {
				Coin          string `json:"coin"`
				Szi           string `json:"szi"`
				EntryPx       string `json:"entryPx"`
				PositionValue string `json:"positionValue"`
				UnrealizedPnl string `json:"unrealizedPnl"`
				LiquidationPx string `json:"liquidationPx"`
				Leverage      struct {
					Value int `json:"value"`
				} `json:"leverage"`
			} `json:"position"`
		} `json:"assetPositions"`
	}
	if err := json.Unmarshal(resp, &state); err != nil {
		return nil, err
	}

	var positions []*Position
	for _, ap := range state.AssetPositions {
		p := ap.Position
		size, _ := strconv.ParseFloat(p.Szi, 64)
		if size == 0 {
			continue
		}

		side := "long"
		if size < 0 {
			side = "short"
			size = -size
		}

		entryPx, _ := strconv.ParseFloat(p.EntryPx, 64)
		pnl, _ := strconv.ParseFloat(p.UnrealizedPnl, 64)

		positions = append(positions, &Position{
			Symbol:        p.Coin + "-PERP",
			Side:          side,
			Size:          size,
			EntryPrice:    entryPx,
			UnrealizedPnL: pnl,
			MarketType:    MarketSwap,
		})
	}

	return positions, nil
}

func (h *Hyperliquid) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	resp, err := h.postInfo(ctx, map[string]interface{}{
		"type":      "userFillsByTime",
		"user":      h.walletAddress,
		"startTime": start.UnixMilli(),
		"endTime":   end.UnixMilli(),
	})
	if err != nil {
		// Fallback to userFills (no time filter)
		resp, err = h.postInfo(ctx, map[string]interface{}{
			"type": "userFills",
			"user": h.walletAddress,
		})
		if err != nil {
			return nil, err
		}
	}

	var fills []struct {
		Coin      string `json:"coin"`
		Px        string `json:"px"`
		Sz        string `json:"sz"`
		Side      string `json:"side"` // "B" bid (buy) or "A" ask (sell)
		Time      int64  `json:"time"`
		Fee       string `json:"fee"`
		Tid       int64  `json:"tid"`
		ClosedPnl string `json:"closedPnl"`
	}
	if err := json.Unmarshal(resp, &fills); err != nil {
		return nil, err
	}

	var trades []*Trade
	for _, f := range fills {
		ts := time.UnixMilli(f.Time)
		if ts.Before(start) || ts.After(end) {
			continue
		}

		price, _ := strconv.ParseFloat(f.Px, 64)
		qty, _ := strconv.ParseFloat(f.Sz, 64)
		fee, _ := strconv.ParseFloat(f.Fee, 64)
		pnl, _ := strconv.ParseFloat(f.ClosedPnl, 64)

		side := "buy"
		if f.Side == "A" {
			side = "sell"
		}

		trades = append(trades, &Trade{
			ID:          fmt.Sprintf("%d", f.Tid),
			Symbol:      f.Coin + "-PERP",
			Side:        side,
			Price:       price,
			Quantity:    qty,
			Fee:         fee,
			FeeCurrency: "USDC",
			RealizedPnL: pnl,
			Timestamp:   ts,
			MarketType:  MarketSwap,
		})
	}

	return trades, nil
}

// hlSpotBalance is one spot balance line as spotClearinghouseState returns it.
type hlSpotBalance struct {
	Coin  string `json:"coin"`
	Total string `json:"total"`
	Hold  string `json:"hold"`
}

// fetchSpotPriceMap returns token name → USD price for every spot pair quoted
// in USDC, from a single spotMetaAndAssetCtxs call. The response is a 2-part
// array: [0] spotMeta (tokens with indices, universe of pairs whose `tokens`
// field is [baseIdx, quoteIdx]) and [1] one asset context per universe entry.
// midPx, falling back to markPx for pairs with an empty book.
func (h *Hyperliquid) fetchSpotPriceMap(ctx context.Context) (map[string]float64, error) {
	resp, err := h.postInfo(ctx, map[string]interface{}{"type": "spotMetaAndAssetCtxs"})
	if err != nil {
		return nil, err
	}
	var parts []json.RawMessage
	if err := json.Unmarshal(resp, &parts); err != nil {
		return nil, fmt.Errorf("parse spotMetaAndAssetCtxs: %w", err)
	}
	if len(parts) != 2 {
		return nil, fmt.Errorf("parse spotMetaAndAssetCtxs: expected 2 parts, got %d", len(parts))
	}
	var meta struct {
		Tokens []struct {
			Name  string `json:"name"`
			Index int    `json:"index"`
		} `json:"tokens"`
		Universe []struct {
			Tokens []int `json:"tokens"`
		} `json:"universe"`
	}
	if err := json.Unmarshal(parts[0], &meta); err != nil {
		return nil, fmt.Errorf("parse spot meta: %w", err)
	}
	var ctxs []struct {
		MidPx  string `json:"midPx"`
		MarkPx string `json:"markPx"`
	}
	if err := json.Unmarshal(parts[1], &ctxs); err != nil {
		return nil, fmt.Errorf("parse spot asset ctxs: %w", err)
	}

	nameByIndex := make(map[int]string, len(meta.Tokens))
	usdcIndex := -1
	for _, t := range meta.Tokens {
		nameByIndex[t.Index] = t.Name
		if t.Name == "USDC" {
			usdcIndex = t.Index
		}
	}
	prices := make(map[string]float64)
	for i, u := range meta.Universe {
		if i >= len(ctxs) || len(u.Tokens) != 2 || u.Tokens[1] != usdcIndex {
			continue
		}
		base := nameByIndex[u.Tokens[0]]
		if base == "" {
			continue
		}
		px, _ := strconv.ParseFloat(ctxs[i].MidPx, 64)
		if px <= 0 {
			px, _ = strconv.ParseFloat(ctxs[i].MarkPx, 64)
		}
		if px > 0 {
			prices[strings.ToUpper(base)] = px
		}
	}
	return prices, nil
}

// valueSpotBalancesUSD converts spot balances to their USD contribution to
// equity — the ONE valuation both GetBalance and GetBalanceByMarket use, so
// the two reads of the same wallet can no longer disagree (CONN-12: one
// filtered USDC/USDT and dropped every token, the other summed raw token
// QUANTITIES with no price at all).
//
// Stablecoins contribute total − hold: USDC reserved as perp collateral is
// already inside marginSummary.accountValue, so only
// the unreserved portion may be added. Every other token contributes its FULL
// amount at its USDC mid price — token holdings are never part of
// accountValue, and a token sitting in an open spot order is still owned.
// A token with no resolvable USDC pair contributes 0 (dust and delisted
// tolerance), but when the price map itself cannot be fetched while tokens
// are held, the sync fails as transient instead of silently writing a
// stables-only equity.
func (h *Hyperliquid) valueSpotBalancesUSD(ctx context.Context, balances []hlSpotBalance) (float64, error) {
	var stableFree float64
	var tokens []hlSpotBalance
	for _, b := range balances {
		total, _ := strconv.ParseFloat(b.Total, 64)
		if total <= 0 {
			continue
		}
		if IsStablecoinUSD(b.Coin) {
			hold, _ := strconv.ParseFloat(b.Hold, 64)
			if free := total - hold; free > 0 {
				stableFree += free
			}
			continue
		}
		tokens = append(tokens, b)
	}
	if len(tokens) == 0 {
		return stableFree, nil
	}

	prices, err := h.fetchSpotPriceMap(ctx)
	if err != nil {
		return 0, fmt.Errorf("%w: hyperliquid spot price map: %v", ErrSpotPricingUnavailable, err)
	}
	value := stableFree
	for _, b := range tokens {
		total, _ := strconv.ParseFloat(b.Total, 64)
		if px := prices[strings.ToUpper(strings.TrimSpace(b.Coin))]; px > 0 {
			value += total * px
		}
	}
	return value, nil
}

func (h *Hyperliquid) postInfo(ctx context.Context, body interface{}) (json.RawMessage, error) {
	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", hyperliquidAPI+"/info", bytes.NewReader(jsonBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, err
	}

	// CONN-AUDIT-001 + 002: bounded read + truncated body in errors.
	data, err := ReadCappedBody(resp.Body, DefaultMaxResponseBytes)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hyperliquid API error %d: %s", resp.StatusCode, TruncatedBody(data))
	}

	return data, nil
}

// SubAccounts lists the sub-account addresses master controls, lowercased. A
// master with none reads as an empty list.
func (h *Hyperliquid) SubAccounts(ctx context.Context, master string) ([]string, error) {
	resp, err := h.postInfo(ctx, map[string]interface{}{
		"type": "subAccounts",
		"user": master,
	})
	if err != nil {
		return nil, fmt.Errorf("fetch hyperliquid sub-accounts: %w", err)
	}
	var subs []struct {
		SubAccountUser string `json:"subAccountUser"`
	}
	if err := json.Unmarshal(resp, &subs); err != nil {
		return nil, fmt.Errorf("decode hyperliquid sub-accounts: %w", err)
	}
	out := make([]string, 0, len(subs))
	for _, sub := range subs {
		if addr := strings.ToLower(strings.TrimSpace(sub.SubAccountUser)); addr != "" {
			out = append(out, addr)
		}
	}
	return out, nil
}

// GetCashflows returns the ledger movements that cross the equity GetBalance
// measures: the perp account plus every spot balance, valued. A vault
// position, staked HYPE, a sub-account and any other address are outside it.
// Amounts are signed (positive in) and in USD: USDC as is, any other token at
// its current USDC mid price, as GetBalance values it. The classification is
// the history rebuilder's, so live days and rebuilt days book the same
// movement the same way.
func (h *Hyperliquid) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	type ledgerRow struct {
		Time  int64           `json:"time"`
		Hash  string          `json:"hash"`
		Delta json.RawMessage `json:"delta"`
	}
	updates, err := hlInfoPaged(ctx, h, "userNonFundingLedgerUpdates", since, func(r ledgerRow) hlPagedKey {
		return hlPagedKey{time: r.Time, id: r.Hash + "|" + string(r.Delta)}
	})
	if err != nil {
		return nil, err
	}

	var crossings []hlCrossing
	for _, u := range updates {
		crossings = append(crossings, hlCrossingsFromDelta(time.UnixMilli(u.Time).UTC(), u.Delta, h.walletAddress)...)
	}

	// Price map only when a token other than a USD stablecoin crossed. Without
	// it those crossings are left out and named; the USDC ones still count.
	var prices map[string]float64
	for _, c := range crossings {
		if c.token != "" && !IsStablecoinUSD(c.token) {
			if pm, perr := h.fetchSpotPriceMap(ctx); perr == nil {
				prices = pm
			}
			break
		}
	}
	unpriced := unpricedAssets{}
	unclassified := map[string]bool{}
	var cashflows []*Cashflow
	for _, c := range crossings {
		if c.unclassified != "" {
			unclassified[c.unclassified] = true
			continue
		}
		usd := c.usd
		if c.token != "" {
			switch px := prices[c.token]; {
			case IsStablecoinUSD(c.token):
				usd = c.size
			case px > 0:
				usd = c.size * px
			default:
				unpriced.add(c.token)
				continue
			}
		}
		if usd != 0 {
			cashflows = append(cashflows, &Cashflow{Amount: usd, Currency: "USDC", Timestamp: c.t})
		}
	}
	notes := unpriced.markers("hyperliquid")
	for slug := range unclassified {
		notes = append(notes, "hyperliquid_ledger_unclassified:"+slug)
	}
	sort.Strings(notes)
	h.cashflowNotes.set(notes)
	return cashflows, nil
}

// hlCrossing is one movement across the perimeter: a USD amount, a signed
// quantity of a spot token still to be valued, or the name of a movement that
// cannot be placed, which books nothing and is reported.
type hlCrossing struct {
	t            time.Time
	usd          float64
	token        string
	size         float64
	unclassified string
}

// hlCrossingsFromDelta turns one userNonFundingLedgerUpdates delta into the
// perimeter crossings it makes: none for a move inside the account, one for a
// plain transfer, two for a token sent with a fee paid in USDC. It follows the
// history rebuilder's ledgerEntriesFromDelta:
//
//   - deposit in, withdraw out with its fee;
//   - internalTransfer, subAccountTransfer, spotTransfer and send are flows
//     when the other end is another address, nothing between the wallet's own
//     dexes; the sender pays the fee;
//   - vaultDeposit and vaultCreate (with its fee) out, vaultWithdraw in;
//   - spotGenesis brings a token in, and so does rewardsClaim: the referral
//     and builder fees it claims were paid by other traders;
//   - staking, matched by shape (isDeposit and "stak" in the type), moves HYPE
//     out of or back into the spot balance;
//   - accountClassTransfer (perp <-> spot) stays inside; liquidations,
//     commissions and paid gas are performance: nothing;
//   - any other type, or a movement whose direction cannot be told, comes back
//     unclassified. That includes documented types whose side of the perimeter
//     the venue does not state (vaultDistribution, borrowLend, hip3Liquidator*).
func hlCrossingsFromDelta(ts time.Time, raw json.RawMessage, wallet string) []hlCrossing {
	var d struct {
		Type            string `json:"type"`
		Usdc            string `json:"usdc"`
		NetWithdrawnUsd string `json:"netWithdrawnUsd"`
		RequestedUsd    string `json:"requestedUsd"`
		User            string `json:"user"`
		Destination     string `json:"destination"`
		Token           string `json:"token"`
		Amount          string `json:"amount"`
		Fee             string `json:"fee"`
		FeeToken        string `json:"feeToken"`
		IsDeposit       *bool  `json:"isDeposit"`
	}
	unclassified := func() []hlCrossing { return []hlCrossing{{t: ts, unclassified: markerSlug(d.Type)}} }
	if json.Unmarshal(raw, &d) != nil {
		return unclassified()
	}
	num := func(v string) float64 { x, _ := strconv.ParseFloat(v, 64); return x }
	cash := func(amount float64) []hlCrossing {
		if amount == 0 {
			return nil
		}
		return []hlCrossing{{t: ts, usd: amount}}
	}
	token := func(sym string, size float64) []hlCrossing {
		if sym == "" || size == 0 {
			return nil
		}
		return []hlCrossing{{t: ts, token: sym, size: size}}
	}
	// usdcFee is the fee this account pays in USDC; a fee charged in the
	// native token is too small to value and is left out.
	usdcFee := func() float64 {
		if d.FeeToken != "" && !strings.EqualFold(d.FeeToken, "USDC") {
			return 0
		}
		return math.Abs(num(d.Fee))
	}
	// direction is +1 when the movement arrives from another address, -1 when
	// it leaves for one, 0 when both ends are this wallet; known is false when
	// the ends do not tell.
	direction := func() (dir float64, known bool) {
		fromMe, toMe := strings.EqualFold(d.User, wallet), strings.EqualFold(d.Destination, wallet)
		switch {
		case fromMe && toMe:
			return 0, true
		case fromMe && d.Destination != "":
			return -1, true
		case toMe && d.User != "":
			return 1, true
		}
		return 0, false
	}
	sent := func(amount float64) []hlCrossing { return cash(-(amount + usdcFee())) }

	switch d.Type {
	case "deposit":
		return cash(math.Abs(num(d.Usdc)))
	case "withdraw":
		v := math.Abs(num(d.NetWithdrawnUsd))
		if v == 0 {
			v = math.Abs(num(d.Usdc))
		}
		if v == 0 {
			return nil
		}
		return sent(v)
	case "internalTransfer", "subAccountTransfer":
		dir, known := direction()
		switch {
		case !known:
			return unclassified()
		case dir < 0:
			return sent(num(d.Usdc))
		case dir > 0:
			return cash(num(d.Usdc))
		}
		return nil
	case "spotTransfer", "send":
		dir, known := direction()
		if !known {
			return unclassified()
		}
		if dir == 0 {
			return nil // between this wallet's own dexes
		}
		if strings.EqualFold(d.Token, "USDC") || d.Token == "" && d.Usdc != "" {
			amt := num(d.Amount)
			if amt == 0 {
				amt = num(d.Usdc)
			}
			if dir < 0 {
				return sent(amt)
			}
			return cash(amt)
		}
		out := token(hlTokenSymbol(d.Token), dir*num(d.Amount))
		if dir < 0 {
			out = append(out, cash(-usdcFee())...)
		}
		return out
	case "vaultDeposit":
		return cash(-num(d.Usdc))
	case "vaultCreate":
		return sent(num(d.Usdc))
	case "vaultWithdraw":
		v := num(d.NetWithdrawnUsd)
		if v == 0 {
			v = num(d.RequestedUsd)
		}
		return cash(v)
	case "spotGenesis":
		return token(hlTokenSymbol(d.Token), num(d.Amount))
	case "rewardsClaim":
		if d.Token == "" || strings.EqualFold(d.Token, "USDC") {
			return cash(num(d.Amount))
		}
		return token(hlTokenSymbol(d.Token), num(d.Amount))
	case "accountClassTransfer",
		"liquidation", "vaultLeaderCommission",
		"accountActivationGas", "deployGasAuction", "gossipPriorityGasAuction", "reserveRequestWeight":
		return nil
	}
	// Staking moves HYPE between the spot balance and the staking balance;
	// the second is outside the perimeter. Matched on shape rather than on a
	// type name the API does not document.
	if d.IsDeposit != nil && d.Token != "" && strings.Contains(strings.ToLower(d.Type), "stak") {
		size := num(d.Amount)
		if *d.IsDeposit {
			size = -size
		}
		return token(hlTokenSymbol(d.Token), size)
	}
	return unclassified()
}

// hlTokenSymbol strips the ":0x..." token id Hyperliquid appends to some token
// names in ledger rows ("HYPE:0x0d01dc56...").
func hlTokenSymbol(s string) string {
	if i := strings.IndexByte(s, ':'); i > 0 {
		s = s[:i]
	}
	return strings.ToUpper(strings.TrimSpace(s))
}

// GetBalanceByMarket returns per-market equity (swap for perps, spot if available).
func (h *Hyperliquid) GetBalanceByMarket(ctx context.Context) ([]*MarketBalance, error) {
	respBody, err := h.postInfo(ctx, map[string]interface{}{
		"type": "clearinghouseState",
		"user": h.walletAddress,
	})
	if err != nil {
		return nil, err
	}

	var state struct {
		MarginSummary struct {
			AccountValue    string `json:"accountValue"`
			TotalMarginUsed string `json:"totalMarginUsed"`
		} `json:"marginSummary"`
	}
	if err := json.Unmarshal(respBody, &state); err != nil {
		return nil, err
	}

	var balances []*MarketBalance
	perpEquity, _ := strconv.ParseFloat(state.MarginSummary.AccountValue, 64)
	perpMarginUsed, _ := strconv.ParseFloat(state.MarginSummary.TotalMarginUsed, 64)
	if perpEquity > 0 {
		// Free margin on the perp account = accountValue − totalMarginUsed.
		// Direct from HL's marginSummary; no leverage-table approximation needed.
		balances = append(balances, &MarketBalance{
			MarketType:      MarketSwap,
			Equity:          perpEquity,
			AvailableMargin: perpEquity - perpMarginUsed,
		})
	}

	// Spot balance — through the same valuation as GetBalance, so the spot
	// bucket in breakdown_by_market equals the spot leg of the equity. The
	// old inline sum here added raw token QUANTITIES (1 HYPE counted as 1
	// USD) and included the USDC hold that accountValue already carries.
	spotResp, err := h.postInfo(ctx, map[string]interface{}{
		"type": "spotClearinghouseState",
		"user": h.walletAddress,
	})
	if err != nil {
		return nil, fmt.Errorf("get spot clearinghouse state: %w", err)
	}
	var spotState struct {
		Balances []hlSpotBalance `json:"balances"`
	}
	if err := json.Unmarshal(spotResp, &spotState); err != nil {
		return nil, fmt.Errorf("parse spot clearinghouse state: %w", err)
	}
	spotVal, err := h.valueSpotBalancesUSD(ctx, spotState.Balances)
	if err != nil {
		return nil, err
	}
	if spotVal > 0 {
		balances = append(balances, &MarketBalance{MarketType: MarketSpot, Equity: spotVal})
	}

	return balances, nil
}

// GetFundingFees returns funding fee history from Hyperliquid.
// Uses the userFunding endpoint (read-only, no signing needed). Funding is
// settled every hour on every open position, so one page of 500 rows covers
// less than a day for an account holding more than twenty positions: the
// read pages through (hlInfoPaged).
func (h *Hyperliquid) GetFundingFees(ctx context.Context, symbols []string, since time.Time) ([]*FundingFee, error) {
	type fundingRow struct {
		Time  int64 `json:"time"`
		Delta struct {
			Type        string `json:"type"`
			Coin        string `json:"coin"`
			Usdc        string `json:"usdc"`
			FundingRate string `json:"fundingRate"`
		} `json:"delta"`
	}
	// A funding row carries no transaction hash. There is one settlement per
	// coin per hour, so the time and the coin name it.
	entries, err := hlInfoPaged(ctx, h, "userFunding", since, func(r fundingRow) hlPagedKey {
		return hlPagedKey{time: r.Time, id: r.Delta.Coin}
	})
	if err != nil {
		return nil, err
	}

	var fees []*FundingFee
	for _, e := range entries {
		amount, _ := strconv.ParseFloat(e.Delta.Usdc, 64)
		if amount == 0 {
			continue
		}
		fees = append(fees, &FundingFee{
			Amount:    amount,
			Symbol:    e.Delta.Coin,
			Timestamp: time.UnixMilli(e.Time).UTC(),
		})
	}

	return fees, nil
}

// hlPageSize is the most rows Hyperliquid answers to an info request that
// takes a time range ("Responses that take a time range will only return 500
// elements or distinct blocks of data").
const hlPageSize = 500

// hlMaxPages bounds a paged read. 200 pages of 500 rows is 100,000 rows,
// far past any sync window; reaching it fails the read rather than return a
// truncated history.
const hlMaxPages = 200

// hlPagedKey names one row of a paged answer: its time, and what tells it
// apart from the other rows at that same millisecond.
type hlPagedKey struct {
	time int64
	id   string
}

// hlInfoPaged reads every row of a time-ranged info request from since to
// now. Hyperliquid answers at most hlPageSize rows, oldest first, and its
// documented way to read further is to send the last returned time as the
// next startTime. startTime is inclusive, so the rows at that millisecond come
// back on the next page: key names a row, and a row is kept once.
func hlInfoPaged[T any](ctx context.Context, h *Hyperliquid, infoType string, since time.Time, key func(T) hlPagedKey) ([]T, error) {
	var out []T
	seen := map[hlPagedKey]struct{}{}
	start := since.UnixMilli()
	for page := 0; page < hlMaxPages; page++ {
		body, err := h.postInfo(ctx, map[string]interface{}{
			"type":      infoType,
			"user":      h.walletAddress,
			"startTime": start,
		})
		if err != nil {
			return nil, err
		}
		var rows []T
		if err := json.Unmarshal(body, &rows); err != nil {
			return nil, fmt.Errorf("hyperliquid %s: %w", infoType, err)
		}
		last := start
		for _, r := range rows {
			k := key(r)
			if k.time > last {
				last = k.time
			}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			out = append(out, r)
		}
		if len(rows) < hlPageSize {
			return out, nil
		}
		// A full page that does not move forward would be read forever: 500
		// rows at one millisecond. Say so instead of dropping the rest.
		if last == start {
			return nil, fmt.Errorf("hyperliquid %s: %d rows at %d ms, cannot page past them", infoType, len(rows), start)
		}
		start = last
	}
	return nil, fmt.Errorf("hyperliquid %s: more than %d pages since %s", infoType, hlMaxPages, since.UTC().Format(time.RFC3339))
}
