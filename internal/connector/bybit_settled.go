package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Funds are added to or taken from a demo account from the site, at any time,
// and the venue does not say that its transaction log lists it. What the
// account holds does: undoing the trading since a past instant gives what it
// held then, and anything else that moved it is money in or out.
//
// The work is done coin by coin. A demo account opens with BTC and ETH beside
// its stablecoins, and in USD their price alone would read as a flow each day.

// bybitOptionBases are the coins with options; the execution list serves
// options one of them at a time.
var bybitOptionBases = []string{"BTC", "ETH", "SOL", "XRP", "DOGE", "MNT"}

const bybitCoinDust = 1e-9

// HidesCapitalFlows implements SettledBalanceRestater for the demo account.
func (b *Bybit) HidesCapitalFlows() bool { return b.demo.Load() }

// SettledBalanceAt implements SettledBalanceRestater. It covers spot, USDT
// perpetuals and futures, and inverse contracts. Options, contracts settled in
// USDC (the venue pays their unrealised PnL out during the day) and deliveries
// are refused: half undone, they would read as a flow.
func (b *Bybit) SettledBalanceAt(ctx context.Context, at time.Time) (float64, error) {
	now := time.Now().UTC()
	// The venue keeps a demo account's orders seven days.
	if now.Sub(at) > bybitExecWindow {
		return 0, errors.New("restate bybit balance: more than seven days back")
	}
	held, prices, err := b.settledCoins(ctx)
	if err != nil {
		return 0, err
	}
	if err := b.refuseOptions(ctx, at, now); err != nil {
		return 0, err
	}
	moves := map[string]float64{}
	for _, category := range []string{"linear", "inverse"} {
		if err := b.addContractMoves(ctx, moves, category, at, now); err != nil {
			return 0, err
		}
	}
	if err := b.addSpotMoves(ctx, moves, at, now); err != nil {
		return 0, err
	}
	for coin, moved := range moves {
		held[coin] -= moved
	}

	total := 0.0
	for coin, qty := range held {
		if math.Abs(qty) < bybitCoinDust {
			continue
		}
		price, err := b.usdPriceAt(ctx, coin, at, prices)
		if err != nil {
			return 0, err
		}
		total += qty * price
	}
	return total, nil
}

// settledCoins returns each coin's balance without its unrealised PnL, and the
// USD price the venue values it at.
func (b *Bybit) settledCoins(ctx context.Context) (held, prices map[string]float64, err error) {
	body, err := b.doRequest(ctx, "GET", "/v5/account/wallet-balance", "accountType=UNIFIED")
	if err != nil {
		return nil, nil, err
	}
	var resp struct {
		Result struct {
			List []struct {
				Coin []struct {
					Coin          string `json:"coin"`
					Equity        string `json:"equity"`
					USDValue      string `json:"usdValue"`
					UnrealisedPnl string `json:"unrealisedPnl"`
				} `json:"coin"`
			} `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, nil, fmt.Errorf("decode bybit coin balances: %w", err)
	}
	if len(resp.Result.List) == 0 {
		return nil, nil, errors.New("read bybit coin balances: no account")
	}
	held, prices = map[string]float64{}, map[string]float64{}
	for _, c := range resp.Result.List[0].Coin {
		equity, err := strconv.ParseFloat(c.Equity, 64)
		if err != nil {
			return nil, nil, fmt.Errorf("read bybit coin balances: %s has no equity", c.Coin)
		}
		upl, _ := strconv.ParseFloat(c.UnrealisedPnl, 64)
		held[c.Coin] = equity - upl
		if usd, err := strconv.ParseFloat(c.USDValue, 64); err == nil && equity != 0 && usd/equity > 0 {
			prices[c.Coin] = usd / equity
		}
	}
	return held, prices, nil
}

func (b *Bybit) refuseOptions(ctx context.Context, from, to time.Time) error {
	body, err := b.doRequest(ctx, "GET", "/v5/position/list", "category=option&limit=1")
	if err != nil {
		return err
	}
	var open struct {
		Result struct {
			List []json.RawMessage `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &open); err != nil {
		return fmt.Errorf("decode bybit option positions: %w", err)
	}
	traded := len(open.Result.List) > 0
	for _, base := range bybitOptionBases {
		if traded {
			break
		}
		fills, err := b.executions(ctx, "option", from, to, "&baseCoin="+base)
		if err != nil {
			return err
		}
		traded = len(fills) > 0
	}
	if traded {
		return errors.New("restate bybit balance: options are not covered")
	}
	return nil
}

// addContractMoves adds what the contracts of a category paid or cost each
// settlement coin: fees, funding and realised PnL.
func (b *Bybit) addContractMoves(ctx context.Context, moves map[string]float64, category string, from, to time.Time) error {
	execs, err := b.executions(ctx, category, from, to, "")
	if err != nil || len(execs) == 0 {
		return err
	}
	entries, err := b.closedEntries(ctx, category, from, to)
	if err != nil {
		return err
	}
	for _, e := range execs {
		coin := bybitSettleCoin(category, e.Symbol)
		if coin == "USDC" {
			return errors.New("restate bybit balance: USDC contracts are not covered")
		}
		n, err := bybitNumbers(e.ExecFee)
		if err != nil {
			return fmt.Errorf("restate bybit balance: contract fee: %w", err)
		}
		moves[coin] -= n[0]

		switch e.ExecType {
		case bybitExecFunding:
			continue
		case "Trade", "AdlTrade", "BustTrade", "BlockTrade":
		default:
			return fmt.Errorf("restate bybit balance: %s executions are not covered", e.ExecType)
		}
		if n, err = bybitNumbers(e.ClosedSize, e.ExecValue, e.ExecQty); err != nil {
			return fmt.Errorf("restate bybit balance: contract fill: %w", err)
		}
		closed, value, qty := n[0], n[1], n[2]
		if closed == 0 {
			continue
		}
		entry, ok := entries[e.OrderID]
		if !ok || entry.size == 0 || qty == 0 {
			return errors.New("restate bybit balance: a closing fill has no closed PnL record")
		}
		pnl := closed * (value/qty - entry.value/entry.size)
		// A sale closes a long. An inverse contract is worth less of its coin
		// as the price rises.
		if (e.Side == "Buy") != (category == "inverse") {
			pnl = -pnl
		}
		moves[coin] += pnl
	}
	return nil
}

type bybitEntry struct{ size, value float64 }

// closedEntries returns, per closing order, the size closed and what it had
// been opened at. The execution list carries no realised PnL.
func (b *Bybit) closedEntries(ctx context.Context, category string, from, to time.Time) (map[string]bybitEntry, error) {
	entries := map[string]bybitEntry{}
	cursor := ""
	for page := 0; page < bybitMaxFillPages; page++ {
		params := fmt.Sprintf("category=%s&startTime=%d&endTime=%d&limit=%d", category, from.UnixMilli(), to.UnixMilli(), bybitFillPageLimit)
		if cursor != "" {
			params += "&cursor=" + cursor
		}
		body, err := b.doRequest(ctx, "GET", "/v5/position/closed-pnl", params)
		if err != nil {
			return nil, err
		}
		var resp struct {
			Result struct {
				NextPageCursor string `json:"nextPageCursor"`
				List           []struct {
					OrderID       string `json:"orderId"`
					ClosedSize    string `json:"closedSize"`
					CumEntryValue string `json:"cumEntryValue"`
				} `json:"list"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("decode bybit closed pnl: %w", err)
		}
		for _, r := range resp.Result.List {
			n, err := bybitNumbers(r.ClosedSize, r.CumEntryValue)
			if err != nil {
				return nil, fmt.Errorf("read bybit closed pnl: %w", err)
			}
			e := entries[r.OrderID]
			entries[r.OrderID] = bybitEntry{size: e.size + n[0], value: e.value + n[1]}
		}
		next := resp.Result.NextPageCursor
		if next == "" || len(resp.Result.List) == 0 {
			return entries, nil
		}
		if next == cursor {
			return nil, errors.New("read bybit closed pnl: cursor stalled")
		}
		cursor = next
	}
	return nil, fmt.Errorf("read bybit closed pnl: more than %d pages", bybitMaxFillPages)
}

func (b *Bybit) addSpotMoves(ctx context.Context, moves map[string]float64, from, to time.Time) error {
	execs, err := b.executions(ctx, "spot", from, to, "")
	if err != nil || len(execs) == 0 {
		return err
	}
	pairs, err := b.spotPairs(ctx)
	if err != nil {
		return err
	}
	for _, e := range execs {
		pair, ok := pairs[e.Symbol]
		if !ok {
			return errors.New("restate bybit balance: a spot fill on an unlisted pair")
		}
		n, err := bybitNumbers(e.ExecQty, e.ExecValue, e.ExecFee)
		if err != nil {
			return fmt.Errorf("restate bybit balance: spot fill: %w", err)
		}
		qty, value, fee := n[0], n[1], n[2]
		feeCoin := pair.base
		if e.Side != "Buy" {
			qty, value, feeCoin = -qty, -value, pair.quote
		}
		if e.FeeCurrency != "" {
			feeCoin = e.FeeCurrency
		}
		moves[pair.base] += qty
		moves[pair.quote] -= value
		moves[feeCoin] -= fee
	}
	return nil
}

type bybitPair struct{ base, quote string }

func (b *Bybit) spotPairs(ctx context.Context) (map[string]bybitPair, error) {
	body, err := b.doRequest(ctx, "GET", "/v5/market/instruments-info", "category=spot")
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result struct {
			List []struct {
				Symbol    string `json:"symbol"`
				BaseCoin  string `json:"baseCoin"`
				QuoteCoin string `json:"quoteCoin"`
			} `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode bybit spot pairs: %w", err)
	}
	pairs := make(map[string]bybitPair, len(resp.Result.List))
	for _, p := range resp.Result.List {
		pairs[p.Symbol] = bybitPair{p.BaseCoin, p.QuoteCoin}
	}
	return pairs, nil
}

// usdPriceAt values a coin at a past minute. The venue does not count USDT at
// exactly one dollar, so a stablecoin keeps the price the wallet shows now and
// the others follow USDT's.
func (b *Bybit) usdPriceAt(ctx context.Context, coin string, at time.Time, now map[string]float64) (float64, error) {
	stable := func(coin string) float64 {
		if p := now[coin]; p > 0 {
			return p
		}
		return 1
	}
	if IsStablecoinUSD(coin) {
		return stable(coin), nil
	}
	minute := at.Truncate(time.Minute).UnixMilli()
	body, err := b.doRequest(ctx, "GET", "/v5/market/kline",
		fmt.Sprintf("category=spot&symbol=%sUSDT&interval=1&start=%d&end=%d", url.QueryEscape(coin), minute, minute))
	if err != nil {
		return 0, fmt.Errorf("price %s in the past: %w", coin, err)
	}
	var resp struct {
		Result struct {
			List [][]string `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, fmt.Errorf("decode bybit past price: %w", err)
	}
	if len(resp.Result.List) == 0 || len(resp.Result.List[0]) < 2 {
		return 0, fmt.Errorf("price %s in the past: no candle", coin)
	}
	open, err := strconv.ParseFloat(resp.Result.List[0][1], 64)
	if err != nil || open <= 0 {
		return 0, fmt.Errorf("price %s in the past: bad candle", coin)
	}
	return open * stable("USDT"), nil
}

func bybitSettleCoin(category, symbol string) string {
	if category == "inverse" {
		base, _, _ := strings.Cut(symbol, "USD")
		return base
	}
	if strings.Contains(symbol, "USDT") {
		return "USDT"
	}
	return "USDC"
}

// bybitNumbers parses fields that must all be there: read as zero, a missing
// one would leave the balance short and pass for a flow.
func bybitNumbers(fields ...string) ([]float64, error) {
	out := make([]float64, len(fields))
	for i, f := range fields {
		v, err := strconv.ParseFloat(f, 64)
		if err != nil {
			return nil, errors.New("missing number")
		}
		out[i] = v
	}
	return out, nil
}
