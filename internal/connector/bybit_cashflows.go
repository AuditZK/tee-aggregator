package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The tracked perimeter is the unified trading account. An on-chain deposit
// lands in the separate Funding account first, so the funding-to-unified
// transfer is the event where money enters the perimeter: every TRANSFER_IN /
// TRANSFER_OUT row crosses it and its counterpart — funding account,
// sub-account, another user — is never inside, so no leg-pairing pass exists.
// A reward from Bybit (bybitRewardTypes) enters it too. Every other type
// (TRADE, SETTLEMENT, liquidation, fee refund, interest) happens inside the
// perimeter and is performance, not capital.
//
// This is the history-rebuilder's exact classification; the two instruments
// must keep agreeing on shared days or the reconstruction gate reads their
// disagreement as a corrupted rebuild.
//
// /v5/account/transaction-log serves ~2 years but at most 7 days per query, so
// the sync window is split; adjacent windows touch at their boundary and the
// rows are deduped by id.

const (
	bybitLogPageLimit = 50
	bybitMaxLogPages  = 40
	// bybitLogWindow stays a day inside the documented 7-day maximum so clock
	// skew at a boundary cannot turn a legal range into retCode 10001.
	bybitLogWindow = 6 * 24 * time.Hour
	// bybitMaxLogWindows covers 48 days, comfortably past the sync layer's
	// 30-day activity lookback — a runaway guard, not a policy.
	bybitMaxLogWindows = 8
	bybitLogPagePace   = 120 * time.Millisecond
)

var bybitTransferTypes = []string{"TRANSFER_IN", "TRANSFER_OUT"}

type bybitLogRow struct {
	ID       string
	T        time.Time
	Coin     string
	Type     string
	Symbol   string
	CashFlow float64
	// Bonus is the change of the coin's bonus, which its wallet balance holds.
	Bonus float64
	// Funding is signed as the log reports it, positive when received.
	Funding float64

	Category   string
	Side       string
	Qty        float64
	TradePrice float64
	Fee        float64
}

func (b *Bybit) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	b.resetCashflowWarnings()

	now := time.Now().UTC()
	rows, err := b.fetchTransfers(ctx, since.UTC(), now)
	if err != nil {
		return nil, fmt.Errorf("fetch bybit transaction log: %w", err)
	}

	// One public all-tickers call prices every non-stable transfer coin, and is
	// skipped entirely when the window moved only stables.
	prices, priced := b.spotUSDPrices(ctx, bybitNonStableTransferCoins(rows))
	if !priced {
		b.noteCashflowWarning("bybit_spot_pricing_unavailable")
	}

	flows, warnings := bybitClassifyCashflows(rows, prices)
	for _, w := range warnings {
		b.noteCashflowWarning(w)
	}
	return flows, nil
}

// crossing is what the row moves across the perimeter, signed, zero for a row
// that stays inside. A reward row may state its amount as bonus alone.
func (r bybitLogRow) crossing() float64 {
	switch {
	case slices.Contains(bybitTransferTypes, r.Type):
		return r.CashFlow
	case slices.Contains(bybitRewardTypes, r.Type):
		if r.CashFlow != 0 {
			return r.CashFlow
		}
		return r.Bonus
	}
	return 0
}

// bybitClassifyCashflows is pure so the perimeter rule stays testable without
// IO. A transfer whose coin cannot be priced is skipped WITH a warning, never
// valued at zero silently: a missed deposit books as fabricated performance,
// which is the defect this file exists to close.
func bybitClassifyCashflows(rows []bybitLogRow, prices map[string]float64) ([]*Cashflow, []string) {
	warnings := map[string]bool{}
	var flows []*Cashflow

	for _, r := range rows {
		amount := r.crossing()
		if amount == 0 {
			continue
		}
		usd, ok := bybitValueUSD(r.Coin, math.Abs(amount), prices)
		if !ok {
			warnings["bybit_transfer_unpriced:"+r.Coin] = true
			continue
		}
		if amount < 0 {
			usd = -usd
		}
		flows = append(flows, &Cashflow{Amount: usd, Currency: r.Coin, Timestamp: r.T})
	}

	keys := make([]string, 0, len(warnings))
	for k := range warnings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return flows, keys
}

func bybitValueUSD(coin string, qty float64, prices map[string]float64) (float64, bool) {
	if IsStablecoinUSD(coin) {
		return qty, true
	}
	if usd := ValueSpotHoldingsUSD([]SpotHolding{{Asset: coin, Amount: qty}}, prices); usd > 0 {
		return usd, true
	}
	return 0, false
}

func bybitNonStableTransferCoins(rows []bybitLogRow) []string {
	seen := map[string]bool{}
	var coins []string
	for _, r := range rows {
		if r.crossing() == 0 || IsStablecoinUSD(r.Coin) || seen[r.Coin] {
			continue
		}
		seen[r.Coin] = true
		coins = append(coins, r.Coin)
	}
	return coins
}

// fetchTransfers asks the venue for the transfer and reward rows alone: read
// whole, the log of a busy account can stall its cursor, and the window's
// deposits are lost with it. A reward type the venue does not accept is noted
// and skipped, so that it cannot cost the transfers.
func (b *Bybit) fetchTransfers(ctx context.Context, since, now time.Time) ([]bybitLogRow, error) {
	var out []bybitLogRow
	for _, typ := range slices.Concat(bybitTransferTypes, bybitRewardTypes) {
		rows, err := b.fetchTransactionLogFiltered(ctx, since, now, "&type="+typ)
		if errors.Is(err, errBybitBadParameter) && slices.Contains(bybitRewardTypes, typ) {
			b.noteCashflowWarning("bybit_reward_type_refused:" + typ)
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			if r.Type == typ {
				out = append(out, r)
			}
		}
	}
	return out, nil
}

// fetchTransactionLogFiltered walks [since, now] in windows the endpoint
// accepts, narrowed by the endpoint's own query filters, given as
// "&name=value" pairs. A window that fails aborts the whole call: a partial
// ledger under-reports a deposit, and an under-reported deposit is
// indistinguishable from profit once the snapshot is written.
func (b *Bybit) fetchTransactionLogFiltered(ctx context.Context, since, now time.Time, filter string) ([]bybitLogRow, error) {
	seen := map[string]bool{}
	var rows []bybitLogRow

	winStart := since
	for window := 0; winStart.Before(now); window++ {
		if window >= bybitMaxLogWindows {
			b.noteCashflowWarning("bybit_log_window_truncated")
			break
		}
		winEnd := winStart.Add(bybitLogWindow)
		if winEnd.After(now) {
			winEnd = now
		}
		batch, err := b.fetchLogWindow(ctx, winStart, winEnd, filter, seen)
		if err != nil {
			return nil, err
		}
		rows = append(rows, batch...)
		winStart = winEnd
	}

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].T.Equal(rows[j].T) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].T.Before(rows[j].T)
	})
	return rows, nil
}

func (b *Bybit) fetchLogWindow(ctx context.Context, winStart, winEnd time.Time, filter string, seen map[string]bool) ([]bybitLogRow, error) {
	var out []bybitLogRow
	cursor := ""

	for page := 0; page < bybitMaxLogPages; page++ {
		if page > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(bybitLogPagePace):
			}
		}

		params := fmt.Sprintf("accountType=UNIFIED&startTime=%d&endTime=%d&limit=%d",
			winStart.UnixMilli(), winEnd.UnixMilli(), bybitLogPageLimit) + filter
		if cursor != "" {
			// Sent unescaped: the signature covers the query string exactly as
			// transmitted, and the venue returns the cursor already encoded.
			params += "&cursor=" + cursor
		}

		body, err := b.doRequest(ctx, "GET", "/v5/account/transaction-log", params)
		if err != nil {
			return nil, err
		}

		var resp struct {
			Result struct {
				NextPageCursor string `json:"nextPageCursor"`
				List           []struct {
					ID              string `json:"id"`
					Currency        string `json:"currency"`
					Type            string `json:"type"`
					CashFlow        string `json:"cashFlow"`
					BonusChange     string `json:"bonusChange"`
					Funding         string `json:"funding"`
					Symbol          string `json:"symbol"`
					Category        string `json:"category"`
					Side            string `json:"side"`
					Qty             string `json:"qty"`
					TradePrice      string `json:"tradePrice"`
					Fee             string `json:"fee"`
					CashBalance     string `json:"cashBalance"`
					TransactionTime string `json:"transactionTime"`
				} `json:"list"`
			} `json:"result"`
		}
		if err := json.Unmarshal(body, &resp); err != nil {
			return nil, fmt.Errorf("decode bybit transaction log: %w", err)
		}

		added := 0
		for _, row := range resp.Result.List {
			ms, perr := strconv.ParseInt(row.TransactionTime, 10, 64)
			if perr != nil {
				continue
			}
			key := row.ID
			if key == "" {
				key = row.TransactionTime + "|" + row.Currency + "|" + row.Type + "|" + row.CashBalance
			}
			if seen[key] {
				continue
			}
			seen[key] = true
			added++
			cashFlow, _ := strconv.ParseFloat(row.CashFlow, 64)
			bonus, _ := strconv.ParseFloat(row.BonusChange, 64)
			funding, _ := strconv.ParseFloat(row.Funding, 64)
			qty, _ := strconv.ParseFloat(row.Qty, 64)
			tradePrice, _ := strconv.ParseFloat(row.TradePrice, 64)
			fee, _ := strconv.ParseFloat(row.Fee, 64)
			out = append(out, bybitLogRow{
				ID:       key,
				T:        time.UnixMilli(ms).UTC(),
				Coin:     strings.ToUpper(row.Currency),
				Type:     strings.ToUpper(row.Type),
				Symbol:   row.Symbol,
				CashFlow: cashFlow,
				Bonus:    bonus,
				Funding:  funding,

				Category:   strings.ToLower(row.Category),
				Side:       row.Side,
				Qty:        qty,
				TradePrice: tradePrice,
				Fee:        fee,
			})
		}

		// Bybit's cursor can point back at the page it came with; the rest
		// of the window would then go unread and a deposit in it would be
		// booked as performance.
		next := resp.Result.NextPageCursor
		if next != "" && (next == cursor || (added == 0 && len(resp.Result.List) > 0)) {
			return nil, errors.New("read bybit transaction log: cursor stalled")
		}
		cursor = next
		if cursor == "" {
			break
		}
	}
	return out, nil
}

// spotUSDPrices returns a Binance-style symbol-to-price map for the shared
// valuation helper. ok=false means the call itself failed and non-stable
// valuation is unavailable this window.
func (b *Bybit) spotUSDPrices(ctx context.Context, coins []string) (map[string]float64, bool) {
	if len(coins) == 0 {
		return nil, true
	}

	body, err := b.doRequest(ctx, "GET", "/v5/market/tickers", "category=spot")
	if err != nil {
		return nil, false
	}

	var resp struct {
		Result struct {
			List []struct {
				Symbol    string `json:"symbol"`
				LastPrice string `json:"lastPrice"`
			} `json:"list"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, false
	}

	prices := make(map[string]float64, len(resp.Result.List))
	for _, t := range resp.Result.List {
		if p, perr := strconv.ParseFloat(t.LastPrice, 64); perr == nil && p > 0 {
			prices[strings.ToUpper(t.Symbol)] = p
		}
	}
	return prices, true
}

// CapabilityWarnings implements CapabilityWarner with markers from the LAST
// GetCashflows call — the non-atomic sync path fetches cashflows before it
// reads the warner, so they ride the same sync status as balance-scope gaps.
func (b *Bybit) CapabilityWarnings() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.cashflowWarnings...)
}

func (b *Bybit) resetCashflowWarnings() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cashflowWarnings = nil
}

func (b *Bybit) noteCashflowWarning(w string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, have := range b.cashflowWarnings {
		if have == w {
			return
		}
	}
	b.cashflowWarnings = append(b.cashflowWarnings, w)
}
