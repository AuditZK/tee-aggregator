package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// ---- Cashflows (perimeter model) -------------------------------------------
//
// The equity GetBalance reports is the main (funding) and trade (spot)
// accounts, every coin valued. A cashflow is a ledger line that crosses that
// boundary: an on-chain deposit or withdrawal, a reward from KuCoin, a
// sub-account transfer, or a transfer between main/trade and an account GetBalance does not count
// (futures, cross or isolated margin, trade_hf). A main<->trade transfer moves
// money inside the equity: its two legs are paired and cancel. Without this a
// deposit lands as a gain on the day it arrives.

const (
	// kucoinLedgerChunk is the widest range /api/v1/accounts/ledgers accepts.
	kucoinLedgerChunk = 24 * time.Hour
	// kucoinLedgerHistory is how far back the ledger answers.
	kucoinLedgerHistory  = 365 * 24 * time.Hour
	kucoinLedgerPageSize = 500
	// kucoinLedgerMaxPages bounds the pages of one 24-hour chunk. KuCoin
	// returns at most 10,000 lines per chunk, so 20 pages of 500 hold them all.
	kucoinLedgerMaxPages = 25
	// kucoinTransferMatchWindow is how far apart the two legs of one
	// main<->trade transfer may be booked and still pair up.
	kucoinTransferMatchWindow = 10 * time.Minute
)

// kucoinFlowBizTypes are the ledger kinds that move money between accounts or
// in and out of KuCoin, normalised by kucoinBizKey. The API has been seen
// answering both the display name ("Sub-account transfer") and the code
// ("SUB_TRANSFER"), so both spellings are listed. Trades, fees and rebates
// move value inside the trade account and are not listed.
var kucoinFlowBizTypes = map[string]bool{
	"DEPOSIT":            true,
	"WITHDRAW":           true,
	"WITHDRAWAL":         true,
	"TRANSFER":           true,
	"SUBTRANSFER":        true,
	"SUBACCOUNTTRANSFER": true,
}

// kucoinPerimeterAccounts are the ledger accountType values GetBalance counts.
var kucoinPerimeterAccounts = map[string]bool{"MAIN": true, "TRADE": true}

type kucoinLedgerLine struct {
	id       string
	t        time.Time
	currency string
	amount   float64 // unsigned, as the ledger gives it
	fee      float64
	account  string // MAIN, TRADE, ...
	bizType  string // normalised by kucoinBizKey
	incoming bool
}

// kucoinBizKey upper-cases a bizType and keeps only its letters, so "Sub
// Account Transfer", "Sub-account transfer" and "SUB_TRANSFER" compare by
// their letters alone.
func kucoinBizKey(s string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(s) {
		if r >= 'A' && r <= 'Z' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// GetCashflows reads the spot/margin ledger over [since, now] and returns the
// lines that cross the equity's boundary, signed (positive in) and valued in
// USD: stablecoins 1:1, other coins at the current public ticker. A failed
// read is an error, so the sync logs it instead of booking no flows.
func (k *KuCoin) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	now := time.Now().UTC()
	if oldest := now.Add(-kucoinLedgerHistory).Add(time.Hour); since.Before(oldest) {
		since = oldest
	}
	lines, err := k.fetchLedger(ctx, since.UTC(), now)
	if err != nil {
		return nil, fmt.Errorf("account ledgers: %w", err)
	}

	crossings := kucoinPerimeterCrossings(lines)
	priceMap := map[string]float64{}
	for _, l := range crossings {
		if !IsStablecoinUSD(l.currency) {
			if pm, perr := k.fetchPriceMap(ctx); perr == nil {
				priceMap = pm
			}
			break
		}
	}
	unpriced := unpricedAssets{}
	flows := kucoinCashflows(crossings, priceMap, unpriced)
	k.cashflowNotes.set(unpriced.markers("kucoin"))
	return flows, nil
}

// fetchLedger walks [since, now] in 24-hour chunks, each paged in full. A
// line on a chunk boundary can come back twice; its id keeps one.
func (k *KuCoin) fetchLedger(ctx context.Context, since, now time.Time) ([]kucoinLedgerLine, error) {
	var out []kucoinLedgerLine
	seen := map[string]bool{}
	for start := since; start.Before(now); start = start.Add(kucoinLedgerChunk) {
		end := start.Add(kucoinLedgerChunk)
		if end.After(now) {
			end = now
		}
		for page := 1; page <= kucoinLedgerMaxPages; page++ {
			path := fmt.Sprintf("/api/v1/accounts/ledgers?startAt=%d&endAt=%d&currentPage=%d&pageSize=%d",
				start.UnixMilli(), end.UnixMilli(), page, kucoinLedgerPageSize)
			body, err := k.doRequest(ctx, "GET", path)
			if err != nil {
				return nil, err
			}
			var resp struct {
				Data struct {
					CurrentPage int `json:"currentPage"`
					TotalPage   int `json:"totalPage"`
					Items       []struct {
						ID          string          `json:"id"`
						Currency    string          `json:"currency"`
						Amount      json.RawMessage `json:"amount"`
						Fee         json.RawMessage `json:"fee"`
						AccountType string          `json:"accountType"`
						BizType     string          `json:"bizType"`
						Direction   string          `json:"direction"`
						CreatedAt   int64           `json:"createdAt"`
					} `json:"items"`
				} `json:"data"`
			}
			if err := json.Unmarshal(body, &resp); err != nil {
				return nil, fmt.Errorf("parse ledger: %w", err)
			}
			for _, it := range resp.Data.Items {
				if it.ID != "" {
					if seen[it.ID] {
						continue
					}
					seen[it.ID] = true
				}
				out = append(out, kucoinLedgerLine{
					id:       it.ID,
					t:        time.UnixMilli(it.CreatedAt).UTC(),
					currency: strings.ToUpper(strings.TrimSpace(it.Currency)),
					amount:   math.Abs(ParseLooseNumber(it.Amount)),
					fee:      math.Abs(ParseLooseNumber(it.Fee)),
					account:  strings.ToUpper(strings.TrimSpace(it.AccountType)),
					bizType:  kucoinBizKey(it.BizType),
					incoming: strings.EqualFold(strings.TrimSpace(it.Direction), "in"),
				})
			}
			if len(resp.Data.Items) == 0 || page >= resp.Data.TotalPage {
				break
			}
			if page == kucoinLedgerMaxPages {
				return nil, fmt.Errorf("more than %d ledger pages between %s and %s",
					kucoinLedgerMaxPages, start.Format(time.RFC3339), end.Format(time.RFC3339))
			}
		}
	}
	return out, nil
}

// kucoinPerimeterCrossings keeps the money-movement lines of the main and
// trade accounts and drops each main<->trade transfer: an outgoing transfer
// leg in one paired with an incoming transfer leg of the same coin and amount
// in the other, booked within the match window. A deposit never pairs with a
// transfer out, however close the amounts. What is left crossed the boundary.
func kucoinPerimeterCrossings(lines []kucoinLedgerLine) []kucoinLedgerLine {
	var kept []kucoinLedgerLine
	for _, l := range lines {
		if kucoinPerimeterAccounts[l.account] && (kucoinFlowBizTypes[l.bizType] || kucoinRewardBizTypes[l.bizType]) && l.amount > 0 {
			kept = append(kept, l)
		}
	}
	matched := make([]bool, len(kept))
	for i, out := range kept {
		if matched[i] || out.incoming || out.bizType != "TRANSFER" {
			continue
		}
		for j, in := range kept {
			if matched[j] || !in.incoming || in.bizType != "TRANSFER" ||
				in.account == out.account || in.currency != out.currency {
				continue
			}
			if math.Abs(in.amount-out.amount) > 1e-9*math.Max(1, out.amount) {
				continue
			}
			if dt := in.t.Sub(out.t); dt < -kucoinTransferMatchWindow || dt > kucoinTransferMatchWindow {
				continue
			}
			matched[i], matched[j] = true, true
			break
		}
	}
	var crossings []kucoinLedgerLine
	for i, l := range kept {
		if !matched[i] {
			crossings = append(crossings, l)
		}
	}
	return crossings
}

// kucoinCashflows signs and values the crossings. A line leaving the account
// takes its fee with it: a withdrawal of 100 with a fee of 1 left 101 behind
// it. A coin with no USDT ticker is left out and named in unpriced.
func kucoinCashflows(crossings []kucoinLedgerLine, priceMap map[string]float64, unpriced unpricedAssets) []*Cashflow {
	var flows []*Cashflow
	for _, l := range crossings {
		qty := l.amount
		if !l.incoming {
			qty = -(l.amount + l.fee)
		}
		var usd float64
		switch {
		case IsStablecoinUSD(l.currency):
			usd = qty
		case priceMap[l.currency+"USDT"] > 0:
			usd = qty * priceMap[l.currency+"USDT"]
		default:
			unpriced.add(l.currency)
			continue
		}
		if usd != 0 {
			flows = append(flows, &Cashflow{Amount: usd, Currency: "USDT", Timestamp: l.t})
		}
	}
	return flows
}
