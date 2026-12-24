package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The tracked perimeter is the whole futures wallet: the holding wallet, the
// flex wallet and every margin account. The account log covers all of them, so
// a move between two of its wallets ("transfer", a currency "conversion")
// crosses nothing, and the entries that do are the ones whose counterpart is
// outside: Kraken Spot, a sub-account, a chain address, Kraken itself.
// Everything else the log records happens inside the perimeter and is
// performance. Entry types: https://docs.kraken.com/api-reference/account-history/get-account-log
//
// This is the classification the history rebuilder must keep as well: the two
// meet on every reconstructed day.

type krakenFuturesLogKind int

const (
	// A trade, a fee, funding, interest, a liquidation: value the equity
	// already carries.
	krakenFuturesLogPerformance krakenFuturesLogKind = iota
	// Capital crossing the perimeter; booked as a cashflow.
	krakenFuturesLogCrossing
	// A move between two wallets of the same account; booked as nothing.
	krakenFuturesLogInternal
	// An entry the connector has no rule for. Never booked, and reported.
	krakenFuturesLogUnclassified
)

// krakenFuturesLogKinds covers every `info` the account-log documentation
// lists. An unrecognised type books nothing and raises a warning instead: a
// new fee type misread as a withdrawal would be invented capital, and the
// warning is how a new type gets classified deliberately.
var krakenFuturesLogKinds = map[string]krakenFuturesLogKind{
	"deposit":                        krakenFuturesLogCrossing,
	"withdrawal":                     krakenFuturesLogCrossing,
	"cross-exchange transfer":        krakenFuturesLogCrossing, // Kraken Spot <-> futures
	"cross-exchange transfer failed": krakenFuturesLogCrossing, // the reversal of the above
	"subaccount transfer":            krakenFuturesLogCrossing,
	// A one-sided credit from Kraken is capital, and the two legs of a
	// migration offset each other in the day's totals; skipping it would turn
	// the credit into performance.
	"admin transfer": krakenFuturesLogCrossing,

	"transfer":          krakenFuturesLogInternal, // holding wallet <-> futures wallet
	"conversion":        krakenFuturesLogInternal,
	"conversion credit": krakenFuturesLogInternal,
	"tax conversion":    krakenFuturesLogInternal,

	"futures trade":                              krakenFuturesLogPerformance,
	"futures liquidation":                        krakenFuturesLogPerformance,
	"futures partial liquidation":                krakenFuturesLogPerformance,
	"futures assignment":                         krakenFuturesLogPerformance,
	"futures assignor":                           krakenFuturesLogPerformance,
	"futures assignee":                           krakenFuturesLogPerformance,
	"futures_unwind":                             krakenFuturesLogPerformance,
	"futures unwind bankrupt":                    krakenFuturesLogPerformance,
	"futures unwind counterparty":                krakenFuturesLogPerformance,
	"covered liquidation":                        krakenFuturesLogPerformance,
	"portfolio auctioning":                       krakenFuturesLogPerformance,
	"settlement":                                 krakenFuturesLogPerformance,
	"funding rate change":                        krakenFuturesLogPerformance,
	"funding rate payment - cash dividend":       krakenFuturesLogPerformance,
	"funding rate payment - spin off":            krakenFuturesLogPerformance,
	"funding rate payment - rights distribution": krakenFuturesLogPerformance,
	"funding rate payment - cashflow":            krakenFuturesLogPerformance,
	"fee credit":                                 krakenFuturesLogPerformance,
	"spot fee credit":                            krakenFuturesLogPerformance,
	"transfers fee":                              krakenFuturesLogPerformance,
	"kfee applied":                               krakenFuturesLogPerformance,
	"referral":                                   krakenFuturesLogPerformance,
	"revenue share":                              krakenFuturesLogPerformance,
	"interest payment":                           krakenFuturesLogPerformance,
	"interest payment credit":                    krakenFuturesLogPerformance,
	"futures tax withheld":                       krakenFuturesLogPerformance,
	"futures tax refund":                         krakenFuturesLogPerformance,
	"spot trade":                                 krakenFuturesLogPerformance,
	"margin trade":                               krakenFuturesLogPerformance,
	"margin position settlement":                 krakenFuturesLogPerformance,
	"options trade":                              krakenFuturesLogPerformance,
	"hedging trade":                              krakenFuturesLogPerformance,
	"rfq":                                        krakenFuturesLogPerformance,

	// Listed by the venue and deliberately left unclassified: none says which
	// side of the perimeter its counterpart is on, or whether it moves cash.
	"legacy":                        krakenFuturesLogUnclassified,
	"loan transfer":                 krakenFuturesLogUnclassified,
	"position transfer":             krakenFuturesLogUnclassified,
	"external custody delegation":   krakenFuturesLogUnclassified,
	"external custody undelegation": krakenFuturesLogUnclassified,
	"external custody unbind":       krakenFuturesLogUnclassified,
}

const krakenFuturesFundingInfo = "funding rate change"

func krakenFuturesLogKindOf(info string) krakenFuturesLogKind {
	if kind, ok := krakenFuturesLogKinds[strings.ToLower(strings.TrimSpace(info))]; ok {
		return kind
	}
	return krakenFuturesLogUnclassified
}

type krakenFuturesLogEntry struct {
	ID       int64
	Time     time.Time
	Info     string
	Asset    string
	Contract string
	// PositionLeg marks the second row a trade writes, whose balances are a
	// position's size in contracts and whose asset is the contract itself.
	PositionLeg bool
	// Change is what the wallet moved by, in Asset: new balance less old.
	Change          float64
	HasBalances     bool
	RealizedFunding float64
	HasFunding      bool
}

// accountLog reads the account log from since to now, oldest first, optionally
// only the entries of one type. A window the page cap cannot cover is an error,
// never a short list: a missed transfer books as fabricated performance.
func (k *KrakenFutures) accountLog(ctx context.Context, since time.Time, info string) ([]krakenFuturesLogEntry, error) {
	var entries []krakenFuturesLogEntry
	seen := map[int64]bool{}
	var from int64

	for page := 0; ; page++ {
		if page >= krakenFuturesMaxHistoryPages {
			return nil, fmt.Errorf("kraken futures account log exceeded %d pages", krakenFuturesMaxHistoryPages)
		}

		// Paged by id, not by time: several rows can share a millisecond, and
		// a page boundary inside them would lose or repeat some.
		params := url.Values{}
		params.Set("sort", "asc")
		params.Set("count", strconv.Itoa(k.historyPageSize))
		if info != "" {
			params.Set("info", info)
		}
		if !since.IsZero() {
			params.Set("since", strconv.FormatInt(since.UnixMilli(), 10))
		}
		if from > 0 {
			params.Set("from", strconv.FormatInt(from, 10))
		}

		res, err := k.get(ctx, krakenFuturesPathAccountLog, params, true)
		if err != nil {
			return nil, fmt.Errorf("fetch kraken futures account log: %w", err)
		}
		var resp struct {
			Logs []struct {
				ID              krakenFuturesNum `json:"id"`
				Date            string           `json:"date"`
				Info            string           `json:"info"`
				Asset           string           `json:"asset"`
				Collateral      string           `json:"collateral"`
				Contract        string           `json:"contract"`
				OldBalance      krakenFuturesNum `json:"old_balance"`
				NewBalance      krakenFuturesNum `json:"new_balance"`
				RealizedFunding krakenFuturesNum `json:"realized_funding"`
			} `json:"logs"`
		}
		if err := json.Unmarshal(res.Body, &resp); err != nil {
			return nil, fmt.Errorf("decode kraken futures account log: %w", err)
		}

		added, lastID := 0, from
		for i, row := range resp.Logs {
			id := int64(row.ID.V)
			if !row.ID.Present || id <= 0 {
				return nil, fmt.Errorf("decode kraken futures account log: row %d has no id", i)
			}
			if id > lastID {
				lastID = id
			}
			if seen[id] {
				continue
			}
			seen[id] = true
			added++

			at, err := time.Parse(time.RFC3339Nano, row.Date)
			if err != nil {
				return nil, fmt.Errorf("decode kraken futures account log: row %d has no usable date", i)
			}
			if at.Before(since) {
				continue
			}
			asset := row.Asset
			if asset == "" {
				asset = row.Collateral
			}
			entries = append(entries, krakenFuturesLogEntry{
				ID:              id,
				Time:            at.UTC(),
				Info:            strings.ToLower(strings.TrimSpace(row.Info)),
				Asset:           krakenFuturesAsset(asset),
				Contract:        strings.ToUpper(row.Contract),
				PositionLeg:     asset != "" && strings.EqualFold(asset, row.Contract),
				Change:          row.NewBalance.V - row.OldBalance.V,
				HasBalances:     row.OldBalance.Present && row.NewBalance.Present,
				RealizedFunding: row.RealizedFunding.V,
				HasFunding:      row.RealizedFunding.Present,
			})
		}

		if len(resp.Logs) < k.historyPageSize {
			break
		}
		if added == 0 || lastID < from {
			return nil, errors.New("fetch kraken futures account log: paging stalled")
		}
		from = lastID + 1
	}

	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Time.Equal(entries[j].Time) {
			return entries[i].ID < entries[j].ID
		}
		return entries[i].Time.Before(entries[j].Time)
	})
	return entries, nil
}

// krakenFuturesUSD turns a quantity of asset into dollars, or says it cannot.
func krakenFuturesUSD(prices krakenFuturesPrices, asset string, qty float64) (float64, bool) {
	px, ok := prices.usdPerUnit(asset)
	if !ok {
		return 0, false
	}
	return qty * px, true
}

// krakenFuturesNeedsPrice lists the non-USD assets among the given ones.
func krakenFuturesNeedsPrice(assets map[string]bool) []string {
	var out []string
	for a := range assets {
		if a != "" && !IsStablecoinUSD(a) {
			out = append(out, a)
		}
	}
	sort.Strings(out)
	return out
}

// pricesOrNone returns the tickers, or nil when the call failed: the caller
// then reports every non-USD amount as unpriced instead of dropping the window.
func (k *KrakenFutures) pricesOrNone(ctx context.Context, assets []string) krakenFuturesPrices {
	if len(assets) == 0 {
		return nil
	}
	prices, err := k.fetchPrices(ctx)
	if err != nil {
		return nil
	}
	return prices
}

// GetCashflows returns the transfers that crossed the futures wallet since
// since, in USD at the current index price of the asset moved. An asset that
// cannot be priced is left out WITH a warning, never valued at zero silently:
// a missed deposit books as fabricated performance.
func (k *KrakenFutures) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	k.cashflowNotes.set(nil)

	// Unfiltered: an entry type nobody classified yet has to be seen to be reported.
	entries, err := k.accountLog(ctx, since, "")
	if err != nil {
		return nil, fmt.Errorf("read kraken futures cashflows: %w", err)
	}

	crossing := map[string]bool{}
	unclassified := map[string]bool{}
	for _, e := range entries {
		if e.PositionLeg {
			continue
		}
		switch krakenFuturesLogKindOf(e.Info) {
		case krakenFuturesLogCrossing:
			if !e.HasBalances || e.Asset == "" {
				return nil, fmt.Errorf("read kraken futures cashflows: %s entry %d names no asset or no balances", e.Info, e.ID)
			}
			if e.Change != 0 {
				crossing[e.Asset] = true
			}
		case krakenFuturesLogUnclassified:
			unclassified[krakenFuturesInfoSlug(e.Info)] = true
		}
	}

	prices := k.pricesOrNone(ctx, krakenFuturesNeedsPrice(crossing))

	unpriced := unpricedAssets{}
	var flows []*Cashflow
	for _, e := range entries {
		if e.PositionLeg || krakenFuturesLogKindOf(e.Info) != krakenFuturesLogCrossing || e.Change == 0 {
			continue
		}
		usd, ok := krakenFuturesUSD(prices, e.Asset, e.Change)
		if !ok {
			unpriced.add(e.Asset)
			continue
		}
		flows = append(flows, &Cashflow{Amount: usd, Currency: e.Asset, Timestamp: e.Time})
	}

	notes := unpriced.markers("kraken_futures")
	for slug := range unclassified {
		notes = append(notes, "kraken_futures_log_unclassified:"+slug)
	}
	sort.Strings(notes)
	k.cashflowNotes.set(notes)
	return flows, nil
}

// krakenFuturesInfoSlug keeps a log type to what a marker can carry.
func krakenFuturesInfoSlug(info string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(info) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case b.Len() > 0 && !strings.HasSuffix(b.String(), "_"):
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "unknown"
	}
	return strings.TrimSuffix(b.String(), "_")
}

// GetFundingFees returns the funding the account realised since since: the
// hourly "funding rate change" entries of the account log, signed as the
// contract has it (negative when paid). symbols is ignored: a position held
// through a day with no fill still pays funding on it. Funding realised at the
// instant a position changes is booked inside that trade's entries and is not
// counted here.
func (k *KrakenFutures) GetFundingFees(ctx context.Context, _ []string, since time.Time) ([]*FundingFee, error) {
	k.fundingNotes.set(nil)

	// The filter keeps a busy account's trades out of the read; the type is
	// checked again below because the venue's answer is not taken on trust.
	entries, err := k.accountLog(ctx, since, krakenFuturesFundingInfo)
	if err != nil {
		return nil, fmt.Errorf("read kraken futures funding: %w", err)
	}

	paid := map[string]bool{}
	for _, e := range entries {
		if e.PositionLeg || e.Info != krakenFuturesFundingInfo || krakenFuturesFundingAmount(e) == 0 {
			continue
		}
		if e.Asset == "" {
			return nil, fmt.Errorf("read kraken futures funding: entry %d names no asset", e.ID)
		}
		paid[e.Asset] = true
	}
	prices := k.pricesOrNone(ctx, krakenFuturesNeedsPrice(paid))

	unpriced := map[string]bool{}
	var fees []*FundingFee
	for _, e := range entries {
		if e.PositionLeg || e.Info != krakenFuturesFundingInfo {
			continue
		}
		amount := krakenFuturesFundingAmount(e)
		if amount == 0 {
			continue
		}
		usd, ok := krakenFuturesUSD(prices, e.Asset, amount)
		if !ok {
			if a := markerAsset(e.Asset); a != "" {
				unpriced[a] = true
			}
			continue
		}
		fees = append(fees, &FundingFee{Amount: usd, Symbol: e.Contract, Timestamp: e.Time})
	}

	notes := make([]string, 0, len(unpriced))
	for a := range unpriced {
		notes = append(notes, "kraken_futures_funding_unpriced:"+a)
	}
	sort.Strings(notes)
	k.fundingNotes.set(notes)
	return fees, nil
}

// krakenFuturesFundingAmount is the funding of a "funding rate change" entry.
// The venue's own sample has it equal to the wallet's change, so the change
// stands in when the field is absent.
func krakenFuturesFundingAmount(e krakenFuturesLogEntry) float64 {
	if e.HasFunding {
		return e.RealizedFunding
	}
	if e.HasBalances {
		return e.Change
	}
	return 0
}
