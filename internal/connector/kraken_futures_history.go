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

// krakenFuturesContinuationHeader carries the token for the next page of a
// history listing; the body repeats it as continuationToken.
const krakenFuturesContinuationHeader = "Next-Continuation-Token"

type krakenFuturesExecution struct {
	UID       string
	Symbol    string
	Direction string
	Time      time.Time
	Quantity  float64
	Price     float64
	USDValue  float64
	Fee       float64
	Realized  float64
}

type krakenFuturesExecutionElement struct {
	Timestamp krakenFuturesNum `json:"timestamp"`
	Event     struct {
		Execution struct {
			Execution struct {
				UID       string           `json:"uid"`
				Timestamp krakenFuturesNum `json:"timestamp"`
				Quantity  krakenFuturesNum `json:"quantity"`
				Price     krakenFuturesNum `json:"price"`
				USDValue  krakenFuturesNum `json:"usdValue"`
				Order     struct {
					Tradeable string `json:"tradeable"`
					Direction string `json:"direction"`
				} `json:"order"`
				OrderData *struct {
					Fee         krakenFuturesNum `json:"fee"`
					RealizedPnl krakenFuturesNum `json:"realizedPnl"`
				} `json:"orderData"`
			} `json:"execution"`
		} `json:"execution"`
	} `json:"event"`
}

// toExecution refuses a row that lacks what a trade is made of: dropping it
// would hand the day a smaller volume with nothing to say so.
func (e krakenFuturesExecutionElement) toExecution() (krakenFuturesExecution, error) {
	x := e.Event.Execution.Execution
	ts := x.Timestamp
	if !ts.Present {
		ts = e.Timestamp
	}
	switch {
	case x.UID == "":
		return krakenFuturesExecution{}, errors.New("execution has no uid")
	case x.Order.Tradeable == "":
		return krakenFuturesExecution{}, errors.New("execution has no instrument")
	case !x.Price.Present || x.Price.V <= 0:
		return krakenFuturesExecution{}, errors.New("execution has no price")
	case !x.Quantity.Present || x.Quantity.V <= 0:
		return krakenFuturesExecution{}, errors.New("execution has no quantity")
	case !ts.Present || ts.V <= 0:
		return krakenFuturesExecution{}, errors.New("execution has no timestamp")
	}

	out := krakenFuturesExecution{
		UID:       x.UID,
		Symbol:    strings.ToUpper(x.Order.Tradeable),
		Direction: strings.ToLower(x.Order.Direction),
		Time:      time.UnixMilli(int64(ts.V)).UTC(),
		Quantity:  x.Quantity.V,
		Price:     x.Price.V,
		USDValue:  x.USDValue.V,
	}
	if x.OrderData != nil {
		out.Fee = x.OrderData.Fee.V
		out.Realized = x.OrderData.RealizedPnl.V
	}
	return out, nil
}

func (x krakenFuturesExecution) toTrade() *Trade {
	side := x.Direction
	if side != "buy" && side != "sell" {
		side = ""
	}
	fee, realized := x.Fee, x.Realized
	// An inverse contract is margined and settled in its base coin, so its fee
	// and profit arrive in coin; the fill price converts them to dollars.
	if krakenFuturesInverseBase(x.Symbol) != "" {
		fee *= x.Price
		realized *= x.Price
	}
	// An inverse contract counts dollars, not coin, so price times quantity
	// would overstate its notional by the price.
	notional := x.USDValue
	if notional <= 0 && krakenFuturesInverseBase(x.Symbol) != "" {
		notional = x.Quantity
	}
	return &Trade{
		ID:          x.UID,
		Symbol:      x.Symbol,
		Side:        side,
		Price:       x.Price,
		Quantity:    x.Quantity,
		USDNotional: notional,
		Fee:         fee,
		FeeCurrency: "USD",
		RealizedPnL: realized,
		Timestamp:   x.Time,
		MarketType:  krakenFuturesMarketType(x.Symbol),
	}
}

// GetTrades reads the account's executions in [start, end]. A window the page
// cap cannot cover is an error, never a short list.
func (k *KrakenFutures) GetTrades(ctx context.Context, start, end time.Time) ([]*Trade, error) {
	trades := make([]*Trade, 0)
	seen := map[string]bool{}
	token := ""

	for page := 0; ; page++ {
		if page >= krakenFuturesMaxHistoryPages {
			return nil, fmt.Errorf("kraken futures executions exceeded %d pages", krakenFuturesMaxHistoryPages)
		}

		params := url.Values{}
		params.Set("sort", "asc")
		params.Set("count", strconv.Itoa(k.historyPageSize))
		if !start.IsZero() {
			params.Set("since", strconv.FormatInt(start.UnixMilli(), 10))
		}
		if !end.IsZero() {
			params.Set("before", strconv.FormatInt(end.UnixMilli(), 10))
		}
		if token != "" {
			params.Set("continuation_token", token)
		}

		res, err := k.get(ctx, krakenFuturesPathExecutions, params, true)
		if err != nil {
			return nil, fmt.Errorf("fetch kraken futures executions: %w", err)
		}
		var resp struct {
			Elements          []krakenFuturesExecutionElement `json:"elements"`
			ContinuationToken string                          `json:"continuationToken"`
		}
		if err := json.Unmarshal(res.Body, &resp); err != nil {
			return nil, fmt.Errorf("decode kraken futures executions: %w", err)
		}

		for i, el := range resp.Elements {
			x, err := el.toExecution()
			if err != nil {
				return nil, fmt.Errorf("decode kraken futures executions: row %d: %w", i, err)
			}
			if seen[x.UID] || x.Time.Before(start) || (!end.IsZero() && x.Time.After(end)) {
				continue
			}
			seen[x.UID] = true
			trades = append(trades, x.toTrade())
		}

		next := res.Header.Get(krakenFuturesContinuationHeader)
		if next == "" {
			next = resp.ContinuationToken
		}
		if len(resp.Elements) == 0 {
			break
		}
		if next == "" {
			// The venue names a next page whenever more rows match, so a full
			// page without one cannot be told from a list cut short.
			if len(resp.Elements) >= k.historyPageSize {
				return nil, errors.New("fetch kraken futures executions: a full page came back with no continuation token")
			}
			break
		}
		if next == token {
			return nil, errors.New("fetch kraken futures executions: continuation token stalled")
		}
		token = next
	}

	sort.SliceStable(trades, func(i, j int) bool {
		return trades[i].Timestamp.Before(trades[j].Timestamp)
	})
	return trades, nil
}
