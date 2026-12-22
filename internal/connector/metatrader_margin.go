package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// mtMarginBody keeps a request under the 64 KB the proxy of the bridge lets
// through, and under the 400 states the bridge takes.
const mtMarginBody = 48 << 10

// mtMarginState is the account at a past midnight, as the bridge margins it.
type mtMarginState struct {
	Balance   float64            `json:"balance"`
	Credit    float64            `json:"credit"`
	Positions []mtMarginPosition `json:"positions"`
}

type mtMarginPosition struct {
	Symbol        string  `json:"symbol"`
	Side          string  `json:"side"`
	Size          float64 `json:"size"`
	EntryPrice    float64 `json:"entry_price"`
	RateMargin    float64 `json:"rate_margin"`
	UnrealizedPnL float64 `json:"unrealized_pnl"`
	Swap          float64 `json:"swap"`
}

// marginState sums the positions by symbol and side: the margin counts them
// that way, and an account can hold hundreds.
func (st *mtDayState) marginState() mtMarginState {
	out := mtMarginState{Balance: st.balance, Credit: st.credit, Positions: []mtMarginPosition{}}
	line := map[string]int{}
	for i := range st.open {
		p := &st.open[i]
		side, lots := "long", p.lots()
		if p.side < 0 {
			side = "short"
		}
		if lots <= 0 {
			continue
		}
		n, ok := line[side+p.symbol]
		if !ok {
			line[side+p.symbol] = len(out.Positions)
			out.Positions = append(out.Positions, mtMarginPosition{
				Symbol: p.symbol, Side: side, Size: lots, EntryPrice: p.openPrice, RateMargin: p.rateMargin,
				UnrealizedPnL: p.profit, Swap: p.swap,
			})
			continue
		}
		sum := &out.Positions[n]
		total := sum.Size + lots
		sum.EntryPrice = (sum.EntryPrice*sum.Size + p.openPrice*lots) / total
		// No rate is one the bridge has to find, not a rate of zero to average.
		if sum.RateMargin != 0 && p.rateMargin != 0 {
			sum.RateMargin = (sum.RateMargin*sum.Size + p.rateMargin*lots) / total
		} else {
			sum.RateMargin = 0
		}
		sum.Size = total
		sum.UnrealizedPnL += p.profit
		sum.Swap += p.swap
	}
	return out
}

// loadFreeMargins states what each midnight left free. A flat account has all
// of its balance and credit free. For the others the bridge margins what was
// held by the leverage and the settings the account has today, the only ones
// the server gives. A margin the bridge cannot state costs the rebuilt day
// nothing else.
func (m *MetaTrader) loadFreeMargins(ctx context.Context, days []*mtDayState, diag *MTHistoryDiagnostics) {
	var held []*mtDayState
	for _, st := range days {
		if len(st.open) == 0 {
			st.free = st.settled()
			continue
		}
		held = append(held, st)
	}
	diag.MarginUnknownDays = len(held)
	for len(held) > 0 {
		known, err := m.askFreeMargins(ctx, held)
		if err != nil {
			return
		}
		for _, k := range known {
			if k {
				diag.MarginUnknownDays--
			}
		}
		held = held[len(known):]
	}
}

// askFreeMargins asks for as many of the days as one request holds, in order,
// and returns whether each of those is known.
func (m *MetaTrader) askFreeMargins(ctx context.Context, days []*mtDayState) ([]bool, error) {
	var states []json.RawMessage
	size := 0
	for _, st := range days {
		state, err := json.Marshal(st.marginState())
		if err != nil {
			return nil, fmt.Errorf("encode mt5 margin state: %w", err)
		}
		if size += len(state) + 1; size > mtMarginBody && len(states) > 0 {
			break
		}
		states = append(states, state)
	}

	var margins []struct {
		Free  float64 `json:"margin_free"`
		Known bool    `json:"margin_known"`
	}
	if err := m.sessionCall(ctx, http.MethodPost, "/margin", map[string]any{"states": states}, &margins); err != nil {
		return nil, fmt.Errorf("read mt5 margins: %w", err)
	}
	if len(margins) != len(states) {
		return nil, fmt.Errorf("read mt5 margins: %d answers for %d states", len(margins), len(states))
	}
	known := make([]bool, len(margins))
	for i, a := range margins {
		if known[i] = a.Known; a.Known {
			days[i].free = a.Free
		}
	}
	return known, nil
}
