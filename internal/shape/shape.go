// Package shape describes the trades and positions of one connection without
// handing out any of them, so a reading can be checked from outside the
// enclave and no sequence of calls rebuilds a history.
//
// Six rules, each held by a test:
//
//  1. No record. An answer never holds a trade or a position, nor a price, a
//     quantity, an instant, an identifier or an instrument.
//  2. One closed UTC day. The only time parameter is a whole past day, so two
//     windows cannot be subtracted to isolate a trade.
//  3. No caller filter. The breakdown axes are fixed here.
//  4. Deterministic. Nothing is sampled: asking again returns the same answer.
//  5. No amount. Counts, enumerated values and shares rounded to two
//     significant digits; a share is withheld under MinCell trades.
//  6. Open positions are read once per connection and UTC day (Daily).
package shape

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

// MinCell is the number of trades under which a cell's share is withheld.
const MinCell = 5

// Share is a ratio rounded to two significant digits.
type Share float64

func (s Share) MarshalJSON() ([]byte, error) {
	return []byte(strconv.FormatFloat(float64(s), 'g', 2, 64)), nil
}

// TradeCell counts the trades of one market, side, fee sign and fee currency.
type TradeCell struct {
	Market      string `json:"market"`
	Side        string `json:"side"`
	FeeSign     string `json:"fee_sign"`
	FeeCurrency string `json:"fee_currency"`
	Trades      int    `json:"trades"`
	VolumeShare *Share `json:"volume_share,omitempty"`
}

// TradeChecks counts the trades that carry a trait a reading can go wrong on.
type TradeChecks struct {
	UnknownSide     int `json:"unknown_side"`
	ZeroPrice       int `json:"zero_price"`
	ZeroQuantity    int `json:"zero_quantity"`
	EmptyID         int `json:"empty_id"`
	DuplicateID     int `json:"duplicate_id"`
	WithMultiplier  int `json:"with_multiplier"`
	WithUSDNotional int `json:"with_usd_notional"`
	OutsideDay      int `json:"outside_day"`
}

// TradeDay is the shape of one closed UTC day of trades.
type TradeDay struct {
	Day         string      `json:"day"`
	Trades      int         `json:"trades"`
	Instruments int         `json:"instruments"`
	Cells       []TradeCell `json:"cells"`
	Checks      TradeChecks `json:"checks"`
}

// PositionCell counts the open positions of one market and side.
type PositionCell struct {
	Market    string `json:"market"`
	Side      string `json:"side"`
	Positions int    `json:"positions"`
}

// PositionChecks counts the positions missing a field the equity relies on.
type PositionChecks struct {
	UnknownSide    int `json:"unknown_side"`
	ZeroSize       int `json:"zero_size"`
	ZeroEntryPrice int `json:"zero_entry_price"`
	ZeroMarkPrice  int `json:"zero_mark_price"`
	ZeroUnrealized int `json:"zero_unrealized"`
}

// Positions is the shape of the positions open at one reading.
type Positions struct {
	Day         string         `json:"day"`
	Positions   int            `json:"positions"`
	Instruments int            `json:"instruments"`
	Cells       []PositionCell `json:"cells"`
	Checks      PositionChecks `json:"checks"`
}

// A currency outside this list (a fee paid in the traded asset) would name the
// instrument, so it is reported as "other".
var settlementCurrencies = map[string]bool{
	"USD": true, "USDT": true, "USDC": true, "FDUSD": true, "DAI": true,
	"EUR": true, "GBP": true, "CHF": true, "JPY": true, "AUD": true, "CAD": true,
}

func currencyClass(c string) string {
	c = strings.ToUpper(strings.TrimSpace(c))
	switch {
	case c == "":
		return "none"
	case settlementCurrencies[c]:
		return c
	}
	return "other"
}

func sign(v float64) string {
	switch {
	case v > 0:
		return "+"
	case v < 0:
		return "-"
	}
	return "0"
}

func tradeSide(s string) string {
	switch strings.ToLower(s) {
	case "buy", "long":
		return "buy"
	case "sell", "short":
		return "sell"
	}
	return "other"
}

func positionSide(s string) string {
	switch strings.ToLower(s) {
	case "long", "buy":
		return "long"
	case "short", "sell":
		return "short"
	}
	return "other"
}

func market(m string) string {
	if m == "" {
		return "none"
	}
	return m
}

func roundShare(v float64) Share {
	if v == 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	mag := math.Pow(10, math.Floor(math.Log10(math.Abs(v)))-1)
	return Share(math.Round(v/mag) * mag)
}

// Trades shapes the trades of day, a UTC midnight. Trades stamped outside the
// day are counted in Checks.OutsideDay and left out of everything else.
func Trades(day time.Time, trades []*connector.Trade) *TradeDay {
	day = day.UTC().Truncate(24 * time.Hour)
	end := day.Add(24 * time.Hour)
	out := &TradeDay{Day: day.Format("2006-01-02"), Cells: []TradeCell{}}

	type key struct{ market, side, feeSign, feeCurrency string }
	counts := map[key]int{}
	volumes := map[key]float64{}
	ids := map[string]bool{}
	instruments := map[string]bool{}
	total := 0.0

	for _, t := range trades {
		if t == nil {
			continue
		}
		if ts := t.Timestamp.UTC(); ts.Before(day) || !ts.Before(end) {
			out.Checks.OutsideDay++
			continue
		}
		out.Trades++
		instruments[t.Symbol] = true
		k := key{market(t.MarketType), tradeSide(t.Side), sign(t.Fee), currencyClass(t.FeeCurrency)}
		counts[k]++
		v := math.Abs(t.Notional())
		volumes[k] += v
		total += v

		c := &out.Checks
		if k.side == "other" {
			c.UnknownSide++
		}
		if t.Price == 0 {
			c.ZeroPrice++
		}
		if t.Quantity == 0 {
			c.ZeroQuantity++
		}
		switch {
		case t.ID == "":
			c.EmptyID++
		case ids[t.ID]:
			c.DuplicateID++
		default:
			ids[t.ID] = true
		}
		if t.Multiplier > 0 {
			c.WithMultiplier++
		}
		if t.USDNotional > 0 {
			c.WithUSDNotional++
		}
	}
	out.Instruments = len(instruments)

	for k, n := range counts {
		cell := TradeCell{Market: k.market, Side: k.side, FeeSign: k.feeSign, FeeCurrency: k.feeCurrency, Trades: n}
		if n >= MinCell && total > 0 {
			s := roundShare(volumes[k] / total)
			cell.VolumeShare = &s
		}
		out.Cells = append(out.Cells, cell)
	}
	sort.Slice(out.Cells, func(i, j int) bool {
		a, b := out.Cells[i], out.Cells[j]
		if a.Market != b.Market {
			return a.Market < b.Market
		}
		if a.Side != b.Side {
			return a.Side < b.Side
		}
		if a.FeeSign != b.FeeSign {
			return a.FeeSign < b.FeeSign
		}
		return a.FeeCurrency < b.FeeCurrency
	})
	withholdComplement(out.Cells)
	return out
}

// withholdComplement withholds a second share when a single one is withheld,
// which the others would otherwise give by subtraction from one.
func withholdComplement(cells []TradeCell) {
	withheld, smallest := 0, -1
	for i, c := range cells {
		if c.VolumeShare == nil {
			withheld++
			continue
		}
		if smallest < 0 || c.Trades < cells[smallest].Trades {
			smallest = i
		}
	}
	if withheld == 1 && smallest >= 0 {
		cells[smallest].VolumeShare = nil
	}
}

// OpenPositions shapes the positions read on now's UTC day.
func OpenPositions(now time.Time, positions []*connector.Position) *Positions {
	out := &Positions{Day: now.UTC().Format("2006-01-02"), Cells: []PositionCell{}}
	type key struct{ market, side string }
	counts := map[key]int{}
	instruments := map[string]bool{}

	for _, p := range positions {
		if p == nil {
			continue
		}
		out.Positions++
		instruments[p.Symbol] = true
		k := key{market(p.MarketType), positionSide(p.Side)}
		counts[k]++

		c := &out.Checks
		if k.side == "other" {
			c.UnknownSide++
		}
		if p.Size == 0 {
			c.ZeroSize++
		}
		if p.EntryPrice == 0 {
			c.ZeroEntryPrice++
		}
		if p.MarkPrice == 0 {
			c.ZeroMarkPrice++
		}
		if p.UnrealizedPnL == 0 {
			c.ZeroUnrealized++
		}
	}
	out.Instruments = len(instruments)

	for k, n := range counts {
		out.Cells = append(out.Cells, PositionCell{Market: k.market, Side: k.side, Positions: n})
	}
	sort.Slice(out.Cells, func(i, j int) bool {
		if out.Cells[i].Market != out.Cells[j].Market {
			return out.Cells[i].Market < out.Cells[j].Market
		}
		return out.Cells[i].Side < out.Cells[j].Side
	})
	return out
}
