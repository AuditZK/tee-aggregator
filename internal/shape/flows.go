package shape

import (
	"math"
	"sort"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

// Window is the span a stored daily row covers: the day before it, or back to
// the previous row after a gap.
type Window struct {
	Start, End time.Time
}

func (w Window) hours() int { return int(w.End.Sub(w.Start) / time.Hour) }

func (w Window) holds(t time.Time) bool {
	t = t.UTC()
	return !t.Before(w.Start) && t.Before(w.End)
}

// before and after are the windows of the neighbouring rows, where a flow
// booked on the wrong day turns up.
func (w Window) before() Window { return Window{w.Start.Add(-24 * time.Hour), w.Start} }
func (w Window) after() Window  { return Window{w.End, w.End.Add(24 * time.Hour)} }

// Against compares a total read from the venue with the one the row stores.
// The ratio is not withheld under MinCell: the stored total is already in the
// row, so the ratio gives nothing the row does not.
type Against struct {
	Stored  string `json:"stored"`
	Read    string `json:"read"`
	Matches bool   `json:"matches"`
	Ratio   *Share `json:"ratio,omitempty"`
}

func nonzero(v float64) string {
	if math.Abs(v) < 1e-9 {
		return "zero"
	}
	return "nonzero"
}

func compare(read, stored float64) Against {
	a := Against{
		Stored:  nonzero(stored),
		Read:    nonzero(read),
		Matches: math.Abs(read-stored) <= 1e-6*math.Max(1, math.Abs(stored)),
	}
	if a.Stored == "nonzero" && a.Read == "nonzero" {
		r := roundShare(read / stored)
		a.Ratio = &r
	}
	return a
}

// FlowCell counts the flows of one direction and currency.
type FlowCell struct {
	Direction string `json:"direction"`
	Currency  string `json:"currency"`
	Flows     int    `json:"flows"`
}

// FlowCounts counts the deposits and withdrawals of a neighbouring window.
type FlowCounts struct {
	Deposits    int `json:"deposits"`
	Withdrawals int `json:"withdrawals"`
}

// FlowDay compares the flows the venue lists for a row's window with the
// deposits and withdrawals the row stores.
type FlowDay struct {
	Day         string     `json:"day"`
	Kept        string     `json:"kept,omitempty"`
	WindowHours int        `json:"window_hours"`
	Flows       int        `json:"flows"`
	ZeroAmount  int        `json:"zero_amount"`
	Cells       []FlowCell `json:"cells"`
	Deposits    Against    `json:"deposits"`
	Withdrawals Against    `json:"withdrawals"`
	Before      FlowCounts `json:"before"`
	After       FlowCounts `json:"after"`
}

func count(w Window, flows []*connector.Cashflow) FlowCounts {
	var c FlowCounts
	for _, f := range flows {
		if f == nil || !w.holds(f.Timestamp) {
			continue
		}
		switch {
		case f.Amount > 0:
			c.Deposits++
		case f.Amount < 0:
			c.Withdrawals++
		}
	}
	return c
}

// Flows shapes the flows of the row dated day, whose window is w.
func Flows(day time.Time, w Window, flows []*connector.Cashflow, storedDeposits, storedWithdrawals float64) *FlowDay {
	out := &FlowDay{
		Day:         day.UTC().Format("2006-01-02"),
		WindowHours: w.hours(),
		Cells:       []FlowCell{},
		Before:      count(w.before(), flows),
		After:       count(w.after(), flows),
	}
	type key struct{ direction, currency string }
	counts := map[key]int{}
	deposits, withdrawals := 0.0, 0.0
	for _, f := range flows {
		if f == nil || !w.holds(f.Timestamp) {
			continue
		}
		out.Flows++
		direction := "deposit"
		switch {
		case f.Amount > 0:
			deposits += f.Amount
		case f.Amount < 0:
			direction = "withdrawal"
			withdrawals -= f.Amount
		default:
			direction = "zero"
			out.ZeroAmount++
		}
		counts[key{direction, currencyClass(f.Currency)}]++
	}
	for k, n := range counts {
		out.Cells = append(out.Cells, FlowCell{Direction: k.direction, Currency: k.currency, Flows: n})
	}
	sort.Slice(out.Cells, func(i, j int) bool {
		if out.Cells[i].Direction != out.Cells[j].Direction {
			return out.Cells[i].Direction < out.Cells[j].Direction
		}
		return out.Cells[i].Currency < out.Cells[j].Currency
	})
	out.Deposits = compare(deposits, storedDeposits)
	out.Withdrawals = compare(withdrawals, storedWithdrawals)
	return out
}

// FundingCell counts the funding payments of one sign: "+" received, "-" paid.
type FundingCell struct {
	Sign     string `json:"sign"`
	Payments int    `json:"payments"`
}

// FundingDay compares the funding the venue lists for a row's window with the
// funding the row stores.
type FundingDay struct {
	Day            string        `json:"day"`
	Kept           string        `json:"kept,omitempty"`
	WindowHours    int           `json:"window_hours"`
	Payments       int           `json:"payments"`
	Instruments    int           `json:"instruments"`
	Cells          []FundingCell `json:"cells"`
	Funding        Against       `json:"funding"`
	PaymentsBefore int           `json:"payments_before"`
	PaymentsAfter  int           `json:"payments_after"`
}

// Funding shapes the funding of the row dated day, whose window is w. The row
// stores funding as a cost, so the read side is compared as one too.
func Funding(day time.Time, w Window, fees []*connector.FundingFee, storedFunding float64) *FundingDay {
	out := &FundingDay{Day: day.UTC().Format("2006-01-02"), WindowHours: w.hours(), Cells: []FundingCell{}}
	counts := map[string]int{}
	instruments := map[string]bool{}
	received := 0.0
	for _, f := range fees {
		if f == nil {
			continue
		}
		switch {
		case w.before().holds(f.Timestamp):
			out.PaymentsBefore++
		case w.after().holds(f.Timestamp):
			out.PaymentsAfter++
		case w.holds(f.Timestamp):
			out.Payments++
			instruments[f.Symbol] = true
			counts[sign(f.Amount)]++
			received += f.Amount
		}
	}
	out.Instruments = len(instruments)
	for s, n := range counts {
		out.Cells = append(out.Cells, FundingCell{Sign: s, Payments: n})
	}
	sort.Slice(out.Cells, func(i, j int) bool { return out.Cells[i].Sign < out.Cells[j].Sign })
	out.Funding = compare(-received, storedFunding)
	return out
}
