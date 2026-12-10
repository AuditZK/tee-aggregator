package shape

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

var (
	rowDay = time.Date(2026, 3, 11, 0, 0, 0, 0, time.UTC)
	window = Window{Start: rowDay.Add(-24 * time.Hour), End: rowDay}
)

func flow(amount float64, currency string, at time.Duration) *connector.Cashflow {
	return &connector.Cashflow{Amount: amount, Currency: currency, Timestamp: window.Start.Add(at)}
}

func sampleFlows() []*connector.Cashflow {
	return []*connector.Cashflow{
		flow(1234.56, "USDT", 3*time.Hour),
		flow(765.44, "EUR", 17*time.Hour),
		flow(-321.09, "ZZZ", 9*time.Hour),
		flow(0, "USD", 10*time.Hour),
		flow(4444.44, "USDT", -2*time.Hour),
		flow(-55.55, "USDT", 25*time.Hour),
	}
}

func TestFlowsHoldNoRecord(t *testing.T) {
	raw, err := json.Marshal(Flows(rowDay, window, sampleFlows(), 2000, 321.09))
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"1234", "765", "321", "4444", "55.5", "2000", "ZZZ", "T0", "T1", ":00"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("answer holds %q: %s", secret, raw)
		}
	}
}

func TestFlowsCompareWithStoredRow(t *testing.T) {
	got := Flows(rowDay, window, sampleFlows(), 2000, 642.18)

	if got.Day != "2026-03-11" || got.WindowHours != 24 || got.Flows != 4 || got.ZeroAmount != 1 {
		t.Fatalf("got %+v", got)
	}
	if !got.Deposits.Matches || got.Deposits.Ratio == nil || *got.Deposits.Ratio != 1 {
		t.Fatalf("deposits = %+v, want a match", got.Deposits)
	}
	if got.Withdrawals.Matches || got.Withdrawals.Ratio == nil || *got.Withdrawals.Ratio != 0.5 {
		t.Fatalf("withdrawals = %+v, want half of the stored total", got.Withdrawals)
	}
	if got.Before != (FlowCounts{Deposits: 1}) || got.After != (FlowCounts{Withdrawals: 1}) {
		t.Fatalf("neighbours = %+v %+v", got.Before, got.After)
	}
	currencies := map[string]bool{}
	for _, c := range got.Cells {
		currencies[c.Currency] = true
	}
	if !currencies["other"] || !currencies["EUR"] || !currencies["USDT"] {
		t.Fatalf("cells = %+v", got.Cells)
	}
}

func TestFlowsReadButNotStored(t *testing.T) {
	got := Flows(rowDay, window, sampleFlows(), 0, 0)
	if got.Deposits.Stored != "zero" || got.Deposits.Read != "nonzero" || got.Deposits.Matches || got.Deposits.Ratio != nil {
		t.Fatalf("deposits = %+v", got.Deposits)
	}
}

func TestFlowsAreDeterministic(t *testing.T) {
	a, _ := json.Marshal(Flows(rowDay, window, sampleFlows(), 2000, 321.09))
	for i := 0; i < 20; i++ {
		b, _ := json.Marshal(Flows(rowDay, window, sampleFlows(), 2000, 321.09))
		if string(a) != string(b) {
			t.Fatalf("answers differ:\n%s\n%s", a, b)
		}
	}
}

func fee(amount float64, symbol string, at time.Duration) *connector.FundingFee {
	return &connector.FundingFee{Amount: amount, Symbol: symbol, Timestamp: window.Start.Add(at)}
}

func TestFundingComparesAsACost(t *testing.T) {
	fees := []*connector.FundingFee{
		fee(-12.34, "ZZZUSDT", time.Hour),
		fee(-7.66, "QQQUSDT", 9*time.Hour),
		fee(3.21, "ZZZUSDT", 17*time.Hour),
		fee(-99.99, "ZZZUSDT", -time.Hour),
		fee(-1.11, "ZZZUSDT", 24*time.Hour),
	}
	got := Funding(rowDay, window, fees, 16.79)
	if got.Payments != 3 || got.Instruments != 2 || got.PaymentsBefore != 1 || got.PaymentsAfter != 1 {
		t.Fatalf("got %+v", got)
	}
	if !got.Funding.Matches {
		t.Fatalf("funding = %+v, want a match", got.Funding)
	}
	if flipped := Funding(rowDay, window, fees, -16.79); flipped.Funding.Ratio == nil || *flipped.Funding.Ratio != -1 {
		t.Fatalf("a stored sign flip reads %+v, want a ratio of -1", flipped.Funding)
	}

	raw, _ := json.Marshal(got)
	for _, secret := range []string{"12.3", "7.66", "3.21", "99.9", "1.11", "16.7", "ZZZ", "QQQ", ":00"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("answer holds %q: %s", secret, raw)
		}
	}
}
