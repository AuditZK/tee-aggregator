package service

import (
	"testing"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// Only the venues whose accounts were inventoried are converted, and Saxo,
// converted from its first stored day; adding one must be a decision, not a
// side effect.
func TestConvertedVenuesAreExactlyTheInventoriedOnes(t *testing.T) {
	want := map[string]bool{"ibkr": true, "ctrader": true, "ig": true, "saxo": true, "saxo_sim": true}
	for _, ex := range connector.NewFactory().SupportedExchanges() {
		if got := convertsExchange(ex); got != want[ex] {
			t.Errorf("convertsExchange(%q) = %v, want %v", ex, got, want[ex])
		}
	}
	for _, ex := range []string{"ig_demo", "mt4", "mt5", "exness"} {
		if convertsExchange(ex) {
			t.Errorf("convertsExchange(%q) = true; its accounts were never inventoried", ex)
		}
	}
}

func TestNativeSettledBalance(t *testing.T) {
	row := func(native string, rate float64) *repository.Snapshot {
		r := &repository.Snapshot{RealizedBalance: 770}
		if native != "" {
			r.Breakdown = &repository.MarketBreakdown{Global: &repository.MarketMetrics{NativeCurrency: native, FXRateToUSD: rate}}
		}
		return r
	}
	cases := []struct {
		name     string
		prev     *repository.Snapshot
		currency string
		rate     float64
		want     float64
	}{
		{"unstamped row is already in the account currency", row("", 0), "SGD", 0.8, 770},
		{"stamped row is divided by its own day's rate", row("SGD", 0.77), "SGD", 0.8, 1000},
		{"USD row of a USD account", row("USD", 1), "USD", 1, 770},
		{"stamped in another currency falls back to today's rate", row("EUR", 1.1), "SGD", 0.77, 1000},
		{"unconverted reading", row("", 0), "", 1, 770},
	}
	for _, c := range cases {
		if got := nativeSettledBalance(c.prev, c.currency, c.rate); !approx(got, c.want) {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}
