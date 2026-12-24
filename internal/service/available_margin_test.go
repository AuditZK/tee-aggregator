package service

import (
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// Free margin cannot exceed the equity it is drawn from. Two venues report the
// pair on different bases — Binance derives availableBalance from the wallet
// while equity is the margin balance, an MT5 account whose free margin is not
// known gives its balance instead — so an unrealized loss made the dashboard
// show more margin free than the account owned. Every offending row was off by
// exactly the unrealized loss.
func TestClampAvailableMargin_NeverExceedsEquity(t *testing.T) {
	cases := []struct {
		name                      string
		available, equity, expect float64
	}{
		{"unrealized loss inflates the wallet-based figure", 12480.40, 11870.25, 11870.25},
		{"already below equity is untouched", 1500.75, 27000.10, 1500.75},
		{"equal stays equal", 2100.35, 2100.35, 2100.35},
		{"no equity leaves no margin free", 500, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := clampAvailableMargin(tc.available, tc.equity); got != tc.expect {
				t.Fatalf("clampAvailableMargin(%v, %v) = %v, want %v",
					tc.available, tc.equity, got, tc.expect)
			}
		})
	}
}

// The live path: the connector hands its own available figure straight to
// toRepo, which is what the dashboard's free-margin line reads.
func TestToRepo_GlobalAvailableMarginIsCappedAtEquity(t *testing.T) {
	agg := &aggregatedBreakdown{}
	agg.swap.equity = 11870.25

	breakdown := agg.toRepo(11870.25, 12480.40, 0)

	if breakdown.Global == nil {
		t.Fatal("no global aggregate written")
	}
	if breakdown.Global.AvailableMargin != 11870.25 {
		t.Fatalf("global available margin = %v, want 11870.25 — an account showed more free margin than equity",
			breakdown.Global.AvailableMargin)
	}
}

// The reconstruction path builds its global aggregate separately and must hold
// the same invariant, or the margin curve jumps at the seam between rebuilt
// and live days.
func TestBuildHistoricalSnapshots_GlobalAvailableMarginIsCappedAtEquity(t *testing.T) {
	today := day(2026, time.August, 31)
	connMeta := &repository.ExchangeConnection{UserUID: "user_42", Exchange: "binance", Label: ""}
	hs := []*connector.HistoricalSnapshot{
		{
			Date:        today.AddDate(0, 0, -2),
			TotalEquity: 56000.80,
			Breakdown: map[string]*connector.MarketBalance{
				connector.MarketSwap: {MarketType: connector.MarketSwap, Equity: 56000.80, AvailableMargin: 58300.45},
			},
		},
	}

	snapshots, _ := buildHistoricalSnapshots(connMeta, hs, today, true)

	if len(snapshots) != 1 {
		t.Fatalf("got %d snapshots, want 1", len(snapshots))
	}
	got := snapshots[0].Breakdown.Global
	if got == nil {
		t.Fatal("no global aggregate written")
	}
	if got.AvailableMargin != 56000.80 {
		t.Fatalf("global available margin = %v, want 56000.80", got.AvailableMargin)
	}
}

// A reconstruction that states the free margin of the account as a whole has it
// on the global entry alone: filed under a market, the rebuilt day would pass
// for one the live sync measured, and the next rebuild would keep it.
func TestBuildHistoricalSnapshots_AccountFreeMarginStaysOnGlobal(t *testing.T) {
	today := day(2026, time.August, 31)
	connMeta := &repository.ExchangeConnection{UserUID: "user_42", Exchange: "mt5", Label: "main"}
	for _, tc := range []struct {
		name                 string
		equity, stated, want float64
	}{
		{"positions open", 10000, 8200.5, 8200.5},
		{"margin held beyond the equity", 900, -150, -150},
		{"above the equity", 10000, 10500, 10000},
		{"not stated", 10000, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshots, _ := buildHistoricalSnapshots(connMeta, []*connector.HistoricalSnapshot{
				{Date: today.AddDate(0, 0, -2), TotalEquity: tc.equity, AvailableMargin: tc.stated},
			}, today, false)
			if len(snapshots) != 1 || snapshots[0].Breakdown.Global == nil {
				t.Fatalf("snapshots = %+v, want one with a global entry", snapshots)
			}
			row := snapshots[0]
			if got := row.Breakdown.Global.AvailableMargin; got != tc.want {
				t.Fatalf("global available margin = %v, want %v", got, tc.want)
			}
			row.IsHistorical = false // the production schema does not keep the flag
			if isLiveMeasurement(row) {
				t.Fatal("the rebuilt day passes for a live one")
			}
		})
	}
}
