package service

import (
	"fmt"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
)

var propertyVenues = []string{"binance", "ig", "ibkr", "mt5"}

const propertyReturnTolerance = 1e-9

func propertyDay(i int) time.Time {
	return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i)
}

// Money moved in or out is never performance, whatever its size, the venue,
// the days a connection misses or the day it joins or leaves.
func TestPropertyFlowsAloneScoreNothing(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		days := rapid.IntRange(2, 40).Draw(t, "days")
		var snaps []*repository.Snapshot
		for c := range rapid.IntRange(1, 4).Draw(t, "connections") {
			venue := rapid.SampledFrom(propertyVenues).Draw(t, "venue")
			equity := rapid.Float64Range(0, 1e6).Draw(t, "equity")
			for d := rapid.IntRange(0, days-1).Draw(t, "joins"); d < days; d++ {
				if rapid.IntRange(0, 5).Draw(t, "missed") == 0 {
					continue
				}
				dep, wd := 0.0, 0.0
				if rapid.Bool().Draw(t, "deposits") {
					dep = rapid.Float64Range(0, 1e6).Draw(t, "deposit")
				}
				if rapid.Bool().Draw(t, "withdraws") {
					wd = rapid.Float64Range(0, 1).Draw(t, "withdrawnShare") * (equity + dep)
				}
				equity += dep - wd
				snaps = append(snaps, &repository.Snapshot{
					Timestamp: propertyDay(d), Exchange: venue, Label: fmt.Sprint(c),
					TotalEquity: equity, Deposits: dep, Withdrawals: wd,
				})
			}
		}
		for _, r := range convertSnapshotsToDailyReturns(snaps) {
			if math.Abs(r.netReturn) > propertyReturnTolerance {
				t.Fatalf("%s: a day of flows only returned %v", r.date, r.netReturn)
			}
		}
	})
}

// Every connection earns the same known return on the money it holds that
// day, so the report must find that return back through any flows.
func TestPropertyKnownReturnSurvivesFlows(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		type account struct {
			venue  string
			equity float64
		}
		var snaps []*repository.Snapshot
		accounts := make([]account, rapid.IntRange(1, 4).Draw(t, "connections"))
		for c := range accounts {
			accounts[c] = account{
				venue:  rapid.SampledFrom(propertyVenues).Draw(t, "venue"),
				equity: rapid.Float64Range(1e3, 1e6).Draw(t, "equity"),
			}
			snaps = append(snaps, &repository.Snapshot{
				Timestamp: propertyDay(0), Exchange: accounts[c].venue, Label: fmt.Sprint(c),
				TotalEquity: accounts[c].equity,
			})
		}

		want := 1.0
		var wantDaily []float64
		for d := 1; d <= rapid.IntRange(1, 30).Draw(t, "days"); d++ {
			// Flows stay under half the money held: larger ones fall under
			// the flow-dominated and unmoved-equity rules, scored 0 on purpose.
			r := rapid.Float64Range(-0.2, 0.2).Draw(t, "return")
			for c := range accounts {
				a := &accounts[c]
				dep := rapid.Float64Range(0, 0.5).Draw(t, "depositShare") * a.equity
				wd := rapid.Float64Range(0, 0.5).Draw(t, "withdrawalShare") * a.equity
				// IBKR takes a withdrawal out before the day is played.
				if a.venue == "ibkr" {
					a.equity = (a.equity + dep - wd) * (1 + r)
				} else {
					a.equity = (a.equity+dep)*(1+r) - wd
				}
				snaps = append(snaps, &repository.Snapshot{
					Timestamp: propertyDay(d), Exchange: a.venue, Label: fmt.Sprint(c),
					TotalEquity: a.equity, Deposits: dep, Withdrawals: wd,
				})
				// An account run down to nothing is covered by the dust rules.
				a.equity = max(a.equity, 0)
			}
			held := 0.0
			for _, a := range accounts {
				held += a.equity
			}
			if held < 100*minTWRBaseUSD {
				t.Skip("accounts emptied")
			}
			want *= 1 + r
			wantDaily = append(wantDaily, r)
		}

		got := convertSnapshotsToDailyReturns(snaps)
		if len(got) != len(wantDaily) {
			t.Fatalf("scored %d days, want %d", len(got), len(wantDaily))
		}
		for i, r := range wantDaily {
			if math.Abs(got[i].netReturn-r) > propertyReturnTolerance {
				t.Fatalf("%s: returned %v, want %v", got[i].date, got[i].netReturn, r)
			}
		}
		if last := got[len(got)-1].nav; math.Abs(last-want) > propertyReturnTolerance*want*float64(len(got)) {
			t.Fatalf("compounded to %v, want %v", last, want)
		}
	})
}

// The signature covers these figures: the same rows must give the same bits.
func TestPropertySameRowsGiveTheSameBits(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		connections := rapid.IntRange(3, 6).Draw(t, "connections")
		var snaps []*repository.Snapshot
		for d := range rapid.IntRange(2, 10).Draw(t, "days") {
			for c := range connections {
				snaps = append(snaps, &repository.Snapshot{
					Timestamp: propertyDay(d), Exchange: "binance", Label: fmt.Sprint(c),
					TotalEquity: rapid.Float64Range(10, 1e6).Draw(t, "equity"),
					Deposits:    rapid.Float64Range(0, 1e3).Draw(t, "deposit"),
					TotalVolume: rapid.Float64Range(0, 1e6).Draw(t, "volume"),
					TotalFees:   rapid.Float64Range(0, 1e3).Draw(t, "fees"),
				})
			}
		}
		signed := func() string {
			payload, err := signing.CanonicalPayload(&signing.SignedReport{
				DailyReturns: toSigningDailyReturns(convertSnapshotsToDailyReturns(snaps), snaps, nil),
			})
			if err != nil {
				t.Fatalf("canonical payload: %v", err)
			}
			metrics, err := NewMetricsService(nil).CalculateFromSnapshots(snaps, 0)
			if err != nil {
				t.Fatalf("metrics: %v", err)
			}
			return fmt.Sprintf("%s\n%+v", payload, *metrics)
		}
		first := signed()
		for range 20 {
			if again := signed(); again != first {
				t.Fatalf("the same rows gave two reports:\n%s\n%s", first, again)
			}
		}
	})
}

// The balance gives the true flow back whatever part of it the broker reports.
func TestPropertyInferredFlowIgnoresWhatTheBrokerReports(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		before := rapid.Float64Range(0, 1e6).Draw(t, "before")
		pnl := rapid.Float64Range(-1e5, 1e5).Draw(t, "pnl")
		charges := rapid.Float64Range(-1e3, 0).Draw(t, "charges")
		flow := rapid.Float64Range(-1e5, 1e5).Draw(t, "flow")
		reported := rapid.Float64Range(0, 1).Draw(t, "reportedShare") * flow

		threshold := reconThreshold(before)
		dep, wd := InferCapitalFlow(
			ReconInputs{SettledBalance: before},
			ReconInputs{SettledBalance: before + pnl + charges + flow, RealizedPnL: pnl, Charges: charges, ReportedFlow: reported},
			threshold,
		)
		if dep < 0 || wd < 0 || (dep > 0 && wd > 0) {
			t.Fatalf("deposit %v and withdrawal %v", dep, wd)
		}
		if diff := math.Abs(dep - wd - flow); diff > threshold+1e-6 {
			t.Fatalf("inferred %v, want %v", dep-wd, flow)
		}
	})
}
