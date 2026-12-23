package service

import (
	"math"
	"testing"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
)

// The funding of an account held in euros is signed in dollars in a dollar
// report, on a live day as on a rebuilt one, like the equity beside it.
func TestDBReportSignsFundingInDollars(t *testing.T) {
	h := newDBHarness(t)
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatal(err)
	}
	today := startOfTodayUTC()
	for i, live := range []bool{false, false, true} {
		charged := repository.MarketMetrics{Equity: 1250, AvailableMargin: 1250, FundingFees: 10}
		global := charged
		global.NativeCurrency, global.FXRateToUSD = "EUR", 1.25
		b := &repository.MarketBreakdown{Global: &global}
		if live {
			b.CFD = &charged
		}
		if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
			UserUID: dbUser, Exchange: "ig", Label: "main", Timestamp: today.AddDate(0, 0, i-3),
			TotalEquity: 1250, RealizedBalance: 1250, Breakdown: b,
		}); err != nil {
			t.Fatal(err)
		}
	}

	svc := NewReportService(NewMetricsService(h.snaps), h.snaps, signing.MustNewReportSignerGenerate())
	report, err := svc.GenerateReport(h.ctx, &GenerateReportRequest{UserUID: dbUser, StartDate: today.AddDate(0, 0, -10), EndDate: today})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.DailyReturns) != 2 {
		t.Fatalf("%d signed days, want 2", len(report.DailyReturns))
	}
	for _, d := range report.DailyReturns {
		if d.FundingFees == nil || math.Abs(*d.FundingFees-12.5) > 1e-9 {
			t.Errorf("%s: funding %v, want 12.5 dollars", d.Date, d.FundingFees)
		}
	}
}
