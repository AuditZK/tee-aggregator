package service

import (
	"math"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

func markedLiveRow(ts time.Time, equity, deposits float64) *repository.Snapshot {
	return &repository.Snapshot{
		UserUID: dbUser, Exchange: "mt5", Label: "main", Timestamp: ts,
		TotalEquity: equity, RealizedBalance: equity, Deposits: deposits,
		Breakdown: &repository.MarketBreakdown{
			Global: &repository.MarketMetrics{Equity: equity},
			CFD:    &repository.MarketMetrics{Equity: equity},
		},
	}
}

// markedRebuiltRow is a rebuilt day as the production schema gives it back:
// no flag, and a breakdown that holds the account total alone.
func markedRebuiltRow(ts time.Time, equity, deposits, withdrawals float64) *repository.Snapshot {
	return &repository.Snapshot{
		UserUID: dbUser, Exchange: "mt5", Label: "main", Timestamp: ts,
		TotalEquity: equity, RealizedBalance: equity, Deposits: deposits, Withdrawals: withdrawals,
		Breakdown: &repository.MarketBreakdown{Global: &repository.MarketMetrics{Equity: equity}},
	}
}

func TestCutMarkedAtFirstLiveDay(t *testing.T) {
	firstLive := utcDay(2026, 9, 10)
	rebuilt := []*repository.Snapshot{
		markedRebuiltRow(utcDay(2026, 9, 8), 4000, 4000, 0),
		markedRebuiltRow(utcDay(2026, 9, 9), 4100, 0, 0),
		markedRebuiltRow(firstLive, 5100, 1000, 0),
		markedRebuiltRow(utcDay(2026, 9, 11), 5200, 0, 0),
		markedRebuiltRow(utcDay(2026, 9, 12), 5300, 0, 50),
		markedRebuiltRow(utcDay(2026, 9, 13), 5400, 0, 0),
	}
	stored := []*repository.Snapshot{
		// An earlier reconstruction of the same days is not a measurement.
		markedRebuiltRow(utcDay(2026, 9, 9), 4090, 0, 0),
		// Measured mid-day at connect, stamped with the whole equity.
		markedLiveRow(firstLive.Add(14*time.Hour), 5400, 5400),
		markedLiveRow(utcDay(2026, 9, 11), 5200, 0),
		markedLiveRow(utcDay(2026, 9, 12), 5310, 0),
	}

	rebuilt[3].Breakdown.Global.AvailableMargin = 4700
	stored[2].Breakdown.Global.AvailableMargin = 4710

	c := cutMarkedAtFirstLiveDay(rebuilt, stored)
	if !c.firstLive.Equal(firstLive) || len(c.kept) != 2 || c.dropped != 4 {
		t.Fatalf("first live %s, kept %d, dropped %d", c.firstLive, len(c.kept), c.dropped)
	}
	if len(c.overlap) != 3 || c.agree != 2 || c.rejected() {
		t.Fatalf("overlap %d, agree %d, rejected %v", len(c.overlap), c.agree, c.rejected())
	}
	if want := 300.0 / 5400; math.Abs(c.maxGap-want) > 1e-12 {
		t.Errorf("max gap %v, want %v", c.maxGap, want)
	}
	if o := c.overlap[2]; !o.Day.Equal(utcDay(2026, 9, 12)) || o.RebuiltEquity != 5300 || o.LiveEquity != 5310 || o.RebuiltWithdrawals != 50 {
		t.Errorf("third pair: %+v", o)
	}
	if o := c.overlap[1]; o.RebuiltFreeMargin == nil || *o.RebuiltFreeMargin != 4700 || o.LiveFreeMargin == nil || *o.LiveFreeMargin != 4710 {
		t.Errorf("free margin of the second pair: %v rebuilt, %v live, want 4700 and 4710", o.RebuiltFreeMargin, o.LiveFreeMargin)
	}
	for _, i := range []int{0, 2} {
		if o := c.overlap[i]; o.RebuiltFreeMargin != nil || o.LiveFreeMargin != nil {
			t.Errorf("pair %d states a free margin no row gives: %+v", i, o)
		}
	}
	h := c.handover
	if h == nil || h.Deposits != 1000 || h.TotalEquity != 5400 || h.Breakdown.CFD == nil {
		t.Fatalf("handover = %+v, want the live row holding the flows of the rebuilt day", h)
	}
	if stored[1].Deposits != 5400 {
		t.Error("the stored row itself was changed")
	}

	t.Run("no live day", func(t *testing.T) {
		c := cutMarkedAtFirstLiveDay(rebuilt, stored[:1])
		if !c.firstLive.IsZero() || len(c.kept) != len(rebuilt) || c.handover != nil {
			t.Errorf("cut = %+v, want every rebuilt day kept", c)
		}
	})
	t.Run("first live row without a stamp", func(t *testing.T) {
		unstamped := []*repository.Snapshot{markedLiveRow(firstLive, 5100, 0), stored[2]}
		if c := cutMarkedAtFirstLiveDay(rebuilt, unstamped); c.handover != nil {
			t.Errorf("handover = %+v, want none", c.handover)
		}
	})
	t.Run("no rebuilt day before the first live one", func(t *testing.T) {
		if c := cutMarkedAtFirstLiveDay(rebuilt[2:], stored); c.handover != nil || len(c.kept) != 0 {
			t.Errorf("cut = %+v, want the stamp left as the inception", c)
		}
	})
	t.Run("another account", func(t *testing.T) {
		other := []*repository.Snapshot{
			markedLiveRow(firstLive, 9000, 9000),
			markedLiveRow(utcDay(2026, 9, 11), 9100, 0),
			markedLiveRow(utcDay(2026, 9, 12), 5300, 0),
		}
		if c := cutMarkedAtFirstLiveDay(rebuilt, other); !c.rejected() {
			t.Errorf("agree %d of %d, want a rejection", c.agree, len(c.overlap))
		}
	})
}
