package service

import (
	"math"
	"testing"

	"github.com/trackrecord/enclave/internal/repository"
)

// An account wiped to -100% and refilled the next month: every monthly figure
// stays finite, so the report can still be signed.
func TestMonthlyReturnsStayFiniteAfterAWipe(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2031-01-30", 1000, 0, 0),
		twrDay("2031-01-31", 0, 300, 0),
		twrDay("2031-02-01", 500, 500, 0),
		twrDay("2031-02-02", 550, 0, 0),
	}
	daily := convertSnapshotsToDailyReturns(snaps)
	if last := daily[len(daily)-1]; last.cumulativeReturn != -1 {
		t.Fatalf("setup: want the wipe pinned at -1, got %v", last.cumulativeReturn)
	}
	monthly := aggregateToMonthlyReturns(daily, snaps)
	if len(monthly) != 2 {
		t.Fatalf("want 2 months, got %d", len(monthly))
	}
	for _, m := range monthly {
		if math.IsNaN(m.netReturn) || math.IsInf(m.netReturn, 0) {
			t.Fatalf("%s: non-finite monthly return %v", m.date, m.netReturn)
		}
	}
	if monthly[0].netReturn != -1 {
		t.Fatalf("january: got %v want -1", monthly[0].netReturn)
	}
}
