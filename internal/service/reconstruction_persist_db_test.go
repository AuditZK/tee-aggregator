package service

import (
	"context"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

type fixedHistory []*connector.HistoricalSnapshot

func (f fixedHistory) GetHistoricalSnapshots(context.Context, time.Time) ([]*connector.HistoricalSnapshot, error) {
	return f, nil
}

// A reconstruction that writes nothing, here because it contradicts a day the
// live sync measured, is a failed reconstruction: the caller used to be told
// it succeeded.
func TestDBReconstructionThatWritesNothingFails(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "polymarket", "main", dbKey, dbSecret)
	connMeta, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "polymarket", "main")
	if err != nil {
		t.Fatalf("read connection: %v", err)
	}
	day := startOfTodayUTC().AddDate(0, 0, -3)
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "polymarket", Label: "main", Timestamp: day,
		TotalEquity: 5000, RealizedBalance: 5000,
		Breakdown: &repository.MarketBreakdown{Global: &repository.MarketMetrics{Equity: 5000}},
	}); err != nil {
		t.Fatalf("seed the live day: %v", err)
	}

	rebuilt := fixedHistory{{Date: day, TotalEquity: 1000, RealizedBalance: 1000}}
	if err := h.sync.syncFromHistoricalProvider(h.ctx, connMeta, rebuilt, time.Time{}, reconstructOpts{}); err == nil {
		t.Fatal("a reconstruction refused by a measured day reported success")
	}
	stored, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "polymarket", "main", day)
	if err != nil || stored.TotalEquity != 5000 {
		t.Fatalf("measured day rewritten (%v, err %v)", stored, err)
	}
}
