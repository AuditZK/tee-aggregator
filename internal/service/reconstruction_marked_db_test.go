package service

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// markedConnector answers a day-by-day history marked on past prices, and
// what it has to say about the run.
type markedConnector struct {
	*statementConnector
	days []*connector.HistoricalSnapshot
}

func (c *markedConnector) Exchange() string { return "mt5" }
func (c *markedConnector) GetHistoricalSnapshots(context.Context, time.Time) ([]*connector.HistoricalSnapshot, error) {
	return c.days, nil
}
func (c *markedConnector) HistoryDiagnostics() any { return map[string]any{"accepted": true} }

func (h *dbHarness) markedRows(t *testing.T) map[time.Time]*repository.Snapshot {
	t.Helper()
	rows, err := h.snaps.GetByUserAndDateRange(h.ctx, dbUser, utcDay(2026, 1, 1), time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	out := map[time.Time]*repository.Snapshot{}
	for _, r := range rows {
		if r.Exchange == "mt5" && r.Label == "main" {
			out[r.Timestamp.UTC()] = r
		}
	}
	return out
}

// An MT5 connection holds live days since Sep 10, the first stamped with the
// whole equity as the inception deposit. The reconstruction reads the account
// from Sep 1 and states every day up to Sep 20. It must write the days before
// Sep 10, leave every live day as measured, and move the inception from the
// connect-time stamp to the day the account was really funded.
func TestDBMarkedReconstructionStopsAtTheFirstLiveDay(t *testing.T) {
	firstRebuilt := utcDay(2026, 9, 1)
	firstLive := utcDay(2026, 9, 10)
	lastLive := utcDay(2026, 9, 20)
	liveEquity := func(d time.Time) float64 { return 5100 + 10*d.Sub(firstLive).Hours()/24 }

	setup := func(t *testing.T, shift float64) (*dbHarness, map[time.Time]*repository.Snapshot) {
		h := newDBHarness(t)
		h.seedConnection(t, "mt5", "main", dbKey, dbSecret)
		var seed []*repository.Snapshot
		// The connect-time row is measured mid-day, off the midnight mark.
		seed = append(seed, markedLiveRow(firstLive, 5120, 5120))
		eachDay(firstLive.AddDate(0, 0, 1), lastLive, func(d time.Time) {
			seed = append(seed, markedLiveRow(d, liveEquity(d), 0))
		})
		if err := h.snaps.UpsertBatch(h.ctx, seed); err != nil {
			t.Fatalf("seed: %v", err)
		}

		var days []*connector.HistoricalSnapshot
		eachDay(firstRebuilt, lastLive, func(d time.Time) {
			day := &connector.HistoricalSnapshot{Date: d, MeasuredOn: d.Add(-24 * time.Hour), Currency: "USD", TotalEquity: 4100, RealizedBalance: 4100}
			switch {
			case d.Equal(firstRebuilt):
				day.TotalEquity, day.RealizedBalance, day.Deposits = 4000, 4000, 4000
			case d.Equal(firstLive):
				day.TotalEquity, day.RealizedBalance, day.Deposits = 5100*shift, 5100*shift, 1000
			case d.After(firstLive):
				day.TotalEquity, day.RealizedBalance = liveEquity(d)*shift, liveEquity(d)*shift
			}
			days = append(days, day)
		})
		h.plant(dbKey, dbSecret, &markedConnector{statementConnector: &statementConnector{}, days: days})
		return h, h.markedRows(t)
	}

	t.Run("dry run", func(t *testing.T) {
		h, before := setup(t, 1)
		out, cut, diagnostics := h.sync.DryRunReconstruct(h.ctx, dbUser, "mt5", "main", time.Time{}, time.Time{}, time.Time{})
		if len(out) != 10 || cut == nil || diagnostics == nil {
			t.Fatalf("%d days, cut %v, diagnostics %v: want the 9 rebuilt days, the first live row and both reports", len(out), cut, diagnostics)
		}
		if !cut.FirstLiveDay.Equal(firstLive) || cut.DaysKept != 9 || len(cut.Overlap) != 11 || !cut.InceptionHandedOver {
			t.Errorf("cut = %+v", cut)
		}
		if o := cut.Overlap[0]; o.RebuiltEquity != 5100 || o.LiveEquity != 5120 || o.RebuiltDeposits != 1000 || o.LiveDeposits != 5120 {
			t.Errorf("first pair: %+v", o)
		}
		if after := h.markedRows(t); !reflect.DeepEqual(before, after) {
			t.Error("the dry run wrote")
		}
	})

	t.Run("written", func(t *testing.T) {
		h, before := setup(t, 1)
		h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "mt5", "main", time.Time{})
		after := h.markedRows(t)
		if len(after) != 20 {
			t.Fatalf("%d rows, want 9 rebuilt and 11 live", len(after))
		}
		eachDay(firstRebuilt, firstLive.AddDate(0, 0, -1), func(d time.Time) {
			r := after[d]
			if r == nil || isLiveMeasurement(r) {
				t.Fatalf("%s: %+v, want a rebuilt day", d.Format(time.DateOnly), r)
			}
		})
		if r := after[firstRebuilt]; r.Deposits != 4000 || r.TotalEquity != 4000 {
			t.Errorf("inception day: equity %v deposits %v", r.TotalEquity, r.Deposits)
		}
		first := after[firstLive]
		if first.TotalEquity != 5120 || first.RealizedBalance != 5120 || first.Deposits != 1000 || !isLiveMeasurement(first) {
			t.Errorf("first live day: %+v, want the measured equity and the flows of the day before", first)
		}
		eachDay(firstLive.AddDate(0, 0, 1), lastLive, func(d time.Time) {
			if !reflect.DeepEqual(before[d], after[d]) {
				t.Errorf("live day %s changed:\n%+v\n%+v", d.Format(time.DateOnly), before[d], after[d])
			}
		})

		h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "mt5", "main", time.Time{})
		if again := h.markedRows(t); len(again) != 20 || again[firstLive].Deposits != 1000 || again[firstRebuilt].Deposits != 4000 {
			t.Errorf("a second run moved the inception: %d rows", len(again))
		}
	})

	t.Run("another account", func(t *testing.T) {
		h, before := setup(t, 1.3)
		h.sync.ReconstructHistoryAdmin(h.ctx, dbUser, "mt5", "main", time.Time{})
		if after := h.markedRows(t); !reflect.DeepEqual(before, after) {
			t.Errorf("a reconstruction the live days contradict was written: %d rows", len(after))
		}
	})

	t.Run("window", func(t *testing.T) {
		h, before := setup(t, 1)
		h.sync.ReconstructHistoryRange(h.ctx, dbUser, "mt5", "main", utcDay(2026, 9, 3), utcDay(2026, 9, 14), false, time.Time{})
		after := h.markedRows(t)
		if len(after) != 18 || after[utcDay(2026, 9, 2)] != nil || after[utcDay(2026, 9, 3)] == nil {
			t.Fatalf("%d rows, want the 7 days of the window before the first live one", len(after))
		}
		eachDay(firstLive, lastLive, func(d time.Time) {
			if !reflect.DeepEqual(before[d], after[d]) {
				t.Errorf("live day %s changed by a bounded repair", d.Format(time.DateOnly))
			}
		})
	})
}
