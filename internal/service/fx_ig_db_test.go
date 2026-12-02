package service

import (
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// sgdRates gives the closes of the last three days a moving rate, so a
// conversion at the wrong day's rate shows.
func sgdRates(today time.Time) stubFX {
	return stubFX{"SGD": {
		dayKey(today.AddDate(0, 0, -1)): 0.77,
		dayKey(today.AddDate(0, 0, -2)): 0.775,
		dayKey(today.AddDate(0, 0, -3)): 0.78,
	}}
}

func (h *dbHarness) storeIGDay(t *testing.T, label string, day time.Time, equity, deposits float64) {
	t.Helper()
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "ig", Label: label, Timestamp: day,
		TotalEquity: equity, RealizedBalance: equity, Deposits: deposits,
		Breakdown: &repository.MarketBreakdown{Global: &repository.MarketMetrics{Equity: equity, AvailableMargin: equity}},
	}); err != nil {
		t.Fatalf("store day: %v", err)
	}
}

func (h *dbHarness) igDays(t *testing.T, label string) map[string]*repository.Snapshot {
	t.Helper()
	rows, err := h.snaps.GetByUserAndDateRange(h.ctx, dbUser, time.Unix(0, 0).UTC(), time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		t.Fatalf("read days: %v", err)
	}
	out := map[string]*repository.Snapshot{}
	for _, r := range rows {
		if r.Exchange == "ig" && r.Label == label {
			out[dayKey(r.Timestamp)] = r
		}
	}
	return out
}

// An SGD account whose balance did not move: the stored days are converted
// each at its own day's rate, and the rate's move between two days is not
// read as a deposit or a withdrawal.
func TestDBIGSGDAccountIsConvertedWithoutAFlowFromTheRate(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "sgd", dbKey, dbSecret)
	today := startOfTodayUTC()
	h.sync.SetFXSource(sgdRates(today))
	h.storeIGDay(t, "sgd", today.AddDate(0, 0, -2), 1000, 1000)
	h.storeIGDay(t, "sgd", today.AddDate(0, 0, -1), 1000, 0)
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange: "ig",
		balances: []connector.Balance{{Equity: 1000, Available: 1000, Currency: "SGD"}},
	})

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "sgd"); res.Error != "" || res.Skipped {
		t.Fatalf("sync: error=%q skipped=%v (%s)", res.Error, res.Skipped, res.SkipReason)
	}
	days := h.igDays(t, "sgd")
	for i, want := range map[int]float64{0: 0.77, 1: 0.775, 2: 0.78} {
		r := days[dayKey(today.AddDate(0, 0, -i))]
		if r == nil {
			t.Fatalf("day -%d missing", i)
		}
		if !approx(r.TotalEquity, 1000*want) {
			t.Errorf("day -%d equity = %v, want %v", i, r.TotalEquity, 1000*want)
		}
		if g := r.Breakdown.Global; g == nil || g.NativeCurrency != "SGD" || !approx(g.FXRateToUSD, want) {
			t.Errorf("day -%d stamp = %+v", i, g)
		}
	}
	if d := days[dayKey(today.AddDate(0, 0, -2))]; !approx(d.Deposits, 780) {
		t.Errorf("stored inception deposit = %v, want 780", d.Deposits)
	}
	if r := days[dayKey(today)]; r.Deposits != 0 || r.Withdrawals != 0 {
		t.Fatalf("today's flows = +%v / -%v, want none: the rate moved, the balance did not", r.Deposits, r.Withdrawals)
	}
}

// A withdrawal on an SGD account is booked at the day's rate.
func TestDBIGSGDWithdrawalIsBookedInUSD(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "sgd", dbKey, dbSecret)
	today := startOfTodayUTC()
	h.sync.SetFXSource(sgdRates(today))
	h.storeIGDay(t, "sgd", today.AddDate(0, 0, -2), 1000, 1000)
	h.storeIGDay(t, "sgd", today.AddDate(0, 0, -1), 1000, 0)
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange:  "ig",
		balances:  []connector.Balance{{Equity: 800, Available: 800, Currency: "SGD"}},
		cashflows: []*connector.Cashflow{{Amount: -200, Currency: "SD", Timestamp: today.Add(-12 * time.Hour)}},
	})

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "sgd"); res.Error != "" || res.Skipped {
		t.Fatalf("sync: error=%q skipped=%v (%s)", res.Error, res.Skipped, res.SkipReason)
	}
	r := h.igDays(t, "sgd")[dayKey(today)]
	if !approx(r.TotalEquity, 800*0.77) || r.Deposits != 0 || !approx(r.Withdrawals, 200*0.77) {
		t.Fatalf("today = equity %v, +%v / -%v; want %v, 0, %v", r.TotalEquity, r.Deposits, r.Withdrawals, 800*0.77, 200*0.77)
	}
}

// A USD account keeps its values and its flows; it only gains the USD stamp.
func TestDBIGUSDAccountKeepsItsValues(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "usd", dbKey, dbSecret)
	today := startOfTodayUTC()
	h.sync.SetFXSource(stubFX{})
	h.storeIGDay(t, "usd", today.AddDate(0, 0, -2), 1000, 1000)
	h.storeIGDay(t, "usd", today.AddDate(0, 0, -1), 1000, 0)
	h.plant(dbKey, dbSecret, &scriptedConnector{
		exchange:  "ig",
		balances:  []connector.Balance{{Equity: 900, Available: 900, Currency: "USD"}},
		cashflows: []*connector.Cashflow{{Amount: -100, Currency: "$", Timestamp: today.Add(-12 * time.Hour)}},
	})

	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "usd"); res.Error != "" || res.Skipped {
		t.Fatalf("sync: error=%q skipped=%v (%s)", res.Error, res.Skipped, res.SkipReason)
	}
	days := h.igDays(t, "usd")
	if r := days[dayKey(today.AddDate(0, 0, -1))]; r.TotalEquity != 1000 || (r.Breakdown.Global != nil && r.Breakdown.Global.NativeCurrency != "") {
		t.Fatalf("a stored USD day was touched: equity %v, global %+v", r.TotalEquity, r.Breakdown.Global)
	}
	r := days[dayKey(today)]
	if r.TotalEquity != 900 || r.Deposits != 0 || r.Withdrawals != 100 {
		t.Fatalf("today = equity %v, +%v / -%v; want 900, 0, 100", r.TotalEquity, r.Deposits, r.Withdrawals)
	}
	if g := r.Breakdown.Global; g == nil || g.NativeCurrency != "USD" || g.FXRateToUSD != 1 {
		t.Fatalf("today's stamp = %+v, want USD at 1", g)
	}
}
