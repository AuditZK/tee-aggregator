package service

import (
	"math"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

func twrDay(d string, equity, deposits, withdrawals float64) *repository.Snapshot {
	t, _ := time.Parse("2006-01-02", d)
	return &repository.Snapshot{Timestamp: t, Exchange: "bybit", Label: "acct", TotalEquity: equity, Deposits: deposits, Withdrawals: withdrawals}
}

func twrByDate(t *testing.T, snaps []*repository.Snapshot) map[string]dailyReturn {
	t.Helper()
	out := map[string]dailyReturn{}
	for _, r := range convertSnapshotsToDailyReturns(snaps) {
		out[r.date] = r
	}
	return out
}

func near(a, b, tol float64) bool { return math.Abs(a-b) <= tol }

// A stablecoin-dust balance projected back before the first funding, then
// the real deposit: the funding day is a baseline reset, not a +10^8 % day,
// and the following ordinary day is scored on the funded base.
func TestTWR_DustBaseThenFundingIsNotScored(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2031-03-11", 0.00004213, 0, 0),
		twrDay("2031-03-12", 0.00004214, 0, 0),
		twrDay("2031-03-13", 5042.5, 5000, 0), // +42.50 of PnL on the funding day
		twrDay("2031-03-14", 5051.25, 0, 0),
	}
	r := twrByDate(t, snaps)
	if r["2031-03-13"].netReturn != 0 {
		t.Fatalf("funding day on a dust base must score 0, got %v", r["2031-03-13"].netReturn)
	}
	want := (5051.25 - 5042.5) / 5042.5
	if !near(r["2031-03-14"].netReturn, want, 1e-12) {
		t.Fatalf("day after funding: got %v want %v", r["2031-03-14"].netReturn, want)
	}
	if !near(r["2031-03-14"].cumulativeReturn, want, 1e-12) {
		t.Fatalf("cumulative must not carry the funding day: got %v want %v", r["2031-03-14"].cumulativeReturn, want)
	}
}

// Days with no cash flow and a material base are unchanged by the guards.
func TestTWR_OrdinaryDayUnchanged(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2026-01-01", 100, 0, 0),
		twrDay("2026-01-02", 110, 0, 0),
		twrDay("2026-01-03", 99, 0, 0),
	}
	r := twrByDate(t, snaps)
	if !near(r["2026-01-02"].netReturn, 0.10, 1e-12) || !near(r["2026-01-03"].netReturn, -0.10, 1e-12) {
		t.Fatalf("ordinary days: got %v and %v", r["2026-01-02"].netReturn, r["2026-01-03"].netReturn)
	}
	if !near(r["2026-01-03"].cumulativeReturn, -0.01, 1e-12) {
		t.Fatalf("cumulative: got %v want -0.01", r["2026-01-03"].cumulativeReturn)
	}
}

// Modified Dietz: a same-day deposit is at risk that day and belongs in the
// base. Deposit 67 onto 201 and close at 100 is -168/268 = -62.7%, not
// -168/201 = -83.6%; the open-only base can even print losses below -100%.
func TestTWR_DepositIsInTheBase(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2026-01-01", 201, 0, 0),
		twrDay("2026-01-02", 100, 67, 0),
	}
	r := twrByDate(t, snaps)
	if !near(r["2026-01-02"].netReturn, -168.0/268.0, 1e-12) {
		t.Fatalf("loss with same-day deposit: got %v want %v", r["2026-01-02"].netReturn, -168.0/268.0)
	}
	// And a normal deposit day: 1000 open, +500 deposit, close 1530 → +30 on 1500.
	snaps = []*repository.Snapshot{
		twrDay("2026-01-01", 1000, 0, 0),
		twrDay("2026-01-02", 1530, 500, 0),
	}
	r = twrByDate(t, snaps)
	if !near(r["2026-01-02"].netReturn, 30.0/1500.0, 1e-12) {
		t.Fatalf("deposit day: got %v want %v", r["2026-01-02"].netReturn, 30.0/1500.0)
	}
}

// Gross flows dwarfing the base cannot be timed at daily granularity: not scored.
func TestTWR_FlowDominatedDayIsNotScored(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2026-01-01", 2.5, 0, 0),
		twrDay("2026-01-02", 60, 62.9, 0),
	}
	r := twrByDate(t, snaps)
	if r["2026-01-02"].netReturn != 0 {
		t.Fatalf("flow-dominated day must score 0, got %v", r["2026-01-02"].netReturn)
	}
}

// A net inflow that accounts for the whole close is an account (re)start.
func TestTWR_InflowCoveringTheCloseIsAReset(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2026-01-01", 100, 0, 0),
		twrDay("2026-01-02", 0, 0, 100), // withdraw everything
		twrDay("2026-01-03", 5000, 5000, 0), // refund: whole close is the deposit
		twrDay("2026-01-04", 5100, 0, 0),
	}
	r := twrByDate(t, snaps)
	if day, ok := r["2026-01-03"]; !ok || day.netReturn != 0 {
		t.Fatalf("refund day must be a 0%% row, got %+v (present %v)", day, ok)
	}
	if !near(r["2026-01-04"].netReturn, 0.02, 1e-12) {
		t.Fatalf("day after refund: got %v want 0.02", r["2026-01-04"].netReturn)
	}
}

// Withdrawals are removed from the numerator but do not enter the base.
func TestTWR_WithdrawalDay(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2026-01-01", 46474.46, 0, 0),
		twrDay("2026-01-02", 26474.46, 0, 20000),
	}
	r := twrByDate(t, snaps)
	if !near(r["2026-01-02"].netReturn, 0, 1e-12) {
		t.Fatalf("pure withdrawal day: got %v want 0", r["2026-01-02"].netReturn)
	}
}

// An IBKR close already excludes the day's withdrawal, so the money was not at
// risk that day: the day is scored on the base left after it, as
// PortfolioAnalyst does. 1000 withdrawn from 3000, the remaining 2000 gains 1%.
func TestTWR_IBKRWithdrawalLeavesTheDaysBase(t *testing.T) {
	day := func(d string, equity, withdrawals float64) *repository.Snapshot {
		s := twrDay(d, equity, 0, withdrawals)
		s.Exchange = "ibkr"
		return s
	}
	r := twrByDate(t, []*repository.Snapshot{day("2026-01-01", 3000, 0), day("2026-01-02", 2020, 1000)})
	if !near(r["2026-01-02"].netReturn, 0.01, 1e-12) {
		t.Fatalf("IBKR withdrawal day: got %v want 0.01", r["2026-01-02"].netReturn)
	}

	r = twrByDate(t, []*repository.Snapshot{twrDay("2026-01-01", 3000, 0, 0), twrDay("2026-01-02", 2020, 0, 1000)})
	if !near(r["2026-01-02"].netReturn, 20.0/3000, 1e-12) {
		t.Fatalf("other venues keep the withdrawal in the base: got %v want %v", r["2026-01-02"].netReturn, 20.0/3000)
	}
}

// Withdrawing the whole IBKR account leaves no base to score the day on.
func TestTWR_IBKRFullWithdrawalIsNotScored(t *testing.T) {
	day := func(d string, equity, withdrawals float64) *repository.Snapshot {
		s := twrDay(d, equity, 0, withdrawals)
		s.Exchange = "ibkr"
		return s
	}
	r := twrByDate(t, []*repository.Snapshot{day("2026-01-01", 3000, 0), day("2026-01-02", 0.4, 3000)})
	if r["2026-01-02"].netReturn != 0 {
		t.Fatalf("full withdrawal must score 0, got %v", r["2026-01-02"].netReturn)
	}
}

// An account refilled while it loses: the day's net inflow covers what is left
// at the close, yet capital was at risk the day before. Scored 0%, the loss
// vanished and only the rebounds on what remained were compounded.
func TestTWR_LossOnARefilledDayIsScored(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2031-03-10", 1000, 0, 0),
		twrDay("2031-03-11", 450, 500, 0), // 1000 + 500 in, 450 left
		twrDay("2031-03-12", 495, 0, 0),
	}
	r := twrByDate(t, snaps)
	if want := (450.0 - 500 - 1000) / 1500; !near(r["2031-03-11"].netReturn, want, 1e-12) {
		t.Fatalf("refilled losing day: got %v want %v", r["2031-03-11"].netReturn, want)
	}
	if !near(r["2031-03-12"].cumulativeReturn, (1-0.7)*1.1-1, 1e-12) {
		t.Fatalf("cumulative: got %v, want the loss carried into the rebound", r["2031-03-12"].cumulativeReturn)
	}
}

// Everything lost, deposit included, and a withdrawal the same day: the day is
// the loss over what was at risk, never below -100%.
func TestTWR_WipeOutOnARefilledDay(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2031-03-10", 1000, 0, 0),
		twrDay("2031-03-11", 0, 300, 0),
	}
	if r := twrByDate(t, snaps); !near(r["2031-03-11"].netReturn, -1, 1e-12) {
		t.Fatalf("wipe-out: got %v want -1", r["2031-03-11"].netReturn)
	}
	withWithdrawal := []*repository.Snapshot{
		twrDay("2031-03-10", 1000, 0, 0),
		twrDay("2031-03-11", 10, 300, 40),
	}
	if r := twrByDate(t, withWithdrawal); !near(r["2031-03-11"].netReturn, (10.0+40-300-1000)/1300, 1e-12) {
		t.Fatalf("with a withdrawal: got %v", r["2031-03-11"].netReturn)
	}
}

// A deposit worth the close that leaves the equity where it was never reached
// the equity read here. The day is not scored, and the days around it are.
func TestTWR_DepositThatLeavesTheEquityUnmovedIsNotScored(t *testing.T) {
	snaps := []*repository.Snapshot{
		twrDay("2031-04-01", 1000, 0, 0),
		twrDay("2031-04-02", 1010, 2800, 0),
		twrDay("2031-04-03", 1111, 0, 0),
	}
	r := twrByDate(t, snaps)
	if r["2031-04-02"].netReturn != 0 {
		t.Fatalf("unmoved equity under a deposit: got %v want 0", r["2031-04-02"].netReturn)
	}
	if !near(r["2031-04-03"].netReturn, 0.1, 1e-12) {
		t.Fatalf("day after: got %v want 0.1", r["2031-04-03"].netReturn)
	}
}

// The equity moved, or money also left: the day is a refilled loss and stays
// scored.
func TestTWR_UnmovedEquityRuleLeavesRefilledLossesScored(t *testing.T) {
	moved := twrByDate(t, []*repository.Snapshot{
		twrDay("2031-04-01", 1000, 0, 0),
		twrDay("2031-04-02", 700, 2800, 0),
	})
	if want := (700.0 - 2800 - 1000) / 3800; !near(moved["2031-04-02"].netReturn, want, 1e-12) {
		t.Fatalf("equity moved: got %v want %v", moved["2031-04-02"].netReturn, want)
	}
	paidOut := twrByDate(t, []*repository.Snapshot{
		twrDay("2031-04-01", 1000, 0, 0),
		twrDay("2031-04-02", 1000, 2800, 300),
	})
	if want := (1000.0 - 2500 - 1000) / 3800; !near(paidOut["2031-04-02"].netReturn, want, 1e-12) {
		t.Fatalf("withdrawal the same day: got %v want %v", paidOut["2031-04-02"].netReturn, want)
	}
}

func igTWRDay(d string, equity, deposits, withdrawals float64) *repository.Snapshot {
	s := twrDay(d, equity, deposits, withdrawals)
	s.Exchange = "ig"
	return s
}

// On a venue whose flows are read off its ledger and reconciled with the
// balance, a deposit that leaves the equity where it was went into a loss: the
// refilled day is scored.
func TestTWR_LedgerVenueRefillToThePreviousLevelIsALoss(t *testing.T) {
	r := twrByDate(t, []*repository.Snapshot{
		igTWRDay("2031-05-01", 1000, 0, 0),
		igTWRDay("2031-05-02", 1000, 1000, 0),
	})
	if want := (1000.0 - 1000 - 1000) / 2000; !near(r["2031-05-02"].netReturn, want, 1e-12) {
		t.Fatalf("refilled day on a ledger venue: got %v want %v", r["2031-05-02"].netReturn, want)
	}
}

// Nothing left and nothing withdrawn is a total loss, even when the refill
// dwarfs the base before or the base before was dust.
func TestTWR_TotalLossIsMinusOneWhateverTheRefill(t *testing.T) {
	big := twrByDate(t, []*repository.Snapshot{
		igTWRDay("2031-05-01", 100, 0, 0),
		igTWRDay("2031-05-02", 0, 2000, 0),
	})
	if got := big["2031-05-02"].netReturn; got != -1 {
		t.Fatalf("refill twenty times the base, all lost: got %v want -1", got)
	}
	dust := twrByDate(t, []*repository.Snapshot{
		igTWRDay("2031-05-01", 1000, 0, 0),
		igTWRDay("2031-05-02", 1e-15, 0, 1000),
		igTWRDay("2031-05-03", 0, 500, 0),
	})
	if got := dust["2031-05-02"].netReturn; !near(got, 0, 1e-12) {
		t.Fatalf("everything withdrawn is not a loss: got %v", got)
	}
	if got := dust["2031-05-03"].netReturn; got != -1 {
		t.Fatalf("deposit onto an emptied account, all lost: got %v want -1", got)
	}
}
