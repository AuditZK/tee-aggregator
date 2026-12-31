package service

import (
	"context"
	"testing"

	"github.com/trackrecord/enclave/internal/connector"
)

type panickingConnector struct{ scriptedConnector }

func (*panickingConnector) GetBalance(context.Context) (*connector.Balance, error) {
	panic("api_secret=synthetic")
}

func TestDBConnectorPanicFailsThatConnectionOnly(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "broken", "key-broken", "secret-broken")
	h.seedConnection(t, "okx", "sound", "key-sound", "secret-sound")
	h.plant("key-broken", "secret-broken", &panickingConnector{scriptedConnector{exchange: "bybit"}})
	h.plant("key-sound", "secret-sound", &scriptedConnector{exchange: "okx", balances: []connector.Balance{{Equity: 1000, Available: 1000}}})

	results, err := h.sync.SyncUserScheduledDueAtomic(h.ctx, dbUser, startOfTodayUTC())
	if err != nil || len(results) != 2 {
		t.Fatalf("pass: %d results, %v", len(results), err)
	}
	for _, r := range results {
		if want := r.Label == "sound"; r.Success != want {
			t.Errorf("%s: success=%v error=%q", r.Label, r.Success, r.Error)
		}
	}
	if st := h.status(t, "bybit", "broken"); st.Status != "error" {
		t.Errorf("broken connection status %q, want error", st.Status)
	}
}

type panickingStatements struct{ *statementConnector }

func (panickingStatements) GetBalance(context.Context) (*connector.Balance, error) {
	panic("synthetic")
}

type panickingPeriodic struct{ *periodicStatementConnector }

func (panickingPeriodic) GetBalance(context.Context) (*connector.Balance, error) {
	panic("synthetic")
}

// The reconstruction runs before the live read. Days it wrote still have to
// reach analytics, and a backfill it found due still has to start.
func TestDBConnectorPanicKeepsWhatTheReconstructionDid(t *testing.T) {
	asOf := lastExpectedStatementDate(startOfTodayUTC())
	for _, tc := range []struct {
		name     string
		acct     connector.Connector
		backfill bool
	}{
		{"days written", panickingStatements{newStatementAccount(asOf)}, false},
		{"backfill due", panickingPeriodic{newPeriodicAccount(asOf.AddDate(0, 0, -60), asOf)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
			h.sync.SetFXSource(stubFX{})
			h.plant(dbKey, dbSecret, tc.acct)

			res := h.sync.buildConnectionSnapshot(h.ctx, h.connection(t, "ibkr", "main"))
			if res.Error == "" || res.snapshot != nil {
				t.Fatalf("got %+v, want a failed result without a snapshot", res)
			}
			if res.backfillDue != tc.backfill {
				t.Errorf("backfillDue=%v, want %v", res.backfillDue, tc.backfill)
			}
			if wrote := h.hasDay("ibkr", "main", asOf); wrote == tc.backfill || res.historyWritten != wrote {
				t.Errorf("historyWritten=%v with the statement day stored=%v", res.historyWritten, wrote)
			}
		})
	}
}
