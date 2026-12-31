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
