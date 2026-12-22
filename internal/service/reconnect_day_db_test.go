package service

import (
	"context"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// igReconnect is a pinned IG connection and a function that retypes its
// credentials, with the hooks wired as cmd/enclave wires them.
func igReconnect(t *testing.T, equities ...float64) (*dbHarness, *scriptedConnector, func() *SyncResult) {
	t.Helper()
	h := newDBHarness(t)
	h.seedConnection(t, "ig", "main", dbKey, dbSecret)
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ig", "main", []string{"ACC01"}, false); err != nil {
		t.Fatalf("pin: %v", err)
	}
	live := &scriptedConnector{exchange: "ig"}
	for _, equity := range equities {
		live.balances = append(live.balances, connector.Balance{Equity: equity, Available: equity, Currency: "USD"})
	}
	h.plant(dbKey, dbSecret, live)
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		return &replacementStub{Connector: live, accounts: []string{"ACC01"}}, nil
	}
	done := make(chan *SyncResult, 1)
	h.connSvc.SetPostCreateSyncHook(func(ctx context.Context, userUID, exchange, label string, rebuildFollows bool) {
		done <- h.sync.SyncConnectionOnConnect(ctx, userUID, exchange, label, rebuildFollows)
	})
	h.connSvc.SetReconnectSyncHook(func(ctx context.Context, userUID, exchange, label string) {
		done <- h.sync.SyncConnectionOnReconnect(ctx, userUID, exchange, label)
	})
	return h, live, func() *SyncResult {
		t.Helper()
		if err := h.connSvc.Create(h.ctx, &CreateConnectionRequest{
			UserUID: dbUser, Exchange: "ig", Label: "main", APIKey: dbKey, APISecret: dbSecret,
		}); err != nil {
			t.Fatalf("retype the credentials: %v", err)
		}
		select {
		case r := <-done:
			return r
		case <-time.After(10 * time.Second):
			t.Fatal("no hook ran after the credentials were replaced")
			return nil
		}
	}
}

func TestDBReconnect_KeepsTheDayAlreadyMeasured(t *testing.T) {
	h, live, reconnect := igReconnect(t, 1000, 1100, 1050)
	if r := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "main"); !r.Success {
		t.Fatalf("midnight pass: %+v", r)
	}
	for range 2 {
		if r := reconnect(); r.Error != "" {
			t.Fatalf("reconnect: %s", r.Error)
		}
		if got := h.snapshotToday(t, "ig", "main").TotalEquity; got != 1000 {
			t.Fatalf("today's equity = %v after a retyped key, want the 1000 measured at midnight", got)
		}
	}
	if n := live.balanceReads(); n != 1 {
		t.Errorf("the account was read %d times, want the midnight read only", n)
	}
}

func TestDBReconnect_MeasuresADayWithoutARow(t *testing.T) {
	h, live, reconnect := igReconnect(t, 1000)
	live.balanceErr = connector.ErrTransient
	if r := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "main"); r.Success {
		t.Fatal("the midnight pass should have failed")
	}
	live.balanceErr = nil

	if r := reconnect(); !r.Success {
		t.Fatalf("reconnect: %+v", r)
	}
	if got := h.snapshotToday(t, "ig", "main").TotalEquity; got != 1000 {
		t.Fatalf("today's equity = %v, want 1000", got)
	}
	if st := h.status(t, "ig", "main"); st.Status != "completed" || st.ErrorMessage != "" {
		t.Errorf("status = %q %q, want the failure cleared", st.Status, st.ErrorMessage)
	}
}

// A refusal found during the day (an OAuth keep-alive, an operator's sync)
// leaves the midnight row in place: the reconnect must still end it.
func TestDBReconnect_KeptDayStatus(t *testing.T) {
	cases := []struct {
		name, status, message   string
		wantStatus, wantMessage string
	}{
		{"refusal cleared", "error", "reauth_required: refused by the broker", "completed", ""},
		{"warning kept", "completed", "warning:futures_permission_missing", "completed", "warning:futures_permission_missing"},
		{"planned retry kept", "pending", "rate_limited: retry planned", "pending", "rate_limited: retry planned"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _, reconnect := igReconnect(t, 1000, 1100)
			if r := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "ig", "main"); !r.Success {
				t.Fatalf("midnight pass: %+v", r)
			}
			if err := h.statuses.UpdateStatus(h.ctx, dbUser, "ig", "main", tc.status, tc.message); err != nil {
				t.Fatalf("seed status: %v", err)
			}
			before := h.status(t, "ig", "main")

			if r := reconnect(); r.Error != "" {
				t.Fatalf("reconnect: %s", r.Error)
			}
			after := h.status(t, "ig", "main")
			if after.Status != tc.wantStatus || after.ErrorMessage != tc.wantMessage {
				t.Errorf("status = %q %q, want %q %q", after.Status, after.ErrorMessage, tc.wantStatus, tc.wantMessage)
			}
			if !sameInstant(before.LastSyncTime, after.LastSyncTime) || !sameInstant(before.LastWindowStart, after.LastWindowStart) {
				t.Errorf("the midnight read's stamps moved: %v %v, then %v %v",
					before.LastSyncTime, before.LastWindowStart, after.LastSyncTime, after.LastWindowStart)
			}
			if got := h.snapshotToday(t, "ig", "main").TotalEquity; got != 1000 {
				t.Errorf("today's equity = %v, want 1000", got)
			}
		})
	}
}

func sameInstant(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func TestReconnectHookReplacesTheConnectOne(t *testing.T) {
	rec := newHookRecorder()
	svc := &ConnectionService{postCreateSyncHook: rec.syncHook("connect")}
	conn := &repository.ExchangeConnection{UserUID: "user-1", Exchange: "ctrader", Label: "main"}

	svc.dispatchReconnectHook(conn)
	rec.expectNothingMore(t)

	svc.SetReconnectSyncHook(rec.hook("reconnect"))
	svc.dispatchReconnectHook(conn)
	rec.next(t, "reconnect:user-1/ctrader/main")
	rec.expectNothingMore(t)
}
