package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

func (h *dbHarness) reauthorize(accounts []string, testErr error) error {
	return h.connSvc.Create(h.ctx, h.reauthorization(accounts, testErr))
}

func (h *dbHarness) reauthorization(accounts []string, testErr error) *CreateConnectionRequest {
	h.connSvc.connectorFor = func(c *connector.Credentials) (connector.Connector, error) {
		conn := &testedScopedConnector{accounts: accounts}
		conn.access, conn.refresh = c.APIKey, c.APISecret
		conn.onTest = func() error { return testErr }
		return conn, nil
	}
	return &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ctrader", Label: "main", APIKey: "new-access", APISecret: "new-refresh", RebuildHistory: true,
	}
}

func (h *dbHarness) accessToken(t *testing.T) string {
	t.Helper()
	creds, err := h.connSvc.GetDecryptedCredentialsByLabel(h.ctx, dbUser, "ctrader", "main")
	if err != nil {
		t.Fatal(err)
	}
	return creds.APIKey
}

func (h *dbHarness) guardCTrader(label, account string) error {
	return h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ctrader", label, []string{account}, false)
}

func TestDBCTraderReauthorization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pin      string
		accounts []string
		testErr  error
		want     error
	}{
		{"same account", "111", []string{"111"}, nil, nil},
		{"another account", "111", []string{"222"}, nil, ErrBrokerAccountsChanged},
		{"broker unreachable", "111", nil, connector.ErrTransient, nil},
		{"not pinned yet", "", []string{"222"}, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
			if tc.pin != "" {
				if err := h.guardCTrader("main", tc.pin); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.reauthorize(tc.accounts, tc.testErr); !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			wantToken := "new-access"
			if tc.want != nil {
				wantToken = "old-access"
			}
			if got := h.accessToken(t); got != wantToken {
				t.Fatalf("stored token %q, want %q", got, wantToken)
			}
			if got := h.floorOf(t, "ctrader", "main"); !got.IsZero() {
				t.Fatalf("floor %v after a re-authorization, want none", got)
			}
			memory, err := h.conns.LabelMemory(h.ctx, dbUser, "ctrader", "main")
			if err != nil {
				t.Fatal(err)
			}
			if updated := memory.CredentialsHash == hashCredentials("new-access", "new-refresh", ""); updated != (tc.want == nil) {
				t.Fatalf("label memory follows the new tokens = %v", updated)
			}
		})
	}
}

// Tokens stored while the broker could not answer still meet the pin.
func TestDBCTraderGuard_RefusesAnotherAccountAfterReauthorization(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatal(err)
	}
	if err := h.reauthorize(nil, connector.ErrTransient); err != nil {
		t.Fatal(err)
	}
	if err := h.guardCTrader("main", "222"); !errors.Is(err, ErrBrokerAccountsChanged) {
		t.Fatalf("error %v, want ErrBrokerAccountsChanged", err)
	}
}

func TestDBCTraderGuard_ExistingUnpinnedConnections(t *testing.T) {
	h := newDBHarness(t)
	for _, label := range []string{"main", "copy"} {
		h.seedConnection(t, "ctrader", label, "access-"+label, "refresh-"+label)
	}
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatalf("first sync after the upgrade: %v", err)
	}
	if err := h.guardCTrader("copy", "111"); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("a connection that never synced: error %v, want ErrBrokerAccountMeasured", err)
	}
	h.storeDay(t, "ctrader", "copy", startOfTodayUTC())
	if err := h.guardCTrader("copy", "111"); err != nil {
		t.Fatalf("a connection already syncing that account was stopped: %v", err)
	}
	conn := h.connection(t, "ctrader", "copy")
	if pinned, err := h.conns.BrokerAccounts(h.ctx, conn.ID); err != nil || pinned != "" {
		t.Fatalf("pin %q, error %v, want none", pinned, err)
	}
}

// The caller reads the request back to know whether an import is coming.
func TestDBCTraderReauthorization_AnnouncesNoRebuild(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
	rebuilds := make(chan struct{}, 1)
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) { rebuilds <- struct{}{} })
	req := h.reauthorization([]string{"111"}, nil)
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	if req.RebuildHistory {
		t.Error("the request still announces a rebuild")
	}
	select {
	case <-rebuilds:
		t.Error("a re-authorization started a rebuild")
	case <-time.After(300 * time.Millisecond):
	}
}

func TestDBCTraderUnpinned_KeepsItsAccount(t *testing.T) {
	h := newDBHarness(t)
	for _, label := range []string{"other", "main"} {
		h.seedConnection(t, "ctrader", label, "access-"+label, "refresh-"+label)
	}
	h.storeDay(t, "ctrader", "main", startOfTodayUTC())
	for _, label := range []string{"other", "main", "main"} {
		if err := h.guardCTrader(label, "111"); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	conn := h.connection(t, "ctrader", "main")
	if pinned, err := h.conns.BrokerAccounts(h.ctx, conn.ID); err != nil || pinned != "" {
		t.Fatalf("pin %q, error %v, want none", pinned, err)
	}
	if err := h.reauthorize([]string{"222"}, nil); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("another account: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if got := h.accessToken(t); got != "access-main" {
		t.Fatalf("stored token %q after a refusal", got)
	}
	if err := h.guardCTrader("main", "222"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("another account read by a sync: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	if err := h.reauthorize([]string{"111"}, nil); err != nil {
		t.Fatalf("same account: %v", err)
	}
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatalf("sync after the re-authorization: %v", err)
	}
	starts, err := h.conns.ConnectionStartsByUser(h.ctx, dbUser)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range starts {
		if s.Label == "main" && !s.Since.Equal(conn.CreatedAt) {
			t.Errorf("watched since %v, want the connection's own day %v", s.Since, conn.CreatedAt)
		}
	}
	h.remove(t, "ctrader", "other")
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatal(err)
	}
	if pinned, err := h.conns.BrokerAccounts(h.ctx, conn.ID); err != nil || pinned == "" {
		t.Fatalf("pin %q, error %v, want one once the account is free", pinned, err)
	}
}

func TestDBCTraderNewLabel_WhileAnotherIsPausedUnread(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(t *testing.T, h *dbHarness)
		want error
	}{
		{"paused, never read", func(t *testing.T, h *dbHarness) { h.pause(t, "ctrader", "old") }, ErrConnectionPaused},
		{"active, never read", nil, nil},
		{"paused, read on another account", func(t *testing.T, h *dbHarness) {
			if err := h.guardCTrader("old", "222"); err != nil {
				t.Fatal(err)
			}
			h.pause(t, "ctrader", "old")
		}, nil},
		{"the label's own account", func(t *testing.T, h *dbHarness) {
			h.seedConnection(t, "ctrader", "main", "m-access", "m-refresh")
			if err := h.guardCTrader("main", "111"); err != nil {
				t.Fatal(err)
			}
			h.remove(t, "ctrader", "main")
			h.pause(t, "ctrader", "old")
		}, nil},
		{"re-authorization of an active one", func(t *testing.T, h *dbHarness) {
			h.seedConnection(t, "ctrader", "main", "m-access", "m-refresh")
			h.pause(t, "ctrader", "old")
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "ctrader", "old", "old-access", "old-refresh")
			if tc.prep != nil {
				tc.prep(t, h)
			}
			before := h.rowCount(t)
			if err := h.reauthorize([]string{"111"}, nil); !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if tc.want != nil && h.rowCount(t) != before {
				t.Fatal("a refused connection was stored")
			}
		})
	}
}
