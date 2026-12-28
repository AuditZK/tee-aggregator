package service

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/trackrecord/enclave/internal/connector"
)

// grantingConnector stands for a token that grants several accounts, the first
// being the connector's own choice.
type grantingConnector struct {
	testedConnector
	granted  []string
	choose   func([]string) (string, error)
	selected string
}

func (c *grantingConnector) SetAccountGuard(func([]string, bool) error) {}
func (c *grantingConnector) SetAccountChooser(choose func([]string) (string, error)) {
	c.choose = choose
}
func (c *grantingConnector) MeasuredAccounts() []string { return []string{c.selected} }

func (c *grantingConnector) TestConnection(context.Context) error {
	chosen, err := c.choose(c.granted)
	if chosen == "" {
		chosen = c.granted[0]
	}
	c.selected = chosen
	return err
}

func (h *dbHarness) connectGranting(granted ...string) {
	h.connSvc.connectorFor = func(creds *connector.Credentials) (connector.Connector, error) {
		c := &grantingConnector{granted: granted}
		c.access, c.refresh = creds.APIKey, creds.APISecret
		return c, nil
	}
}

func (h *dbHarness) connectCTrader(token string) error {
	return h.connSvc.Create(h.ctx, &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ctrader", Label: "main", APIKey: token, APISecret: token + "-refresh",
	})
}

func TestDBHeldAccount_ReauthorizationGrantingOneMoreAccount(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatal(err)
	}
	h.connectGranting("222", "111")
	if err := h.connectCTrader("new-access"); err != nil {
		t.Fatalf("the pinned account is still granted: %v", err)
	}
	if got := h.accessToken(t); got != "new-access" {
		t.Fatalf("stored token %q, want the new one", got)
	}
	h.connectGranting("222", "333")
	if err := h.connectCTrader("wrong-access"); !errors.Is(err, ErrBrokerAccountsChanged) {
		t.Fatalf("no granted account matches: error %v, want ErrBrokerAccountsChanged", err)
	}
	if got := h.accessToken(t); got != "new-access" {
		t.Fatalf("stored token %q after a refusal", got)
	}
}

func TestDBHeldAccount_DeletedThenConnectedAgain(t *testing.T) {
	h := placesHarness(t)
	h.connectGranting("111")
	if err := h.connectCTrader("first-access"); err != nil {
		t.Fatal(err)
	}
	h.storeDay(t, "ctrader", "main", startOfTodayUTC().AddDate(0, 0, -5))
	h.remove(t, "ctrader", "main")

	h.connectGranting("222", "333")
	if err := h.connectCTrader("second-access"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("no granted account matches: error %v, want ErrLabelHoldsOtherAccount", err)
	}
	h.connectGranting("222", "111")
	if err := h.connectCTrader("second-access"); err != nil {
		t.Fatalf("the label's account is granted: %v", err)
	}
	conn := h.connection(t, "ctrader", "main")
	pinned, err := h.conns.BrokerAccounts(h.ctx, conn.ID)
	if err != nil || pinned != pinBrokerAccounts(dbUser, []string{"111"}) {
		t.Fatalf("pin %q, error %v, want the label's account", pinned, err)
	}
	if got := h.floorOf(t, "ctrader", "main"); !got.IsZero() {
		t.Fatalf("floor %v on the same account", got)
	}
}

// The venue's address is fixed, so only the wiring of the real one is read.
func TestDBHeldAccount_SyncBuildsAHeldConnector(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "access", "refresh")
	conn, err := h.sync.getOrCreateConnector("ctrader", dbUser, "main", &Credentials{APIKey: "access", APISecret: "refresh"})
	if err != nil {
		t.Fatal(err)
	}
	if reflect.ValueOf(conn).Elem().FieldByName("accountChooser").IsNil() {
		t.Fatal("the synced connector keeps its own choice of account")
	}
}

func TestDBHeldAccount_FollowsThePin(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "access", "refresh")
	choose := func() (string, error) {
		t.Helper()
		c := &grantingConnector{}
		h.connSvc.holdToAccount(c, dbUser, "ctrader", "main")
		return c.choose([]string{"222", "111"})
	}
	if got, err := choose(); err != nil || got != "" {
		t.Fatalf("unpinned: account %q, error %v, want the connector's own choice", got, err)
	}
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatal(err)
	}
	if got, err := choose(); err != nil || got != "111" {
		t.Fatalf("pinned: account %q, error %v, want the pinned one", got, err)
	}
}

func TestDBUnreadAccount(t *testing.T) {
	other := func(t *testing.T, h *dbHarness) { h.seedConnection(t, "ctrader", "second", "s-access", "s-refresh") }
	for _, tc := range []struct {
		name     string
		existing bool
		prep     func(t *testing.T, h *dbHarness)
		want     error
	}{
		{"re-authorization, one label", true, nil, nil},
		{"re-authorization, label on another exchange", true, func(t *testing.T, h *dbHarness) { h.seedConnection(t, "binance", "second", dbKey, dbSecret) }, nil},
		{"re-authorization, another label", true, other, ErrAccountUnread},
		{"re-authorization, another label paused", true, func(t *testing.T, h *dbHarness) { other(t, h); h.pause(t, "ctrader", "second") }, ErrAccountUnread},
		{"re-authorization, another label deleted", true, func(t *testing.T, h *dbHarness) {
			other(t, h)
			if err := h.guardCTrader("second", "222"); err != nil {
				t.Fatal(err)
			}
			h.remove(t, "ctrader", "second")
		}, ErrAccountUnread},
		{"re-authorization, only snapshots left of another label", true, func(t *testing.T, h *dbHarness) { h.storeDay(t, "ctrader", "second", startOfTodayUTC()) }, ErrAccountUnread},
		{"creation, no other label", false, nil, nil},
		{"creation, another label", false, other, ErrAccountUnread},
	} {
		for _, outage := range []error{connector.ErrTransient, errors.New("dial tcp: connection refused")} {
			t.Run(tc.name+"/"+outage.Error(), func(t *testing.T) {
				h := placesHarness(t)
				if tc.existing {
					h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
				}
				if tc.prep != nil {
					tc.prep(t, h)
				}
				before := h.rowCount(t)
				err := h.reauthorize(nil, outage)
				if !errors.Is(err, tc.want) {
					t.Fatalf("error %v, want %v", err, tc.want)
				}
				if tc.want == nil {
					if got := h.accessToken(t); got != "new-access" {
						t.Fatalf("stored token %q, want the new one", got)
					}
					return
				}
				if !errors.Is(err, connector.ErrTransient) {
					t.Error("the refusal is not marked transient")
				}
				if h.rowCount(t) != before {
					t.Error("a refused connection was stored")
				}
				if tc.existing && h.accessToken(t) != "old-access" {
					t.Error("the stored tokens were replaced")
				}
			})
		}
	}
}

// The same tokens are tried on one label after the other.
func TestDBCTrader_TokensTriedOnTheNextLabel(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ctrader", "main", "old-access", "old-refresh")
	if err := h.guardCTrader("main", "111"); err != nil {
		t.Fatal(err)
	}
	try := func(label, account string) error {
		h.connectGranting(account)
		return h.connSvc.Create(h.ctx, &CreateConnectionRequest{
			UserUID: dbUser, Exchange: "ctrader", Label: label, APIKey: "new-access", APISecret: "new-refresh",
		})
	}
	if err := try("main", "222"); !errors.Is(err, ErrBrokerAccountsChanged) {
		t.Fatalf("first label: error %v, want ErrBrokerAccountsChanged", err)
	}
	if err := try("main 2", "111"); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("pinned account under a new number: error %v, want ErrBrokerAccountMeasured", err)
	}
	h.pause(t, "ctrader", "main")
	if err := try("main 2", "111"); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("account of a paused connection under a new number: error %v, want ErrBrokerAccountMeasured", err)
	}
	if err := try("main 2", "222"); err != nil {
		t.Fatalf("next label: %v", err)
	}
	creds, err := h.connSvc.GetDecryptedCredentialsByLabel(h.ctx, dbUser, "ctrader", "main 2")
	if err != nil || creds.APIKey != "new-access" || creds.APISecret != "new-refresh" {
		t.Fatalf("stored %+v, error %v, want the tokens as first submitted", creds != nil, err)
	}
}

func TestDBHeldAccount_PairPinnedWithItsSegment(t *testing.T) {
	h := pinnedIBKRConnection(t, "U0000001", "U0000001F")
	c := &grantingConnector{}
	h.connSvc.holdToAccount(c, dbUser, "ibkr", "main")
	if got, err := c.choose([]string{"U0000002", "U0000001", "U0000001F"}); err != nil || got != "U0000001" {
		t.Fatalf("account %q, error %v, want the pinned pair's", got, err)
	}
	if got, err := c.choose([]string{"U0000002"}); err != nil || got != "" {
		t.Fatalf("account %q, error %v, want none of the pair", got, err)
	}
}
