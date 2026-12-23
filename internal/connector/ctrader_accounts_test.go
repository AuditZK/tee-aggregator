package connector

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

var _ AccountScoped = (*CTrader)(nil)

func twoLiveAccounts() *ctraderBalanceOpts {
	return &ctraderBalanceOpts{accounts: []map[string]any{
		{"ctidTraderAccountId": 12345, "isLive": true},
		{"ctidTraderAccountId": 67890, "isLive": true},
	}}
}

func TestCTraderMeasuredAccounts_KnownOnceTheConnectionIsTested(t *testing.T) {
	c := newCTraderBalanceServer(t, twoLiveAccounts())
	if got := c.MeasuredAccounts(); got != nil {
		t.Fatalf("accounts %v before any broker call, want none", got)
	}
	c.pinnedAccountID = 67890
	if err := c.TestConnection(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := c.MeasuredAccounts(); !slices.Equal(got, []string{"67890"}) {
		t.Fatalf("accounts %v, want the selected one", got)
	}
}

func TestCTraderTestConnection_RefusesATokenWithoutThePinnedAccount(t *testing.T) {
	c := newCTraderBalanceServer(t, twoLiveAccounts())
	c.pinnedAccountID = 11111
	if err := c.TestConnection(context.Background()); err == nil {
		t.Fatal("tokens that do not grant the connection's account passed the test")
	}
}

func TestCTraderAccountGuard_StopsTheReadBeforeTheAccountIsOpened(t *testing.T) {
	refused := errors.New("synthetic refusal")
	opts := &ctraderBalanceOpts{}
	c := newCTraderBalanceServer(t, opts)
	var vetted []string
	c.SetAccountGuard(func(accounts []string, past bool) error {
		if past {
			t.Error("the selected account was presented as a past one")
		}
		vetted = accounts
		return refused
	})
	if _, err := c.GetBalance(context.Background()); !errors.Is(err, refused) {
		t.Fatalf("error %v, want the guard's", err)
	}
	if !slices.Equal(vetted, []string{"12345"}) {
		t.Fatalf("guard saw %v", vetted)
	}
	if opts.seen[ctraderPayloadTraderReq] != 0 {
		t.Fatal("the refused account was read")
	}

	c.SetAccountGuard(func([]string, bool) error { return nil })
	if _, err := c.GetBalance(context.Background()); err != nil {
		t.Fatalf("accepted account: %v", err)
	}
}

func TestCTraderAccountChooser(t *testing.T) {
	failed := errors.New("synthetic lookup failure")
	for _, tc := range []struct {
		name    string
		choose  func([]string) (string, error)
		ctid    int64
		want    string
		guessed bool
		err     error
	}{
		{"held to the second account", func([]string) (string, error) { return "67890", nil }, 0, "67890", false, nil},
		{"held to nothing", func([]string) (string, error) { return "", nil }, 0, "12345", true, nil},
		{"named by the connection itself", func([]string) (string, error) { return "12345", nil }, 67890, "67890", false, nil},
		{"lookup failed", func([]string) (string, error) { return "", failed }, 0, "", false, failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for step, read := range map[string]func(*CTrader) error{
				"test": func(c *CTrader) error { return c.TestConnection(context.Background()) },
				"sync": func(c *CTrader) error { _, err := c.ensureAccountID(context.Background()); return err },
			} {
				c := newCTraderBalanceServer(t, twoLiveAccounts())
				c.pinnedAccountID = tc.ctid
				c.SetAccountChooser(tc.choose)
				if err := read(c); !errors.Is(err, tc.err) {
					t.Fatalf("%s: error %v, want %v", step, err, tc.err)
				}
				if got := strings.Join(c.MeasuredAccounts(), ","); got != tc.want {
					t.Errorf("%s: account %q, want %q", step, got, tc.want)
				}
				if step == "sync" && c.accountUnpinned.Load() != tc.guessed {
					t.Errorf("flagged as a guess = %v, want %v", !tc.guessed, tc.guessed)
				}
			}
		})
	}
}
