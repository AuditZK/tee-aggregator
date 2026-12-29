package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

type replacementStub struct {
	connector.Connector
	accounts []string
	testErr  error
}

func (s *replacementStub) TestConnection(context.Context) error       { return s.testErr }
func (s *replacementStub) SetAccountGuard(func([]string, bool) error) {}
func (s *replacementStub) MeasuredAccounts() []string                 { return s.accounts }

type keyOnlyStub struct{ connector.Connector }

func (keyOnlyStub) TestConnection(context.Context) error { return nil }

const (
	replacedKey    = "synthetic-new-token"
	replacedSecret = "synthetic-query"
)

func pinnedIBKRConnection(t *testing.T, accounts ...string) *dbHarness {
	t.Helper()
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", "main", accounts, false); err != nil {
		t.Fatalf("pin main: %v", err)
	}
	return h
}

func (h *dbHarness) replaceWith(c connector.Connector) error {
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return c, nil }
	return h.connSvc.Create(h.ctx, &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ibkr", Label: "main", APIKey: replacedKey, APISecret: replacedSecret,
	})
}

func (h *dbHarness) decryptedKey(t *testing.T) string {
	t.Helper()
	creds, err := h.connSvc.GetDecryptedCredentialsByLabel(h.ctx, dbUser, "ibkr", "main")
	if err != nil {
		t.Fatalf("read credentials: %v", err)
	}
	return creds.APIKey
}

func TestDBReplaceCredentials_SameAccountsTakesTheNewToken(t *testing.T) {
	h := pinnedIBKRConnection(t, "U0000001")
	pinBefore := h.pinnedOf(t, "main")

	if err := h.replaceWith(&replacementStub{accounts: []string{"U0000001"}}); err != nil {
		t.Fatalf("replace: %v", err)
	}
	if got := h.decryptedKey(t); got != replacedKey {
		t.Fatalf("stored key %q, want the new one", got)
	}
	if got := h.pinnedOf(t, "main"); got != pinBefore {
		t.Fatalf("pin changed from %q to %q", pinBefore, got)
	}
	dup, err := h.conns.ExistsActiveByCredentialsHash(h.ctx, dbUser, hashCredentials(replacedKey, replacedSecret, ""))
	if err != nil || !dup {
		t.Fatalf("hash of the new credentials not stored (found %v, error %v)", dup, err)
	}
}

func TestDBReplaceCredentials_RetypingTheStoredOnesIsAllowed(t *testing.T) {
	h := pinnedIBKRConnection(t, "U0000001")
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		return &replacementStub{accounts: []string{"U0000001"}}, nil
	}
	err := h.connSvc.Create(h.ctx, &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ibkr", Label: "main", APIKey: dbKey, APISecret: dbSecret,
	})
	if err != nil {
		t.Fatalf("retyping the stored credentials read as a duplicate: %v", err)
	}
}

func TestDBReplaceCredentials_RefusedWithoutTouchingTheStoredOnes(t *testing.T) {
	cases := []struct {
		name string
		stub connector.Connector
		want error
		text string
	}{
		{"another account", &replacementStub{accounts: []string{"U0000002"}}, ErrBrokerAccountsChanged, ""},
		{"an account added", &replacementStub{accounts: []string{"U0000001", "U0000002"}}, ErrBrokerAccountsChanged, ""},
		{"accounts not named", &replacementStub{}, ErrAccountsUnverified, ""},
		{"broker did not answer", &replacementStub{testErr: connector.ErrTransient}, ErrAccountsUnverified, ""},
		{"token refused", &replacementStub{testErr: errors.New("flex error 1015: token is invalid")}, nil, "invalid credentials"},
		{"broker without account names", keyOnlyStub{}, ErrConnectionAlreadyExists, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := pinnedIBKRConnection(t, "U0000001")
			err := h.replaceWith(tc.stub)
			if err == nil {
				t.Fatal("want a refusal")
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if tc.text != "" && !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("error %q should mention %q", err, tc.text)
			}
			if got := h.decryptedKey(t); got != dbKey {
				t.Fatalf("stored key %q after a refusal, want the old one kept", got)
			}
		})
	}
}

func TestDBReplaceCredentials_StartMonthIsRefusedNotDropped(t *testing.T) {
	month := utcDay(2025, 3, 1)
	for _, tc := range []struct {
		name  string
		stub  connector.Connector
		month time.Time
		want  error
		key   string
	}{
		{"month asked", &replacementStub{accounts: []string{"U0000001"}}, month, ErrStartMonthSettled, dbKey},
		{"history asked without a month", &replacementStub{accounts: []string{"U0000001"}}, time.Time{}, nil, replacedKey},
		{"broker that replaces nothing", keyOnlyStub{}, month, ErrConnectionAlreadyExists, dbKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := pinnedIBKRConnection(t, "U0000001")
			h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return tc.stub, nil }
			err := h.connSvc.Create(h.ctx, &CreateConnectionRequest{
				UserUID: dbUser, Exchange: "ibkr", Label: "main", APIKey: replacedKey, APISecret: replacedSecret,
				RebuildHistory: true, RebuildFrom: tc.month,
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if got := h.decryptedKey(t); got != tc.key {
				t.Fatalf("stored key %q, want %q", got, tc.key)
			}
			conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "ibkr", "main")
			if err != nil {
				t.Fatal(err)
			}
			if conn.RebuildFrom != nil {
				t.Fatalf("start month %v stored on an existing connection", *conn.RebuildFrom)
			}
		})
	}
}

func TestDBReplaceCredentials_UnpinnedConnectionTakesThePin(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "ibkr", "main", dbKey, dbSecret)

	if err := h.replaceWith(&replacementStub{accounts: []string{"U0000001"}}); err != nil {
		t.Fatalf("replace: %v", err)
	}
	if h.pinnedOf(t, "main") == "" {
		t.Fatal("the accounts the new token read were not pinned")
	}
}

func TestDBReplaceCredentials_RefusesCredentialsAnotherLabelHolds(t *testing.T) {
	h := pinnedIBKRConnection(t, "U0000001")
	h.seedConnection(t, "ibkr", "other", replacedKey, replacedSecret)

	err := h.replaceWith(&replacementStub{accounts: []string{"U0000001"}})
	if !errors.Is(err, ErrConnectionAlreadyExists) || !strings.Contains(err.Error(), "another label") {
		t.Fatalf("error %v, want the duplicate-credentials refusal", err)
	}
	if got := h.decryptedKey(t); got != dbKey {
		t.Fatalf("stored key %q, want the old one kept", got)
	}
}

func TestDBReplaceCredentials_AnnouncesNoImportAndRemembersTheNewHash(t *testing.T) {
	h := pinnedIBKRConnection(t, "U0000001")
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		return &replacementStub{accounts: []string{"U0000001"}}, nil
	}
	req := &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ibkr", Label: "main", APIKey: replacedKey, APISecret: replacedSecret,
		RebuildHistory: true,
	}
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatalf("replace: %v", err)
	}
	if req.RebuildHistory {
		t.Error("the caller is told an import follows, and none does")
	}
	memory, err := h.conns.LabelMemory(h.ctx, dbUser, "ibkr", "main")
	if err != nil {
		t.Fatalf("read label memory: %v", err)
	}
	if memory.CredentialsHash != hashCredentials(replacedKey, replacedSecret, "") {
		t.Error("the label does not remember the credentials its connection now holds")
	}
}
