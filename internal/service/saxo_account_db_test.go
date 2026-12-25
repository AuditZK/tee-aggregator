package service

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/trackrecord/enclave/internal/repository"
)

// saxoLogins answers as the client named by the access token's suffix.
type saxoLogins map[string]string

func (l saxoLogins) RoundTrip(r *http.Request) (*http.Response, error) {
	login := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer access-")
	body := `{"Data":[]}`
	switch {
	case strings.HasSuffix(r.URL.Path, "/clients/me"):
		body = `{"ClientId":"client-` + login + `","ClientKey":"key-` + login + `","DefaultCurrency":"USD"}`
	case strings.HasSuffix(r.URL.Path, "/balances/me"):
		body = `{"Currency":"USD","TotalValue":` + l[login] + `,"UnrealizedPositionsValue":0,"MarginAvailableForTrading":` + l[login] + `}`
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

func saxoHarness(t *testing.T) (*dbHarness, func(label, login, pair string) error) {
	t.Helper()
	transport := http.DefaultTransport
	http.DefaultTransport = saxoLogins{"a": "10000", "b": "50000"}
	t.Cleanup(func() { http.DefaultTransport = transport })
	t.Setenv("SAXO_APP_KEY", "synthetic-app")
	t.Setenv("SAXO_APP_SECRET", "synthetic-app-secret")

	h := newDBHarness(t)
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatalf("create user: %v", err)
	}
	return h, func(label, login, pair string) error {
		return h.connSvc.Create(h.ctx, &CreateConnectionRequest{
			UserUID: dbUser, Exchange: "saxo_sim", Label: label,
			APIKey: "access-" + login, APISecret: "refresh-" + pair,
		})
	}
}

func (h *dbHarness) saxoRefreshToken(t *testing.T, label string) string {
	t.Helper()
	creds, err := h.connSvc.GetDecryptedCredentialsByLabel(h.ctx, dbUser, "saxo_sim", label)
	if err != nil {
		t.Fatalf("read the stored pair: %v", err)
	}
	return creds.APISecret
}

func TestDBSaxoReauthorizeKeepsToTheConnectedClient(t *testing.T) {
	h, login := saxoHarness(t)
	if err := login("main", "a", "a1"); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := login("main", "a", "a2"); err != nil {
		t.Fatalf("re-authorize the same client: %v", err)
	}
	if got := h.saxoRefreshToken(t, "main"); got != "refresh-a2" {
		t.Fatalf("stored pair %q, want the new one", got)
	}

	if err := login("main", "b", "b1"); !errors.Is(err, ErrBrokerAccountsChanged) {
		t.Fatalf("another client on the same connection: %v, want ErrBrokerAccountsChanged", err)
	}
	if got := h.saxoRefreshToken(t, "main"); got != "refresh-a2" {
		t.Fatalf("stored pair %q after the refusal, want the working one kept", got)
	}
}

func TestDBSaxoRefusesTheSameClientTwice(t *testing.T) {
	_, login := saxoHarness(t)
	if err := login("main", "a", "a1"); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := login("other", "a", "a2"); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("same client under another label: %v, want ErrBrokerAccountMeasured", err)
	}
	if err := login("other", "b", "b1"); err != nil {
		t.Fatalf("a second client under its own label: %v", err)
	}
}

// Tokens stored while Saxo could not be asked are vetted by the next sync.
func TestDBSaxoSyncRefusesAnotherClientsBalance(t *testing.T) {
	h, login := saxoHarness(t)
	if err := login("main", "a", "a1"); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := h.connSvc.PersistOAuthTokens(h.ctx, dbUser, "saxo_sim", "main", "access-b", "refresh-b1"); err != nil {
		t.Fatalf("store another client's pair: %v", err)
	}

	if r := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "saxo_sim", "main"); r.Success {
		t.Fatalf("another client's balance was accepted: %+v", r)
	}
	_, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "saxo_sim", "main", startOfTodayUTC())
	if !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("a row was written from another client (error %v)", err)
	}
}
