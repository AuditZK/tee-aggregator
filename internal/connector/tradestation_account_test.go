package connector

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// A venue that lists the login's accounts in another order at every request.
func TestTradeStation_OnePassReadsOneAccount(t *testing.T) {
	lists, read := 0, map[string]bool{}
	ts := NewTradeStation(&Credentials{APIKey: "id", APISecret: "s", Passphrase: "refresh"})
	ts.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := `{"Orders":[],"Positions":[]}`
		switch p := r.URL.Path; {
		case strings.Contains(p, "oauth/token"):
			body = `{"access_token":"synthetic","expires_in":1200}`
		case strings.HasSuffix(p, tradestationPathAccounts):
			body = `{"Accounts":[{"AccountID":"111"},{"AccountID":"222"}]}`
			if lists++; lists%2 == 0 {
				body = `{"Accounts":[{"AccountID":"222"},{"AccountID":"111"}]}`
			}
		default:
			_, after, _ := strings.Cut(p, tradestationPathAccounts+"/")
			account, what, _ := strings.Cut(after, "/")
			read[account] = true
			if what == "balances" {
				body = `{"Balances":[{"CashBalance":1000,"Equity":1000}]}`
			}
		}
		return &http.Response{StatusCode: 200, Request: r, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}

	ctx := context.Background()
	if _, err := ts.GetBalance(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := ts.AccountID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ts.GetPositions(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ts.GetTrades(ctx, time.Now().Add(-24*time.Hour), time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(read) != 1 || !read[id] {
		t.Errorf("read accounts %v and named %q, want one account, the one named", read, id)
	}
}

func TestTradeStation_LoginWithoutAccount(t *testing.T) {
	ts := NewTradeStation(&Credentials{APIKey: "id", APISecret: "s", Passphrase: "refresh"})
	ts.client = venueStub(t, map[string]string{
		"/oauth/token":           `{"access_token":"synthetic","expires_in":1200}`,
		tradestationPathAccounts: `{"Accounts":[]}`,
	})
	ctx := context.Background()
	if _, err := ts.GetBalance(ctx); err == nil {
		t.Error("a login without an account gave a balance")
	}
	if rows, err := ts.GetPositions(ctx); err != nil || rows != nil {
		t.Errorf("positions %v, %v; want none", rows, err)
	}
	if rows, err := ts.GetTrades(ctx, time.Now(), time.Now()); err != nil || rows != nil {
		t.Errorf("trades %v, %v; want none", rows, err)
	}
}
