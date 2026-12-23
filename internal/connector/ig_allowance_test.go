package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const igAllowanceRefusal = `{"errorCode":"error.public-api.exceeded-account-allowance"}`

func shortIGAllowanceWait(t *testing.T) {
	t.Helper()
	was := igAllowanceWait
	igAllowanceWait = time.Millisecond
	t.Cleanup(func() { igAllowanceWait = was })
}

// A long ledger is more pages in a row than IG allows in a minute. The page
// refused on the allowance is asked again once it resets, instead of failing
// the whole read.
func TestIGLedgerPageRefusedOnAllowanceIsAskedAgain(t *testing.T) {
	shortIGAllowanceWait(t)
	var refused atomic.Int32
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/session":
			igWriteSession(w)
		case "/accounts":
			fmt.Fprint(w, igTestAccountsJSON)
		case "/history/transactions":
			page := r.URL.Query().Get("pageNumber")
			if page == "2" && refused.Add(1) == 1 {
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprint(w, igAllowanceRefusal)
				return
			}
			fmt.Fprintf(w, `{"transactions":[
				{"transactionType":"DEPO","cashTransaction":true,"profitAndLoss":"E%s00.00","currency":"EUR","dateUtc":"2026-07-01T10:00:00"}
			],"metaData":{"pageData":{"totalPages":2}}}`, page)
		}
	})

	flows, err := ig.GetCashflows(context.Background(), time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 2 || refused.Load() != 2 {
		t.Fatalf("got %d cashflows after %d requests of page 2, want 2 and 2", len(flows), refused.Load())
	}
}

// IG answers a request over the per-minute allowance with a 403. Left as a
// bare 403 it is a permanent refusal: no retry is armed and the day is lost.
func TestIGAllowanceRefusalReadsAsARateLimit(t *testing.T) {
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/session":
			igWriteSession(w)
		default:
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, igAllowanceRefusal)
		}
	})

	_, err := ig.GetBalance(context.Background())
	if !errors.Is(err, ErrTransient) || !strings.Contains(err.Error(), "rate limited") {
		t.Fatalf("GetBalance error = %v, want a transient rate limit", err)
	}
	if kind := ClassifyConnectFailure(err); kind != ConnectFailureUpstream {
		t.Fatalf("connect failure class = %v, want upstream", kind)
	}
}

func TestIGLoginAllowanceRefusalIsNotABadPassword(t *testing.T) {
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"errorCode":"error.public-api.exceeded-api-key-allowance"}`)
	})
	ig.username = "holder@example.test"

	err := ig.TestConnection(context.Background())
	if !errors.Is(err, ErrTransient) || !strings.Contains(err.Error(), "rate limited") {
		t.Fatalf("login error = %v, want a transient rate limit", err)
	}
	if strings.Contains(err.Error(), "not the email address") {
		t.Fatalf("login error blames the identifier: %v", err)
	}
}

// A redirected login would replay its body, the password in it, to the host
// the redirect names.
func TestIGFollowsNoRedirect(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.Add(1)
		igWriteSession(w)
	}))
	t.Cleanup(other.Close)
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	})

	if err := ig.TestConnection(context.Background()); err == nil {
		t.Fatal("a redirected login was accepted")
	}
	if n := elsewhere.Load(); n != 0 {
		t.Fatalf("%d requests followed the redirect to another host", n)
	}
}
