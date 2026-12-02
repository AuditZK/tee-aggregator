package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
)

var _ AccountScoped = (*IG)(nil)

// Without a pin in the identifier the account read is the one the holder
// marks as preferred at IG. Moving that mark must not continue the stored
// history with the other account: the guard sees every selection and its
// refusal fails the read before a figure is taken.
func TestIGPreferredAccountMovedIsRefusedByTheGuard(t *testing.T) {
	var preferB atomic.Bool
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/session":
			igWriteSession(w)
		case "/accounts":
			fmt.Fprintf(w, `{"accounts":[
				{"accountId":"AAA01","accountType":"CFD","preferred":%t,"currency":"EUR","balance":{"balance":1000,"profitLoss":0,"available":1000}},
				{"accountId":"BBB02","accountType":"CFD","preferred":%t,"currency":"EUR","balance":{"balance":50000,"profitLoss":0,"available":50000}}
			]}`, !preferB.Load(), preferB.Load())
		}
	})
	changed := errors.New("synthetic accounts changed")
	pinned := ""
	ig.SetAccountGuard(func(accounts []string, past bool) error {
		if len(accounts) != 1 || past {
			t.Fatalf("guard called with %v, past=%v", accounts, past)
		}
		if pinned == "" {
			pinned = accounts[0]
		}
		if accounts[0] != pinned {
			return changed
		}
		return nil
	})

	bal, err := ig.GetBalance(context.Background())
	if err != nil || bal.Equity != 1000 {
		t.Fatalf("first read: %+v, %v", bal, err)
	}
	if got := ig.MeasuredAccounts(); len(got) != 1 || got[0] != "AAA01" {
		t.Fatalf("measured accounts = %v, want AAA01", got)
	}

	preferB.Store(true)
	if _, err := ig.GetBalance(context.Background()); !errors.Is(err, changed) {
		t.Fatalf("read after the preferred account moved: error %v, want the guard's refusal", err)
	}
	if got := ig.MeasuredAccounts(); len(got) != 1 || got[0] != "AAA01" {
		t.Fatalf("measured accounts after the refusal = %v, want AAA01 kept", got)
	}
}
