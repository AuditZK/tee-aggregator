package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// A Flex query without the NAV in Base section read as an account worth zero,
// which the sync then wrote. A section that is there but empty, as on an
// account opened today, still reads as an empty balance.
func TestIBKRBalance_StatementWithoutNAVSectionFails(t *testing.T) {
	i := &IBKR{}
	if _, err := i.parseBalanceFromReport(flexReport("")); !errors.Is(err, ErrFlexNoNAVSection) {
		t.Fatalf("statement without the NAV section = %v, want ErrFlexNoNAVSection", err)
	}
	bal, err := i.parseBalanceFromReport(flexReport(`<EquitySummaryInBase></EquitySummaryInBase>`))
	if err != nil || bal.Equity != 0 {
		t.Fatalf("empty NAV section = %+v, %v, want an empty balance", bal, err)
	}
}

// Only a key refused TradeBalance keeps the spot-only figures: any other
// failure would write the equity of a margin account without the P&L of its
// open positions.
func TestKrakenGetBalance_TradeBalanceFailureFailsTheRead(t *testing.T) {
	cases := map[string]struct {
		answer    func(w http.ResponseWriter)
		transient bool
	}{
		"server error": {func(w http.ResponseWriter) { w.WriteHeader(http.StatusServiceUnavailable) }, true},
		"rate limited": {func(w http.ResponseWriter) {
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"error": []string{"EAPI:Rate limit exceeded"}})
		}, true},
		"other refusal": {func(w http.ResponseWriter) {
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"error": []string{"EGeneral:Internal error"}})
		}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := fakeKraken(t, tc.answer)
			defer srv.Close()
			_, err := newTestKraken(srv.URL).GetBalance(context.Background())
			if err == nil {
				t.Fatal("GetBalance succeeded without the trade balance")
			}
			if errors.Is(err, ErrTransient) != tc.transient {
				t.Errorf("transient = %v, want %v (%v)", errors.Is(err, ErrTransient), tc.transient, err)
			}
		})
	}
}

// The export URL was checked, but not where it redirected: a hostile answer
// could lead the enclave to an internal address.
func TestLighterExportDownload_ChecksEveryRedirect(t *testing.T) {
	var internalHits atomic.Int32
	internal := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		internalHits.Add(1)
	}))
	defer internal.Close()
	export := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, internal.URL+"/latest/meta-data", http.StatusFound)
	}))
	defer export.Close()

	l := NewLighter(&Credentials{APIKey: "0x000000000000000000000000000000000000dead"})
	l.baseURL = export.URL
	if _, err := l.downloadCSV(context.Background(), export.URL+"/export.csv"); err == nil {
		t.Fatal("a redirect to another host was followed")
	}
	if n := internalHits.Load(); n != 0 {
		t.Fatalf("the redirect target was contacted %d times", n)
	}
}
