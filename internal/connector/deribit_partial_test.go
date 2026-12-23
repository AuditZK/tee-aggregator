package connector

import (
	"context"
	"errors"
	"testing"
)

func TestDeribitGetBalance_OneCurrencyFailing(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		code      int
		down      bool
		wantErr   bool
		transient bool
	}{
		{name: "rate limited", status: 429, wantErr: true, transient: true},
		{name: "server error", status: 503, wantErr: true, transient: true},
		{name: "network error", down: true, wantErr: true, transient: true},
		{name: "unauthorized", status: 401, code: 13009, wantErr: true},
		{name: "forbidden scope", status: 403, code: 13021, wantErr: true},
		{name: "currency refused as a parameter", status: 400, code: deribitCodeInvalidParams},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stub := deribitStub{
				summary:       map[string]float64{"BTC": 1, "USDC": 1000},
				summaryStatus: map[string]int{},
				summaryCode:   map[string]int{},
				summaryDown:   map[string]bool{},
			}
			if tc.down {
				stub.summaryDown["BTC"] = true
			} else {
				stub.summaryStatus["BTC"] = tc.status
				if tc.code != 0 {
					stub.summaryCode["BTC"] = tc.code
				}
			}
			bal, err := newStubbedDeribit(stub).GetBalance(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("GetBalance: %v", err)
				}
				if !approxEq(bal.Equity, 1000) {
					t.Errorf("equity = %v, want the USDC sub-account alone", bal.Equity)
				}
				return
			}
			if err == nil {
				t.Fatalf("GetBalance returned equity %v without the BTC sub-account, want an error", bal.Equity)
			}
			if got := errors.Is(err, ErrTransient); got != tc.transient {
				t.Errorf("transient = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}
