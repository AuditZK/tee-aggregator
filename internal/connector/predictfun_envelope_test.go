package connector

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestPredictFunGetBalance_EnvelopeWithoutData(t *testing.T) {
	cases := []struct {
		name      string
		positions string
		status    int
		down      bool
		wantErr   bool
		transient bool
	}{
		{name: "data null", positions: `{"success":true,"cursor":null,"data":null}`, wantErr: true, transient: true},
		{name: "data absent", positions: `{"success":true,"cursor":null}`, wantErr: true, transient: true},
		{name: "empty object", positions: `{}`, wantErr: true, transient: true},
		{name: "empty list", positions: `{"success":true,"cursor":null,"data":[]}`},
		{name: "server error", status: http.StatusBadGateway, wantErr: true, transient: true},
		{name: "network error", down: true, wantErr: true, transient: true},
		{name: "api key refused", status: http.StatusUnauthorized, wantErr: true},
		{name: "no account at the address", status: http.StatusNotFound, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, fake := newPredictFunFake(t, map[string]string{predictFunTestPositions: tc.positions})
			fake.cashWei = "de0b6b3a7640000"
			fake.status = tc.status
			if tc.down {
				p.baseURL = "http://127.0.0.1:1"
			}
			bal, err := p.GetBalance(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("GetBalance: %v", err)
				}
				if !approxEq(bal.Equity, 1) {
					t.Errorf("equity = %v, want the chain cash alone", bal.Equity)
				}
				return
			}
			if err == nil {
				t.Fatalf("GetBalance returned equity %v, want an error", bal.Equity)
			}
			if got := errors.Is(err, ErrTransient); got != tc.transient {
				t.Errorf("transient = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}
