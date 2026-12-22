package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func noteOrNone(note string) []string {
	if note == "" {
		return nil
	}
	return []string{note}
}

func TestMEXCGetBalance_FuturesWalletRead(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		futures    string
		down       bool
		wantEquity float64
		wantNote   string
		wantErr    bool
		transient  bool
	}{
		{name: "futures read", futures: `{"success":true,"code":0,"data":[{"currency":"USDT","equity":50,"availableBalance":50,"cashBalance":50}]}`, wantEquity: 150},
		{name: "no futures held", futures: `{"success":true,"code":0,"data":[]}`, wantEquity: 100},
		{name: "key without futures access", futures: `{"success":false,"code":401,"message":"No authority"}`, wantEquity: 100, wantNote: mexcMarkerFuturesPermission},
		{name: "account read permission missing", futures: `{"success":false,"code":701}`, wantEquity: 100, wantNote: mexcMarkerFuturesPermission},
		{name: "no futures account", futures: `{"success":false,"code":1000}`, wantEquity: 100},
		{name: "rate limited by code", futures: `{"success":false,"code":510}`, wantErr: true, transient: true},
		{name: "rate limited by status", status: http.StatusTooManyRequests, futures: `{}`, wantErr: true, transient: true},
		{name: "server error", status: http.StatusBadGateway, futures: `{}`, wantErr: true, transient: true},
		{name: "network error", down: true, wantErr: true, transient: true},
		{name: "unreadable answer", futures: `<html>`, wantErr: true, transient: true},
		{name: "key the contract API does not serve", futures: `{"success":false,"code":500,"message":"Internal error. Please try again."}`, wantEquity: 100, wantNote: mexcMarkerFuturesUnreadable},
		{name: "unknown refusal", futures: `{"success":false,"code":600}`, wantEquity: 100, wantNote: mexcMarkerFuturesUnreadable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			futures := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != mexcPathFuturesAssets {
					http.NotFound(w, r)
					return
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				_, _ = w.Write([]byte(tc.futures))
			}))
			t.Cleanup(futures.Close)
			spot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"balances":[{"asset":"USDT","free":"100","locked":"0"}]}`))
			}))
			t.Cleanup(spot.Close)
			m := NewMEXC(&Credentials{APIKey: "k", APISecret: "s"})
			m.base.BaseURL, m.futuresURL = spot.URL, futures.URL
			if tc.down {
				futures.Close()
			}
			bal, err := m.GetBalance(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("GetBalance: %v", err)
				}
				if !approxEq(bal.Equity, tc.wantEquity) {
					t.Errorf("equity = %v, want %v", bal.Equity, tc.wantEquity)
				}
				if got := m.CapabilityWarnings(); !slices.Equal(got, noteOrNone(tc.wantNote)) {
					t.Errorf("warnings = %v, want %q", got, tc.wantNote)
				}
				return
			}
			if err == nil {
				t.Fatalf("GetBalance returned equity %v without the futures wallet, want an error", bal.Equity)
			}
			if got := errors.Is(err, ErrTransient); got != tc.transient {
				t.Errorf("transient = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}
