package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

func TestBingXGetBalance_SpotWalletRead(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		spot       string
		down       bool
		wantEquity float64
		wantNote   string
		wantErr    bool
		transient  bool
	}{
		{name: "spot read", spot: `{"code":0,"data":{"balances":[{"asset":"USDT","free":"40","locked":"0"}]}}`, wantEquity: 140},
		{name: "no spot held", spot: `{"code":0,"data":{"balances":[]}}`, wantEquity: 100},
		{name: "key without spot permission", spot: `{"code":100004,"msg":"permission denied"}`, wantEquity: 100, wantNote: bingxMarkerSpotPermission},
		{name: "rate limited by code", spot: `{"code":100410,"msg":"rate limitation"}`, wantErr: true, transient: true},
		{name: "rate limited by status", status: http.StatusTooManyRequests, spot: `{}`, wantErr: true, transient: true},
		{name: "server error", status: http.StatusServiceUnavailable, spot: `{}`, wantErr: true, transient: true},
		{name: "network error", down: true, wantErr: true, transient: true},
		{name: "unreadable answer", spot: `<html>`, wantErr: true, transient: true},
		{name: "unknown refusal", spot: `{"code":100001,"msg":"signature verification failed"}`, wantEquity: 100, wantNote: bingxMarkerSpotUnreadable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/openApi/swap/v2/user/balance":
					_, _ = w.Write([]byte(`{"code":0,"data":{"balance":{"balance":"100","equity":"100","unrealizedProfit":"0","availableMargin":"100"}}}`))
				case "/openApi/spot/v1/account/balance":
					if tc.down {
						conn, _, _ := w.(http.Hijacker).Hijack()
						_ = conn.Close()
						return
					}
					if tc.status != 0 {
						w.WriteHeader(tc.status)
					}
					_, _ = w.Write([]byte(tc.spot))
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(srv.Close)
			b := &BingX{base: CryptoBase{APIKey: "k", APISecret: "s", Client: srv.Client(), BaseURL: srv.URL}}
			bal, err := b.GetBalance(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("GetBalance: %v", err)
				}
				if !approxEq(bal.Equity, tc.wantEquity) {
					t.Errorf("equity = %v, want %v", bal.Equity, tc.wantEquity)
				}
				if got := b.CapabilityWarnings(); !slices.Equal(got, noteOrNone(tc.wantNote)) {
					t.Errorf("warnings = %v, want %q", got, tc.wantNote)
				}
				return
			}
			if err == nil {
				t.Fatalf("GetBalance returned equity %v without the spot wallet, want an error", bal.Equity)
			}
			if got := errors.Is(err, ErrTransient); got != tc.transient {
				t.Errorf("transient = %v, want %v: %v", got, tc.transient, err)
			}
		})
	}
}
