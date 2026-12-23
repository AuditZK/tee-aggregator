package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPolymarketGetBalance_EnvelopeWithoutData(t *testing.T) {
	const stats = `{"data":{"all_time_pnl":{"timestamp":5000,"economic_pnl":75.5,"unrealized_pnl":0}}}`
	cases := []struct {
		name      string
		stats     string
		status    int
		activity  string
		down      bool
		wantErr   bool
		transient bool
	}{
		{name: "data null", stats: stats, activity: `{"data":null,"pagination":{"next_cursor":null}}`, wantErr: true, transient: true},
		{name: "data absent", stats: stats, activity: `{"pagination":{"next_cursor":null}}`, wantErr: true, transient: true},
		{name: "empty object", stats: stats, activity: `{}`, wantErr: true, transient: true},
		{name: "empty list", stats: stats, activity: `{"data":[],"pagination":{"next_cursor":null}}`},
		{name: "server error", stats: stats, status: http.StatusServiceUnavailable, activity: `{"error":"unavailable"}`, wantErr: true, transient: true},
		{name: "network error", stats: stats, down: true, wantErr: true, transient: true},
		{name: "refused", stats: stats, status: http.StatusForbidden, activity: `{"error":"forbidden"}`, wantErr: true},
		{name: "no account at the address", stats: `{"data":null}`, activity: `{"data":[]}`, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/user-stats":
					_, _ = w.Write([]byte(tc.stats))
				case "/value":
					_, _ = w.Write([]byte(`{"data":{"value":0}}`))
				case "/activity":
					if tc.status != 0 {
						w.WriteHeader(tc.status)
					}
					_, _ = w.Write([]byte(tc.activity))
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(srv.Close)
			p := NewPolymarket(&Credentials{APIKey: polymarketTestWallet})
			p.baseURL = srv.URL
			if tc.down {
				srv.Close()
			}
			bal, err := p.GetBalance(context.Background())
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("GetBalance: %v", err)
				}
				if !approxEq(bal.Equity, 75.5) {
					t.Errorf("equity = %v, want the pnl alone", bal.Equity)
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
