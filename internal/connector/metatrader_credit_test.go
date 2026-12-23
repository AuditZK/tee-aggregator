package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A broker credit is part of the equity whether or not a position is open:
// left out on the days with one, it came and went as a gain and a loss.
func TestMetaTraderEquityKeepsTheCreditWithOpenPositions(t *testing.T) {
	for _, tc := range []struct {
		name       string
		unrealized float64
		want       float64
	}{
		{"flat", 0, 1100},
		{"open position", -20, 1080},
	} {
		bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var data map[string]any
			switch {
			case r.URL.Path == "/api/v1/connect":
				data = map[string]any{"session_id": "s1"}
			case strings.HasSuffix(r.URL.Path, "/account-info"):
				data = map[string]any{
					"balance":        1000.0,
					"credit":         100.0,
					"unrealized_pnl": tc.unrealized,
					"equity":         1100.0 + tc.unrealized,
					"currency":       "USD",
				}
			default:
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
		}))

		mt := newTestMetaTrader(t, bridge.URL, "Broker-Live")
		bal, err := mt.GetBalance(context.Background())
		bridge.Close()
		if err != nil {
			t.Fatalf("%s: GetBalance: %v", tc.name, err)
		}
		if !near(bal.Equity, tc.want) {
			t.Errorf("%s: equity = %v, want %v", tc.name, bal.Equity, tc.want)
		}
	}
}
