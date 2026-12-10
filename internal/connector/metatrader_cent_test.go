package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetaTraderConnectRefusesACentAccount(t *testing.T) {
	for _, tc := range []struct {
		currency   string
		infoStatus int
		wantCent   bool
	}{
		{"USC", http.StatusOK, true},
		{"euc", http.StatusOK, true},
		{"USD Cent", http.StatusOK, true},
		{"USD", http.StatusOK, false},
		{"EUR", http.StatusOK, false},
		{"", http.StatusOK, false},
		{"USC", http.StatusBadGateway, false},
	} {
		bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var data map[string]any
			switch {
			case r.URL.Path == "/api/v1/connect":
				data = map[string]any{"session_id": "s1"}
			case strings.HasSuffix(r.URL.Path, "/account-info"):
				if tc.infoStatus != http.StatusOK {
					w.WriteHeader(tc.infoStatus)
					return
				}
				data = map[string]any{"balance": 1000.0, "equity": 1000.0, "currency": tc.currency}
			default:
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
		}))

		err := newTestMetaTrader(t, bridge.URL, "Broker-Live").TestConnection(context.Background())
		bridge.Close()
		if got := errors.Is(err, ErrCentAccount); got != tc.wantCent {
			t.Errorf("currency %q, account-info %d: TestConnection = %v, want cent refusal %v", tc.currency, tc.infoStatus, err, tc.wantCent)
		}
		if !tc.wantCent && err != nil {
			t.Errorf("currency %q, account-info %d: TestConnection = %v, want nil", tc.currency, tc.infoStatus, err)
		}
	}
}
