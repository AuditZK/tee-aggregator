package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/service"
	"go.uber.org/zap"
)

type severalAccounts struct {
	fakeHandlerConnectionService
	err error
}

func (c *severalAccounts) Create(_ context.Context, req *service.CreateConnectionRequest) error {
	if req.AllAccounts {
		req.Created = []service.CreatedConnection{{Label: "Growth", RebuildRequested: true}, {Label: "Income"}}
	}
	return c.err
}

func TestConnectCredentialsHandler_AllAccounts(t *testing.T) {
	ecies, err := encryption.NewECIES()
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{logger: zap.NewNop(), connSvc: &severalAccounts{}, eciesSvc: ecies}
	for _, all := range []bool{false, true} {
		raw, err := json.Marshal(map[string]any{
			"user_uid": "user_abc1234567890", "exchange": "ibkr", "label": "main", "all_accounts": all,
			"encrypted": sealCredentials(t, ecies, `{"api_key":"synthetic-key","api_secret":"synthetic-secret"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		h.ConnectCredentials(rr, httptest.NewRequest(http.MethodPost, "/api/v1/credentials/connect", bytes.NewReader(raw)))
		got, present := decodeJSONBody(t, rr.Body.Bytes())["connections"]
		if rr.Code != http.StatusOK || present != all {
			t.Fatalf("all_accounts %v: status %d, body %s", all, rr.Code, rr.Body)
		}
		want := []any{
			map[string]any{"label": "Growth", "rebuildHistoryRequested": true},
			map[string]any{"label": "Income", "rebuildHistoryRequested": false},
		}
		if all && !reflect.DeepEqual(got, want) {
			t.Fatalf("connections = %v", got)
		}
	}
}

func TestConnectCredentialsHandler_NamesTheConnectionsAlreadyThere(t *testing.T) {
	ecies, err := encryption.NewECIES()
	if err != nil {
		t.Fatal(err)
	}
	h := &Handler{logger: zap.NewNop(), connSvc: &severalAccounts{err: service.ErrConnectionAlreadyExists}, eciesSvc: ecies}
	raw, err := json.Marshal(map[string]any{
		"user_uid": "user_abc1234567890", "exchange": "ibkr", "all_accounts": true,
		"encrypted": sealCredentials(t, ecies, `{"api_key":"synthetic-key","api_secret":"synthetic-secret"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	h.ConnectCredentials(rr, httptest.NewRequest(http.MethodPost, "/api/v1/credentials/connect", bytes.NewReader(raw)))
	body := decodeJSONBody(t, rr.Body.Bytes())
	if names, _ := body["connections"].([]any); rr.Code != http.StatusOK || len(names) != 2 || body["error"] != service.ExistingConnectionNoopMessage {
		t.Fatalf("status %d, body %s", rr.Code, rr.Body)
	}
}
