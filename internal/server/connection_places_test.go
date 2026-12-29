package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/config"
	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/errsanitize"
	"github.com/trackrecord/enclave/internal/service"
	tlspkg "github.com/trackrecord/enclave/internal/tls"
	"go.uber.org/zap"
)

const placesUser = "user_abc1234567890"

func placesToken(t *testing.T, secret []byte, aud string, places any) string {
	t.Helper()
	claims := map[string]any{"sub": placesUser, "aud": aud, "exp": time.Now().Add(time.Minute).Unix()}
	if places != nil {
		claims["places"] = places
	}
	return makeHS256(t, secret, claims)
}

// The real mux is started: a route wired to the wrong wrapper must fail here.
func TestConnectTokenOpensOneRouteOnly(t *testing.T) {
	ecies, err := encryption.NewECIES()
	if err != nil {
		t.Fatal(err)
	}
	keygen, err := tlspkg.NewKeyGenerator()
	if err != nil {
		t.Fatal(err)
	}
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()

	secret := []byte("test-secret-32-bytes-exactly!!!!")
	fake := &fakeHandlerConnectionService{}
	srv := New(&config.Config{Env: "development", RESTPort: port, EnableLegacyREST: true}, zap.NewNop(), nil)
	srv.SetJWTSecret(secret)
	srv.SetHandler(&Handler{logger: zap.NewNop(), connSvc: fake, eciesSvc: ecies, tlsKeygen: keygen})
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-stopped })

	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} // #nosec G402 -- self-signed loopback test server
	base := fmt.Sprintf("https://127.0.0.1:%d", port)
	for i := 0; ; i++ {
		resp, err := client.Get(base + "/health")
		if err == nil {
			_ = resp.Body.Close()
			break
		}
		if i == 50 {
			t.Fatalf("server never answered: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	call := func(path, token string, body []byte) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, base+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	connectBody, err := json.Marshal(map[string]any{
		"exchange": "binance", "label": "main",
		"encrypted": sealCredentials(t, ecies, `{"api_key":"synthetic-key","api_secret":"synthetic-secret"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, aud := range []string{auth.ConnectAudience, auth.RequiredAudience} {
		fake.lastReq = nil
		if code := call("/api/v1/credentials/connect", placesToken(t, secret, aud, 5), connectBody); code != http.StatusOK {
			t.Fatalf("audience %s on the connect route: status %d", aud, code)
		}
		if fake.lastReq == nil || fake.lastReq.UserUID != placesUser || fake.lastReq.Places == nil || *fake.lastReq.Places != 5 {
			t.Fatalf("audience %s: request %+v, want the token's user and places", aud, fake.lastReq)
		}
	}
	connect := placesToken(t, secret, auth.ConnectAudience, 5)
	for _, path := range []string{
		portfoliosPath, portfoliosPath + "/x", ownershipPath, ownershipChallengePath, ownershipProofPath,
		"/api/v1/connection", "/api/v1/sync", "/api/v1/metrics", "/api/v1/snapshots", "/api/v1/history/rebuilt", "/api/v1/report",
	} {
		if code := call(path, connect, []byte("{}")); code != http.StatusUnauthorized {
			t.Errorf("%s: a connect token got status %d, want 401", path, code)
		}
	}
}

type connectRoute struct {
	name string
	call func(ctx context.Context, fake *fakeHandlerConnectionService, label string) *httptest.ResponseRecorder
}

func connectRoutes(t *testing.T) []connectRoute {
	ecies, err := encryption.NewECIES()
	if err != nil {
		t.Fatal(err)
	}
	send := func(ctx context.Context, handle http.HandlerFunc, body map[string]any) *httptest.ResponseRecorder {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rr := httptest.NewRecorder()
		handle(rr, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw)).WithContext(ctx))
		return rr
	}
	return []connectRoute{
		{"credentials connect", func(ctx context.Context, fake *fakeHandlerConnectionService, label string) *httptest.ResponseRecorder {
			h := &Handler{logger: zap.NewNop(), connSvc: fake, eciesSvc: ecies}
			return send(ctx, h.ConnectCredentials, map[string]any{
				"user_uid": placesUser, "exchange": "exness", "label": label, "rebuild_history": true,
				"encrypted": sealCredentials(t, ecies, `{"api_key":"synthetic-key","api_secret":"synthetic-secret"}`),
			})
		}},
		{"plain connection", func(ctx context.Context, fake *fakeHandlerConnectionService, label string) *httptest.ResponseRecorder {
			h := &Handler{logger: zap.NewNop(), connSvc: fake}
			return send(ctx, h.CreateUserConnection, map[string]any{
				"user_uid": placesUser, "exchange": "exness", "label": label, "rebuild_history": true,
				"api_key": "synthetic-key", "api_secret": "synthetic-secret",
			})
		}},
	}
}

// The gateway compares the string for equality.
func TestRESTPlaceRefusalIsTheBareCode(t *testing.T) {
	for _, env := range []string{"production", "development"} {
		for _, route := range connectRoutes(t) {
			for _, tc := range []struct {
				err    error
				code   string
				status int
			}{
				{service.ErrPlanPlacesExceeded, "plan_places_exceeded", http.StatusForbidden},
				{service.ErrLabelCaseVariant, "label_case_variant", http.StatusConflict},
				{service.ErrConnectionPaused, "connection_paused", http.StatusConflict},
				{service.ErrStartMonthSettled, "start_month_settled", http.StatusConflict},
			} {
				t.Run(env+"/"+route.name+"/"+tc.code, func(t *testing.T) {
					t.Setenv("ENV", env)
					t.Setenv("NODE_ENV", env)
					rr := route.call(context.Background(), &fakeHandlerConnectionService{createErr: fmt.Errorf("create: %w", tc.err)}, "main")
					body := decodeJSONBody(t, rr.Body.Bytes())
					if rr.Code != tc.status || body["error"] != tc.code || body["success"] == true {
						t.Fatalf("status %d, body %v, want %d with error %q", rr.Code, body, tc.status, tc.code)
					}
				})
			}
		}
	}
}

func TestRESTBrokerAccountRefusals(t *testing.T) {
	for _, env := range []string{"production", "development"} {
		for _, route := range connectRoutes(t) {
			for _, tc := range []struct {
				err     error
				message string
				status  int
			}{
				{service.ErrBrokerAccountsChanged, errsanitize.MsgBrokerAccountsChanged, http.StatusConflict},
				{service.ErrBrokerAccountMeasured, errsanitize.MsgBrokerAccountMeasured, http.StatusConflict},
				{service.ErrLabelHoldsOtherAccount, errsanitize.MsgLabelHoldsOtherAccount, http.StatusConflict},
				{service.ErrLabelHoldsReportDays, errsanitize.MsgLabelHoldsReportDays, http.StatusConflict},
				{service.ErrAccountUnread, errsanitize.MsgAccountUnread, http.StatusServiceUnavailable},
			} {
				t.Run(env+"/"+route.name+"/"+tc.message, func(t *testing.T) {
					t.Setenv("ENV", env)
					t.Setenv("NODE_ENV", env)
					rr := route.call(context.Background(), &fakeHandlerConnectionService{createErr: fmt.Errorf("create: %w", tc.err)}, "main")
					body := decodeJSONBody(t, rr.Body.Bytes())
					if rr.Code != tc.status || body["error"] != tc.message || body["success"] == true {
						t.Fatalf("status %d, body %v, want %d with %q", rr.Code, body, tc.status, tc.message)
					}
				})
			}
		}
	}
}

func TestRESTConnectHandsOverPlacesAndTheDefaultLabel(t *testing.T) {
	places := 5
	for _, route := range connectRoutes(t) {
		t.Run(route.name, func(t *testing.T) {
			fake := &fakeHandlerConnectionService{}
			rr := route.call(auth.WithPlaces(context.Background(), &places), fake, "  ")
			if rr.Code != http.StatusOK || fake.lastReq == nil {
				t.Fatalf("status %d, body %s", rr.Code, strings.TrimSpace(rr.Body.String()))
			}
			if fake.lastReq.Label != "mt5 account" {
				t.Errorf("label %q, want the normalized exchange's default", fake.lastReq.Label)
			}
			if fake.lastReq.Places == nil || *fake.lastReq.Places != 5 {
				t.Errorf("places %v, want the token's", fake.lastReq.Places)
			}
			if got := decodeJSONBody(t, rr.Body.Bytes())["rebuildHistoryRequested"]; got != true {
				t.Errorf("rebuildHistoryRequested = %v, want true", got)
			}
			fake = &fakeHandlerConnectionService{}
			if route.call(context.Background(), fake, "main"); fake.lastReq.Places != nil {
				t.Errorf("places %d without the claim, want none", *fake.lastReq.Places)
			}
		})
	}
}
