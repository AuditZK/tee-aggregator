package grpc

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/errsanitize"
	"github.com/trackrecord/enclave/internal/service"
	"go.uber.org/zap"
	gogrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const placesUser = "user_abc1234567890"

func bearer(t *testing.T, secret []byte, claims map[string]any) context.Context {
	t.Helper()
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signed := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signed))
	token := signed + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
}

func placesRequest(label string) *pb.CreateUserConnectionRequest {
	return &pb.CreateUserConnectionRequest{
		UserUid: placesUser, Exchange: "exness", Label: label, ApiKey: "synthetic-key", ApiSecret: "synthetic-secret",
	}
}

func TestCreateUserConnection_PlacesOfTheToken(t *testing.T) {
	secret := []byte("test-secret-32-bytes-exactly!!!!")
	fake := &fakeConnectionService{}
	srv := NewServer(zap.NewNop(), Services{ConnSvc: fake}, ServerOptions{JWTSecret: secret})
	client := authenticatedClient(t, srv)
	claims := func(aud string, extra map[string]any) map[string]any {
		out := map[string]any{"sub": placesUser, "aud": aud, "exp": time.Now().Add(time.Minute).Unix()}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}

	if _, err := client.CreateUserConnection(bearer(t, secret, claims(auth.RequiredAudience, map[string]any{"places": 5})), placesRequest("main")); err != nil {
		t.Fatal(err)
	}
	if fake.lastReq == nil || fake.lastReq.Places == nil || *fake.lastReq.Places != 5 {
		t.Fatalf("places not handed to the service: %+v", fake.lastReq)
	}

	if _, err := client.CreateUserConnection(bearer(t, secret, claims(auth.RequiredAudience, nil)), placesRequest("main")); err != nil {
		t.Fatal(err)
	}
	if fake.lastReq.Places != nil {
		t.Fatalf("places = %d without the claim, want none", *fake.lastReq.Places)
	}

	fake.lastReq = nil
	_, err := client.CreateUserConnection(bearer(t, secret, claims(auth.ConnectAudience, map[string]any{"places": 5})), placesRequest("main"))
	if status.Code(err) != codes.Unauthenticated || fake.lastReq != nil {
		t.Fatalf("a connect token opened gRPC: err %v, request %+v", err, fake.lastReq)
	}
	md, _ := metadata.FromOutgoingContext(bearer(t, secret, claims(auth.ConnectAudience, nil)))
	for method := range methodsRequireJWT {
		_, err := srv.authInterceptor(metadata.NewIncomingContext(context.Background(), md), nil,
			&gogrpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) { return nil, nil })
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: a connect token got %v, want Unauthenticated", method, err)
		}
	}
}

// authenticatedClient reaches srv through the interceptors production runs.
func authenticatedClient(t *testing.T, srv *Server) pb.EnclaveServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := gogrpc.NewServer(srv.serverOptions(nil)...)
	pb.RegisterEnclaveServiceServer(grpcServer, srv)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := gogrpc.NewClient(lis.Addr().String(), gogrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewEnclaveServiceClient(conn)
}

func TestCreateUserConnection_EmptyLabelTakesTheDefault(t *testing.T) {
	for _, label := range []string{"", "  "} {
		fake := &fakeConnectionService{}
		client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: fake}, ServerOptions{}))
		resp, err := client.CreateUserConnection(context.Background(), placesRequest(label))
		cleanup()
		if err != nil || !resp.Success {
			t.Fatalf("label %q: err %v, response %+v", label, err, resp)
		}
		if fake.lastReq.Label != "mt5 account" {
			t.Fatalf("label %q resolved to %q, want the normalized exchange's default", label, fake.lastReq.Label)
		}
	}
}

func TestCreateUserConnection_ResolvedLabelIsStillValidated(t *testing.T) {
	fake := &fakeConnectionService{}
	client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: fake}, ServerOptions{}))
	defer cleanup()
	resp, err := client.CreateUserConnection(context.Background(), placesRequest("bad\x01label"))
	if err == nil && resp.Success || fake.lastReq != nil {
		t.Fatalf("an invalid label reached the service: err %v, response %+v", err, resp)
	}
}

// The gateway compares the string for equality.
func TestCreateUserConnection_RefusalIsTheBareCode(t *testing.T) {
	for _, env := range []string{"production", "development"} {
		for want, refusal := range map[string]error{
			"plan_places_exceeded": service.ErrPlanPlacesExceeded,
			"label_case_variant":   service.ErrLabelCaseVariant,
			"connection_paused":    service.ErrConnectionPaused,
			"start_month_settled":  service.ErrStartMonthSettled,
		} {
			t.Run(env+"/"+want, func(t *testing.T) {
				t.Setenv("NODE_ENV", env)
				fake := &fakeConnectionService{createErr: fmt.Errorf("create: %w", refusal)}
				client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: fake}, ServerOptions{}))
				defer cleanup()
				resp, err := client.CreateUserConnection(context.Background(), placesRequest("main"))
				if err != nil {
					t.Fatal(err)
				}
				if resp.Success || resp.Error != want {
					t.Fatalf("success %v, error %q, want %q", resp.Success, resp.Error, want)
				}
			})
		}
	}
}

// Production sends the fixed sentence, development the code it starts with.
func TestCreateUserConnection_AccountRefusals(t *testing.T) {
	for _, tc := range []struct {
		err            error
		code, sentence string
	}{
		{service.ErrBrokerAccountsChanged, "broker_accounts_changed: ", errsanitize.MsgBrokerAccountsChanged},
		{service.ErrBrokerAccountMeasured, "broker_account_already_connected: ", errsanitize.MsgBrokerAccountMeasured},
		{service.ErrLabelHoldsOtherAccount, "label_holds_other_account: ", errsanitize.MsgLabelHoldsOtherAccount},
		{service.ErrLabelHoldsReportDays, "label_holds_report_days: ", errsanitize.MsgLabelHoldsReportDays},
		{service.ErrAccountUnread, "account_unread: ", errsanitize.MsgAccountUnread},
	} {
		for _, env := range []string{"production", "development"} {
			t.Run(env+"/"+tc.code, func(t *testing.T) {
				t.Setenv("NODE_ENV", env)
				client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: &fakeConnectionService{createErr: tc.err}}, ServerOptions{}))
				defer cleanup()
				resp, err := client.CreateUserConnection(context.Background(), placesRequest("main"))
				if err != nil {
					t.Fatal(err)
				}
				ok := resp.Error == tc.sentence
				if env == "development" {
					ok = strings.HasPrefix(resp.Error, tc.code)
				}
				if resp.Success || !ok {
					t.Fatalf("success %v, error %q", resp.Success, resp.Error)
				}
			})
		}
	}
}

func TestCreateUserConnection_TellsWhetherAnImportFollows(t *testing.T) {
	client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: &refusesImport{}}, ServerOptions{}))
	defer cleanup()
	req := placesRequest("main")
	req.RebuildHistory = true
	resp, err := client.CreateUserConnection(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.RebuildHistoryRequested == nil || *resp.RebuildHistoryRequested {
		t.Fatalf("rebuild_history_requested = %v, want an explicit false", resp.RebuildHistoryRequested)
	}
}

type refusesImport struct{ fakeConnectionService }

func (*refusesImport) Create(_ context.Context, req *service.CreateConnectionRequest) error {
	req.RebuildHistory = false
	return nil
}
