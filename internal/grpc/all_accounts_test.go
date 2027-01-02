package grpc

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/service"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type severalAccounts struct {
	fakeConnectionService
	user   string
	places *int
	err    error
}

func (s *severalAccounts) created() []service.CreatedConnection {
	return []service.CreatedConnection{{Label: "Growth", RebuildRequested: true}, {Label: "Income"}}
}

func (s *severalAccounts) Create(_ context.Context, req *service.CreateConnectionRequest) error {
	if req.AllAccounts {
		req.Created = s.created()
	}
	return nil
}

func (s *severalAccounts) ConnectRemainingAccounts(_ context.Context, userUID, _, _ string, places *int) ([]service.CreatedConnection, error) {
	s.user, s.places = userUID, places
	if s.err != nil {
		return nil, s.err
	}
	return s.created(), nil
}

func wantConnections(t *testing.T, got []*pb.CreatedConnection) {
	t.Helper()
	if len(got) != 2 || got[0].Label != "Growth" || !got[0].RebuildHistoryRequested || got[1].Label != "Income" || got[1].RebuildHistoryRequested {
		t.Fatalf("connections = %v", got)
	}
}

func TestCreateUserConnection_AllAccounts(t *testing.T) {
	client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{ConnSvc: &severalAccounts{}}, ServerOptions{}))
	defer cleanup()
	req := placesRequest("main")
	resp, err := client.CreateUserConnection(context.Background(), req)
	if err != nil || len(resp.Connections) != 0 {
		t.Fatalf("without the option: %v, error %v", resp, err)
	}
	req.AllAccounts = true
	if resp, err = client.CreateUserConnection(context.Background(), req); err != nil || !resp.Success {
		t.Fatalf("with the option: %v, error %v", resp, err)
	}
	wantConnections(t, resp.Connections)
}

func TestConnectRemainingAccounts(t *testing.T) {
	secret := []byte("test-secret-32-bytes-exactly!!!!")
	fake := &severalAccounts{}
	client := authenticatedClient(t, NewServer(zap.NewNop(), Services{ConnSvc: fake}, ServerOptions{JWTSecret: secret}))
	req := &pb.ConnectRemainingAccountsRequest{UserUid: "user_someoneelse123", Exchange: "ibkr", Label: "main"}

	if _, err := client.ConnectRemainingAccounts(context.Background(), req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("without a token: %v, want Unauthenticated", err)
	}
	ctx := bearer(t, secret, map[string]any{"sub": placesUser, "aud": auth.RequiredAudience, "exp": time.Now().Add(time.Minute).Unix(), "places": 5})
	resp, err := client.ConnectRemainingAccounts(ctx, req)
	if err != nil || !resp.Success {
		t.Fatalf("response %v, error %v", resp, err)
	}
	wantConnections(t, resp.Connections)
	if fake.user != placesUser || fake.places == nil || *fake.places != 5 {
		t.Fatalf("called for %q with places %v, want the token's", fake.user, fake.places)
	}

	fake.err = service.ErrPlanPlacesExceeded
	if resp, err = client.ConnectRemainingAccounts(ctx, req); err != nil || resp.Success || resp.Error != "plan_places_exceeded" {
		t.Fatalf("no place left: %v, error %v", resp, err)
	}
	fake.err = errors.New("account U1000001 unreadable")
	if resp, err = client.ConnectRemainingAccounts(ctx, req); err != nil || resp.Success || resp.Error == "" {
		t.Fatalf("failure: %v, error %v", resp, err)
	}
	if _, err := client.ConnectRemainingAccounts(ctx, &pb.ConnectRemainingAccountsRequest{Exchange: "ibkr", Label: "a/b"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("label with a separator: %v, want InvalidArgument", err)
	}
}
