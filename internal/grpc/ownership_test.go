package grpc

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/signing"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	grpcOwnershipUser   = "user_owner1234567890"
	grpcOwnershipVictim = "user_victim1234567890"
)

var (
	grpcOwnershipAddr = "0x" + strings.Repeat("ab", 20)
	grpcOwnershipSig  = "0x" + strings.Repeat("cd", 65)
)

type fakeGRPCOwnership struct {
	err     error
	userUID string
	calls   int
}

func (f *fakeGRPCOwnership) List(_ context.Context, userUID string) ([]service.ConnectionOwnership, error) {
	f.calls++
	f.userUID = userUID
	at := time.Date(2030, 1, 1, 0, 1, 0, 0, time.UTC)
	return []service.ConnectionOwnership{{Exchange: "lighter", Label: "main", Ownership: signing.OwnershipProven,
		Method: service.OwnershipMethodWalletSignature, ProvedAt: &at, ProofSupported: true}}, f.err
}

func (f *fakeGRPCOwnership) Challenge(_ context.Context, userUID, _, _, _ string) (ownership.Challenge, error) {
	f.calls++
	f.userUID = userUID
	return ownership.Challenge{Message: "synthetic challenge", ExpiresAt: time.Date(2030, 1, 1, 0, 5, 0, 0, time.UTC)}, f.err
}

func (f *fakeGRPCOwnership) Prove(_ context.Context, userUID, exchange, label, _, _ string) (service.ConnectionOwnership, error) {
	f.calls++
	f.userUID = userUID
	return service.ConnectionOwnership{Exchange: exchange, Label: label, Ownership: signing.OwnershipProven,
		Method: service.OwnershipMethodMasterSignature, ProofSupported: true}, f.err
}

func TestGRPCOwnershipUsesTheJWTUser(t *testing.T) {
	fake := &fakeGRPCOwnership{}
	s := &Server{logger: zap.NewNop(), ownershipSvc: fake}
	ctx := auth.WithUserUID(context.Background(), grpcOwnershipUser)

	list, err := s.ListConnectionOwnership(ctx, &pb.ConnectionOwnershipRequest{UserUid: grpcOwnershipVictim})
	if err != nil || !list.Success || len(list.Connections) != 1 {
		t.Fatalf("list = %+v, %v", list, err)
	}
	if c := list.Connections[0]; c.Ownership != signing.OwnershipProven || c.ProvedAt != "2030-01-01T00:01:00Z" || !c.ProofSupported {
		t.Errorf("listed = %+v", c)
	}
	if fake.userUID != grpcOwnershipUser {
		t.Errorf("service saw %q, want the JWT user", fake.userUID)
	}

	ch, err := s.RequestOwnershipChallenge(ctx, &pb.OwnershipChallengeRequest{
		UserUid: grpcOwnershipVictim, Exchange: "hyperliquid", Label: "main", Address: grpcOwnershipAddr,
	})
	if err != nil || !ch.Success || ch.Message != "synthetic challenge" || ch.ExpiresAt != "2030-01-01T00:05:00Z" {
		t.Fatalf("challenge = %+v, %v", ch, err)
	}

	proof, err := s.SubmitOwnershipProof(ctx, &pb.OwnershipProofRequest{
		Exchange: "hyperliquid", Label: "main", Message: "synthetic challenge", Signature: grpcOwnershipSig,
	})
	if err != nil || !proof.Success || proof.Connection.Method != service.OwnershipMethodMasterSignature {
		t.Fatalf("proof = %+v, %v", proof, err)
	}
	if fake.userUID != grpcOwnershipUser {
		t.Errorf("service saw %q, want the JWT user", fake.userUID)
	}
}

func TestGRPCOwnershipRejectsInvalidInput(t *testing.T) {
	fake := &fakeGRPCOwnership{}
	s := &Server{logger: zap.NewNop(), ownershipSvc: fake}
	ctx := auth.WithUserUID(context.Background(), grpcOwnershipUser)

	_, err := s.RequestOwnershipChallenge(ctx, &pb.OwnershipChallengeRequest{Exchange: "hyperliquid", Label: "main", Address: "0x12"})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad address: %v", err)
	}
	_, err = s.SubmitOwnershipProof(ctx, &pb.OwnershipProofRequest{Exchange: "hyperliquid", Label: "main", Message: "m", Signature: "0x00"})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad signature: %v", err)
	}
	_, err = s.ListConnectionOwnership(context.Background(), &pb.ConnectionOwnershipRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("no user: %v", err)
	}
	if fake.calls != 0 {
		t.Errorf("service reached %d times with invalid input", fake.calls)
	}
}

func TestGRPCOwnershipReturnsStableCodes(t *testing.T) {
	ctx := auth.WithUserUID(context.Background(), grpcOwnershipUser)
	req := &pb.OwnershipProofRequest{Exchange: "polymarket", Label: "main", Message: "m", Signature: grpcOwnershipSig}
	for _, tc := range []struct {
		err  error
		code string
	}{
		{service.ErrOwnershipNotControlled, service.OwnershipCodeSignerNotOwner},
		{ownership.ErrBadSignature, service.OwnershipCodeBadSignature},
		{service.ErrOwnershipRateLimited, service.OwnershipCodeRateLimited},
	} {
		s := &Server{logger: zap.NewNop(), ownershipSvc: &fakeGRPCOwnership{err: fmt.Errorf("prove: %w", tc.err)}}
		resp, err := s.SubmitOwnershipProof(ctx, req)
		if err != nil || resp.Success || resp.Code != tc.code || resp.Connection != nil {
			t.Errorf("%v: %+v, %v", tc.err, resp, err)
		}
	}
}

func TestGRPCOwnershipNeverLeaksTheError(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	s := &Server{logger: zap.New(core), ownershipSvc: &fakeGRPCOwnership{err: errors.New("pq: 10.0.0.7:5432 exchange_connections")}}
	ctx := auth.WithUserUID(context.Background(), grpcOwnershipUser)

	resp, err := s.RequestOwnershipChallenge(ctx, &pb.OwnershipChallengeRequest{Exchange: "lighter", Label: "main", Address: grpcOwnershipAddr})
	if err != nil || resp.Code != service.OwnershipCodeInternal {
		t.Fatalf("%+v, %v", resp, err)
	}
	for _, leak := range []string{"10.0.0.7", "exchange_connections", "pq:"} {
		if strings.Contains(resp.Error, leak) || strings.Contains(resp.Message, leak) {
			t.Errorf("response carries %q: %+v", leak, resp)
		}
	}
	if logs.Len() != 1 {
		t.Errorf("internal failure logged %d times", logs.Len())
	}
}

func TestGRPCOwnershipWithoutService(t *testing.T) {
	s := &Server{logger: zap.NewNop()}
	ctx := auth.WithUserUID(context.Background(), grpcOwnershipUser)
	resp, err := s.ListConnectionOwnership(ctx, &pb.ConnectionOwnershipRequest{})
	if err != nil || resp.Code != service.OwnershipCodeUnavailable {
		t.Fatalf("%+v, %v", resp, err)
	}
}

func TestOwnershipRoutesRequireJWT(t *testing.T) {
	for _, m := range []string{
		"/enclave.EnclaveService/ListConnectionOwnership",
		"/enclave.EnclaveService/RequestOwnershipChallenge",
		"/enclave.EnclaveService/SubmitOwnershipProof",
	} {
		if !methodsRequireJWT[m] {
			t.Errorf("%s is not behind the JWT", m)
		}
	}
}

func TestMapExchangeDetailsCarriesOwnership(t *testing.T) {
	details := []signing.ExchangeInfo{
		{Name: "binance"},
		{Name: "hyperliquid", Ownership: signing.OwnershipProven},
	}
	got := mapExchangeDetails(details, []string{"binance", "hyperliquid"}, signing.PayloadVersion)
	if got[0].Ownership != signing.OwnershipCredentialed || got[1].Ownership != signing.OwnershipProven {
		t.Errorf("1.11 details = %+v", got)
	}
	legacy := mapExchangeDetails(details, []string{"binance", "hyperliquid"}, "1.10")
	if legacy[1].Ownership != signing.OwnershipUnproven {
		t.Errorf("a pre-ownership report read as %q", legacy[1].Ownership)
	}
}
