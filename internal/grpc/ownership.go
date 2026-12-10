package grpc

import (
	"context"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/validation"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ownershipService interface {
	List(ctx context.Context, userUID string) ([]service.ConnectionOwnership, error)
	Challenge(ctx context.Context, userUID, exchange, label, signerAddress string) (ownership.Challenge, error)
	Prove(ctx context.Context, userUID, exchange, label, message, signature string) (service.ConnectionOwnership, error)
}

// ownershipFailure is the client-facing rendering of a refused ownership
// call; anything unexpected is logged here and reaches the client as
// internal_error only.
func (s *Server) ownershipFailure(method string, err error) service.OwnershipFailure {
	f := service.OwnershipFailureOf(err)
	if f.Code == service.OwnershipCodeInternal {
		s.logger.Error("ownership request failed", zap.String("method", method), zap.Error(err))
	}
	return f
}

var unavailableOwnership = service.OwnershipFailureOf(service.ErrOwnershipUnavailable)

// ListConnectionOwnership implements EnclaveService.
func (s *Server) ListConnectionOwnership(ctx context.Context, req *pb.ConnectionOwnershipRequest) (*pb.ConnectionOwnershipResponse, error) {
	userUID := resolveUserUID(ctx, req.UserUid)
	if err := validation.ValidateUserUID(userUID); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.ownershipSvc == nil {
		return &pb.ConnectionOwnershipResponse{Error: unavailableOwnership.Message, Code: unavailableOwnership.Code}, nil
	}
	list, err := s.ownershipSvc.List(ctx, userUID)
	if err != nil {
		f := s.ownershipFailure("ListConnectionOwnership", err)
		return &pb.ConnectionOwnershipResponse{Error: f.Message, Code: f.Code}, nil
	}
	out := make([]*pb.ConnectionOwnership, 0, len(list))
	for _, c := range list {
		out = append(out, mapConnectionOwnership(c))
	}
	return &pb.ConnectionOwnershipResponse{Success: true, Connections: out}, nil
}

// RequestOwnershipChallenge implements EnclaveService.
func (s *Server) RequestOwnershipChallenge(ctx context.Context, req *pb.OwnershipChallengeRequest) (*pb.OwnershipChallengeResponse, error) {
	userUID := resolveUserUID(ctx, req.UserUid)
	if err := validation.ValidateOwnershipChallenge(&validation.OwnershipChallengeRequest{
		UserUID:  userUID,
		Exchange: req.Exchange,
		Label:    req.Label,
		Address:  req.Address,
	}); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.ownershipSvc == nil {
		return &pb.OwnershipChallengeResponse{Error: unavailableOwnership.Message, Code: unavailableOwnership.Code}, nil
	}
	ch, err := s.ownershipSvc.Challenge(ctx, userUID, req.Exchange, req.Label, req.Address)
	if err != nil {
		f := s.ownershipFailure("RequestOwnershipChallenge", err)
		return &pb.OwnershipChallengeResponse{Error: f.Message, Code: f.Code}, nil
	}
	return &pb.OwnershipChallengeResponse{
		Success:   true,
		Message:   ch.Message,
		ExpiresAt: ch.ExpiresAt.UTC().Format(time.RFC3339),
	}, nil
}

// SubmitOwnershipProof implements EnclaveService.
func (s *Server) SubmitOwnershipProof(ctx context.Context, req *pb.OwnershipProofRequest) (*pb.OwnershipProofResponse, error) {
	userUID := resolveUserUID(ctx, req.UserUid)
	if err := validation.ValidateOwnershipProof(&validation.OwnershipProofRequest{
		UserUID:   userUID,
		Exchange:  req.Exchange,
		Label:     req.Label,
		Message:   req.Message,
		Signature: req.Signature,
	}); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.ownershipSvc == nil {
		return &pb.OwnershipProofResponse{Error: unavailableOwnership.Message, Code: unavailableOwnership.Code}, nil
	}
	proven, err := s.ownershipSvc.Prove(ctx, userUID, req.Exchange, req.Label, req.Message, req.Signature)
	if err != nil {
		f := s.ownershipFailure("SubmitOwnershipProof", err)
		return &pb.OwnershipProofResponse{Error: f.Message, Code: f.Code}, nil
	}
	return &pb.OwnershipProofResponse{Success: true, Connection: mapConnectionOwnership(proven)}, nil
}

func mapConnectionOwnership(c service.ConnectionOwnership) *pb.ConnectionOwnership {
	out := &pb.ConnectionOwnership{
		Exchange:       c.Exchange,
		Label:          c.Label,
		Ownership:      c.Ownership,
		Method:         c.Method,
		ProofSupported: c.ProofSupported,
	}
	if c.ProvedAt != nil {
		out.ProvedAt = c.ProvedAt.UTC().Format(time.RFC3339)
	}
	return out
}
