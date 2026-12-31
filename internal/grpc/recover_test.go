package grpc

import (
	"context"
	"strings"
	"testing"

	"go.uber.org/zap"
	gogrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoverInterceptor_PanicBecomesInternal(t *testing.T) {
	srv := &Server{logger: zap.NewNop()}
	resp, err := srv.recoverInterceptor(context.Background(), nil, &gogrpc.UnaryServerInfo{FullMethod: "/x/Y"},
		func(context.Context, interface{}) (interface{}, error) { panic("synthetic") })
	if resp != nil || status.Code(err) != codes.Internal || strings.Contains(err.Error(), "synthetic") {
		t.Fatalf("got %v, %v, want an Internal error without the panic text", resp, err)
	}
}
