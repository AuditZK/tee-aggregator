package grpc

import (
	"context"
	"strings"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/service"
)

// The range cap held only when both bounds were given: one bound alone took
// the other's default after the check, so a start years back went through.
func TestGetPerformanceMetrics_OneBoundStillHonoursTheRangeCap(t *testing.T) {
	s := &Server{metricsSvc: &service.MetricsService{}}
	cases := map[string]*pb.PerformanceMetricsRequest{
		"start alone, years back":     {StartDate: time.Now().AddDate(-6, 0, 0).UnixMilli()},
		"end alone, years ahead":      {EndDate: time.Now().AddDate(6, 0, 0).UnixMilli()},
		"start after the default end": {StartDate: time.Now().Add(48 * time.Hour).UnixMilli()},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			req.UserUid = "user_synthetic1234567890"
			resp, err := s.GetPerformanceMetrics(context.Background(), req)
			if err != nil {
				t.Fatalf("GetPerformanceMetrics: %v", err)
			}
			if resp.Success || !strings.Contains(resp.Error, "date") {
				t.Fatalf("response = %+v, want the range refused", resp)
			}
		})
	}
}
