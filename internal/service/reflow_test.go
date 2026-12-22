package service

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestReflowRefusesBalanceReconciledVenues(t *testing.T) {
	from := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	s := &SyncService{}
	for _, exchange := range []string{"ig", "ig_demo", "IG"} {
		t.Run(exchange, func(t *testing.T) {
			_, err := s.ReflowCashflows(context.Background(), "user-synthetic", exchange, "main", from, from.AddDate(0, 0, 7), false)
			if err == nil || !strings.Contains(err.Error(), "reconciled") {
				t.Fatalf("err = %v, want the reflow refused", err)
			}
		})
	}
}
