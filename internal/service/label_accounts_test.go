package service

import (
	"fmt"
	"testing"

	"github.com/trackrecord/enclave/internal/errsanitize"
)

func TestLabelRefusalsReachTheClientAsTheirOwnMessage(t *testing.T) {
	for refusal, want := range map[error]string{
		ErrLabelHoldsOtherAccount: errsanitize.MsgLabelHoldsOtherAccount,
		ErrLabelHoldsReportDays:   errsanitize.MsgLabelHoldsReportDays,
	} {
		for _, err := range []error{refusal, fmt.Errorf("create connection: %w", refusal)} {
			if got := errsanitize.Category(err.Error()); got != want {
				t.Errorf("category of %q = %q, want %q", err, got, want)
			}
		}
	}
}
