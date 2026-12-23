package service

import (
	"fmt"
	"testing"

	"github.com/trackrecord/enclave/internal/errsanitize"
)

func TestLabelHoldsOtherAccountReachesTheClientAsItsOwnMessage(t *testing.T) {
	for _, err := range []error{
		ErrLabelHoldsOtherAccount,
		fmt.Errorf("create connection: %w", ErrLabelHoldsOtherAccount),
	} {
		if got := errsanitize.Category(err.Error()); got != errsanitize.MsgLabelHoldsOtherAccount {
			t.Fatalf("category of %q = %q, want MsgLabelHoldsOtherAccount", err, got)
		}
	}
}
