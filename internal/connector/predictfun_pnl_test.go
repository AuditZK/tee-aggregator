package connector

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The hourly series always holds the last day of an account that has one: an
// empty answer is a failed read, and reading it as a zero PnL would turn the
// account's whole PnL into a capital flow.
func TestPredictFunCumulativePnL_EmptyHourlySeriesIsNotZero(t *testing.T) {
	p, _ := newPredictFunFake(t, map[string]string{
		"/account/" + predictFunTestWallet + "/pnl?period=1d": `{"success":true,"data":{"period":"1d","points":[]}}`,
	})
	if _, err := p.CumulativePnL(context.Background(), time.Now().Add(-2*time.Hour)); !errors.Is(err, ErrPnLNotCovered) {
		t.Fatalf("CumulativePnL on an empty hourly series = %v, want ErrPnLNotCovered", err)
	}
}
