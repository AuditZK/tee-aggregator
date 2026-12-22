package connector

import (
	"encoding/json"
	"testing"
)

// cTraderDepositJSON is a $1000 deposit on an account holding $25.
const cTraderDepositJSON = `{"ctidTraderAccountId":10000001,"depositWithdraw":[{"operationType":0,"balanceHistoryId":70000001,"balance":102500,"delta":100000,"changeBalanceTimestamp":1773102000000,"moneyDigits":2}]}`

// cTraderRoundTripJSON is a half-lot EURUSD short that follows that deposit and
// takes the account from 1025 to 998.50. It opens at 00:45 and closes at 23:15
// on 2026-03-10 UTC: days cut at any other hour would split it.
const cTraderRoundTripJSON = `{"deal":[{"dealId":90000002,"positionId":80000001,"volume":5000000,"filledVolume":5000000,"symbolId":1,"executionTimestamp":1773184500000,"executionPrice":1.1004,"tradeSide":1,"dealStatus":2,"commission":-250,"closePositionDetail":{"grossProfit":-2000,"swap":-150,"commission":-500,"balance":99850,"moneyDigits":2},"moneyDigits":2},{"dealId":90000001,"positionId":80000001,"volume":5000000,"filledVolume":5000000,"symbolId":1,"executionTimestamp":1773103500000,"executionPrice":1.1,"tradeSide":2,"dealStatus":2,"commission":-250,"moneyDigits":2}]}`

func cTraderRoundTrip(t *testing.T) (closing, opening cTraderDeal) {
	t.Helper()
	var resp struct {
		Deal []cTraderDeal `json:"deal"`
	}
	if err := json.Unmarshal([]byte(cTraderRoundTripJSON), &resp); err != nil {
		t.Fatalf("unmarshal deals: %v", err)
	}
	return resp.Deal[0], resp.Deal[1]
}

// Gross profit, swap and commission arrive signed from the account's side. The
// realized PnL used to subtract the (already negative) costs and reported this
// losing round trip as a gain.
func TestCTraderDeal_RealizedPnLIsTheBalanceMove(t *testing.T) {
	closing, opening := cTraderRoundTrip(t)

	if want := 998.5 - 1025; !floatNear(closing.realizedPnL(), want, 1e-9) {
		t.Fatalf("realized PnL = %v, want %v: the move of the closing balance", closing.realizedPnL(), want)
	}
	if opening.realizedPnL() != 0 {
		t.Fatalf("an opening deal realizes nothing, got %v", opening.realizedPnL())
	}
}

// Every other venue reports the fee paid as a positive figure and
// trading_fees sums them; cTrader's negative commission subtracted from that
// total instead.
func TestCTraderDeal_FeeIsThePositiveCost(t *testing.T) {
	closing, opening := cTraderRoundTrip(t)

	if got := closing.fee() + opening.fee(); !floatNear(got, 5, 1e-9) {
		t.Fatalf("fees = %v, want 5 paid over the round trip", got)
	}
}

// Summing Price*Quantity across a CFD book added quote currencies together: a
// yen pair's notional counted at the yen price.
func TestCTraderDeal_NotionalIsInDollarsWhenTheDealSaysHow(t *testing.T) {
	// Synthetic 1-lot USDJPY: base USD, so a base-to-USD rate of 1.
	usdjpy := cTraderDeal{FilledVolume: 10000000, ExecutionPrice: 147.5, BaseToUsdConversionRate: 1}
	if got := usdjpy.notional(); !floatNear(got, 100000, 1e-6) {
		t.Fatalf("USDJPY notional = %v, want 100000 dollars", got)
	}
	trade := &Trade{Price: usdjpy.ExecutionPrice, Quantity: usdjpy.units(), USDNotional: usdjpy.usdNotional()}
	if got := trade.Notional(); !floatNear(got, 100000, 1e-6) {
		t.Fatalf("Trade.Notional = %v, want the dollar notional", got)
	}

	// A deal without the rate keeps the quote-currency notional.
	eurusd := cTraderDeal{FilledVolume: 10000000, ExecutionPrice: 1.1}
	if got := eurusd.notional(); !floatNear(got, 110000, 1e-6) {
		t.Fatalf("notional without a rate = %v, want 110000", got)
	}
	if eurusd.usdNotional() != 0 {
		t.Fatal("a deal without a rate must not claim a dollar notional")
	}
}
