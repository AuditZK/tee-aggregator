package connector

import (
	"testing"
	"time"
)

func okxInstant(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t.UTC()
}

// A synthetic ledger in the shape OKX prints: the pairing turns on the two
// legs agreeing to the last decimal, so the fixture keeps full precision.
func okxTwoWalletLedger() (trading, funding []okxBill) {
	trading = []okxBill{
		{BillID: "t1", T: okxInstant("2024-03-05T10:15:20.777Z"), Ccy: "BTC", BalChg: -0.012345678901, Type: "1"},
		{BillID: "t2", T: okxInstant("2024-03-06T08:30:12.383Z"), Ccy: "BTC", BalChg: 0.012345678901, Type: "1"},
	}
	funding = []okxBill{
		{BillID: "f1", T: okxInstant("2024-01-10T09:00:00Z"), Ccy: "USDT", BalChg: 100, Type: "1"},
		{BillID: "f2", T: okxInstant("2024-01-10T09:00:00Z"), Ccy: "USDT", BalChg: -100, Type: "131"},
		{BillID: "f3", T: okxInstant("2024-02-14T16:40:05Z"), Ccy: "USDT", BalChg: 250, Type: "130"},
		{BillID: "f4", T: okxInstant("2024-02-14T16:40:05Z"), Ccy: "USDT", BalChg: -250, Type: "20"},
		{BillID: "f5", T: okxInstant("2024-03-05T10:15:17Z"), Ccy: "USDT", BalChg: 0, Type: "327"},
		{BillID: "f6", T: okxInstant("2024-03-05T10:15:21Z"), Ccy: "BTC", BalChg: 0.012345678901, Type: "130"},
		{BillID: "f7", T: okxInstant("2024-03-06T08:30:12Z"), Ccy: "BTC", BalChg: -0.012345678901, Type: "131"},
	}
	return trading, funding
}

// The defect: the same coins leave the trading account and come back, and the
// account is charged a withdrawal and credited a deposit for it. Whatever the
// holding did in between then reads as capital rather than performance.
func TestOKXClassify_RoundTripThroughFundingIsNotACashflow(t *testing.T) {
	trading, funding := okxTwoWalletLedger()
	flows, _ := okxClassifyCashflows(trading, funding, map[string]float64{"BTC": 50000})

	for _, f := range flows {
		if f.Currency == "BTC" {
			t.Errorf("a move between two wallets we hold booked %v", f.Amount)
		}
	}
}

// The deposit lands on-chain in funding and is forwarded to trading a second
// later. Counted twice it doubles the capital; counted not at all it becomes
// performance.
func TestOKXClassify_DepositCountsOnceOnItsWayThrough(t *testing.T) {
	trading, funding := okxTwoWalletLedger()
	flows, _ := okxClassifyCashflows(trading, funding, nil)

	var deposits int
	var total float64
	for _, f := range flows {
		if f.Amount > 0 {
			deposits++
			total += f.Amount
		}
	}
	if deposits != 1 || total != 100 {
		t.Fatalf("got %d deposits totalling %v, want one of 100: %+v", deposits, total, flows)
	}
}

// A sub-account is a separate connection with its own key, so money sent there
// has left. The holder's own arithmetic depends on it.
func TestOKXClassify_SubAccountTransferStillLeaves(t *testing.T) {
	trading, funding := okxTwoWalletLedger()
	flows, _ := okxClassifyCashflows(trading, funding, nil)

	var out float64
	for _, f := range flows {
		if f.Amount < 0 {
			out += f.Amount
		}
	}
	if out != -250 {
		t.Fatalf("withdrawals total %v, want -250 (the sub-account transfer, once)", out)
	}
}

// A lone trading transfer crossed the perimeter — to a sub-account, or to
// another user — and keeps booking.
func TestOKXClassify_LoneTradingTransferStillBooks(t *testing.T) {
	trading := []okxBill{
		{BillID: "t1", T: okxInstant("2024-03-05T10:15:20Z"), Ccy: "USDT", BalChg: -500, Type: "1"},
	}
	flows, _ := okxClassifyCashflows(trading, nil, nil)
	if len(flows) != 1 || flows[0].Amount != -500 {
		t.Fatalf("got %+v, want one withdrawal of 500", flows)
	}
}

// The live rule and the rebuilder's must agree day by day, or the gate that
// holds one against the other reads two rules as a corrupted rebuild. This is
// the live half of that contract: internal is 130/131 and nothing else.
func TestOKXClassify_UnknownFundingTypeBooksAsACrossing(t *testing.T) {
	funding := []okxBill{
		{BillID: "f1", T: okxInstant("2024-03-05T10:00:00Z"), Ccy: "USDT", BalChg: 42, Type: "999"},
	}
	flows, _ := okxClassifyCashflows(nil, funding, nil)
	if len(flows) != 1 || flows[0].Amount != 42 {
		t.Fatalf("got %+v, want the unrecognised type booked as an inflow", flows)
	}
}

func TestOKXClassify_FlowsComeBackChronological(t *testing.T) {
	trading, funding := okxTwoWalletLedger()
	flows, _ := okxClassifyCashflows(trading, funding, map[string]float64{"BTC": 50000})
	for i := 1; i < len(flows); i++ {
		if flows[i].Timestamp.Before(flows[i-1].Timestamp) {
			t.Fatalf("flows are out of order: %v then %v", flows[i-1].Timestamp, flows[i].Timestamp)
		}
	}
}
