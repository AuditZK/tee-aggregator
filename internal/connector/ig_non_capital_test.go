package connector

import (
	"context"
	"testing"
	"time"
)

// IG credits under its deposit code what is not capital: a volume rebate, the
// correction of a closed trade, a cash reward. It also books a conversion
// between the account's own currencies as a debit and a credit. Read as
// deposits and withdrawals, these left the return they belong to.
func TestIGLedgerNonCapitalLines(t *testing.T) {
	line := func(code, name string) IGRawTransaction {
		return IGRawTransaction{TransactionType: code, InstrumentName: name, Size: "-"}
	}
	cases := []struct {
		line                IGRawTransaction
		deposit, withdrawal bool
	}{
		{line("DEPO", "Bank Deposit"), true, false},
		{line("DEPO", "Card payment 1234"), true, false},
		{line("DEPO", "Virement bancaire"), true, false},
		{line("WITH", "Bank Withdrawal"), false, true},
		{line("DEPO", "Volume Based Concession - 2031"), false, false},
		{line("DEPO", "Correction closing trade Synthetic 225 Cash"), false, false},
		{line("DEPO", "Mission cash reward"), false, false},
		{line("DEPO", "Transfer from SGD to USD at 0.74"), false, false},
		{line("WITH", "Transfer from SGD to USD at 0.74"), false, false},
		{line("WITH", "Transfer to another account"), false, true},
		{line("WITH", "Synthetic 225 Cash CRPREM 1"), false, false},
	}
	for _, tc := range cases {
		if isIGDeposit(tc.line) != tc.deposit || isIGWithdrawal(tc.line) != tc.withdrawal {
			t.Errorf("%s %q: deposit %v, withdrawal %v, want %v, %v", tc.line.TransactionType, tc.line.InstrumentName,
				isIGDeposit(tc.line), isIGWithdrawal(tc.line), tc.deposit, tc.withdrawal)
		}
	}
}

// End to end: the rebate and both legs of the conversion are costs or credits,
// only the bank deposit is a cashflow.
func TestIGCashflowsLeaveOutNonCapitalLines(t *testing.T) {
	cash := func(code, name string, day int, amount string) map[string]any {
		return map[string]any{"transactionType": code, "instrumentName": name, "size": "-", "openLevel": "-", "closeLevel": "0",
			"profitAndLoss": amount, "currency": "E", "dateUtc": time.Date(2026, 7, day, 9, 0, 0, 0, time.UTC).Format(igTimeFormat)}
	}
	fake := &igFakeServer{ledger: []map[string]any{
		cash("DEPO", "Bank Deposit", 1, "E5000.00"),
		cash("DEPO", "Volume Based Concession - 2031", 2, "E12.50"),
		cash("WITH", "Transfer from SGD to USD at 0.74", 3, "E-740.00"),
		cash("DEPO", "Transfer from SGD to USD at 0.74", 3, "E738.00"),
	}}
	ig := newIGFake(t, fake)
	since := time.Date(2026, 6, 30, 0, 0, 0, 0, time.UTC)

	flows, err := ig.GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || !approxEq(flows[0].Amount, 5000) {
		t.Fatalf("cashflows = %+v, want the bank deposit alone", flows)
	}
	fees, err := ig.GetFundingFees(context.Background(), nil, since)
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	total := 0.0
	for _, f := range fees {
		total += f.Amount
	}
	if len(fees) != 3 || !approxEq(total, 12.50-740+738) {
		t.Fatalf("cost lines = %d totalling %v, want the rebate and the two conversion legs", len(fees), total)
	}
}
