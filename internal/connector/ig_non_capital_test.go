package connector

import (
	"context"
	"testing"
	"time"
)

// IG credits under its deposit code what is not capital: a volume rebate, the
// correction of a closed trade. Read as deposits, these left the return they
// belong to. A cash reward is a gift, so it is a deposit. The legs of a conversion between the account's
// currencies stay capital lines: with the foreign-currency withdrawal that
// follows them they net to the withdrawal.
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
		{line("DEPO", "Mission cash reward"), true, false},
		{line("DEPO", "Transfer from SGD to USD at 0.74"), true, false},
		{line("WITH", "Transfer from SGD to USD at 0.74"), false, true},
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

// End to end: the rebate is a credit. A withdrawal in a foreign currency, booked
// as a debit, a credit and the bank withdrawal of that credit, nets to the
// debit.
func TestIGCashflowsLeaveOutNonCapitalLines(t *testing.T) {
	cash := func(code, name string, day int, amount string) map[string]any {
		return map[string]any{"transactionType": code, "instrumentName": name, "size": "-", "openLevel": "-", "closeLevel": "0",
			"profitAndLoss": amount, "currency": "E", "dateUtc": time.Date(2026, 7, day, 9, 0, 0, 0, time.UTC).Format(igTimeFormat)}
	}
	fake := &igFakeServer{ledger: []map[string]any{
		cash("DEPO", "Bank Deposit", 1, "E5000.00"),
		cash("DEPO", "Volume Based Concession - 2031", 2, "E12.50"),
		cash("WITH", "Transfer from SGD to USD at 0.74", 3, "E-1000.00"),
		cash("DEPO", "Transfer from SGD to USD at 0.74", 3, "E740.00"),
		cash("WITH", "Bank Withdrawal", 3, "E-740.00"),
	}}
	ig := newIGFake(t, fake)
	since := time.Date(2026, 6, 30, 0, 0, 0, 0, time.UTC)

	flows, err := ig.GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	net := 0.0
	for _, f := range flows {
		net += f.Amount
	}
	if len(flows) != 4 || !approxEq(net, 5000-1000) {
		t.Fatalf("cashflows = %d netting %v, want the deposit less the debit of the conversion", len(flows), net)
	}
	fees, err := ig.GetFundingFees(context.Background(), nil, since)
	if err != nil {
		t.Fatalf("GetFundingFees: %v", err)
	}
	total := 0.0
	for _, f := range fees {
		total += f.Amount
	}
	if len(fees) != 1 || !approxEq(total, 12.50) {
		t.Fatalf("cost lines = %d totalling %v, want the rebate alone", len(fees), total)
	}
}
