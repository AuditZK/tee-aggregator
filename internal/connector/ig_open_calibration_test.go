package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// The account reports one unrealised P&L, which gives one ratio. Positions it
// cannot be read for keep no point value, so that a history holding one over
// a midnight is refused instead of valued at a ratio of 1.
func TestIGOpenSlicesLeaveAnUnreadableCalibrationUnpriced(t *testing.T) {
	for _, tc := range []struct {
		name       string
		open       []igOpenPosition
		profitLoss float64
		priced     bool
	}{
		{
			name: "one currency",
			open: []igOpenPosition{
				{name: "New Index", long: true, size: 1, level: 100, mark: 110, contractSize: 1, currency: "USD"},
				{name: "New Pair", long: false, size: 2, level: 50, mark: 45, contractSize: 1, currency: "USD"},
			},
			profitLoss: 26, priced: true,
		},
		{
			name: "two currencies",
			open: []igOpenPosition{
				{name: "New Index", long: true, size: 1, level: 100, mark: 110, contractSize: 1, currency: "USD"},
				{name: "Far Index", long: true, size: 1, level: 30000, mark: 31000, contractSize: 1, currency: "JPY"},
			},
			profitLoss: 21,
		},
		{
			name:       "profit and loss of the other sign",
			open:       []igOpenPosition{{name: "New Index", long: true, size: 1, level: 100, mark: 110, contractSize: 1, currency: "USD"}},
			profitLoss: -4,
		},
		{
			name:       "no mark",
			open:       []igOpenPosition{{name: "New Index", long: true, size: 1, level: 100, contractSize: 1, currency: "USD"}},
			profitLoss: -4,
		},
		{
			name:       "no move",
			open:       []igOpenPosition{{name: "New Index", long: true, size: 1, level: 100, mark: 100, contractSize: 1, currency: "USD"}},
			profitLoss: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := igOpenSlices(tc.open, nil, tc.profitLoss)
			total := 0.0
			for k, h := range held {
				if (h.point != 0) != tc.priced {
					t.Fatalf("position %d point = %v, priced want %v", k, h.point, tc.priced)
				}
				total += h.point * (tc.open[k].mark - h.openLevel) * h.size
			}
			if tc.priced && !near(total, tc.profitLoss) {
				t.Fatalf("open positions are worth %v, want the reported %v", total, tc.profitLoss)
			}
		})
	}
}

// The cash is walked back from the balance through the ledger, so the two
// are read side by side. Read before a ledger of many pages, the balance
// lacked the deal closed meanwhile and every day came out short of it.
func TestIGHistoryReadsTheBalanceAfterTheLedger(t *testing.T) {
	now := time.Now().UTC()
	deposit := now.Add(-72 * time.Hour)
	txs := []IGRawTransaction{
		igDealTx("Synthetic Index", "+1", "100", "200", "E100", now.Add(-2*time.Minute), now.Add(-time.Minute)),
		igDeposit(deposit, "E1000"),
	}
	var ledgerRead atomic.Bool
	ig := newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/session":
			igWriteSession(w)
		case "/accounts":
			balance := 1000
			if ledgerRead.Load() {
				balance = 1100
			}
			fmt.Fprintf(w, `{"accounts":[{"accountId":"ABC123","accountType":"CFD","currency":"EUR","balance":{"balance":%d,"profitLoss":0,"available":%d}}]}`, balance, balance)
		case "/history/transactions":
			ledgerRead.Store(true)
			_ = json.NewEncoder(w).Encode(map[string]any{"transactions": txs, "metaData": map[string]any{"pageData": map[string]any{"totalPages": 1}}})
		case "/positions":
			fmt.Fprint(w, `{"positions":[]}`)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	})
	ig.pinnedAccountID = "ABC123"

	rows, err := ig.GetHistoricalSnapshots(context.Background(), deposit.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("GetHistoricalSnapshots: %v", err)
	}
	if len(rows) == 0 {
		t.Fatal("no day reconstructed")
	}
	if !near(rows[0].TotalEquity, 1000) {
		t.Fatalf("first day equity = %v, want the 1000 deposited: the balance read must hold the deal the ledger holds", rows[0].TotalEquity)
	}
}
