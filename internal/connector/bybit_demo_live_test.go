package connector

import (
	"context"
	"os"
	"sort"
	"testing"
	"time"
)

// TestBybitDemoLive reads a real demo account when BYBIT_DEMO_KEY and
// BYBIT_DEMO_SECRET are set. With BYBIT_DEMO_WAIT (a duration such as 4m) it
// reads the balance, waits while the account trades and its demo funds are
// adjusted by hand, and says what flow it finds. It prints counts, row types
// and shares of the balance, never an amount or an id.
func TestBybitDemoLive(t *testing.T) {
	key, secret := os.Getenv("BYBIT_DEMO_KEY"), os.Getenv("BYBIT_DEMO_SECRET")
	if key == "" || secret == "" {
		t.Skip("BYBIT_DEMO_KEY and BYBIT_DEMO_SECRET not set")
	}
	wait, _ := time.ParseDuration(os.Getenv("BYBIT_DEMO_WAIT"))
	ctx, cancel := context.WithTimeout(context.Background(), wait+2*time.Minute)
	defer cancel()

	b := NewBybit(&Credentials{APIKey: key, APISecret: secret})
	if err := b.TestConnection(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	if paper, err := b.DetectIsPaper(ctx); err != nil || !paper {
		t.Fatalf("DetectIsPaper = %v, %v; want a demo key", paper, err)
	}
	if id, err := b.AccountID(ctx); err != nil || id == "" {
		t.Errorf("the demo account is not named (error: %v)", err)
	}
	if bal, err := b.GetBalance(ctx); err != nil || bal.Equity <= 0 {
		t.Errorf("no equity read (error: %v)", err)
	}

	now := time.Now().UTC()
	since := now.Add(-24 * time.Hour)
	trades, err := b.GetTrades(ctx, since, now)
	if err != nil {
		t.Errorf("trades: %v", err)
	}
	rows, err := b.fetchTransactionLogFiltered(ctx, since, now, "")
	if err != nil {
		t.Errorf("transaction log: %v", err)
	}
	types := map[string]int{}
	for _, r := range rows {
		types[r.Type]++
	}
	names := make([]string, 0, len(types))
	for n := range types {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t.Logf("transaction log: %d x %s", types[n], n)
	}
	flows, err := b.GetCashflows(ctx, since)
	if err != nil {
		t.Errorf("cashflows: %v", err)
	}
	t.Logf("last 24h: %d fills, %d log rows, %d cashflows", len(trades), len(rows), len(flows))
	if len(trades) > 0 && len(rows) == 0 {
		t.Log("fills but an empty transaction log: only the balance can tell the flows")
	}
	if wait <= 0 {
		return
	}

	before, err := b.GetBalance(ctx)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	settled, read := before.Equity-before.UnrealizedPnL, time.Now().UTC()
	t.Logf("trade and adjust the demo funds now, reading again in %s", wait)
	time.Sleep(wait)
	restated, err := b.SettledBalanceAt(ctx, read)
	if err != nil {
		t.Fatalf("restate the balance: %v", err)
	}
	t.Logf("flow read from the balance: %+.3f%% of it (0%% expected without an adjustment)", 100*(restated-settled)/settled)
	if flows, err = b.GetCashflows(ctx, read); err != nil {
		t.Fatalf("cashflows: %v", err)
	}
	t.Logf("flows the transaction log lists for the same minutes: %d", len(flows))
}
