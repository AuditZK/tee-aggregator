package repository_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/testdb"
)

const ownershipTestUser = "test-user-ownership"

func seedWalletConnection(t *testing.T, ctx context.Context, conns *repository.ConnectionRepo, label, encKey string) *repository.ExchangeConnection {
	t.Helper()
	conn := &repository.ExchangeConnection{
		UserUID: ownershipTestUser, Exchange: "hyperliquid", Label: label,
		EncryptedAPIKey: encKey, EncryptedAPISecret: "synthetic-secret",
	}
	if err := conns.Create(ctx, conn); err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestOwnershipProofLifecycle(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, ownershipTestUser); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)
	if !conns.HasOwnershipCols(ctx) {
		t.Fatal("production schema lacks the ownership columns")
	}
	conn := seedWalletConnection(t, ctx, conns, "main", "synthetic-key-v1")
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	if err := conns.SetOwnershipProof(ctx, conn.ID, "synthetic-key-v0", at, "wallet_signature"); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("proof against replaced credentials = %v, want ErrNotFound", err)
	}
	if err := conns.SetOwnershipProof(ctx, conn.ID, "synthetic-key-v1", at, "wallet_signature"); err != nil {
		t.Fatalf("SetOwnershipProof: %v", err)
	}

	rows, err := conns.ListOwnershipByUser(ctx, ownershipTestUser, true)
	if err != nil || len(rows) != 1 {
		t.Fatalf("ListOwnershipByUser = %d rows, %v", len(rows), err)
	}
	if rows[0].OwnershipProvedAt == nil || !rows[0].OwnershipProvedAt.Equal(at) || rows[0].OwnershipMethod != "wallet_signature" {
		t.Fatalf("stored proof = %v %q", rows[0].OwnershipProvedAt, rows[0].OwnershipMethod)
	}
	if rows[0].EncryptedAPIKey != "synthetic-key-v1" {
		t.Errorf("listing lost the encrypted key the proof is bound to")
	}

	if err := conns.UpdateOAuthTokens(ctx, ownershipTestUser, "hyperliquid", "main", "synthetic-key-v2", "synthetic-refresh"); err != nil {
		t.Fatalf("UpdateOAuthTokens: %v", err)
	}
	rows, _ = conns.ListOwnershipByUser(ctx, ownershipTestUser, true)
	if rows[0].OwnershipProvedAt != nil || rows[0].OwnershipMethod != "" {
		t.Errorf("proof survived new credentials: %v %q", rows[0].OwnershipProvedAt, rows[0].OwnershipMethod)
	}

	if err := conns.SetOwnershipProof(ctx, conn.ID, "synthetic-key-v2", at, "master_signature"); err != nil {
		t.Fatal(err)
	}
	if err := conns.ClearOwnershipProof(ctx, conn.ID); err != nil {
		t.Fatalf("ClearOwnershipProof: %v", err)
	}
	rows, _ = conns.ListOwnershipByUser(ctx, ownershipTestUser, true)
	if rows[0].OwnershipProvedAt != nil {
		t.Error("proof survived ClearOwnershipProof")
	}
}

func TestOwnershipListingKeepsPausedConnections(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, ownershipTestUser); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)
	seedWalletConnection(t, ctx, conns, "main", "synthetic-key-a")
	paused := seedWalletConnection(t, ctx, conns, "spare", "synthetic-key-b")
	if _, err := pool.Exec(ctx, `UPDATE exchange_connections SET "isActive" = false WHERE id = $1`, paused.ID); err != nil {
		t.Fatal(err)
	}

	all, err := conns.ListOwnershipByUser(ctx, ownershipTestUser, false)
	if err != nil || len(all) != 2 {
		t.Fatalf("all rows = %d, %v", len(all), err)
	}
	active, err := conns.ListOwnershipByUser(ctx, ownershipTestUser, true)
	if err != nil || len(active) != 1 {
		t.Fatalf("active rows = %d, %v", len(active), err)
	}
	if err := conns.SetOwnershipProof(ctx, paused.ID, "synthetic-key-b", time.Now(), "wallet_signature"); !errors.Is(err, repository.ErrNotFound) {
		t.Errorf("a paused connection took a proof: %v", err)
	}
}

func TestConnectionKeysInRange(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, ownershipTestUser); err != nil {
		t.Fatal(err)
	}
	snaps := repository.NewSnapshotRepo(pool)
	day := time.Date(2030, 1, 10, 0, 0, 0, 0, time.UTC)
	for _, s := range []*repository.Snapshot{
		{UserUID: ownershipTestUser, Exchange: "hyperliquid", Label: "main", Timestamp: day, TotalEquity: 100},
		{UserUID: ownershipTestUser, Exchange: "hyperliquid", Label: "main", Timestamp: day.AddDate(0, 0, 1), TotalEquity: 101},
		{UserUID: ownershipTestUser, Exchange: "lighter", Label: "spare", Timestamp: day.AddDate(0, 0, 1), TotalEquity: 50},
		{UserUID: ownershipTestUser, Exchange: "binance", Label: "main", Timestamp: day.AddDate(0, 0, 30), TotalEquity: 10},
	} {
		if err := snaps.Upsert(ctx, s); err != nil {
			t.Fatalf("Upsert: %v", err)
		}
	}

	keys, err := snaps.GetConnectionKeysInRange(ctx, ownershipTestUser, day, day.AddDate(0, 0, 7))
	if err != nil {
		t.Fatalf("GetConnectionKeysInRange: %v", err)
	}
	got := map[string]bool{}
	for _, k := range keys {
		got[k.Exchange+"/"+k.Label] = true
	}
	if len(keys) != 2 || !got["hyperliquid/main"] || !got["lighter/spare"] {
		t.Errorf("keys = %v, want hyperliquid/main and lighter/spare once each", keys)
	}
}
