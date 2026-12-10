package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/testdb"
)

// The tool and the service must bind the same bytes, or a credential the
// operator repairs becomes one the enclave can no longer open.
func TestUpdateTSWritesWhatTheServiceOpens(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, "test-user-tool"); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)
	if !conns.IsTSSchema(ctx) {
		t.Fatal("test database is not on the production schema")
	}
	oldKey, _ := enc.EncryptTSString("old-key")
	oldSecret, _ := enc.EncryptTSString("old-secret")
	if err := conns.Create(ctx, &repository.ExchangeConnection{
		UserUID: "test-user-tool", Exchange: "lighter", Label: "main",
		EncryptedAPIKey: oldKey, EncryptedAPISecret: oldSecret,
	}); err != nil {
		t.Fatal(err)
	}

	if err := updateTS(ctx, pool, enc, updateCredsArgs{
		UserUID: "test-user-tool", Exchange: "lighter", Label: "main",
		APIKey: "new-key", APISecret: "new-secret", Passphrase: "new-pass",
	}); err != nil {
		t.Fatalf("updateTS: %v", err)
	}

	creds, err := service.NewConnectionService(conns, enc).GetDecryptedCredentialsByLabel(ctx, "test-user-tool", "lighter", "main")
	if err != nil {
		t.Fatalf("service cannot open what the tool wrote: %v", err)
	}
	if creds.APIKey != "new-key" || creds.APISecret != "new-secret" || creds.Passphrase != "new-pass" {
		t.Fatalf("service read %q/%q/%q", creds.APIKey, creds.APISecret, creds.Passphrase)
	}
}

// New credentials drop the wallet ownership proof the old ones carried.
func TestUpdateTSClearsOwnershipProof(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, "test-user-tool"); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)
	oldKey, _ := enc.EncryptTSString("0x00000000000000000000000000000000000000a1")
	oldSecret, _ := enc.EncryptTSString("unused")
	conn := &repository.ExchangeConnection{
		UserUID: "test-user-tool", Exchange: "hyperliquid", Label: "main",
		EncryptedAPIKey: oldKey, EncryptedAPISecret: oldSecret,
	}
	if err := conns.Create(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if err := conns.SetOwnershipProof(ctx, conn.ID, oldKey, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC), "wallet_signature"); err != nil {
		t.Fatal(err)
	}

	clearProof, err := hasOwnershipColumns(ctx, pool, true)
	if err != nil || !clearProof {
		t.Fatalf("hasOwnershipColumns = %v, %v", clearProof, err)
	}
	if err := updateTS(ctx, pool, enc, updateCredsArgs{
		UserUID: "test-user-tool", Exchange: "hyperliquid", Label: "main",
		APIKey: "0x00000000000000000000000000000000000000b2", ClearOwnership: clearProof,
	}); err != nil {
		t.Fatalf("updateTS: %v", err)
	}

	rows, err := conns.ListOwnershipByUser(ctx, "test-user-tool", true)
	if err != nil || len(rows) != 1 {
		t.Fatalf("ListOwnershipByUser = %d rows, %v", len(rows), err)
	}
	if rows[0].OwnershipProvedAt != nil || rows[0].OwnershipMethod != "" {
		t.Errorf("proof survived a credential change: %v %q", rows[0].OwnershipProvedAt, rows[0].OwnershipMethod)
	}
}

func TestClearOwnershipSet(t *testing.T) {
	if got := clearOwnershipSet(true, false); got != "" {
		t.Errorf("no columns: %q", got)
	}
	if got := clearOwnershipSet(true, true); !strings.Contains(got, `"ownershipProvedAt" = NULL`) || !strings.Contains(got, `"ownershipMethod" = NULL`) {
		t.Errorf("TS: %q", got)
	}
	if got := clearOwnershipSet(false, true); !strings.Contains(got, "ownership_proved_at = NULL") || !strings.Contains(got, "ownership_method = NULL") {
		t.Errorf("Go: %q", got)
	}
}
