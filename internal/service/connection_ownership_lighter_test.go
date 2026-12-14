package service

import (
	"bytes"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
)

func lighterConnection(t *testing.T, enc *encryption.Service, apiKey string) *repository.ExchangeConnection {
	t.Helper()
	ct, err := enc.EncryptTSString(apiKey)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	return &repository.ExchangeConnection{ID: "conn-lt-1", UserUID: testOwner, Exchange: "lighter", Label: "main", IsActive: true, EncryptedAPIKey: ct}
}

// A read-only token is a stored credential, not a proof: without a recorded
// wallet signature, a token-form Lighter connection reads as unproven and the
// signature route stays open for it.
func TestLighterTokenWithoutStoredProofIsUnproven(t *testing.T) {
	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	svc := &ConnectionService{encryption: enc}

	for _, key := range []string{lighterSyntheticToken, "ro:1234:x", " ro:1234:single:0:sig "} {
		conn := lighterConnection(t, enc, key)
		status, method, provedAt := svc.ownershipOf(conn)
		if status != signing.OwnershipUnproven || method != "" || provedAt != nil {
			t.Errorf("%q: ownershipOf = %q, %q, %v; want unproven", key, status, method, provedAt)
		}
		if !proofSupported(conn.Exchange) {
			t.Errorf("%q: wallet signature route closed", key)
		}
	}
}

func TestLighterTokenWithStoredProofIsProven(t *testing.T) {
	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	svc := &ConnectionService{encryption: enc}
	conn := lighterConnection(t, enc, lighterSyntheticToken)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	conn.OwnershipProvedAt = &at
	conn.OwnershipMethod = OwnershipMethodWalletSignature

	status, method, provedAt := svc.ownershipOf(conn)
	if status != signing.OwnershipProven || method != OwnershipMethodWalletSignature || provedAt == nil || !provedAt.Equal(at) {
		t.Errorf("ownershipOf = %q, %q, %v", status, method, provedAt)
	}
}
