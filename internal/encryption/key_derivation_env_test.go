package encryption

import (
	"os"
	"strings"
	"testing"

	"go.uber.org/zap"
)

func TestKeyDerivation_EnvironmentKeyIsRefusedInProduction(t *testing.T) {
	if _, err := os.Stat(sevGuestDevice); err == nil {
		t.Skip("this host has a SEV-SNP device")
	}
	t.Setenv("ENCRYPTION_KEY", strings.Repeat("ab", masterKeySize))
	t.Setenv("NODE_ENV", "")

	t.Setenv("ENV", "development")
	if svc, err := NewKeyDerivationService(zap.NewNop()); err != nil || svc.IsHardwareKey() {
		t.Fatalf("development: got %v, want the environment key", err)
	}
	for _, env := range []string{"production", "Production"} {
		t.Setenv("ENV", env)
		if _, err := NewKeyDerivationService(zap.NewNop()); err == nil {
			t.Fatalf("ENV=%s derived a master key without the hardware", env)
		}
	}
}
