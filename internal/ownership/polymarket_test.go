package ownership

import (
	"errors"
	"testing"
)

// Golden vectors of Polymarket's py-sdk, tests/unit/test_wallet_derivations.py.
const (
	polyVectorOwner  = "0x0000000000000000000000000000000000000001"
	polyVectorProxy  = "0x7754536ecd85c00b2e0cf9c1aa679340d8550756"
	polyVectorSafe   = "0x766b6851a199bf91ae3fa13b1cfac5187355118f"
	polyVectorUUPS   = "0x57ffbc34de23124faeb8387fcd689d314e57accd"
	polyVectorBeacon = "0x94bf330955a0b957662feaf878de77bf25f76cd9"
)

func TestPolymarketWalletsMatchTheSDKVectors(t *testing.T) {
	got, err := PolymarketWallets(polyVectorOwner)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{polyVectorProxy, polyVectorSafe, polyVectorUUPS, polyVectorBeacon}
	if len(got) != len(want) {
		t.Fatalf("got %d wallets, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("wallet %d = %s, want %s", i, got[i], want[i])
		}
	}
}

func TestPolymarketWalletsIgnoreAddressCase(t *testing.T) {
	lower, err := PolymarketWallets("0x00000000000000000000000000000000000000ab")
	if err != nil {
		t.Fatal(err)
	}
	upper, err := PolymarketWallets("0X00000000000000000000000000000000000000AB")
	if err != nil {
		t.Fatal(err)
	}
	for i := range lower {
		if lower[i] != upper[i] {
			t.Errorf("wallet %d differs by input case: %s vs %s", i, lower[i], upper[i])
		}
	}
}

const polyOtherOwner = "0x0000000000000000000000000000000000000002"

func TestPolymarketWalletsDependOnTheOwner(t *testing.T) {
	a, _ := PolymarketWallets(polyVectorOwner)
	b, _ := PolymarketWallets(polyOtherOwner)
	for i := range a {
		if a[i] == b[i] {
			t.Errorf("wallet %d is the same for two owners", i)
		}
	}
}

func TestPolymarketWalletsRefuseABadAddress(t *testing.T) {
	for _, in := range []string{"", "0x01", "0xzz00000000000000000000000000000000000001", "00000000000000000000000000000000000000000001"} {
		if _, err := PolymarketWallets(in); !errors.Is(err, ErrInvalidAddress) {
			t.Errorf("PolymarketWallets(%q) err = %v", in, err)
		}
	}
}
