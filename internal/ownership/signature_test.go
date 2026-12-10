package ownership

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
)

func TestAddressFromKnownPrivateKey(t *testing.T) {
	var one [32]byte
	one[31] = 1
	key := secp256k1.PrivKeyFromBytes(one[:])
	if got := addressFromPubKey(key.PubKey()); got != "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf" {
		t.Errorf("address of private key 1 = %s", got)
	}
}

func TestRecoverAcceptsRecoveryIDForms(t *testing.T) {
	key, addr := newTestKey(t)
	const msg = "synthetic ownership message"
	sig := signPersonal(key, msg)

	for _, v := range []byte{sig[64], sig[64] - 27} {
		for _, prefix := range []string{"", "0x", "0X"} {
			cp := append([]byte(nil), sig...)
			cp[64] = v
			got, err := recoverPersonalSigner(msg, prefix+hex.EncodeToString(cp))
			if err != nil {
				t.Fatalf("v=%d prefix=%q: %v", v, prefix, err)
			}
			if got != addr {
				t.Errorf("v=%d prefix=%q: signer %s, want %s", v, prefix, got, addr)
			}
		}
	}
	upper := strings.ToUpper(hex.EncodeToString(sig))
	if got, err := recoverPersonalSigner(msg, upper); err != nil || got != addr {
		t.Errorf("uppercase hex: %s, %v", got, err)
	}
}

func TestRecoverCoversBothRecoveryIDs(t *testing.T) {
	seen := map[byte]bool{}
	for i := 0; i < 64 && len(seen) < 2; i++ {
		key, addr := newTestKey(t)
		msg := "synthetic message " + hex.EncodeToString([]byte{byte(i)})
		sig := signPersonal(key, msg)
		seen[sig[64]] = true
		got, err := recoverPersonalSigner(msg, hex.EncodeToString(sig))
		if err != nil || got != addr {
			t.Fatalf("v=%d: %s, %v", sig[64], got, err)
		}
	}
	if !seen[27] || !seen[28] {
		t.Errorf("recovery ids exercised: %v", seen)
	}
}

func TestRecoverRejectsHighS(t *testing.T) {
	key, addr := newTestKey(t)
	const msg = "synthetic ownership message"
	sig := signPersonal(key, msg)

	var s secp256k1.ModNScalar
	s.SetByteSlice(sig[32:64])
	s.Negate()
	flipped := append([]byte(nil), sig...)
	s.PutBytesUnchecked(flipped[32:64])
	flipped[64] = 27 + (1 - (sig[64] - 27))

	compact := append([]byte{flipped[64]}, flipped[:64]...)
	pub, _, err := ecdsa.RecoverCompact(compact, personalSignHash(msg))
	if err != nil || addressFromPubKey(pub) != addr {
		t.Fatalf("malleated signature should still recover mathematically: %v", err)
	}

	if _, err := recoverPersonalSigner(msg, hex.EncodeToString(flipped)); !errors.Is(err, ErrBadSignature) {
		t.Errorf("high-s: err = %v, want ErrBadSignature", err)
	}
}

func TestRecoverRejectsMalformedSignatures(t *testing.T) {
	key, _ := newTestKey(t)
	const msg = "synthetic ownership message"
	sig := signPersonal(key, msg)
	good := hex.EncodeToString(sig)

	withV := func(v byte) string {
		cp := append([]byte(nil), sig...)
		cp[64] = v
		return hex.EncodeToString(cp)
	}
	zeroR := append([]byte(nil), sig...)
	copy(zeroR[:32], make([]byte, 32))

	cases := map[string]string{
		"empty":       "",
		"prefix only": "0x",
		"short":       good[:128],
		"long":        good + "00",
		"odd length":  good[:129],
		"not hex":     "zz" + good[2:],
		"double 0x":   "0x0x" + good[4:],
		"v=2":         withV(2),
		"v=26":        withV(26),
		"v=29":        withV(29),
		"v=31":        withV(31),
		"zero r":      hex.EncodeToString(zeroR),
		"s overflow":  good[:64] + strings.Repeat("ff", 32) + good[128:],
	}
	for name, in := range cases {
		if _, err := recoverPersonalSigner(msg, in); !errors.Is(err, ErrBadSignature) {
			t.Errorf("%s: err = %v, want ErrBadSignature", name, err)
		}
	}
}

func TestVerifyMapsBadSignature(t *testing.T) {
	iss := newTestIssuer(t)
	ch, _, _, _ := issueAndSign(t, iss)
	if _, err := iss.Verify(testUser, testConnection, ch.Message, "0x1234", testNow); !errors.Is(err, ErrBadSignature) {
		t.Errorf("err = %v, want ErrBadSignature", err)
	}
}
