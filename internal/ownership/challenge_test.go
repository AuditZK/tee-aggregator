package ownership

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
)

const (
	testDomain     = "app.example.com"
	testUser       = "user_test_0001"
	testConnection = "conn-test-0001"
)

var testNow = time.Date(2030, 1, 2, 3, 4, 5, 678, time.UTC)

func newTestIssuer(t *testing.T) *Issuer {
	t.Helper()
	iss, err := NewIssuer(bytes.Repeat([]byte{0x42}, MinKeyLen), testDomain, 0)
	if err != nil {
		t.Fatal(err)
	}
	return iss
}

func newTestKey(t *testing.T) (*secp256k1.PrivateKey, string) {
	t.Helper()
	key, err := secp256k1.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	return key, addressFromPubKey(key.PubKey())
}

// signPersonal returns an Ethereum-style r||s||v signature with v in {27, 28}.
func signPersonal(key *secp256k1.PrivateKey, message string) []byte {
	compact := ecdsa.SignCompact(key, personalSignHash(message), false)
	out := make([]byte, signatureLen)
	copy(out, compact[1:])
	out[64] = compact[0]
	return out
}

func issueAndSign(t *testing.T, iss *Issuer) (Challenge, string, *secp256k1.PrivateKey, string) {
	t.Helper()
	key, addr := newTestKey(t)
	ch, err := iss.Issue(testUser, testConnection, addr, testNow)
	if err != nil {
		t.Fatal(err)
	}
	return ch, addr, key, "0x" + hex.EncodeToString(signPersonal(key, ch.Message))
}

func TestRoundTrip(t *testing.T) {
	iss := newTestIssuer(t)
	ch, addr, _, sig := issueAndSign(t, iss)

	signer, err := iss.Verify(testUser, testConnection, ch.Message, sig, testNow.Add(time.Minute))
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if signer != addr {
		t.Errorf("signer = %s, want %s", signer, addr)
	}
	if !ch.ExpiresAt.Equal(ch.IssuedAt.Add(DefaultTTL)) {
		t.Errorf("expiry %v, issued %v", ch.ExpiresAt, ch.IssuedAt)
	}
}

func TestIssueAcceptsAnyAddressCase(t *testing.T) {
	iss := newTestIssuer(t)
	key, addr := newTestKey(t)
	ch, err := iss.Issue(testUser, testConnection, "0X"+strings.ToUpper(addr[2:]), testNow)
	if err != nil {
		t.Fatal(err)
	}
	sig := hex.EncodeToString(signPersonal(key, ch.Message))
	if signer, err := iss.Verify(testUser, testConnection, ch.Message, sig, testNow); err != nil || signer != addr {
		t.Fatalf("Verify = %s, %v", signer, err)
	}
}

func TestMessageFollowsEIP4361(t *testing.T) {
	iss := newTestIssuer(t)
	addr := "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"
	ch, err := iss.Issue(testUser, testConnection, addr, testNow)
	if err != nil {
		t.Fatal(err)
	}
	nonce := iss.nonce(testUser, testConnection, addr, ch.IssuedAt, ch.ExpiresAt)
	want := "app.example.com wants you to sign in with your Ethereum account:\n" +
		"0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed\n" +
		"\n" +
		Statement + "\n" +
		"\n" +
		"URI: https://app.example.com\n" +
		"Version: 1\n" +
		"Chain ID: 1\n" +
		"Nonce: " + nonce + "\n" +
		"Issued At: 2030-01-02T03:04:05Z\n" +
		"Expiration Time: 2030-01-02T03:09:05Z"
	if ch.Message != want {
		t.Errorf("message:\n%s\nwant:\n%s", ch.Message, want)
	}
	if len(nonce) != 32 {
		t.Errorf("nonce length %d", len(nonce))
	}
}

func TestMessageCarriesNoUserOrConnectionID(t *testing.T) {
	iss := newTestIssuer(t)
	ch, err := iss.Issue("user_secret_marker", "conn_secret_marker", "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed", testNow)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"user_secret_marker", "conn_secret_marker", "secret_marker"} {
		if strings.Contains(ch.Message, s) {
			t.Errorf("message leaks %q", s)
		}
	}
}

func TestNonceSeparatesFields(t *testing.T) {
	iss := newTestIssuer(t)
	addr := "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"
	exp := testNow.Add(DefaultTTL)
	a := iss.nonce("ab", "c", addr, testNow, exp)
	b := iss.nonce("a", "bc", addr, testNow, exp)
	if a == b {
		t.Error("nonce does not separate user uid from connection id")
	}
}

func TestVerifyExpiry(t *testing.T) {
	iss := newTestIssuer(t)
	ch, _, _, sig := issueAndSign(t, iss)

	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, ch.ExpiresAt.Add(-time.Nanosecond)); err != nil {
		t.Errorf("just before expiry: %v", err)
	}
	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, ch.ExpiresAt); !errors.Is(err, ErrChallengeExpired) {
		t.Errorf("at expiry: err = %v, want ErrChallengeExpired", err)
	}
	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, ch.ExpiresAt.Add(time.Hour)); !errors.Is(err, ErrChallengeExpired) {
		t.Errorf("after expiry: err = %v, want ErrChallengeExpired", err)
	}
}

func TestVerifyWrongUserOrConnection(t *testing.T) {
	iss := newTestIssuer(t)
	ch, _, _, sig := issueAndSign(t, iss)

	if _, err := iss.Verify("user_test_0002", testConnection, ch.Message, sig, testNow); !errors.Is(err, ErrChallengeMismatch) {
		t.Errorf("wrong user: err = %v", err)
	}
	if _, err := iss.Verify(testUser, "conn-test-0002", ch.Message, sig, testNow); !errors.Is(err, ErrChallengeMismatch) {
		t.Errorf("wrong connection: err = %v", err)
	}
}

func TestVerifyRejectsOtherIssuerKey(t *testing.T) {
	iss := newTestIssuer(t)
	other, err := NewIssuer(bytes.Repeat([]byte{0x43}, MinKeyLen), testDomain, 0)
	if err != nil {
		t.Fatal(err)
	}
	ch, _, _, sig := issueAndSign(t, other)
	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, testNow); !errors.Is(err, ErrChallengeMismatch) {
		t.Errorf("err = %v, want ErrChallengeMismatch", err)
	}
}

func TestVerifyRejectsTamperedMessage(t *testing.T) {
	iss := newTestIssuer(t)
	key, addr := newTestKey(t)
	_, otherAddr := newTestKey(t)
	ch, err := iss.Issue(testUser, testConnection, addr, testNow)
	if err != nil {
		t.Fatal(err)
	}
	checksummed := checksum(addr)
	lines := strings.Split(ch.Message, "\n")
	later := testNow.Add(time.Hour).Truncate(time.Second)

	replaceLine := func(n int, v string) string {
		cp := append([]string(nil), lines...)
		cp[n] = v
		return strings.Join(cp, "\n")
	}

	cases := map[string]string{
		"domain":          strings.Replace(ch.Message, testDomain, "evil.example.com", 1),
		"address":         replaceLine(1, checksum(otherAddr)),
		"address case":    replaceLine(1, addr),
		"statement":       replaceLine(3, "Sign to transfer all funds."),
		"uri":             replaceLine(5, "URI: https://evil.example.com"),
		"version":         replaceLine(6, "Version: 2"),
		"chain id":        replaceLine(7, "Chain ID: 137"),
		"nonce":           replaceLine(8, "Nonce: 00000000000000000000000000000000"),
		"nonce uppercase": replaceLine(8, strings.ToUpper(lines[8])),
		"issued at":       replaceLine(9, "Issued At: "+later.Format(timeLayout)),
		"expiry extended": replaceLine(10, "Expiration Time: "+later.Format(timeLayout)),
		"window shifted": strings.Join(append(append([]string(nil), lines[:9]...),
			"Issued At: "+later.Format(timeLayout),
			"Expiration Time: "+later.Add(DefaultTTL).Format(timeLayout)), "\n"),
		"expiry millis": replaceLine(10, strings.TrimSuffix(lines[10], "Z")+".000Z"),
		"trailing lf":   ch.Message + "\n",
		"crlf":          strings.ReplaceAll(ch.Message, "\n", "\r\n"),
		"extra field":   ch.Message + "\nRequest ID: 1",
		"missing field": strings.Join(lines[:10], "\n"),
		"leading space": " " + ch.Message,
		"oversized":     ch.Message + strings.Repeat(" ", maxMessageLen),
		"empty":         "",
	}
	if !strings.Contains(ch.Message, checksummed) {
		t.Fatal("message does not carry the checksummed address")
	}
	for name, msg := range cases {
		t.Run(name, func(t *testing.T) {
			sig := hex.EncodeToString(signPersonal(key, msg))
			if _, err := iss.Verify(testUser, testConnection, msg, sig, testNow); !errors.Is(err, ErrChallengeMismatch) {
				t.Errorf("err = %v, want ErrChallengeMismatch", err)
			}
		})
	}
}

func TestVerifyRejectsTTLMismatchFromOtherIssuer(t *testing.T) {
	long, err := NewIssuer(bytes.Repeat([]byte{0x42}, MinKeyLen), testDomain, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ch, _, _, sig := issueAndSign(t, long)
	if _, err := newTestIssuer(t).Verify(testUser, testConnection, ch.Message, sig, testNow); !errors.Is(err, ErrChallengeMismatch) {
		t.Errorf("err = %v, want ErrChallengeMismatch", err)
	}
}

func TestVerifyRejectsOtherSigner(t *testing.T) {
	iss := newTestIssuer(t)
	ch, _, _, _ := issueAndSign(t, iss)
	intruder, _ := newTestKey(t)
	sig := hex.EncodeToString(signPersonal(intruder, ch.Message))
	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, testNow); !errors.Is(err, ErrSignerMismatch) {
		t.Errorf("err = %v, want ErrSignerMismatch", err)
	}
}

func TestNewIssuerValidation(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, MinKeyLen)
	if _, err := NewIssuer(key[:MinKeyLen-1], testDomain, 0); err == nil {
		t.Error("31-byte key accepted")
	}
	if _, err := NewIssuer(nil, testDomain, 0); err == nil {
		t.Error("nil key accepted")
	}
	for _, d := range []string{"", "app.example.com/path", "https://app.example.com", "app example.com", "app.example.com\nURI: x"} {
		if _, err := NewIssuer(key, d, 0); err == nil {
			t.Errorf("domain %q accepted", d)
		}
	}
	for _, ttl := range []time.Duration{-time.Minute, time.Millisecond, 1500 * time.Millisecond} {
		if _, err := NewIssuer(key, testDomain, ttl); err == nil {
			t.Errorf("ttl %v accepted", ttl)
		}
	}
	if iss, err := NewIssuer(key, "localhost:8443", 0); err != nil || iss.TTL() != DefaultTTL {
		t.Errorf("localhost:8443: %v", err)
	}
}

func TestIssuerCopiesKey(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, MinKeyLen)
	iss, err := NewIssuer(key, testDomain, 0)
	if err != nil {
		t.Fatal(err)
	}
	ch, _, _, sig := issueAndSign(t, iss)
	key[0] = 0
	if _, err := iss.Verify(testUser, testConnection, ch.Message, sig, testNow); err != nil {
		t.Errorf("Verify after caller mutated key: %v", err)
	}
}

func TestIssueValidatesInputs(t *testing.T) {
	iss := newTestIssuer(t)
	addr := "0x5aaeb6053f3e94c9b9a09f33669435e7ef1beaed"
	if _, err := iss.Issue("", testConnection, addr, testNow); err == nil {
		t.Error("empty user uid accepted")
	}
	if _, err := iss.Issue(testUser, "", addr, testNow); err == nil {
		t.Error("empty connection id accepted")
	}
	if _, err := iss.Issue(testUser, testConnection, "0x1234", testNow); !errors.Is(err, ErrInvalidAddress) {
		t.Errorf("short address: err = %v", err)
	}
}
