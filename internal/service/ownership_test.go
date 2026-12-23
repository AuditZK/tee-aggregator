package service

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
	"github.com/trackrecord/enclave/internal/validation"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"golang.org/x/crypto/sha3"
)

const (
	testOwner = "user_testowner0001"
	testOther = "user_testother0002"
)

var ownershipNow = time.Date(2030, 3, 4, 5, 6, 7, 0, time.UTC)

type testWallet struct {
	key     *secp256k1.PrivateKey
	address string
}

func newTestWallet(t *testing.T) testWallet {
	t.Helper()
	key, err := secp256k1.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	pub := key.PubKey().SerializeUncompressed()
	h := sha3.NewLegacyKeccak256()
	h.Write(pub[1:])
	return testWallet{key: key, address: "0x" + hex.EncodeToString(h.Sum(nil)[12:])}
}

func (w testWallet) sign(message string) string {
	h := sha3.NewLegacyKeccak256()
	h.Write([]byte("\x19Ethereum Signed Message:\n" + strconv.Itoa(len(message))))
	h.Write([]byte(message))
	compact := ecdsa.SignCompact(w.key, h.Sum(nil), false)
	sig := make([]byte, 65)
	copy(sig, compact[1:])
	sig[64] = compact[0]
	return "0x" + hex.EncodeToString(sig)
}

type fakeSubAccounts struct {
	connector.Connector
	subs  map[string][]string
	calls int
	err   error
}

func (f *fakeSubAccounts) SubAccounts(_ context.Context, master string) ([]string, error) {
	f.calls++
	return f.subs[master], f.err
}

type fakeAccountOwner struct {
	connector.Connector
	owner string
	err   error
	calls int
}

func (f *fakeAccountOwner) AccountOwner(_ context.Context, _ string) (string, error) {
	f.calls++
	return f.owner, f.err
}

type fakeOwnershipStore struct {
	mu       sync.Mutex
	conns    []*repository.ExchangeConnection
	accounts map[string]string
	recorded map[string]string
	stale    bool
	venue    *fakeSubAccounts
	owners   *fakeAccountOwner
}

func (f *fakeOwnershipStore) GetActiveConnectionByLabel(_ context.Context, userUID, exchange, label string) (*repository.ExchangeConnection, error) {
	for _, c := range f.conns {
		if c.UserUID == userUID && c.Exchange == normalizeExchange(exchange) && c.Label == strings.TrimSpace(label) {
			return c, nil
		}
	}
	return nil, repository.ErrNotFound
}

func (f *fakeOwnershipStore) ListConnectionOwnership(_ context.Context, _ string) ([]ConnectionOwnership, error) {
	return nil, nil
}

func (f *fakeOwnershipStore) trackedAccount(conn *repository.ExchangeConnection) (string, error) {
	return f.accounts[conn.ID], nil
}

func (f *fakeOwnershipStore) recordOwnershipProof(_ context.Context, conn *repository.ExchangeConnection, method string, _ time.Time) error {
	if f.stale {
		return repository.ErrNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.recorded == nil {
		f.recorded = map[string]string{}
	}
	f.recorded[conn.ID] = method
	return nil
}

func (f *fakeOwnershipStore) venueConnector(exchange, _ string) (connector.Connector, error) {
	if (exchange == "predictfun" || exchange == "lighter") && f.owners != nil {
		return f.owners, nil
	}
	if f.venue == nil {
		return nil, errors.New("no venue stub")
	}
	return f.venue, nil
}

func (f *fakeOwnershipStore) add(id, userUID, exchange, label, account string) {
	f.conns = append(f.conns, &repository.ExchangeConnection{ID: id, UserUID: userUID, Exchange: exchange, Label: label, IsActive: true})
	if f.accounts == nil {
		f.accounts = map[string]string{}
	}
	f.accounts[id] = account
}

func newTestOwnershipService(t *testing.T, store *fakeOwnershipStore) (*OwnershipService, *observer.ObservedLogs) {
	t.Helper()
	issuer, err := ownership.NewIssuer(bytes.Repeat([]byte{0x5a}, ownership.MinKeyLen), "app.example.com", 0)
	if err != nil {
		t.Fatal(err)
	}
	core, logs := observer.New(zap.DebugLevel)
	s := newOwnershipService(store, issuer, zap.New(core))
	s.now = func() time.Time { return ownershipNow }
	return s, logs
}

func challengeAndSign(t *testing.T, s *OwnershipService, w testWallet, exchange, label string) (string, string) {
	t.Helper()
	ch, err := s.Challenge(context.Background(), testOwner, exchange, label, w.address)
	if err != nil {
		t.Fatalf("Challenge: %v", err)
	}
	return ch.Message, w.sign(ch.Message)
}

func assertCode(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error, want code %s", code)
	}
	if got := OwnershipFailureOf(err).Code; got != code {
		t.Fatalf("code = %s (%v), want %s", got, err, code)
	}
}

func assertLogsHoldNo(t *testing.T, logs *observer.ObservedLogs, secrets ...string) {
	t.Helper()
	for _, entry := range logs.All() {
		text := entry.Message
		for _, f := range entry.Context {
			text += " " + f.Key + "=" + f.String
			if f.Interface != nil {
				if e, ok := f.Interface.(error); ok {
					text += " " + e.Error()
				}
			}
		}
		lower := strings.ToLower(text)
		for _, secret := range secrets {
			if secret != "" && strings.Contains(lower, strings.ToLower(secret)) {
				t.Errorf("log %q carries %q", entry.Message, secret)
			}
		}
	}
}

func TestChallengeRefusesAnotherUsersConnection(t *testing.T) {
	store := &fakeOwnershipStore{}
	w := newTestWallet(t)
	store.add("conn-hl-1", testOther, "hyperliquid", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	_, err := s.Challenge(context.Background(), testOwner, "hyperliquid", "main", w.address)
	assertCode(t, err, OwnershipCodeConnectionNotFound)
}

func TestChallengeRefusesANonWalletVenue(t *testing.T) {
	store := &fakeOwnershipStore{}
	store.add("conn-bn-1", testOwner, "binance", "main", "synthetic-api-key")
	s, _ := newTestOwnershipService(t, store)

	_, err := s.Challenge(context.Background(), testOwner, "binance", "main", newTestWallet(t).address)
	assertCode(t, err, OwnershipCodeNotApplicable)
}

func TestProveHyperliquidDirect(t *testing.T) {
	store := &fakeOwnershipStore{venue: &fakeSubAccounts{}}
	w := newTestWallet(t)
	store.add("conn-hl-1", testOwner, "hyperliquid", "main", strings.ToUpper(w.address[:2])+w.address[2:])
	s, logs := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "hyperliquid", "main")
	got, err := s.Prove(context.Background(), testOwner, "hyperliquid", "main", msg, sig)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	if got.Ownership != signing.OwnershipProven || got.Method != OwnershipMethodWalletSignature || got.ProvedAt == nil {
		t.Fatalf("Prove = %+v", got)
	}
	if store.recorded["conn-hl-1"] != OwnershipMethodWalletSignature {
		t.Fatalf("recorded = %v", store.recorded)
	}
	if store.venue.calls != 0 {
		t.Error("the venue was asked about a signer that is the tracked address itself")
	}
	assertLogsHoldNo(t, logs, w.address[2:], sig[2:], "Nonce:")
}

func TestProveHyperliquidSubAccount(t *testing.T) {
	master := newTestWallet(t)
	sub := newTestWallet(t)
	store := &fakeOwnershipStore{venue: &fakeSubAccounts{subs: map[string][]string{master.address: {sub.address}}}}
	store.add("conn-hl-1", testOwner, "hyperliquid", "main", sub.address)
	s, logs := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, master, "hyperliquid", "main")
	got, err := s.Prove(context.Background(), testOwner, "hyperliquid", "main", msg, sig)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	if got.Method != OwnershipMethodMasterSignature || store.recorded["conn-hl-1"] != OwnershipMethodMasterSignature {
		t.Fatalf("Prove = %+v, recorded %v", got, store.recorded)
	}
	assertLogsHoldNo(t, logs, master.address[2:], sub.address[2:], sig[2:])
}

func TestProveAsksTheVenueOnlyAfterTheSignatureVerified(t *testing.T) {
	master := newTestWallet(t)
	sub := newTestWallet(t)
	venue := &fakeSubAccounts{subs: map[string][]string{master.address: {sub.address}}}
	store := &fakeOwnershipStore{venue: venue}
	store.add("conn-hl-1", testOwner, "hyperliquid", "main", sub.address)
	s, _ := newTestOwnershipService(t, store)

	msg, _ := challengeAndSign(t, s, master, "hyperliquid", "main")
	forged := newTestWallet(t).sign(msg)
	_, err := s.Prove(context.Background(), testOwner, "hyperliquid", "main", msg, forged)
	assertCode(t, err, OwnershipCodeBadSignature)
	if venue.calls != 0 {
		t.Errorf("venue asked %d times before the signature verified", venue.calls)
	}
	if len(store.recorded) != 0 {
		t.Errorf("a forged proof was recorded: %v", store.recorded)
	}
}

func TestProveSignerThatDoesNotControlTheAccount(t *testing.T) {
	tracked := newTestWallet(t)
	stranger := newTestWallet(t)
	store := &fakeOwnershipStore{venue: &fakeSubAccounts{}}
	store.add("conn-hl-1", testOwner, "hyperliquid", "main", tracked.address)
	store.add("conn-lt-1", testOwner, "lighter", "main", tracked.address)
	s, _ := newTestOwnershipService(t, store)

	for _, venue := range []string{"hyperliquid", "lighter"} {
		msg, sig := challengeAndSign(t, s, stranger, venue, "main")
		_, err := s.Prove(context.Background(), testOwner, venue, "main", msg, sig)
		assertCode(t, err, OwnershipCodeSignerNotOwner)
	}
	if len(store.recorded) != 0 {
		t.Errorf("recorded = %v", store.recorded)
	}
}

func TestProveHyperliquidVenueDown(t *testing.T) {
	tracked := newTestWallet(t)
	master := newTestWallet(t)
	store := &fakeOwnershipStore{venue: &fakeSubAccounts{err: errors.New("hyperliquid API error 500: " + master.address)}}
	store.add("conn-hl-1", testOwner, "hyperliquid", "main", tracked.address)
	s, logs := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, master, "hyperliquid", "main")
	_, err := s.Prove(context.Background(), testOwner, "hyperliquid", "main", msg, sig)
	assertCode(t, err, OwnershipCodeVenueUnreachable)
	assertLogsHoldNo(t, logs, master.address[2:], tracked.address[2:])
}

func TestProveLighterL1(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	got, err := s.Prove(context.Background(), testOwner, "lighter", "main", msg, sig)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	if got.Method != OwnershipMethodWalletSignature {
		t.Fatalf("Prove = %+v", got)
	}
}

const lighterSyntheticToken = "ro:1234:single:1900000000:synthetic"

// A token-form Lighter connection is proven like an address-form one: by the
// wallet that controls the account the token names.
func TestProveLighterTokenBySignerOfTheIndexedAccount(t *testing.T) {
	w := newTestWallet(t)
	owners := &fakeAccountOwner{owner: strings.ToUpper(w.address[:2]) + strings.ToUpper(w.address[2:])}
	store := &fakeOwnershipStore{owners: owners}
	store.add("conn-lt-1", testOwner, "lighter", "main", lighterSyntheticToken)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	got, err := s.Prove(context.Background(), testOwner, "lighter", "main", msg, sig)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	if got.Method != OwnershipMethodWalletSignature || got.Ownership != signing.OwnershipProven {
		t.Fatalf("Prove = %+v", got)
	}
	if store.recorded["conn-lt-1"] != OwnershipMethodWalletSignature {
		t.Errorf("recorded = %v", store.recorded)
	}
}

func TestProveLighterTokenRefusesAnotherSigner(t *testing.T) {
	cases := []struct {
		name   string
		owners *fakeAccountOwner
		code   string
	}{
		{"other wallet", &fakeAccountOwner{owner: newTestWallet(t).address}, OwnershipCodeSignerNotOwner},
		{"no owner read", &fakeAccountOwner{owner: ""}, OwnershipCodeSignerNotOwner},
		{"account not found", &fakeAccountOwner{err: errors.New("lighter: no account found")}, OwnershipCodeSignerNotOwner},
		{"venue down", &fakeAccountOwner{err: fmt.Errorf("%w: lighter API error 503", connector.ErrTransient)}, OwnershipCodeVenueUnreachable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newTestWallet(t)
			store := &fakeOwnershipStore{owners: tc.owners}
			store.add("conn-lt-1", testOwner, "lighter", "main", lighterSyntheticToken)
			s, _ := newTestOwnershipService(t, store)

			msg, sig := challengeAndSign(t, s, w, "lighter", "main")
			_, err := s.Prove(context.Background(), testOwner, "lighter", "main", msg, sig)
			assertCode(t, err, tc.code)
			if len(store.recorded) != 0 {
				t.Errorf("recorded = %v", store.recorded)
			}
		})
	}
}

func TestProvePolymarket(t *testing.T) {
	w := newTestWallet(t)
	derived, err := ownership.PolymarketWallets(w.address)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, tracked, method string
	}{
		{"signer", w.address, OwnershipMethodWalletSignature},
		{"proxy", derived[0], OwnershipMethodDerivedOwnerSignature},
		{"safe", derived[1], OwnershipMethodDerivedOwnerSignature},
		{"deposit wallet", derived[2], OwnershipMethodDerivedOwnerSignature},
		{"beacon deposit wallet", strings.ToUpper(derived[3][:2]) + strings.ToUpper(derived[3][2:]), OwnershipMethodDerivedOwnerSignature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeOwnershipStore{}
			store.add("conn-pm-1", testOwner, "polymarket", "main", tc.tracked)
			s, logs := newTestOwnershipService(t, store)

			msg, sig := challengeAndSign(t, s, w, "polymarket", "main")
			got, err := s.Prove(context.Background(), testOwner, "polymarket", "main", msg, sig)
			if err != nil {
				t.Fatalf("Prove: %v", err)
			}
			if got.Ownership != signing.OwnershipProven || got.Method != tc.method || store.recorded["conn-pm-1"] != tc.method {
				t.Fatalf("Prove = %+v, recorded %v", got, store.recorded)
			}
			assertLogsHoldNo(t, logs, w.address[2:], tc.tracked[2:], sig[2:])
		})
	}
}

func TestProvePolymarketRefusesAnotherOwnersWallet(t *testing.T) {
	owner := newTestWallet(t)
	stranger := newTestWallet(t)
	derived, err := ownership.PolymarketWallets(owner.address)
	if err != nil {
		t.Fatal(err)
	}
	for i, tracked := range derived {
		store := &fakeOwnershipStore{}
		store.add("conn-pm-1", testOwner, "polymarket", "main", tracked)
		s, _ := newTestOwnershipService(t, store)

		msg, sig := challengeAndSign(t, s, stranger, "polymarket", "main")
		_, err := s.Prove(context.Background(), testOwner, "polymarket", "main", msg, sig)
		assertCode(t, err, OwnershipCodeSignerNotOwner)
		if len(store.recorded) != 0 {
			t.Errorf("wallet %d: recorded = %v", i, store.recorded)
		}
	}
}

func newPredictFunOwnershipStore(tracked string, owners *fakeAccountOwner) *fakeOwnershipStore {
	store := &fakeOwnershipStore{owners: owners}
	store.add("conn-pf-1", testOwner, "predictfun", "main", tracked)
	return store
}

func TestProvePredictFunOwner(t *testing.T) {
	w := newTestWallet(t)
	account := newTestWallet(t).address
	owners := &fakeAccountOwner{owner: w.address}
	store := newPredictFunOwnershipStore(account, owners)
	s, logs := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "predictfun", "main")
	got, err := s.Prove(context.Background(), testOwner, "predictfun", "main", msg, sig)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	if got.Method != OwnershipMethodOwnerSignature || store.recorded["conn-pf-1"] != OwnershipMethodOwnerSignature {
		t.Fatalf("Prove = %+v, recorded %v", got, store.recorded)
	}
	if owners.calls != 1 {
		t.Errorf("owner read %d times, want 1", owners.calls)
	}
	assertLogsHoldNo(t, logs, w.address[2:], account[2:], sig[2:])
}

func TestProvePredictFunRefusesAnotherOwner(t *testing.T) {
	w := newTestWallet(t)
	for name, owner := range map[string]string{
		"another key":         newTestWallet(t).address,
		"not a smart account": "",
	} {
		t.Run(name, func(t *testing.T) {
			store := newPredictFunOwnershipStore(newTestWallet(t).address, &fakeAccountOwner{owner: owner})
			s, _ := newTestOwnershipService(t, store)

			msg, sig := challengeAndSign(t, s, w, "predictfun", "main")
			_, err := s.Prove(context.Background(), testOwner, "predictfun", "main", msg, sig)
			assertCode(t, err, OwnershipCodeSignerNotOwner)
			if len(store.recorded) != 0 {
				t.Errorf("recorded = %v", store.recorded)
			}
		})
	}
}

func TestProvePredictFunOwnerReadFails(t *testing.T) {
	w := newTestWallet(t)
	cases := []struct {
		name string
		err  error
		code string
	}{
		{"node down", fmt.Errorf("%w: predict.fun owner read: chain node answered 502", connector.ErrTransient), OwnershipCodeVenueUnreachable},
		{"malformed answer", errors.New("predict.fun owner read: malformed chain answer"), OwnershipCodeInternal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newPredictFunOwnershipStore(newTestWallet(t).address, &fakeAccountOwner{owner: w.address, err: tc.err})
			s, _ := newTestOwnershipService(t, store)

			msg, sig := challengeAndSign(t, s, w, "predictfun", "main")
			_, err := s.Prove(context.Background(), testOwner, "predictfun", "main", msg, sig)
			assertCode(t, err, tc.code)
			if len(store.recorded) != 0 {
				t.Errorf("a failed owner read was recorded: %v", store.recorded)
			}
		})
	}
}

func TestProvePredictFunReadsNoOwnerForAForgedSignature(t *testing.T) {
	w := newTestWallet(t)
	owners := &fakeAccountOwner{owner: w.address}
	store := newPredictFunOwnershipStore(newTestWallet(t).address, owners)
	s, _ := newTestOwnershipService(t, store)

	msg, _ := challengeAndSign(t, s, w, "predictfun", "main")
	_, err := s.Prove(context.Background(), testOwner, "predictfun", "main", msg, newTestWallet(t).sign(msg))
	assertCode(t, err, OwnershipCodeBadSignature)
	if owners.calls != 0 {
		t.Errorf("owner read %d times before the signature verified", owners.calls)
	}
	if len(store.recorded) != 0 {
		t.Errorf("a forged proof was recorded: %v", store.recorded)
	}
}

func TestEveryWalletVenueHasAnOwnershipRule(t *testing.T) {
	for _, venue := range connector.NewFactory().SupportedExchanges() {
		if !signing.IsWalletVenue(venue) {
			continue
		}
		if _, ok := walletLinks[normalizeExchange(venue)]; !ok {
			t.Errorf("wallet venue %s has no ownership rule", venue)
		}
		if !proofSupported(venue) {
			t.Errorf("proof not supported for wallet venue %s", venue)
		}
	}
}

func TestProveRefusesAChallengeIssuedForAnotherConnection(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	store.add("conn-lt-2", testOwner, "lighter", "spare", w.address)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	_, err := s.Prove(context.Background(), testOwner, "lighter", "spare", msg, sig)
	assertCode(t, err, OwnershipCodeChallengeMismatch)
}

func TestProveExpiredChallenge(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	s.now = func() time.Time { return ownershipNow.Add(ownership.DefaultTTL) }
	_, err := s.Prove(context.Background(), testOwner, "lighter", "main", msg, sig)
	assertCode(t, err, OwnershipCodeChallengeExpired)
}

func TestProveWhileCredentialsChanged(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{stale: true}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	_, err := s.Prove(context.Background(), testOwner, "lighter", "main", msg, sig)
	assertCode(t, err, OwnershipCodeConnectionChanged)
}

func TestOwnershipIsRateLimitedPerUser(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	store.add("conn-lt-2", testOther, "lighter", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	var limited error
	for i := 0; i < ownershipBurst+1; i++ {
		if _, err := s.Challenge(context.Background(), testOwner, "lighter", "main", w.address); err != nil {
			limited = err
		}
	}
	assertCode(t, limited, OwnershipCodeRateLimited)
	if _, err := s.Challenge(context.Background(), testOther, "lighter", "main", w.address); err != nil {
		t.Errorf("another user was throttled: %v", err)
	}
}

func TestOwnershipWithoutIssuerIsUnavailable(t *testing.T) {
	s := newOwnershipService(&fakeOwnershipStore{}, nil, nil)
	_, err := s.Challenge(context.Background(), testOwner, "lighter", "main", newTestWallet(t).address)
	assertCode(t, err, OwnershipCodeUnavailable)
}

func TestOwnershipFailureNeverEchoesTheError(t *testing.T) {
	f := OwnershipFailureOf(errors.New("pq: relation exchange_connections at 10.0.0.1:5432"))
	if f.Code != OwnershipCodeInternal || strings.Contains(f.Message, "10.0.0.1") || strings.Contains(f.Message, "exchange_connections") {
		t.Errorf("failure = %+v", f)
	}
}

func TestIssuedChallengePassesProofValidation(t *testing.T) {
	w := newTestWallet(t)
	store := &fakeOwnershipStore{}
	store.add("conn-lt-1", testOwner, "lighter", "main", w.address)
	s, _ := newTestOwnershipService(t, store)

	msg, sig := challengeAndSign(t, s, w, "lighter", "main")
	if err := validation.ValidateOwnershipProof(&validation.OwnershipProofRequest{
		UserUID: "user_abc1234567890", Exchange: "lighter", Label: "main", Message: msg, Signature: sig,
	}); err != nil {
		t.Fatalf("an issued challenge fails the trust-boundary check: %v", err)
	}
}
