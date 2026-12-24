package connector

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/trackrecord/enclave/internal/errsanitize"
)

// A synthetic key: the bytes 0..63, base64 encoded. It belongs to nothing.
const (
	kfKey    = "kf-test-key"
	kfSecret = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+Pw=="
)

const (
	kfAccountsPath  = "/derivatives/api/v3/accounts"
	kfPositionsPath = "/derivatives/api/v3/openpositions"
	kfTickersPath   = "/derivatives/api/v3/tickers"
	kfExecPath      = "/api/history/v3/executions"
	kfLogPath       = "/api/history/v3/account-log"
)

// kfReferenceAuthent signs the way Kraken's reference client does
// (CryptoFacilities/REST-v3-Python, sign_message), written out step by step
// so the fake server checks the connector against a second reading of the
// scheme and not against its own code.
func kfReferenceAuthent(secret, endpoint, postData, nonce string) string {
	message := postData + nonce + strings.TrimPrefix(endpoint, "/derivatives")
	digest := sha256.Sum256([]byte(message))
	key, _ := base64.StdEncoding.DecodeString(secret)
	mac := hmac.New(sha512.New, key)
	mac.Write(digest[:])
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// A fixed vector, computed by the reference client for the synthetic key and
// cross-checked with `openssl dgst -sha512 -mac HMAC`:
//
//	digest  = SHA256(postData + nonce + endpointPath)
//	authent = base64(HMAC-SHA512(base64decode(secret), digest))
//
// Kraken's guide publishes the inputs of its example (postData
// symbol=fi_xbtusd_180615, nonce 1415957147987, path /api/v3/orderbook) but not
// the output, so there is no vendor vector to check against.
func TestKrakenFuturesAuthent_KnownVectors(t *testing.T) {
	cases := []struct {
		name       string
		path       string
		postData   string
		nonce      string
		wantDigest string
		wantAuth   string
	}{
		{
			name:       "the guide's example inputs",
			path:       "/api/v3/orderbook",
			postData:   "symbol=fi_xbtusd_180615",
			nonce:      "1415957147987",
			wantDigest: "ae149fd1de6a706ef61f7a2b7efb52fe6d80790e6ab941bfcc7a8fef86ac91c3",
			wantAuth:   "o2AgZbgSma4/J4Iig70DqrWJua4digjUDRKIh2AVyLiG7tPmxGKDIDs5pZAXmapMb4nNre4PXA+uCIrksOWNmA==",
		},
		{
			name:       "a /derivatives path is signed without the prefix",
			path:       "/derivatives/api/v3/accounts",
			wantDigest: "27c858d173e80e32db35305eb19b5e91d10d0a29e79231c58feef0395e1099eb", // SHA256("/api/v3/accounts")
			wantAuth:   "QBye7cezp0pKjoos3UxEPd8Y4zfzoNG4k2coPuQvof0HlKBQn7RFH8fqt7jPNYVUD32XTYNtlcH/m28djrR8KA==",
		},
		{
			name:       "a history path is signed as it is",
			path:       "/api/history/v3/account-log",
			postData:   "count=1000&sort=asc&since=1760000000000",
			wantDigest: "7a15953fa71d2ae13fd1522c32f797acb45aeefe6df2171a8c8d6ae590737460",
			wantAuth:   "/HKBdp+CxjOns7245cq1Soh7YPL5/Zm0KdiOT6WaJx/u7423O2hnP2J40b+MAEwt8//t7Q2b6oIHwTt+Ly4fPQ==",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stripped := strings.TrimPrefix(tc.path, "/derivatives")
			digest := sha256.Sum256([]byte(tc.postData + tc.nonce + stripped))
			if got := hex.EncodeToString(digest[:]); got != tc.wantDigest {
				t.Fatalf("digest of %q = %s, want %s", tc.postData+tc.nonce+stripped, got, tc.wantDigest)
			}

			got, err := krakenFuturesAuthent(kfSecret, tc.path, tc.postData, tc.nonce)
			if err != nil {
				t.Fatalf("krakenFuturesAuthent: %v", err)
			}
			if got != tc.wantAuth {
				t.Fatalf("authent = %s, want %s", got, tc.wantAuth)
			}
			if ref := kfReferenceAuthent(kfSecret, tc.path, tc.postData, tc.nonce); ref != tc.wantAuth {
				t.Fatalf("test reference = %s, want %s", ref, tc.wantAuth)
			}
		})
	}

	// Signing the /derivatives prefix too is the mistake this guards against.
	const prefixKept = "ofrVSKf+VrYFHPtnqGhmnI0MDqxFqKg3Ygkch7lJyEScfnQXTYDn2Cst7FqKp042DyjektRdNwPxutkAEITmUg=="
	got, _ := krakenFuturesAuthent(kfSecret, "/derivatives/api/v3/accounts", "", "")
	if got == prefixKept {
		t.Fatal("the /derivatives prefix was signed; the venue strips it")
	}
}

func TestKrakenFuturesAuthent_RefusesASecretThatIsNotBase64(t *testing.T) {
	const badSecret = "not-base64-%%%-secret"
	_, err := krakenFuturesAuthent(badSecret, kfAccountsPath, "", "")
	if err == nil {
		t.Fatal("a secret that is not base64 must fail")
	}
	if strings.Contains(err.Error(), badSecret) {
		t.Fatalf("the error echoes the secret: %v", err)
	}
	if ClassifyConnectFailure(err) != ConnectFailureCredentials {
		t.Fatalf("a malformed secret is the holder's to fix, classified %d", ClassifyConnectFailure(err))
	}
}

// kfFake is a Kraken Futures stand-in. It rejects a private request whose
// Authent is not the one the reference scheme gives for the path and query as
// they arrived, which is what proves the connector signs the bytes it sends.
type kfFake struct {
	t      *testing.T
	srv    *httptest.Server
	routes map[string]http.HandlerFunc

	mu      sync.Mutex
	queries map[string][]url.Values
	raw     map[string][]string
}

func newKFFake(t *testing.T, routes map[string]http.HandlerFunc) *kfFake {
	t.Helper()
	f := &kfFake{t: t, routes: routes, queries: map[string][]url.Values{}, raw: map[string][]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *kfFake) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.queries[r.URL.Path] = append(f.queries[r.URL.Path], r.URL.Query())
	f.raw[r.URL.Path] = append(f.raw[r.URL.Path], r.URL.RawQuery)
	f.mu.Unlock()

	h, ok := f.routes[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == kfTickersPath {
		if r.Header.Get("APIKey") != "" || r.Header.Get("Authent") != "" {
			f.t.Errorf("the public tickers call carries credentials")
		}
		h(w, r)
		return
	}

	want := kfReferenceAuthent(kfSecret, r.URL.Path, r.URL.RawQuery, "")
	if r.Header.Get("APIKey") != kfKey || r.Header.Get("Authent") != want || r.Header.Get("Nonce") != "" {
		f.t.Errorf("%s: request not signed as the scheme requires (APIKey ok=%v, Authent ok=%v, Nonce=%q)",
			r.URL.Path, r.Header.Get("APIKey") == kfKey, r.Header.Get("Authent") == want, r.Header.Get("Nonce"))
		_, _ = io.WriteString(w, `{"result":"error","error":"authenticationError"}`)
		return
	}
	h(w, r)
}

func (f *kfFake) connector() *KrakenFutures {
	k := NewKrakenFutures(&Credentials{Exchange: "kraken_futures", APIKey: kfKey, APISecret: kfSecret})
	k.baseURL = f.srv.URL
	return k
}

func (f *kfFake) hits(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.queries[path])
}

func (f *kfFake) queriesOn(path string) []url.Values {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]url.Values(nil), f.queries[path]...)
}

func kfBody(s string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, s) }
}

func kfJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return string(b)
}

// kfTickers is a public ticker board; the prices are made up.
const kfTickers = `{"result":"success","serverTime":"2025-03-10T09:00:00.000Z","tickers":[` +
	`{"symbol":"PF_XBTUSD","tag":"perpetual","pair":"XBT:USD","markPrice":60100,"indexPrice":60000},` +
	`{"symbol":"PF_ETHUSD","tag":"perpetual","pair":"ETH:USD","markPrice":3010,"indexPrice":3000},` +
	`{"symbol":"PF_EURUSD","tag":"perpetual","pair":"EUR:USD","markPrice":1.101,"indexPrice":1.1},` +
	`{"symbol":"PF_BCHUSD","tag":"perpetual","pair":"BCH:USD","markPrice":250,"indexPrice":0},` +
	`{"symbol":"PI_XBTUSD","tag":"perpetual","pair":"XBT:USD","markPrice":60120,"indexPrice":60000},` +
	`{"symbol":"FF_ETHUSD_261225","tag":"quarter","pair":"ETH:USD","markPrice":3100,"indexPrice":3000},` +
	`{"symbol":"FI_XBTUSD_261225","tag":"quarter","pair":"XBT:USD","markPrice":61000,"indexPrice":60000}]}`

// A wallet of every kind: holding wallet in four currencies, a flex wallet,
// a legacy margin account with a balance and one that is empty.
const kfAccountsEverything = `{"result":"success","serverTime":"2025-03-10T09:00:00.000Z","accounts":{` +
	`"cash":{"type":"cashAccount","balances":{"usd":"100.5","xbt":"0.01","eur":"50","usdt":"25","eth":"0"}},` +
	`"flex":{"type":"multiCollateralMarginAccount","currencies":{` +
	`"XBT":{"quantity":0.5,"value":30000,"collateral":29000,"available":0.5},` +
	`"USD":{"quantity":1000,"value":1000,"collateral":1000,"available":1000}},` +
	`"balanceValue":31000,"portfolioValue":31250,"collateralValue":30000,"initialMargin":500,` +
	`"initialMarginWithOrders":520,"maintenanceMargin":250,"pnl":240,"unrealizedFunding":10,` +
	`"totalUnrealized":250,"totalUnrealizedAsMargin":240,"marginEquity":30240,"availableMargin":29740},` +
	`"fi_xbtusd":{"type":"marginAccount","currency":"xbt","balances":{"xbt":"0.2","FI_XBTUSD_261225":"-1000"},` +
	`"auxiliary":{"usd":0,"pv":0.2,"pnl":0.01,"af":0.15,"funding":0},` +
	`"marginRequirements":{"im":0.02,"mm":0.01,"lt":0.008,"tt":0.005},"triggerEstimates":{"im":0,"mm":0,"lt":0,"tt":0}},` +
	`"fi_ethusd":{"type":"marginAccount","currency":"eth","balances":{"eth":"0"},` +
	`"auxiliary":{"usd":0,"pv":0,"pnl":0,"af":0,"funding":0},` +
	`"marginRequirements":{"im":0,"mm":0,"lt":0,"tt":0},"triggerEstimates":{"im":0,"mm":0,"lt":0,"tt":0}}}}`

// kfFlexOnly is an account that only ever used the flex wallet, held in USD.
func kfFlexOnly(portfolio, balance, pnl, funding, total, avail string) string {
	return `{"result":"success","accounts":{"cash":{"type":"cashAccount","balances":{}},` +
		`"flex":{"type":"multiCollateralMarginAccount","currencies":{"USD":{"quantity":` + balance + `,"value":` + balance + `,"collateral":` + balance + `,"available":` + balance + `}},` +
		`"balanceValue":` + balance + `,"portfolioValue":` + portfolio + `,"collateralValue":` + balance + `,"initialMargin":0,"initialMarginWithOrders":0,` +
		`"maintenanceMargin":0,"pnl":` + pnl + `,"unrealizedFunding":` + funding + `,"totalUnrealized":` + total + `,"totalUnrealizedAsMargin":0,` +
		`"marginEquity":` + avail + `,"availableMargin":` + avail + `}}}`
}

func TestKrakenFuturesIdentity(t *testing.T) {
	k := NewKrakenFutures(&Credentials{APIKey: kfKey, APISecret: kfSecret})
	if k.Exchange() != "kraken_futures" {
		t.Fatalf("Exchange() = %q", k.Exchange())
	}
	if paper, err := k.DetectIsPaper(context.Background()); err != nil || paper {
		t.Fatalf("the production connector is live: paper=%v err=%v", paper, err)
	}
	if paper, err := NewKrakenFuturesDemo(&Credentials{APIKey: kfKey, APISecret: kfSecret}).DetectIsPaper(context.Background()); err != nil || !paper {
		t.Fatalf("the demo connector is paper: paper=%v err=%v", paper, err)
	}
	var _ Connector = k
	var _ CashflowFetcher = k
	var _ FundingFeesFetcher = k
	var _ PaperAccountDetector = k
	var _ CapabilityWarner = k
}

// --- error mapping -----------------------------------------------------

func TestKrakenFuturesTestConnection_SignsAndAccepts(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(kfAccountsEverything)})
	if err := f.connector().TestConnection(context.Background()); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	if f.hits(kfAccountsPath) != 1 {
		t.Fatalf("accounts hit %d times, want 1", f.hits(kfAccountsPath))
	}
}

// A refused key is the holder's to fix: the connect path must read it as a
// credential failure (and refuse the connection), and the sync path must tell
// them so in the words the dashboard shows.
func TestKrakenFuturesTestConnection_AuthenticationFailureIsACredentialFailure(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"error envelope in a 200": kfBody(`{"result":"error","serverTime":"2025-03-10T09:00:00.000Z","error":"authenticationError"}`),
		"error envelope in a 401": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"result":"error","error":"authenticationError"}`)
		},
		"a 401 with no body": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) },
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			// The fake would flag the (correct) signature as wrong only if it were; the
			// handler here answers regardless, so serve it straight.
			srv := httptest.NewServer(handler)
			defer srv.Close()
			k := NewKrakenFutures(&Credentials{APIKey: kfKey, APISecret: kfSecret})
			k.baseURL = srv.URL

			err := k.TestConnection(context.Background())
			if err == nil {
				t.Fatal("a refused key must fail the connection test")
			}
			if ClassifyConnectFailure(err) != ConnectFailureCredentials {
				t.Fatalf("classified %d, want ConnectFailureCredentials: %v", ClassifyConnectFailure(err), err)
			}
			if errors.Is(err, ErrTransient) {
				t.Fatalf("a refused key must not be saved for a daily retry: %v", err)
			}
			if got := errsanitize.Category(err.Error()); got != "invalid API key" {
				t.Fatalf("user-facing category = %q, want %q", got, "invalid API key")
			}
		})
	}
}

func TestKrakenFuturesTestConnection_ThrottleAndOutageAreNotCredentialFailures(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantMsg string
	}{
		{"api limit", `{"result":"error","error":"apiLimitExceeded"}`, errsanitize.MsgRateLimited},
		{"nonce", `{"result":"error","error":"nonceBelowThreshold"}`, ""},
		{"server error", `{"result":"error","error":"Server Error"}`, ""},
		{"unavailable", `{"result":"error","error":"Unavailable"}`, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(tc.body)})
			err := f.connector().TestConnection(context.Background())
			if !errors.Is(err, ErrTransient) {
				t.Fatalf("must be transient so the connection is saved and retried: %v", err)
			}
			if tc.wantMsg != "" {
				if got := errsanitize.Category(err.Error()); got != tc.wantMsg {
					t.Fatalf("user-facing category = %q, want %q", got, tc.wantMsg)
				}
				if ClassifyConnectFailure(err) != ConnectFailureUpstream {
					t.Fatalf("classified %d, want ConnectFailureUpstream", ClassifyConnectFailure(err))
				}
			}
		})
	}
}

func TestKrakenFuturesTestConnection_HTTP429IsTransient(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, "rate limited")
	}))
	defer srv.Close()
	k := NewKrakenFutures(&Credentials{APIKey: kfKey, APISecret: kfSecret})
	k.baseURL = srv.URL

	err := k.TestConnection(context.Background())
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("a 429 must be transient: %v", err)
	}
	if got := errsanitize.Category(err.Error()); got != errsanitize.MsgRateLimited {
		t.Fatalf("user-facing category = %q, want %q", got, errsanitize.MsgRateLimited)
	}
}

// A Futures account the holder never opened is a login with nothing behind it,
// not a bad key.
func TestKrakenFuturesTestConnection_InactiveAccountHasNoTradingAccount(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(`{"result":"error","error":"accountInactive"}`)})
	err := f.connector().TestConnection(context.Background())
	if err == nil {
		t.Fatal("an inactive account must fail")
	}
	if ClassifyConnectFailure(err) != ConnectFailureNoAccount {
		t.Fatalf("classified %d, want ConnectFailureNoAccount: %v", ClassifyConnectFailure(err), err)
	}
	if got := errsanitize.Category(err.Error()); got != errsanitize.MsgNoTradingAccount {
		t.Fatalf("user-facing category = %q, want %q", got, errsanitize.MsgNoTradingAccount)
	}
}

func TestKrakenFuturesRejectsAMalformedSecretWithoutCallingTheVenue(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(kfAccountsEverything)})
	k := f.connector()
	k.apiSecret = "not base64 at all"
	if err := k.TestConnection(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
	if f.hits(kfAccountsPath) != 0 {
		t.Fatal("a request went out with a secret that cannot sign")
	}
}

// An API never redirects. The retired demo host answers 301 to a web page, and
// following it would hand the key and signature headers to that page's host.
func TestKrakenFuturesDoesNotFollowARedirect(t *testing.T) {
	var landed int
	var mu sync.Mutex
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		landed++
		mu.Unlock()
		if r.Header.Get("APIKey") != "" || r.Header.Get("Authent") != "" {
			t.Errorf("credentials reached the redirect target")
		}
		_, _ = io.WriteString(w, "<html>marketing</html>")
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/gb/features/futures", http.StatusMovedPermanently)
	}))
	defer origin.Close()

	k := NewKrakenFutures(&Credentials{APIKey: kfKey, APISecret: kfSecret})
	k.baseURL = origin.URL
	err := k.TestConnection(context.Background())
	if err == nil {
		t.Fatal("a redirect is not an answer")
	}
	if !strings.Contains(err.Error(), "301") {
		t.Fatalf("the error should name the 301: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if landed != 0 {
		t.Fatalf("the redirect was followed %d times", landed)
	}
}

// Failure messages reach logs and sync statuses; none may carry the secret,
// the key or the signature.
func TestKrakenFuturesErrorsNeverCarryTheCredentials(t *testing.T) {
	cases := map[string]string{
		"refused":     `{"result":"error","error":"authenticationError"}`,
		"echoed":      `{"result":"error","error":"bad request for key ` + kfKey + ` secret ` + kfSecret + `"}`,
		"not json":    `<html>` + kfKey + kfSecret + `</html>`,
		"throttled":   `{"result":"error","error":"apiLimitExceeded"}`,
		"unknown err": `{"result":"error"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(kfBody(body))
			defer srv.Close()
			k := NewKrakenFutures(&Credentials{APIKey: kfKey, APISecret: kfSecret})
			k.baseURL = srv.URL

			authent, _ := krakenFuturesAuthent(kfSecret, kfAccountsPath, "", "")
			for label, call := range map[string]func() error{
				"TestConnection": func() error { return k.TestConnection(context.Background()) },
				"GetBalance": func() error {
					_, err := k.GetBalance(context.Background())
					return err
				},
				"GetPositions": func() error {
					_, err := k.GetPositions(context.Background())
					return err
				},
			} {
				err := call()
				if err == nil {
					continue
				}
				for _, secret := range []string{kfSecret, authent} {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("%s: the error carries a credential: %v", label, err)
					}
				}
				// The venue echoing the key id back is its own text; it must
				// still be scrubbed or capped like any vendor message.
				if name != "echoed" && name != "not json" && strings.Contains(err.Error(), kfKey) {
					t.Errorf("%s: the error carries the key: %v", label, err)
				}
			}
		})
	}
}

// --- balance -------------------------------------------------------------

func TestKrakenFuturesGetBalance_ValuesTheWholeWallet(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfAccountsPath: kfBody(kfAccountsEverything),
		kfTickersPath:  kfBody(kfTickers),
	})

	bal, err := f.connector().GetBalance(context.Background())
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}

	// flex 31250 (stated in USD)
	// + holding wallet: 100.5 USD + 0.01 XBT x 60000 + 50 EUR x 1.1 + 25 USDT = 780.5
	// + margin account fi_xbtusd: 0.2 XBT x 60000 = 12000
	assertNear(t, "equity", bal.Equity, 31250+780.5+12000)
	// flex: portfolio less balance = 250; margin: 0.01 XBT = 600
	assertNear(t, "unrealized", bal.UnrealizedPnL, 250+600)
	// flex available margin 29740 + margin account 0.15 XBT = 9000. The holding
	// wallet is not margin.
	assertNear(t, "available", bal.Available, 29740+9000)
	if bal.Currency != "USD" {
		t.Fatalf("currency = %q, want USD", bal.Currency)
	}
}

func TestKrakenFuturesGetBalance_PricesOnlyWhatNeedsAPrice(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfAccountsPath: kfBody(kfFlexOnly("1200", "1000", "200", "0", "200", "800")),
		kfTickersPath:  kfBody(kfTickers),
	})
	bal, err := f.connector().GetBalance(context.Background())
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	assertNear(t, "equity", bal.Equity, 1200)
	if f.hits(kfTickersPath) != 0 {
		t.Fatalf("an account held in USD cost %d ticker requests, want 0", f.hits(kfTickersPath))
	}
}

// The documentation words portfolioValue two ways, with and without the
// unrealised funding. Whichever is in force, equity less unrealised must be
// the balance value, so the realised balance the sync derives stays honest.
func TestKrakenFuturesGetBalance_PortfolioValueEitherDefinition(t *testing.T) {
	cases := []struct {
		name      string
		portfolio string
		wantUnrl  float64
	}{
		{"balance plus unrealised PnL", "10240", 240},
		{"balance plus total unrealised, funding included", "10250", 250},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newKFFake(t, map[string]http.HandlerFunc{
				kfAccountsPath: kfBody(kfFlexOnly(tc.portfolio, "10000", "240", "10", "250", "9000")),
			})
			bal, err := f.connector().GetBalance(context.Background())
			if err != nil {
				t.Fatalf("GetBalance: %v", err)
			}
			assertNear(t, "unrealized", bal.UnrealizedPnL, tc.wantUnrl)
			assertNear(t, "equity less unrealized", bal.Equity-bal.UnrealizedPnL, 10000)
		})
	}
}

func TestKrakenFuturesGetBalance_AcceptsNumbersAndQuotedDecimals(t *testing.T) {
	body := `{"result":"success","accounts":{"cash":{"type":"cashAccount","balances":{"usd":12.5}},` +
		`"flex":{"type":"multiCollateralMarginAccount","balanceValue":"100","portfolioValue":"101.5","availableMargin":"90"}}}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(body)})
	bal, err := f.connector().GetBalance(context.Background())
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	assertNear(t, "equity", bal.Equity, 101.5+12.5)
	assertNear(t, "available", bal.Available, 90)
}

func TestKrakenFuturesGetBalance_NoFlexWalletIsFine(t *testing.T) {
	body := `{"result":"success","accounts":{"cash":{"type":"cashAccount","balances":{"usd":"40"}}}}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(body)})
	bal, err := f.connector().GetBalance(context.Background())
	if err != nil {
		t.Fatalf("GetBalance: %v", err)
	}
	assertNear(t, "equity", bal.Equity, 40)
}

// CONN-12 on this venue: a holding it cannot price must fail the balance with
// the typed error. Written off at zero it would persist an equity that looks
// measured and is not.
func TestKrakenFuturesGetBalance_UnpriceableAssetFailsTyped(t *testing.T) {
	body := `{"result":"success","accounts":{"cash":{"type":"cashAccount","balances":{"xyzcoin":"5","usd":"10"}}}}`
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfAccountsPath: kfBody(body),
		kfTickersPath:  kfBody(kfTickers),
	})
	bal, err := f.connector().GetBalance(context.Background())
	if err == nil {
		t.Fatalf("an unpriced holding was valued anyway: equity %v", bal.Equity)
	}
	if !errors.Is(err, ErrSpotPricingUnavailable) || !errors.Is(err, ErrTransient) {
		t.Fatalf("want ErrSpotPricingUnavailable (transient), got: %v", err)
	}
}

func TestKrakenFuturesGetBalance_TickerOutageFailsTyped(t *testing.T) {
	for name, handler := range map[string]http.HandlerFunc{
		"forbidden":    func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusForbidden) },
		"not json":     kfBody("<html>maintenance</html>"),
		"empty board":  kfBody(`{"result":"success","tickers":[]}`),
		"error answer": kfBody(`{"result":"error","error":"Unavailable"}`),
	} {
		t.Run(name, func(t *testing.T) {
			f := newKFFake(t, map[string]http.HandlerFunc{
				kfAccountsPath: kfBody(kfAccountsEverything),
				kfTickersPath:  handler,
			})
			bal, err := f.connector().GetBalance(context.Background())
			if err == nil {
				t.Fatalf("price source down, yet equity %v", bal.Equity)
			}
			if !errors.Is(err, ErrSpotPricingUnavailable) {
				t.Fatalf("want ErrSpotPricingUnavailable, got: %v", err)
			}
		})
	}
}

func TestKrakenFuturesGetBalance_RefusesWhatItCannotValue(t *testing.T) {
	cases := map[string]string{
		"flex without portfolioValue":   `{"result":"success","accounts":{"flex":{"type":"multiCollateralMarginAccount","balanceValue":10,"availableMargin":5}}}`,
		"flex without balanceValue":     `{"result":"success","accounts":{"flex":{"type":"multiCollateralMarginAccount","portfolioValue":10,"availableMargin":5}}}`,
		"margin without auxiliary":      `{"result":"success","accounts":{"fi_xbtusd":{"type":"marginAccount","currency":"xbt"}}}`,
		"unknown account type":          `{"result":"success","accounts":{"vault":{"type":"someNewAccount"}}}`,
		"no accounts":                   `{"result":"success"}`,
		"a figure that is not a number": `{"result":"success","accounts":{"cash":{"type":"cashAccount","balances":{"usd":"lots"}}}}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			f := newKFFake(t, map[string]http.HandlerFunc{kfAccountsPath: kfBody(body), kfTickersPath: kfBody(kfTickers)})
			if bal, err := f.connector().GetBalance(context.Background()); err == nil {
				t.Fatalf("an unreadable wallet produced equity %v", bal.Equity)
			}
		})
	}
}

// --- prices and instruments ----------------------------------------------

func TestKrakenFuturesUSDPerUnit(t *testing.T) {
	prices := krakenFuturesPrices{
		"PF_XBTUSD": {mark: 60100, index: 60000},
		"PF_BCHUSD": {mark: 250},
		"PI_LTCUSD": {mark: 70, index: 69},
	}
	cases := []struct {
		asset string
		want  float64
		ok    bool
	}{
		{"usd", 1, true},
		{"USDT", 1, true},
		{"usdc", 1, true},
		{"xbt", 60000, true}, // the index price first
		{"BTC", 60000, true}, // pnlCurrency spells it BTC
		{"bch", 250, true},   // the mark price when there is no index
		{"ltc", 69, true},    // the inverse perpetual when there is no flexible one
		{"xyz", 0, false},
	}
	for _, tc := range cases {
		got, ok := prices.usdPerUnit(tc.asset)
		if ok != tc.ok || got != tc.want {
			t.Errorf("usdPerUnit(%q) = %v, %v; want %v, %v", tc.asset, got, ok, tc.want, tc.ok)
		}
	}
	if _, ok := krakenFuturesPrices(nil).usdPerUnit("xbt"); ok {
		t.Error("an empty board priced a coin")
	}
}

func TestKrakenFuturesInstrumentNaming(t *testing.T) {
	cases := []struct {
		symbol  string
		market  string
		inverse string
	}{
		{"PF_XBTUSD", MarketSwap, ""},
		{"pf_ethusd", MarketSwap, ""},
		{"PI_XBTUSD", MarketSwap, "XBT"},
		{"FF_ETHUSD_261225", MarketFutures, ""},
		{"FI_XBTUSD_261225", MarketFutures, "XBT"},
		{"FI_ETHUSD_261225", MarketFutures, "ETH"},
		{"PF_1000SHIBUSD", MarketSwap, ""},
	}
	for _, tc := range cases {
		if got := krakenFuturesMarketType(tc.symbol); got != tc.market {
			t.Errorf("market(%s) = %s, want %s", tc.symbol, got, tc.market)
		}
		if got := krakenFuturesInverseBase(tc.symbol); got != tc.inverse {
			t.Errorf("inverse base(%s) = %q, want %q", tc.symbol, got, tc.inverse)
		}
	}
}

// --- positions -----------------------------------------------------------

const kfOpenPositions = `{"result":"success","serverTime":"2025-03-10T09:00:00.000Z","openPositions":[` +
	// A flexible perpetual, PnL in the default USD.
	`{"side":"long","symbol":"PF_XBTUSD","price":59000,"size":0.5,"unrealizedPnl":550,"unrealizedFunding":-1.2},` +
	// An inverse perpetual: size in dollar contracts, PnL in the base coin.
	`{"side":"short","symbol":"PI_XBTUSD","price":61000,"size":1000,"unrealizedPnl":-0.0002,"unrealizedFunding":null},` +
	// A dated flexible contract whose PnL currency was set to BTC.
	`{"side":"long","symbol":"FF_ETHUSD_261225","price":3000,"size":2,"unrealizedPnl":0.001,"unrealizedFunding":0,"pnlCurrency":"BTC"},` +
	// A closed row, and a matured contract that no longer has a ticker.
	`{"side":"long","symbol":"PF_ETHUSD","price":0,"size":0,"unrealizedPnl":0,"unrealizedFunding":0},` +
	`{"side":"short","symbol":"FF_SOLUSD_250101","price":100,"size":3,"unrealizedPnl":0,"unrealizedFunding":null}]}`

func TestKrakenFuturesGetPositions(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfPositionsPath: kfBody(kfOpenPositions),
		kfTickersPath:   kfBody(kfTickers),
	})
	positions, err := f.connector().GetPositions(context.Background())
	if err != nil {
		t.Fatalf("GetPositions: %v", err)
	}
	if len(positions) != 4 {
		t.Fatalf("got %d positions, want 4 (the closed row is dropped): %+v", len(positions), positions)
	}

	by := map[string]*Position{}
	for _, p := range positions {
		by[p.Symbol] = p
	}

	perp := by["PF_XBTUSD"]
	if perp.Side != "long" || perp.Size != 0.5 || perp.EntryPrice != 59000 || perp.MarketType != MarketSwap {
		t.Errorf("flex perpetual = %+v", perp)
	}
	assertNear(t, "perp mark", perp.MarkPrice, 60100)
	assertNear(t, "perp pnl", perp.UnrealizedPnL, 550)

	inverse := by["PI_XBTUSD"]
	if inverse.Side != "short" || inverse.Size != 1000 || inverse.MarketType != MarketSwap {
		t.Errorf("inverse perpetual = %+v", inverse)
	}
	assertNear(t, "inverse pnl in dollars", inverse.UnrealizedPnL, -0.0002*60000)

	dated := by["FF_ETHUSD_261225"]
	if dated.MarketType != MarketFutures {
		t.Errorf("a dated contract is %s, want %s", dated.MarketType, MarketFutures)
	}
	assertNear(t, "dated pnl in BTC converted", dated.UnrealizedPnL, 0.001*60000)
	assertNear(t, "dated mark", dated.MarkPrice, 3100)

	matured := by["FF_SOLUSD_250101"]
	if matured.MarkPrice != 0 || matured.EntryPrice != 100 || matured.UnrealizedPnL != 0 {
		t.Errorf("matured contract = %+v, want a zero mark and the stated entry", matured)
	}
}

func TestKrakenFuturesGetPositions_NoPositionsNeedNoTickers(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{kfPositionsPath: kfBody(`{"result":"success","openPositions":[]}`)})
	positions, err := f.connector().GetPositions(context.Background())
	if err != nil {
		t.Fatalf("GetPositions: %v", err)
	}
	if positions == nil || len(positions) != 0 {
		t.Fatalf("positions = %#v, want an empty non-nil slice", positions)
	}
	if f.hits(kfTickersPath) != 0 {
		t.Fatal("tickers were fetched for an account with no position")
	}
}

func TestKrakenFuturesGetPositions_UnpriceablePnLCurrencyFailsTyped(t *testing.T) {
	body := `{"result":"success","openPositions":[{"side":"long","symbol":"PF_XBTUSD","price":1,"size":1,"unrealizedPnl":5,"pnlCurrency":"USDC"},` +
		`{"side":"long","symbol":"PF_ETHUSD","price":1,"size":1,"unrealizedPnl":5,"pnlCurrency":"GBP"}]}`
	f := newKFFake(t, map[string]http.HandlerFunc{kfPositionsPath: kfBody(body), kfTickersPath: kfBody(kfTickers)})
	_, err := f.connector().GetPositions(context.Background())
	if !errors.Is(err, ErrSpotPricingUnavailable) {
		t.Fatalf("a PnL in a currency with no price must fail typed, got: %v", err)
	}
}

// --- concurrency ---------------------------------------------------------

// The instance is shared by every sync of a connection; the warning lists are
// the only state it mutates.
func TestKrakenFuturesIsSafeForConcurrentUse(t *testing.T) {
	f := newKFFake(t, map[string]http.HandlerFunc{
		kfAccountsPath:  kfBody(kfAccountsEverything),
		kfPositionsPath: kfBody(kfOpenPositions),
		kfTickersPath:   kfBody(kfTickers),
		kfLogPath:       kfBody(`{"accountUid":"synthetic","logs":[]}`),
	})
	k := f.connector()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(4)
		go func() { defer wg.Done(); _, _ = k.GetBalance(context.Background()) }()
		go func() { defer wg.Done(); _, _ = k.GetPositions(context.Background()) }()
		go func() { defer wg.Done(); _, _ = k.GetCashflows(context.Background(), kfDay(0)) }()
		go func() {
			defer wg.Done()
			_, _ = k.GetFundingFees(context.Background(), nil, kfDay(0))
			_ = k.CapabilityWarnings()
		}()
	}
	wg.Wait()
}
