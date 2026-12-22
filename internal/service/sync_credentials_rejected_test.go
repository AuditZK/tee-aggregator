package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// The raw errors the connectors produce for credentials their broker has
// stopped accepting.
func TestIsCredentialRejection_VendorRefusals(t *testing.T) {
	for _, raw := range []string{
		"flex request failed: 1012 - Token has expired.",
		"statement to 2024-01-02: flex request failed: 1015 - Token is invalid.",
		`fetch ig accounts: ig session HTTP 400: {"errorCode":"error.security.invalid-details"}`,
		`alpaca API error: HTTP 401: {"message": "unauthorized."}`,
		"tastytrade: sign-in refused, invalid credentials (401 invalid_grant)",
		`mt-bridge status 502: {"success":false,"error":{"code":"PROTOCOL_ERROR","message":"login failed: code=3 (server \"Broker-Live\" dialed at web.broker.example:443)"}}`,
		`spot balance: HTTP 401: {"code":-2008,"msg":"Invalid Api-Key ID."}`,
		"bybit API error: API key is invalid.",
		"bybit API error: Your api key has expired.",
		"kraken API error: EAPI:Invalid key",
		"bitget API error: Invalid ACCESS_KEY (code 40006)",
		`HTTP 401: {"label":"INVALID_KEY","message":"Invalid key provided"}`,
		`HTTP 400: {"code":10072,"msg":"Api key info invalid"}`,
		`HTTP 400: {"jsonrpc":"2.0","error":{"message":"invalid_credentials","code":13004}}`,
		"okx: API key unknown on every OKX region (www, eea, us): okx API error 50119",
		"API key unknown on every KuCoin site (global, eu): kucoin 400003",
	} {
		if !isCredentialRejection(raw) {
			t.Errorf("isCredentialRejection(%q) = false, want true", raw)
		}
	}
}

// Each of these failed a sync in prod without the credential being at fault,
// or with a cause the words cannot settle. An email telling the holder to
// replace a credential must never come from one of them.
func TestIsCredentialRejection_LeavesAmbiguousFailuresAlone(t *testing.T) {
	for _, raw := range []string{
		"transient connector error: shared flex token cooling down (retry after ~Jan 03 06:30 UTC)",
		"transient connector error: flex request failed: 1001 - Statement could not be generated at this time.",
		"flex request failed: 1018 - Too many requests have been made from this token.",
		"flex request failed: 1013 - IP restriction",
		`spot balance: HTTP 401: {"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`,
		`mt-bridge status 502: {"success":false,"error":{"code":"PROTOCOL_ERROR","message":"login failed: code=1 (server \"Broker-Live\" dialed at web.broker.example:443)"}}`,
		`mt-bridge status 503: {"success":false,"error":{"code":"BROKER_UNAVAILABLE","message":"broker service unavailable: login failed: code=2 (server \"Broker-Live\" dialed at web.broker.example:443)"}}`,
		`mt-bridge status 502: {"success":false,"error":{"code":"PROTOCOL_ERROR","message":"login failed: code=5 (server \"Broker-Live\" dialed at web.broker.example:443)"}}`,
		`mt-bridge status 503: {"success":false,"error":{"code":"BROKER_UNAVAILABLE","message":"broker service unavailable: login failed: code=3 (server \"Broker-Live\" dialed at web.broker.example:443, build 6500)"}}`,
		`mt-bridge status 502: {"success":false,"error":{"code":"PROTOCOL_ERROR","message":"login failed: code=31 (server \"Broker-Live\" dialed at web.broker.example:443)"}}`,
		`mt-bridge status 422: {"success":false,"error":{"code":"UNKNOWN_SERVER","message":"unknown server: cannot resolve MT5 server \"Broker-Live\""}}`,
		`mt-bridge status 502: {"success":false,"error":{"code":"CONNECTION_TIMEOUT","message":"dial web.broker.example:443: i/o timeout"}}`,
		"alpaca API error: HTTP 503: service unavailable",
		"kraken API error: EAPI:Invalid signature",
		"kraken API error: EAPI:Invalid nonce",
		"bitget API error: invalid ip (code 40018)",
		"bitget API error: Incorrect permissions (code 40014)",
		"bybit API error: unmatched IP, please check your API key's bound IP addresses.",
		`HTTP 401: {"label":"FORBIDDEN","message":"IP not in whitelist"}`,
		"okx API error 50119: API key doesn't exist", // one region only: may live on another
		"coinbase: HTTP 401: Unauthorized",
		"dial tcp: no such host",
	} {
		if isCredentialRejection(raw) {
			t.Errorf("isCredentialRejection(%q) = true, want false", raw)
		}
	}
}

// IBKR, as observed: the reconstruction is refused with 1012, then the live
// read finds the token gate closed and reports a rate limit with a retry
// armed. The row must say reauth_required, not "deferred, all fine".
func TestSyncStatusRow_ExpiredFlexTokenBeatsTheDeferral(t *testing.T) {
	result := &SyncResult{
		Error:       egressSyncError("get balance", errors.New("transient connector error: shared flex token cooling down")),
		RateLimited: true,
		RetryArmed:  true,
	}
	noteReconstructionFailure(result, errors.New("flex request failed: 1012 - Token has expired."))

	status, msg := syncStatusRow(result)
	if status != "error" {
		t.Errorf("status = %q, want error", status)
	}
	if msg != "reauth_required: "+credentialsRejectedMsg {
		t.Errorf("errorMessage = %q, want the reauth_required marker", msg)
	}
}

// refusingStatements fails the reconstruction and the live read that follows,
// each with its own error.
type refusingStatements struct {
	connector.Connector
	history, live error
}

func (c refusingStatements) GetHistoricalSnapshots(context.Context, time.Time) ([]*connector.HistoricalSnapshot, error) {
	return nil, c.history
}

func (c refusingStatements) GetBalance(context.Context) (*connector.Balance, error) {
	return nil, c.live
}

// The two reads in the order a sync runs them: whichever one hears the refusal,
// the other must not erase it, and neither may invent one.
func TestSyncReads_CredentialRefusalSurvivesTheWholeSync(t *testing.T) {
	expired := errors.New("flex request failed: 1012 - Token has expired.")
	invalid := errors.New("flex request failed: 1015 - Token is invalid.")
	notReady := errors.New("transient connector error: flex request failed: 1001 - Statement could not be generated at this time.")

	for name, tc := range map[string]struct {
		history, live error
		wantReauth    bool
	}{
		"expired, then cooling down":     {expired, connector.ErrFlexTokenBusy, true},
		"invalid, then cooling down":     {invalid, connector.ErrFlexTokenBusy, true},
		"refused on both reads":          {expired, expired, true},
		"refused on the live read only":  {notReady, expired, true},
		"not ready, then cooling down":   {notReady, connector.ErrFlexTokenBusy, false},
		"cooling down on both reads":     {connector.ErrFlexTokenBusy, connector.ErrFlexTokenBusy, false},
		"not ready, then a broken route": {notReady, errors.New("dial tcp: no such host"), false},
	} {
		t.Run(name, func(t *testing.T) {
			s := &SyncService{logger: zap.NewNop()}
			meta := &repository.ExchangeConnection{ID: "conn-1", UserUID: "user-1", Exchange: "ibkr", Label: "main"}
			conn := refusingStatements{history: tc.history, live: tc.live}
			result := &SyncResult{}

			_, _, _ = s.reconstructIfEverySync(context.Background(), meta, conn, result)
			if _, ok := s.liveBalance(context.Background(), conn, meta, result, time.Now()); ok {
				t.Fatal("the live read was expected to fail")
			}
			result.RetryArmed = result.rateLimited()

			status, msg := syncStatusRow(result)
			gotReauth := status == "error" && msg == "reauth_required: "+credentialsRejectedMsg
			if gotReauth != tc.wantReauth {
				t.Errorf("row = (%q, %q), want reauth_required: %v", status, msg, tc.wantReauth)
			}
		})
	}
}

// A reconstruction refused for another reason leaves the deferral as it was.
func TestSyncStatusRow_OtherReconstructionFailureKeepsTheDeferral(t *testing.T) {
	result := &SyncResult{Error: "get balance: rate limited by the broker, retrying later", RetryArmed: true}
	noteReconstructionFailure(result, errors.New("flex request failed: 1001 - Statement could not be generated at this time."))

	status, msg := syncStatusRow(result)
	if status != "pending" || msg != "deferred_rate_limit: "+result.Error {
		t.Errorf("got (%q, %q), want the deferred_rate_limit row", status, msg)
	}
}

// A sync that succeeded proves the credential works, whatever else failed.
func TestSyncStatusRow_SuccessIsNeverReauth(t *testing.T) {
	result := &SyncResult{Success: true, CredentialsRejected: true}
	if status, msg := syncStatusRow(result); status != "completed" || msg == "reauth_required: "+credentialsRejectedMsg {
		t.Errorf("got (%q, %q), want a completed row", status, msg)
	}
}

// The existing OAuth path is unchanged by the extraction.
func TestSyncStatusRow_OAuthDeathStillMarked(t *testing.T) {
	result := &SyncResult{Error: egressSyncError("get balance", errors.New("token refresh rejected: ACCESS_DENIED - Access denied."))}
	if _, msg := syncStatusRow(result); msg != "reauth_required: "+result.Error {
		t.Errorf("errorMessage = %q, want the OAuth reauth_required row", msg)
	}
}
