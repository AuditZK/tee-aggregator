package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/errtrack"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var ErrConnectionAlreadyExists = errors.New("connection already exists")

const ExistingConnectionNoopMessage = "User connection already exists (no action taken)"

// Credentials holds decrypted API credentials
type Credentials struct {
	UserUID    string
	Exchange   string
	APIKey     string
	APISecret  string
	Passphrase string
	Demo       bool
}

// ExchangeMetadata holds exchange-level report metadata.
type ExchangeMetadata struct {
	Exchange string
	KYCLevel string
	IsPaper  bool
}

// ConnectionService handles exchange connection business logic
type ConnectionService struct {
	repo       *repository.ConnectionRepo
	encryption *encryption.Service
	factory    *connector.Factory
	// oauth holds the per-connection refresh slots of tokenGuardedExchanges,
	// shared by connect, re-authorization, every sync path and the keep-alive.
	oauth     *oauthTokenLocks
	oauthOnce sync.Once
	// postCreateSyncHook fires after EVERY successful Create. It takes the
	// connection's first live snapshot and writes its sync_statuses row.
	// rebuildFollows says whether postCreateRebuildHook runs after it.
	// Nil = no-op.
	postCreateSyncHook func(ctx context.Context, userUID, exchange, label string, rebuildFollows bool)
	// postCreateRebuildHook fires only when the caller opted into a history
	// rebuild (SEC-ZK-001 / SEC-08). Nil = no-op.
	postCreateRebuildHook func(ctx context.Context, userUID, exchange, label string)
	// reconnectSyncHook fires after an existing connection took new
	// credentials. Nil = no-op.
	reconnectSyncHook func(ctx context.Context, userUID, exchange, label string)
	// logger is optional; when nil, transient-validation warnings are silent.
	logger *zap.Logger
	// connectorFor stands in for factory.Create in tests. Nil = the factory.
	connectorFor func(*connector.Credentials) (connector.Connector, error)
}

// NewConnectionService creates a new connection service
func NewConnectionService(repo *repository.ConnectionRepo, enc *encryption.Service) *ConnectionService {
	return &ConnectionService{
		repo:       repo,
		encryption: enc,
		factory:    connector.NewFactory(),
	}
}

// SetFactory replaces the connector factory. Used to inject a proxy-aware
// factory after construction (e.g. when EXCHANGE_HTTP_PROXY is configured).
func (s *ConnectionService) SetFactory(f *connector.Factory) {
	s.factory = f
}

// SetPostCreateSyncHook registers the callback that takes a new connection's
// FIRST live snapshot. It runs after every successful Create, whatever the
// caller asked about history.
//
// G-H7 / C7: this used to sit behind req.RebuildHistory together with the
// history rebuild, on the assumption — written in main.go — that "frontend
// only sends false for mt5". The cTrader OAuth callback sends nothing at all,
// so it defaulted to false and the whole hook was skipped: a new cTrader
// connection had no snapshot, no sync_statuses row and no status anywhere in
// the admin until the 00:00 UTC pass. That is exactly the cold-start defect
// this hook was added to fix, re-entered through a different door. Taking a
// snapshot is not credential egress, so nothing gates it.
//
// The hook receives a fresh background context (the request context is
// cancelled by the time the goroutine runs), and whether the history rebuild
// runs after it: that rebuild pings analytics once it ends, so the first
// snapshot leaves the ping to it rather than publish a one-day history first.
func (s *ConnectionService) SetPostCreateSyncHook(fn func(ctx context.Context, userUID, exchange, label string, rebuildFollows bool)) {
	s.postCreateSyncHook = fn
}

// SetPostCreateRebuildHook registers the historical-reconstruction callback.
// It runs ONLY when the caller set RebuildHistory: for non-IBKR exchanges the
// rebuild ships decrypted credentials to a service outside the enclave
// perimeter (SEC-ZK-001), and the opt-in is persisted before it fires so the
// nightly recalibration can scope its egress the same way (SEC-08).
func (s *ConnectionService) SetPostCreateRebuildHook(fn func(ctx context.Context, userUID, exchange, label string)) {
	s.postCreateRebuildHook = fn
}

// SetReconnectSyncHook registers the callback that runs once an existing
// connection took new credentials, on a fresh background context.
func (s *ConnectionService) SetReconnectSyncHook(fn func(ctx context.Context, userUID, exchange, label string)) {
	s.reconnectSyncHook = fn
}

// SetLogger attaches a zap logger for non-fatal diagnostic events (e.g. saving
// a connection despite a transient upstream validation failure).
func (s *ConnectionService) SetLogger(logger *zap.Logger) {
	s.logger = logger
}

// CreateConnectionRequest is the input for creating a connection
type CreateConnectionRequest struct {
	UserUID             string
	Exchange            string
	Label               string
	APIKey              string
	APISecret           string
	Passphrase          string
	SyncIntervalMinutes int
	ExcludeFromReport   bool
	// RebuildHistory gates the post-create historical reconstruction hook.
	// SEC-ZK-001: for non-IBKR exchanges, "rebuild" sends decrypted credentials
	// to an out-of-perimeter service. We require explicit caller opt-in (frontend
	// toggle, or CLI `"rebuild_history": true`) — the zero value (false) means
	// no rebuild, no plaintext exit. IBKR's in-enclave Flex rebuild is also gated
	// by this flag for consistency, even though it stays inside the ZK perimeter.
	// Create clears it when no import will follow.
	RebuildHistory bool
	// RebuildFrom is the first day of the month the rebuild starts from, zero
	// for the rebuilder's default window. Stored only with RebuildHistory.
	RebuildFrom time.Time
	// Places is how many places the user's plan allows, nil when the caller's
	// token does not state it: they are then not counted.
	Places *int
}

// Create encrypts and stores a new exchange connection
func (s *ConnectionService) Create(ctx context.Context, req *CreateConnectionRequest) error {
	exchange := normalizeExchange(req.Exchange)
	if !isTokenGuarded(exchange) {
		return s.create(ctx, req)
	}

	// Validation can refresh, and storing the new pair races the keep-alive
	// refreshing the old one on the same row: the slot is held throughout.
	slot, release, err := s.oauthLocks().acquire(ctx, oauthSlotKey(req.UserUID, exchange, req.Label))
	if err != nil {
		return fmt.Errorf("hold the token refresh slot: %w", err)
	}
	defer release()
	if err := s.create(ctx, req); err != nil {
		return err
	}
	slot.freshAuthorization(time.Now())
	return nil
}

func (s *ConnectionService) create(ctx context.Context, req *CreateConnectionRequest) error {
	if s.repo == nil || s.encryption == nil {
		return fmt.Errorf("connection service not configured")
	}

	normalizedExchange := normalizeExchange(req.Exchange)
	normalizedLabel := ConnectionLabel(req.Exchange, req.Label)

	existing, err := s.repo.GetByUserExchangeLabel(ctx, req.UserUID, normalizedExchange, normalizedLabel)
	if err != nil && !errors.Is(err, repository.ErrNotFound) {
		return fmt.Errorf("check existing connection: %w", err)
	}
	if err == nil && existing != nil {
		// C3: for an OAuth broker, "connect again" is how a user recovers a
		// dead authorization — the label is fixed by the callback, so the
		// second attempt always lands on the existing row. Answering
		// already-exists made Reconnect a no-op the whole stack then reported
		// as a success: the gateway 200'd, the frontend said "connected",
		// the Neon mirror was reset to pending/no-error, and the new tokens
		// were dropped on the floor. The only cure was delete-then-reconnect,
		// and nothing in the UI said so.
		if isOAuthExchange(normalizedExchange) {
			return s.reauthorizeOAuthConnection(ctx, existing, req, normalizedExchange)
		}
		return s.replaceAccountScopedCredentials(ctx, existing, req, normalizedExchange)
	}

	if err := s.precheckPlace(ctx, req, normalizedExchange, normalizedLabel); err != nil {
		return err
	}

	// The label dedup above cannot catch the same account arriving twice under
	// different labels — same credentials, cosmetically different names. Both
	// rows would sync the same exchange account and the report aggregation
	// would sum its equity twice. Identical credentials are the reliable proxy
	// for "same account" (IG multi-account logins differ in the pinned account
	// id, which rides in the passphrase and therefore in the hash).
	credentialsHash := hashCredentials(req.APIKey, req.APISecret, req.Passphrase)
	if dup, derr := s.repo.ExistsActiveByCredentialsHash(ctx, req.UserUID, credentialsHash); derr != nil {
		return fmt.Errorf("check duplicate credentials: %w", derr)
	} else if dup {
		return fmt.Errorf("%w: these exact credentials are already connected under another label", ErrConnectionAlreadyExists)
	}

	// Test credentials before saving — fail fast with a clear error
	testConn, err := s.newConnector(&connector.Credentials{
		Exchange:   normalizedExchange,
		APIKey:     req.APIKey,
		APISecret:  req.APISecret,
		Passphrase: req.Passphrase,
	})
	if err != nil {
		// G-H4: a factory refusal is an unsupported/unconfigured exchange —
		// nothing the caller can fix by re-entering a secret.
		return fmt.Errorf("create connector: %w", err)
	}
	s.holdToAccount(testConn, req.UserUID, normalizedExchange, normalizedLabel)
	testErr := testConn.TestConnection(ctx)
	if err := testErr; err != nil {
		if unread := s.refuseUnreadAccount(ctx, testConn, req.UserUID, normalizedExchange, normalizedLabel, err); unread != nil {
			return unread
		}
		// Transient upstream failures (busy report generator, rate limit, service
		// hiccup) are NOT credential errors. Save the connection so the daily
		// scheduler retries, and surface the deferred validation in logs.
		if errors.Is(err, connector.ErrTransient) {
			if s.logger != nil {
				s.logger.Warn("upstream validation deferred; saving connection",
					zap.String("user_uid", req.UserUID),
					zap.String("exchange", normalizedExchange),
					zap.String("label", normalizedLabel),
					zap.Error(err),
				)
			}
		} else if connector.IsIPRestriction(err) {
			// Not a credential failure: the venue accepted the key and refused
			// the source address. Saying "invalid credentials" here sends the
			// holder off to regenerate a key that was never the problem, and
			// the replacement fails identically.
			return fmt.Errorf("%w: %w", connector.ErrIPRestricted, err)
		} else if kind := connector.ClassifyConnectFailure(err); kind == connector.ConnectFailureUnknownServer {
			return fmt.Errorf("%w: %w", connector.ErrUnknownServer, err)
		} else if kind != connector.ConnectFailureCredentials {
			// G-H4: same reasoning, generalised. "invalid credentials: " is
			// the FIRST entry of the errsanitize table, so prefixing it onto
			// a Spotware outage, a missing CTRADER_CLIENT_ID, a login with no
			// trading account or a 429 turned all four into a 400 telling the
			// user to check credentials they cannot correct — for cTrader they
			// have just completed a successful OAuth login and hold no secret
			// at all. Return the cause unprefixed and let errsanitize pick the
			// category it now has for each of them.
			if kind == connector.ConnectFailureUpstream && isOAuthExchange(normalizedExchange) {
				// The broker never gave a verdict, and for an OAuth
				// connection the user cannot simply retry: re-running the
				// flow means going back through the broker's consent screen.
				// The tokens they just obtained are valid, so keep the
				// connection and let the daily scheduler validate it — the
				// same trade already made for ErrTransient above.
				if s.logger != nil {
					s.logger.Warn("broker unreachable at connect; saving the OAuth connection for the daily retry",
						zap.String("user_uid", req.UserUID),
						zap.String("exchange", normalizedExchange),
						zap.String("label", normalizedLabel),
						zap.Error(err),
					)
				}
			} else {
				return err
			}
		} else {
			return fmt.Errorf("invalid credentials: %w", err)
		}
	}

	// E-H4: store what the connector is HOLDING, not what the request carried.
	// TestConnection can itself have refreshed, and cTrader rotates the
	// refresh token every time it does — storing the request's pair wrote a
	// refresh token the broker had already invalidated, so the connection was
	// born dead and failed its first nightly sync with ACCESS_DENIED.
	pinnedAccounts, err := s.brokerAccountsAtConnect(ctx, testConn, req.UserUID, normalizedExchange, normalizedLabel, credentialsHash)
	if err != nil {
		return err
	}

	storedAPIKey, storedAPISecret := effectiveOAuthCredentials(testConn, req.APIKey, req.APISecret)
	if storedAPIKey != req.APIKey || storedAPISecret != req.APISecret {
		credentialsHash = hashCredentials(storedAPIKey, storedAPISecret, req.Passphrase)
	}

	conn := &repository.ExchangeConnection{
		ID:                  repository.NewConnectionID(),
		UserUID:             req.UserUID,
		Exchange:            normalizedExchange,
		Label:               normalizedLabel,
		CredentialsHash:     credentialsHash,
		SyncIntervalMinutes: normalizeSyncIntervalMinutes(req.SyncIntervalMinutes),
		ExcludeFromReport:   req.ExcludeFromReport,
	}

	// Encryption format must match the schema. The TS/Prisma schema stores
	// each secret in a single column as hex(iv16||tag16||ciphertext) and has
	// no iv/auth_tag columns; the native Go schema stores ciphertext, iv,
	// auth_tag separately (12-byte nonce, all base64). Picking the wrong
	// one produces rows that fail GCM auth-tag verification on read.
	if s.repo.IsTSSchema(ctx) {
		bound, err := s.bindCredentials(conn, storedAPIKey, storedAPISecret, req.Passphrase)
		if err != nil {
			return err
		}
		conn.EncryptedAPIKey = bound.APIKey
		conn.EncryptedAPISecret = bound.APISecret
		conn.EncryptedPassphrase = bound.Passphrase
	} else {
		apiKeyEnc, err := s.encryption.EncryptString(storedAPIKey)
		if err != nil {
			return fmt.Errorf("encrypt api key: %w", err)
		}
		apiSecretEnc, err := s.encryption.EncryptString(storedAPISecret)
		if err != nil {
			return fmt.Errorf("encrypt api secret: %w", err)
		}
		conn.EncryptedAPIKey = apiKeyEnc.Ciphertext
		conn.APIKeyIV = apiKeyEnc.IV
		conn.APIKeyAuthTag = apiKeyEnc.AuthTag
		conn.EncryptedAPISecret = apiSecretEnc.Ciphertext
		conn.APISecretIV = apiSecretEnc.IV
		conn.APISecretAuthTag = apiSecretEnc.AuthTag
		if req.Passphrase != "" {
			passphraseEnc, err := s.encryption.EncryptString(req.Passphrase)
			if err != nil {
				return fmt.Errorf("encrypt passphrase: %w", err)
			}
			conn.EncryptedPassphrase = passphraseEnc.Ciphertext
			conn.PassphraseIV = passphraseEnc.IV
			conn.PassphraseAuthTag = passphraseEnc.AuthTag
		}
	}

	if _, unasked := testConn.(connector.PeriodHistoryProvider); unasked && !req.RebuildHistory {
		start, err := s.declinedHistoryStart(ctx, conn)
		if err != nil {
			return err
		}
		conn.RebuildFrom = &start
	}

	if err := s.createInPlace(ctx, conn, req, testConn, testErr == nil, pinnedAccounts); err != nil {
		if errors.Is(err, repository.ErrAlreadyExists) {
			return fmt.Errorf("%w: %s", ErrConnectionAlreadyExists, ExistingConnectionNoopMessage)
		}
		return err
	}

	// TS parity: capture exchange metadata (KYC level + paper/live status)
	// after successful connection creation; failures are non-blocking.
	// Reuse testConn — it already has cached state from TestConnection (e.g. IBKR paper detection).
	captured := s.CaptureExchangeMetadata(ctx, conn.ID, testConn)
	if !externalRebuilderReads(conn.Exchange, captured.IsPaper) {
		req.RebuildHistory = false
	}

	// DetectIsPaper runs inside the call above and can refresh too, AFTER the
	// row was written. Catch that last rotation as well (E-H4).
	if finalKey, finalSecret := effectiveOAuthCredentials(testConn, storedAPIKey, storedAPISecret); finalKey != storedAPIKey || finalSecret != storedAPISecret {
		s.persistSetupRotation(ctx, conn, finalKey, finalSecret, req.Passphrase)
	}

	// The history rebuild stays behind the explicit opt-in.
	// SEC-ZK-001: for non-IBKR the hook ships plaintext credentials to an
	// external service; the default-false stance ensures terminals/CLIs that
	// don't pass the field don't trigger that side effect silently.
	rebuild := s.postCreateRebuildHook != nil && req.RebuildHistory
	if rebuild {
		// SEC-08: persist the opt-in BEFORE firing the hook so the nightly
		// recalibration pass can scope decrypted-credential egress to
		// connections that explicitly consented. Without this durable record
		// the pass would re-egress credentials for every active external-
		// rebuilder connection regardless of consent. Non-fatal: a missing
		// record only means recalibration skips this connection (the safe
		// direction).
		if err := s.repo.MarkRebuildRequested(ctx, conn.ID, time.Now().UTC()); err != nil && s.logger != nil {
			s.logger.Warn("failed to persist rebuild opt-in; nightly recalibration will skip this connection",
				zap.String("user_uid", conn.UserUID),
				zap.String("exchange", conn.Exchange),
				zap.Error(err),
			)
		}
		if !req.RebuildFrom.IsZero() {
			if err := s.repo.SetRebuildFrom(ctx, conn.ID, req.RebuildFrom); err != nil && s.logger != nil {
				s.logger.Warn("failed to persist rebuild start month; rebuilds will use the default window",
					zap.String("user_uid", conn.UserUID),
					zap.String("exchange", conn.Exchange),
					zap.Error(err),
				)
			}
		}
	}

	s.logConnectionCreated(conn, req.RebuildHistory)
	s.dispatchPostCreateHooks(conn.UserUID, conn.Exchange, conn.Label, rebuild)

	return nil
}

// declinedHistoryStart is the first day a statement broker's syncs may write
// when the history was not asked for: they read past statements on their own.
// A label that already holds days resumes at its newest one, so connecting
// again leaves no hole.
func (s *ConnectionService) declinedHistoryStart(ctx context.Context, conn *repository.ExchangeConnection) (time.Time, error) {
	newest, err := s.repo.LatestSnapshotAt(ctx, conn)
	if err != nil {
		return time.Time{}, err
	}
	if newest.IsZero() {
		newest = time.Now().UTC()
	}
	return calendarDay(newest), nil
}

// logConnectionCreated records whether the caller asked for the history
// rebuild. A user who saw "importing" and got no history could not be told
// whether the request said no or the rebuild failed.
func (s *ConnectionService) logConnectionCreated(conn *repository.ExchangeConnection, rebuildRequested bool) {
	if s.logger == nil {
		return
	}
	s.logger.Info("connection created",
		zap.String("user_uid", conn.UserUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
		zap.Bool("rebuild_history", rebuildRequested),
	)
}

// dispatchPostCreateHooks runs the post-create work on a detached context —
// the request context dies when the response is sent, and both hooks can run
// for tens of seconds.
//
// The first live snapshot runs for EVERY new connection (G-H7): it is a read
// of the account we were just given credentials for, it crosses no perimeter,
// and without it the connection has no today-row and no sync_statuses entry
// until the 00:00 pass. Only the history rebuild is gated on `rebuild`.
//
// Both hooks share ONE goroutine so their order is preserved: the snapshot the
// sync writes is the equity anchor the rebuild dispatch reads
// (EndEquityOverride).
func (s *ConnectionService) dispatchPostCreateHooks(userUID, exchange, label string, rebuild bool) {
	runRebuild := rebuild && s.postCreateRebuildHook != nil
	if s.postCreateSyncHook == nil && !runRebuild {
		return
	}
	go func() {
		defer errtrack.LogPanic(s.logger, "post-create hooks")
		hookCtx := context.Background()
		if s.postCreateSyncHook != nil {
			s.postCreateSyncHook(hookCtx, userUID, exchange, label, runRebuild)
		}
		if runRebuild {
			s.postCreateRebuildHook(hookCtx, userUID, exchange, label)
		}
	}()
}

func (s *ConnectionService) dispatchReconnectHook(conn *repository.ExchangeConnection) {
	if s.reconnectSyncHook != nil {
		go func() {
			defer errtrack.LogPanic(s.logger, "reconnect sync hook")
			s.reconnectSyncHook(context.Background(), conn.UserUID, conn.Exchange, conn.Label)
		}()
	}
}

// reauthorizeOAuthConnection replaces the stored tokens of an ACTIVE OAuth
// connection with the ones the user just obtained, instead of refusing the
// call as a duplicate (C3). The new tokens are validated first: an
// authorization that does not work must not overwrite one that might.
//
// It deliberately does NOT go through the duplicate-credentials guard: OAuth
// re-issues different tokens for the same account every time, so that hash
// says nothing about identity here. The stored hash is refreshed so it keeps
// describing what the row actually holds.
func (s *ConnectionService) reauthorizeOAuthConnection(
	ctx context.Context,
	existing *repository.ExchangeConnection,
	req *CreateConnectionRequest,
	normalizedExchange string,
) error {
	testConn, err := s.newConnector(&connector.Credentials{
		Exchange:   normalizedExchange,
		APIKey:     req.APIKey,
		APISecret:  req.APISecret,
		Passphrase: req.Passphrase,
	})
	if err != nil {
		return fmt.Errorf("create connector: %w", err)
	}
	s.holdToAccount(testConn, existing.UserUID, normalizedExchange, existing.Label)

	if err := testConn.TestConnection(ctx); err != nil {
		if fatal := reauthValidationOutcome(err); fatal != nil {
			return fatal
		}
		if unread := s.refuseUnreadAccount(ctx, testConn, existing.UserUID, normalizedExchange, existing.Label, err); unread != nil {
			return unread
		}
		if s.logger != nil {
			s.logger.Warn("broker unreachable while re-authorizing; storing the new tokens anyway",
				zap.String("user_uid", existing.UserUID),
				zap.String("exchange", normalizedExchange),
				zap.String("label", existing.Label),
				zap.Error(err),
			)
		}
	}

	if err := s.checkReauthorizedAccount(ctx, existing, normalizedExchange, testConn); err != nil {
		return err
	}

	// E-H4: store what the connector is HOLDING. Validation can itself have
	// refreshed, and cTrader rotates the refresh token every time it does.
	accessToken, refreshToken := effectiveOAuthCredentials(testConn, req.APIKey, req.APISecret)

	if err := s.PersistOAuthTokens(ctx, existing.UserUID, normalizedExchange, existing.Label, accessToken, refreshToken); err != nil {
		return fmt.Errorf("persist re-authorized tokens: %w", err)
	}
	if err := s.repo.UpdateCredentialsHash(ctx, existing.ID, hashCredentials(accessToken, refreshToken, req.Passphrase)); err != nil && s.logger != nil {
		s.logger.Warn("re-authorized connection: credentials hash not updated",
			zap.String("user_uid", existing.UserUID),
			zap.String("exchange", normalizedExchange),
			zap.Error(err),
		)
	}

	s.rememberCredentials(ctx, existing, normalizedExchange, hashCredentials(accessToken, refreshToken, req.Passphrase))
	req.RebuildHistory = false

	// The account behind the authorization can have changed (live vs demo);
	// re-read the metadata rather than keeping the old row's.
	s.CaptureExchangeMetadata(ctx, existing.ID, testConn)

	if s.logger != nil {
		s.logger.Info("OAuth connection re-authorized",
			zap.String("user_uid", existing.UserUID),
			zap.String("exchange", normalizedExchange),
			zap.String("label", existing.Label),
		)
	}

	// Re-authorizing exists to end an outage: the day it cost is measured
	// straight away and the failure the user came here to fix is cleared.
	// No rebuild: nothing was newly connected.
	s.dispatchReconnectHook(existing)
	return nil
}

// reauthValidationOutcome decides what a failed validation means during a
// re-authorization: nil to store the new tokens anyway, or the error to
// answer with.
//
// The asymmetry with a first connect is deliberate. Here we already hold a
// pair we have reason to believe is dead — that is why the user is back — and
// the pair they just obtained came out of a successful consent screen. When
// the broker gives no verdict (outage, timeout, throttle) the new pair is the
// better bet, so it is written and the daily pass finds out. Only an actual
// refusal by the broker, or a failure nobody has characterised, keeps the old
// tokens in place: overwriting a working authorization with a broken one
// would be the worse mistake.
func reauthValidationOutcome(err error) error {
	if err == nil {
		return nil
	}
	if connector.IsIPRestriction(err) {
		return fmt.Errorf("%w: %w", connector.ErrIPRestricted, err)
	}
	if errors.Is(err, connector.ErrTransient) {
		return nil
	}
	switch connector.ClassifyConnectFailure(err) {
	case connector.ConnectFailureUpstream:
		return nil
	case connector.ConnectFailureCredentials:
		return fmt.Errorf("invalid credentials: %w", err)
	default:
		return err
	}
}

// effectiveOAuthCredentials returns the tokens the connector currently holds,
// falling back to the ones supplied when it cannot say (E-H4).
func effectiveOAuthCredentials(conn connector.Connector, fallbackAccess, fallbackRefresh string) (string, string) {
	source, ok := conn.(connector.OAuthCredentialSource)
	if !ok {
		return fallbackAccess, fallbackRefresh
	}
	access, refresh := source.CurrentCredentials()
	if strings.TrimSpace(access) == "" {
		access = fallbackAccess
	}
	if strings.TrimSpace(refresh) == "" {
		refresh = fallbackRefresh
	}
	return access, refresh
}

// MetadataCapture is the outcome of one metadata probe. PaperProbed
// distinguishes a stored "live" from a connector that has no paper detector at
// all — both leave IsPaper false, and reading the second as the first is what
// lets a demo account pass for a funded one.
type MetadataCapture struct {
	IsPaper     bool
	PaperProbed bool
	Err         error
}

// CaptureExchangeMetadata reads paper/live status from the broker and stores it
// against the connection. A failed store is logged at Error rather than
// dropped: the report's paper badge reads this column, so losing the write
// silently presents a demo account as a funded one.
func (s *ConnectionService) CaptureExchangeMetadata(ctx context.Context, connectionID string, exchangeConn connector.Connector) MetadataCapture {
	var out MetadataCapture
	if s.repo == nil || strings.TrimSpace(connectionID) == "" || exchangeConn == nil {
		return out
	}

	var failures []error

	if detector, ok := exchangeConn.(connector.PaperAccountDetector); ok {
		isPaper, err := detector.DetectIsPaper(ctx)
		if err != nil {
			s.logMetadataIssue(zapcore.WarnLevel, "paper/live status not read from broker", connectionID, exchangeConn, err)
			failures = append(failures, fmt.Errorf("detect paper account: %w", err))
		} else {
			// Known even when the write below fails: the caller decides on it.
			out.IsPaper = isPaper
			if err := s.repo.UpdateIsPaper(ctx, connectionID, isPaper); err != nil {
				s.logMetadataIssue(zapcore.ErrorLevel, "paper/live status detected but not stored", connectionID, exchangeConn, err)
				failures = append(failures, fmt.Errorf("store paper account: %w", err))
			} else {
				out.PaperProbed = true
			}
		}
	}

	out.Err = errors.Join(failures...)
	return out
}

func (s *ConnectionService) logMetadataIssue(level zapcore.Level, msg, connectionID string, exchangeConn connector.Connector, err error) {
	if s.logger == nil {
		return
	}
	s.logger.Log(level, msg,
		zap.String("connection_id", connectionID),
		zap.String("exchange", exchangeConn.Exchange()),
		zap.Error(err),
	)
}

// GetDecryptedCredentials retrieves and decrypts credentials for a connection
func (s *ConnectionService) GetDecryptedCredentials(ctx context.Context, userUID, exchange string) (*Credentials, error) {
	conn, err := s.repo.GetByUserAndExchange(ctx, userUID, normalizeExchange(exchange))
	if err != nil {
		return nil, err
	}
	if !isRequestedRow(conn, userUID, exchange) {
		return nil, errOtherConnectionRow
	}
	return s.openConnection(ctx, conn)
}

// GetDecryptedCredentialsByLabel retrieves and decrypts credentials for a specific connection label.
func (s *ConnectionService) GetDecryptedCredentialsByLabel(ctx context.Context, userUID, exchange, label string) (*Credentials, error) {
	conn, err := s.repo.GetByUserExchangeLabel(ctx, userUID, normalizeExchange(exchange), strings.TrimSpace(label))
	if err != nil {
		return nil, err
	}
	if !isRequestedRow(conn, userUID, exchange) || strings.TrimSpace(conn.Label) != strings.TrimSpace(label) {
		return nil, errOtherConnectionRow
	}
	return s.openConnection(ctx, conn)
}

var errOtherConnectionRow = errors.New("read connection: the database returned another row than the one asked for")

// isRequestedRow checks the row against the request: credentials are bound to
// the user and id written in their own row, so another user's row opens too.
func isRequestedRow(conn *repository.ExchangeConnection, userUID, exchange string) bool {
	return conn.UserUID == userUID && normalizeExchange(conn.Exchange) == normalizeExchange(exchange)
}

// openConnection decrypts a row and, when it still holds ciphertexts written
// before binding existed, rewrites them bound to the row (SEC-01). Until every
// row is bound, a legacy ciphertext copied into another row still opens there;
// the nightly pass reads every active connection, so one night binds them all.
func (s *ConnectionService) openConnection(ctx context.Context, conn *repository.ExchangeConnection) (*Credentials, error) {
	creds, legacy, err := s.decryptConnection(conn)
	if err != nil || !legacy || !s.repo.IsTSSchema(ctx) {
		return creds, err
	}
	s.rebindLegacyRow(ctx, conn, creds)
	return creds, nil
}

func (s *ConnectionService) rebindLegacyRow(ctx context.Context, conn *repository.ExchangeConnection, creds *Credentials) {
	bound, err := s.bindCredentials(conn, creds.APIKey, creds.APISecret, creds.Passphrase)
	if err == nil {
		old := repository.StoredCredentials{APIKey: conn.EncryptedAPIKey, APISecret: conn.EncryptedAPISecret, Passphrase: conn.EncryptedPassphrase}
		var rewritten bool
		if rewritten, err = s.repo.RebindCredentials(ctx, conn.ID, old, bound); err == nil && rewritten && s.logger != nil {
			s.logger.Info("connection credentials bound to their row (SEC-01)",
				zap.String("user_uid", conn.UserUID),
				zap.String("exchange", conn.Exchange),
				zap.String("label", conn.Label),
			)
		}
	}
	if err != nil && s.logger != nil {
		s.logger.Warn("binding legacy credentials to their row failed; retried on the next read",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
	}
}

// bindCredentials encrypts a row's secrets bound to its user and id.
func (s *ConnectionService) bindCredentials(conn *repository.ExchangeConnection, apiKey, apiSecret, passphrase string) (repository.StoredCredentials, error) {
	var out repository.StoredCredentials
	seal := func(field, plaintext string) (string, error) {
		v, err := s.encryption.EncryptTSBound(plaintext, encryption.ConnectionFieldAAD(conn.UserUID, conn.ID, field))
		if err != nil {
			return "", fmt.Errorf("encrypt %s: %w", field, err)
		}
		return v, nil
	}
	var err error
	if out.APIKey, err = seal(encryption.FieldAPIKey, apiKey); err != nil {
		return out, err
	}
	if out.APISecret, err = seal(encryption.FieldAPISecret, apiSecret); err != nil {
		return out, err
	}
	if passphrase != "" {
		if out.Passphrase, err = seal(encryption.FieldPassphrase, passphrase); err != nil {
			return out, err
		}
	}
	return out, nil
}

// decryptConnection opens each field and reports whether any of them was
// still in a format bound to nothing.
func (s *ConnectionService) decryptConnection(conn *repository.ExchangeConnection) (*Credentials, bool, error) {
	var legacy bool
	open := func(field, ciphertext, iv, authTag string) (string, error) {
		if encryption.IsBoundTS(ciphertext) {
			return s.encryption.DecryptTSBound(ciphertext, encryption.ConnectionFieldAAD(conn.UserUID, conn.ID, field))
		}
		legacy = true
		return s.decryptField(ciphertext, iv, authTag)
	}

	apiKey, err := open(encryption.FieldAPIKey, conn.EncryptedAPIKey, conn.APIKeyIV, conn.APIKeyAuthTag)
	if err != nil {
		return nil, false, fmt.Errorf("decrypt api key: %w", err)
	}

	apiSecret, err := open(encryption.FieldAPISecret, conn.EncryptedAPISecret, conn.APISecretIV, conn.APISecretAuthTag)
	if err != nil {
		return nil, false, fmt.Errorf("decrypt api secret: %w", err)
	}

	var passphrase string
	if conn.EncryptedPassphrase != "" {
		passphrase, err = open(encryption.FieldPassphrase, conn.EncryptedPassphrase, conn.PassphraseIV, conn.PassphraseAuthTag)
		if err != nil {
			return nil, false, fmt.Errorf("decrypt passphrase: %w", err)
		}
	}

	return &Credentials{
		UserUID:    conn.UserUID,
		Exchange:   conn.Exchange,
		APIKey:     apiKey,
		APISecret:  apiSecret,
		Passphrase: passphrase,
		Demo:       conn.IsPaper,
	}, legacy, nil
}

// GetActiveConnections returns all active connections for a user (encrypted)
// CountConnections counts the user's connections, paused and deleted ones included.
func (s *ConnectionService) CountConnections(ctx context.Context, userUID string) (int, error) {
	return s.repo.CountByUser(ctx, userUID)
}

func (s *ConnectionService) GetActiveConnections(ctx context.Context, userUID string) ([]*repository.ExchangeConnection, error) {
	return s.repo.GetActiveByUser(ctx, userUID)
}

// GetActiveConnectionByLabel returns a single active connection (encrypted)
// matched by (user, exchange, label) using a TRIM-tolerant exact lookup.
// Useful for callers that already know the exact connection — avoids the
// fetch-all-then-filter dance of GetActiveConnections + iterate.
func (s *ConnectionService) GetActiveConnectionByLabel(ctx context.Context, userUID, exchange, label string) (*repository.ExchangeConnection, error) {
	return s.repo.GetByUserExchangeLabel(ctx, userUID, normalizeExchange(exchange), strings.TrimSpace(label))
}

// GetExcludedExchanges returns exchanges marked as excluded from reports/analytics.
func (s *ConnectionService) GetExcludedExchanges(ctx context.Context, userUID string) (map[string]struct{}, error) {
	return s.repo.GetExcludedExchangesByUser(ctx, userUID)
}

// GetExcludedConnectionKeys returns exclusion keys "exchange" or "exchange/label".
func (s *ConnectionService) GetExcludedConnectionKeys(ctx context.Context, userUID string) (map[string]struct{}, error) {
	return s.repo.GetExcludedConnectionKeysByUser(ctx, userUID)
}

// ListUnfinalizedExternalRebuilds passes through to ConnectionRepo. Used by
// the daily SyncScheduler's midnight recalibration pass to find connections
// whose external-rebuilder history hasn't been re-anchored on a midnight
// snapshot equity yet. See the repo method docstring for filtering rules.
func (s *ConnectionService) ListUnfinalizedExternalRebuilds(ctx context.Context, beforeCutoff, createdAfter time.Time, exchanges []string) ([]*repository.ExchangeConnection, error) {
	return s.repo.ListUnfinalizedExternalRebuilds(ctx, beforeCutoff, createdAfter, exchanges)
}

func (s *ConnectionService) listActiveTokenGuarded(ctx context.Context) ([]*repository.ExchangeConnection, error) {
	if s.repo == nil {
		return nil, errors.New("connection service not configured")
	}
	return s.repo.ListActiveByExchanges(ctx, tokenGuardedExchanges, keepAliveMaxRows)
}

// MarkRebuildFinalized passes through to ConnectionRepo. Stamps the connection
// once its rebuilt history has been recalibrated against the midnight snapshot,
// so subsequent nightly ticks skip it.
func (s *ConnectionService) MarkRebuildFinalized(ctx context.Context, connID string, at time.Time) error {
	return s.repo.MarkRebuildFinalized(ctx, connID, at)
}

// HistoryBackfilled reports whether the connection's statement backfill has
// completed. A schema without the column cannot record it, and reads as done so
// the backfill does not run on every sync.
func (s *ConnectionService) HistoryBackfilled(ctx context.Context, connID string) (bool, error) {
	if !s.repo.HasRebuildFinalizedAtCol(ctx) {
		return true, nil
	}
	at, err := s.repo.RebuildFinalizedAt(ctx, connID)
	if err != nil {
		return false, err
	}
	return at != nil, nil
}

// ClearRebuildConsent passes through to ConnectionRepo.
func (s *ConnectionService) ClearRebuildConsent(ctx context.Context, connID string) error {
	return s.repo.ClearRebuildConsent(ctx, connID)
}

// GetHistoryTarget passes through to ConnectionRepo.
func (s *ConnectionService) GetHistoryTarget(ctx context.Context, userUID, exchange, label string) (*repository.RebuiltHistoryTarget, error) {
	return s.repo.GetHistoryTarget(ctx, userUID, normalizeExchange(exchange), strings.TrimSpace(label))
}

// GetExchangeMetadata returns exchange-level metadata for active connections.
// ConnectionDays maps each of the user's connections, by snapshotConnectionKey,
// to the UTC day it has been watched since. A label connected again starts at
// the connection in place, unless that one replaced another on the same broker
// accounts soon enough (repository.ReconnectGrace).
func (s *ConnectionService) ConnectionDays(ctx context.Context, userUID string) (map[string]time.Time, error) {
	starts, err := s.repo.ConnectionStartsByUser(ctx, userUID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]time.Time, len(starts))
	for _, c := range starts {
		key := snapshotConnectionKey(c.Exchange, c.Label)
		day := calendarDay(c.Since.UTC())
		if prev, ok := out[key]; !ok || day.After(prev) {
			out[key] = day
		}
	}
	return out, nil
}

func (s *ConnectionService) GetExchangeMetadata(ctx context.Context, userUID string) ([]*ExchangeMetadata, error) {
	details, err := s.repo.GetExchangeDetailsByUser(ctx, userUID)
	if err != nil {
		return nil, err
	}

	out := make([]*ExchangeMetadata, 0, len(details))
	for _, d := range details {
		out = append(out, &ExchangeMetadata{
			Exchange: d.Exchange,
			KYCLevel: d.KYCLevel,
			IsPaper:  d.IsPaper,
		})
	}
	return out, nil
}

// decryptField decrypts a credential field.
// If iv and authTag are present → Go format (3 fields, base64).
// If iv and authTag are empty → TS format (single hex string: iv+tag+ciphertext).
// This allows seamless reading of credentials from both TS and Go enclaves.
func (s *ConnectionService) decryptField(ciphertext, iv, authTag string) (string, error) {
	if iv != "" && authTag != "" {
		// Go format: 3 separate base64 fields
		return s.encryption.DecryptString(&encryption.EncryptedData{
			Ciphertext: ciphertext,
			IV:         iv,
			AuthTag:    authTag,
		})
	}

	// TS format: single hex string (iv_16bytes + tag_16bytes + ciphertext)
	return s.encryption.DecryptTSString(ciphertext)
}

// PersistOAuthTokens re-encrypts refreshed access/refresh tokens and writes
// them back to the connection row for (userUID, exchange, label). Called by
// the cTrader connector's token persister after a successful OAuth refresh so
// the next boot does not start with an already-expired access_token.
func (s *ConnectionService) PersistOAuthTokens(ctx context.Context, userUID, exchange, label, accessToken, refreshToken string) error {
	conn, err := s.repo.GetByUserExchangeLabel(ctx, userUID, normalizeExchange(exchange), strings.TrimSpace(label))
	if err != nil {
		return fmt.Errorf("look up connection for token rotation: %w", err)
	}
	bound, err := s.bindCredentials(conn, accessToken, refreshToken, "")
	if err != nil {
		return err
	}
	return s.repo.UpdateOAuthTokens(ctx, userUID, exchange, label, bound.APIKey, bound.APISecret)
}

func (s *ConnectionService) persistSetupRotation(ctx context.Context, conn *repository.ExchangeConnection, key, secret, passphrase string) {
	if err := s.PersistOAuthTokens(ctx, conn.UserUID, conn.Exchange, conn.Label, key, secret); err != nil {
		if s.logger != nil {
			s.logger.Error("tokens rotated during connection setup could not be stored; the connection will need re-authorization",
				zap.String("user_uid", conn.UserUID),
				zap.String("exchange", conn.Exchange),
				zap.Error(err),
			)
		}
		return
	}
	if err := s.repo.UpdateCredentialsHash(ctx, conn.ID, hashCredentials(key, secret, passphrase)); err != nil && s.logger != nil {
		s.logger.Warn("tokens rotated during connection setup: credentials hash not updated",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.Error(err),
		)
	}
}

func hashCredentials(apiKey, apiSecret, passphrase string) string {
	input := fmt.Sprintf("%s:%s:%s", apiKey, apiSecret, passphrase)
	sum := sha256.Sum256([]byte(input))
	return hex.EncodeToString(sum[:])
}

func normalizeSyncIntervalMinutes(value int) int {
	if value <= 0 {
		return 1440
	}
	return value
}

// isOAuthExchange reports whether a connection's credentials are OAuth tokens
// the user obtained through a broker consent screen rather than a key they
// typed. Re-running that flow is expensive enough that an upstream outage at
// connect should not throw the tokens away.
func isOAuthExchange(exchange string) bool {
	return exchange == "ctrader" || isTokenGuarded(exchange)
}

func normalizeExchange(exchange string) string {
	e := strings.ToLower(strings.TrimSpace(exchange))
	// Normalize broker aliases to their underlying platform name
	switch e {
	case "exness":
		return "mt5"
	case "binanceusdm":
		return "binance_futures"
	}
	return e
}
