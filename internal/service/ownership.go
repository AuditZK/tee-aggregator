package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
	"go.uber.org/zap"
)

// How a wallet venue connection was shown to belong to its holder, stored with
// the proof.
const (
	OwnershipMethodWalletSignature       = "wallet_signature"
	OwnershipMethodMasterSignature       = "master_signature"
	OwnershipMethodDerivedOwnerSignature = "derived_owner_signature"
	OwnershipMethodOwnerSignature        = "owner_signature"
)

var (
	ErrOwnershipNotApplicable     = errors.New("ownership proof does not apply to this connection")
	ErrOwnershipNotControlled     = errors.New("signer does not control this account")
	ErrOwnershipVenueUnreachable  = errors.New("venue unreachable while checking the signer")
	ErrOwnershipConnectionChanged = errors.New("connection changed while its ownership was checked")
	ErrOwnershipRateLimited       = errors.New("too many ownership requests")
	ErrOwnershipUnavailable       = errors.New("ownership proof not available")
)

// Stable codes a client branches on when a challenge or a proof is refused.
const (
	OwnershipCodeInvalidRequest     = "invalid_request"
	OwnershipCodeConnectionNotFound = "connection_not_found"
	OwnershipCodeNotApplicable      = "not_applicable"
	OwnershipCodeChallengeExpired   = "challenge_expired"
	OwnershipCodeChallengeMismatch  = "challenge_mismatch"
	OwnershipCodeBadSignature       = "bad_signature"
	OwnershipCodeSignerNotOwner     = "signer_not_owner"
	OwnershipCodeVenueUnreachable   = "venue_unreachable"
	OwnershipCodeConnectionChanged  = "connection_changed"
	OwnershipCodeRateLimited        = "rate_limited"
	OwnershipCodeUnavailable        = "unavailable"
	OwnershipCodeInternal           = "internal_error"
)

// OwnershipFailure is what a client is told about a refused challenge or
// proof: a stable code and a fixed message, never the underlying error.
type OwnershipFailure struct {
	Code    string
	Message string
}

var ownershipFailures = []struct {
	err     error
	failure OwnershipFailure
}{
	{repository.ErrNotFound, OwnershipFailure{OwnershipCodeConnectionNotFound, "connection not found"}},
	{ErrOwnershipNotApplicable, OwnershipFailure{OwnershipCodeNotApplicable, "this connection needs no wallet signature"}},
	{ownership.ErrChallengeExpired, OwnershipFailure{OwnershipCodeChallengeExpired, "the challenge expired, request a new one"}},
	{ownership.ErrChallengeMismatch, OwnershipFailure{OwnershipCodeChallengeMismatch, "the message is not a challenge issued for this connection"}},
	{ownership.ErrBadSignature, OwnershipFailure{OwnershipCodeBadSignature, "the signature is not valid for this challenge"}},
	{ownership.ErrSignerMismatch, OwnershipFailure{OwnershipCodeBadSignature, "the signature is not valid for this challenge"}},
	{ownership.ErrInvalidAddress, OwnershipFailure{OwnershipCodeInvalidRequest, "invalid wallet address"}},
	{ErrOwnershipNotControlled, OwnershipFailure{OwnershipCodeSignerNotOwner, "the signing wallet does not control this account"}},
	{ErrOwnershipVenueUnreachable, OwnershipFailure{OwnershipCodeVenueUnreachable, "the venue could not be reached, try again later"}},
	{ErrOwnershipConnectionChanged, OwnershipFailure{OwnershipCodeConnectionChanged, "the connection changed, request a new challenge"}},
	{ErrOwnershipRateLimited, OwnershipFailure{OwnershipCodeRateLimited, "too many requests, try again later"}},
	{ErrOwnershipUnavailable, OwnershipFailure{OwnershipCodeUnavailable, "ownership proof is not available"}},
}

// OwnershipFailureOf maps an error from OwnershipService to what a client may see.
func OwnershipFailureOf(err error) OwnershipFailure {
	for _, f := range ownershipFailures {
		if errors.Is(err, f.err) {
			return f.failure
		}
	}
	return OwnershipFailure{OwnershipCodeInternal, "internal error"}
}

// walletLink decides whether signer controls the account a connection tracks,
// and returns the method the proof is stored with. Every wallet venue has one.
type walletLink func(ctx context.Context, s *OwnershipService, account, signer string) (string, error)

var walletLinks = map[string]walletLink{
	"hyperliquid": linkHyperliquid,
	"lighter":     linkLighter,
	"polymarket":  linkPolymarket,
	"predictfun":  linkPredictFun,
}

// A Hyperliquid account is controlled by its own key, or by the master wallet
// it is a sub-account of.
func linkHyperliquid(ctx context.Context, s *OwnershipService, account, signer string) (string, error) {
	tracked, err := ownership.NormalizeAddress(account)
	if err != nil {
		return "", ErrOwnershipNotControlled
	}
	if signer == tracked {
		return OwnershipMethodWalletSignature, nil
	}
	conn, err := s.conns.venueConnector("hyperliquid", tracked)
	if err != nil {
		return "", fmt.Errorf("create hyperliquid connector: %w", err)
	}
	lister, ok := conn.(connector.SubAccountLister)
	if !ok {
		return "", ErrOwnershipNotControlled
	}
	subs, err := lister.SubAccounts(ctx, signer)
	if err != nil {
		return "", ErrOwnershipVenueUnreachable
	}
	for _, sub := range subs {
		if sub == tracked {
			return OwnershipMethodMasterSignature, nil
		}
	}
	return "", ErrOwnershipNotControlled
}

// A Lighter account is tracked by its L1 address, or by a read-only token that
// names an account index. For the token form, the L1 address that controls the
// indexed account is read from the venue's public account endpoint; the token
// itself proves nothing here.
func linkLighter(ctx context.Context, s *OwnershipService, account, signer string) (string, error) {
	if tracked, err := ownership.NormalizeAddress(account); err == nil {
		if signer != tracked {
			return "", ErrOwnershipNotControlled
		}
		return OwnershipMethodWalletSignature, nil
	}
	if !strings.HasPrefix(strings.TrimSpace(account), "ro:") {
		return "", ErrOwnershipNotControlled
	}
	conn, err := s.conns.venueConnector("lighter", account)
	if err != nil {
		return "", fmt.Errorf("create lighter connector: %w", err)
	}
	reader, ok := conn.(connector.AccountOwnerReader)
	if !ok {
		return "", ErrOwnershipNotControlled
	}
	owner, err := reader.AccountOwner(ctx, account)
	if err != nil {
		if errors.Is(err, connector.ErrTransient) {
			return "", ErrOwnershipVenueUnreachable
		}
		return "", ErrOwnershipNotControlled
	}
	controller, err := ownership.NormalizeAddress(owner)
	if err != nil || controller != signer {
		return "", ErrOwnershipNotControlled
	}
	return OwnershipMethodWalletSignature, nil
}

// A Polymarket account is the signer's own address, or a wallet the venue's
// factories deployed with the signer as its first owner. No call is made.
func linkPolymarket(_ context.Context, _ *OwnershipService, account, signer string) (string, error) {
	tracked, err := ownership.NormalizeAddress(account)
	if err != nil {
		return "", ErrOwnershipNotControlled
	}
	if signer == tracked {
		return OwnershipMethodWalletSignature, nil
	}
	wallets, err := ownership.PolymarketWallets(signer)
	if err != nil {
		return "", ErrOwnershipNotControlled
	}
	for _, w := range wallets {
		if w == tracked {
			return OwnershipMethodDerivedOwnerSignature, nil
		}
	}
	return "", ErrOwnershipNotControlled
}

// A predict.fun account is a smart account controlled by the owner key the
// chain records for it.
func linkPredictFun(ctx context.Context, s *OwnershipService, account, signer string) (string, error) {
	tracked, err := ownership.NormalizeAddress(account)
	if err != nil {
		return "", ErrOwnershipNotControlled
	}
	conn, err := s.conns.venueConnector("predictfun", tracked)
	if err != nil {
		return "", fmt.Errorf("create predictfun connector: %w", err)
	}
	reader, ok := conn.(connector.AccountOwnerReader)
	if !ok {
		return "", ErrOwnershipNotControlled
	}
	owner, err := reader.AccountOwner(ctx, tracked)
	if err != nil {
		if errors.Is(err, connector.ErrTransient) {
			return "", ErrOwnershipVenueUnreachable
		}
		return "", fmt.Errorf("read predictfun account owner: %w", err)
	}
	if owner == "" || owner != signer {
		return "", ErrOwnershipNotControlled
	}
	return OwnershipMethodOwnerSignature, nil
}

// proofSupported reports whether a wallet signature can prove a connection.
// Every wallet venue goes through the signature, whatever form its credential
// takes: a stored credential is never itself read as proof of ownership.
func proofSupported(exchange string) bool {
	venue := normalizeExchange(exchange)
	_, ok := walletLinks[venue]
	return ok && signing.IsWalletVenue(venue)
}

// ownershipStore is what OwnershipService needs from the connections.
type ownershipStore interface {
	GetActiveConnectionByLabel(ctx context.Context, userUID, exchange, label string) (*repository.ExchangeConnection, error)
	ListConnectionOwnership(ctx context.Context, userUID string) ([]ConnectionOwnership, error)
	trackedAccount(conn *repository.ExchangeConnection) (string, error)
	recordOwnershipProof(ctx context.Context, conn *repository.ExchangeConnection, method string, at time.Time) error
	venueConnector(exchange, account string) (connector.Connector, error)
}

// OwnershipService runs the wallet ownership proof: it issues a challenge for
// one of the user's wallet venue connections, checks the signed answer and
// links the signer to the tracked account before stamping the connection.
type OwnershipService struct {
	conns   ownershipStore
	issuer  *ownership.Issuer
	limiter *userRateLimiter
	logger  *zap.Logger
	now     func() time.Time
}

// NewOwnershipService builds the service. A nil issuer leaves every challenge
// and proof refused with ErrOwnershipUnavailable.
func NewOwnershipService(conns *ConnectionService, issuer *ownership.Issuer, logger *zap.Logger) *OwnershipService {
	return newOwnershipService(conns, issuer, logger)
}

func newOwnershipService(conns ownershipStore, issuer *ownership.Issuer, logger *zap.Logger) *OwnershipService {
	if logger == nil {
		logger = zap.NewNop()
	}
	return &OwnershipService{
		conns:   conns,
		issuer:  issuer,
		limiter: newUserRateLimiter(),
		logger:  logger,
		now:     time.Now,
	}
}

// List returns the ownership of each of the user's active connections.
func (s *OwnershipService) List(ctx context.Context, userUID string) ([]ConnectionOwnership, error) {
	if s.conns == nil {
		return nil, ErrOwnershipUnavailable
	}
	return s.conns.ListConnectionOwnership(ctx, userUID)
}

// Challenge issues the message signerAddress must sign to prove it controls
// the connection.
func (s *OwnershipService) Challenge(ctx context.Context, userUID, exchange, label, signerAddress string) (ownership.Challenge, error) {
	if err := s.admit(userUID); err != nil {
		return ownership.Challenge{}, err
	}
	conn, _, _, err := s.resolve(ctx, userUID, exchange, label)
	if err != nil {
		return ownership.Challenge{}, err
	}
	return s.issuer.Issue(userUID, conn.ID, signerAddress, s.now())
}

// Prove checks a signed challenge and, when the signer controls the tracked
// account, records the proof on the connection.
func (s *OwnershipService) Prove(ctx context.Context, userUID, exchange, label, message, signature string) (ConnectionOwnership, error) {
	if err := s.admit(userUID); err != nil {
		return ConnectionOwnership{}, err
	}
	conn, account, link, err := s.resolve(ctx, userUID, exchange, label)
	if err != nil {
		return ConnectionOwnership{}, err
	}
	now := s.now()
	signer, err := s.issuer.Verify(userUID, conn.ID, message, signature, now)
	if err != nil {
		s.logRefused(conn, err)
		return ConnectionOwnership{}, err
	}
	// The venue is only asked after the signature verified, so a forged
	// proof never costs an outbound call.
	method, err := link(ctx, s, account, signer)
	if err != nil {
		s.logRefused(conn, err)
		return ConnectionOwnership{}, err
	}
	if err := s.conns.recordOwnershipProof(ctx, conn, method, now); err != nil {
		switch {
		case errors.Is(err, repository.ErrNotFound):
			return ConnectionOwnership{}, ErrOwnershipConnectionChanged
		case errors.Is(err, repository.ErrOwnershipUnavailable):
			return ConnectionOwnership{}, ErrOwnershipUnavailable
		}
		return ConnectionOwnership{}, fmt.Errorf("record ownership proof: %w", err)
	}
	s.logger.Info("wallet ownership proven",
		zap.String("user_uid", userUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
		zap.String("method", method),
	)
	provedAt := now.UTC()
	return ConnectionOwnership{
		Exchange:  conn.Exchange,
		Label:     conn.Label,
		Ownership: signing.OwnershipProven,
		Method:    method,
		ProvedAt:  &provedAt,
	}, nil
}

func (s *OwnershipService) admit(userUID string) error {
	if s.issuer == nil || s.conns == nil {
		return ErrOwnershipUnavailable
	}
	if !s.limiter.Allow(userUID, s.now()) {
		return ErrOwnershipRateLimited
	}
	return nil
}

// resolve finds the user's active connection and refuses one no wallet
// signature can prove. A connection of another user reads as not found.
func (s *OwnershipService) resolve(ctx context.Context, userUID, exchange, label string) (*repository.ExchangeConnection, string, walletLink, error) {
	conn, err := s.conns.GetActiveConnectionByLabel(ctx, userUID, exchange, label)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, "", nil, repository.ErrNotFound
		}
		return nil, "", nil, fmt.Errorf("load connection: %w", err)
	}
	if conn.UserUID != userUID {
		return nil, "", nil, repository.ErrNotFound
	}
	venue := normalizeExchange(conn.Exchange)
	if !signing.IsWalletVenue(venue) {
		return nil, "", nil, ErrOwnershipNotApplicable
	}
	link, ok := walletLinks[venue]
	if !ok {
		return nil, "", nil, fmt.Errorf("no ownership rule for wallet venue %s", venue)
	}
	account, err := s.conns.trackedAccount(conn)
	if err != nil {
		return nil, "", nil, fmt.Errorf("open connection: %w", err)
	}
	return conn, account, link, nil
}

func (s *OwnershipService) logRefused(conn *repository.ExchangeConnection, err error) {
	s.logger.Debug("wallet ownership proof refused",
		zap.String("user_uid", conn.UserUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
		zap.String("code", OwnershipFailureOf(err).Code),
	)
}
