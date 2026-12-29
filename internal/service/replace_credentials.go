package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// ErrAccountsUnverified refuses new credentials for an existing connection
// when the broker did not say which accounts they read.
var ErrAccountsUnverified = errors.New("accounts_unverified: the broker did not confirm which accounts these credentials read")

// replaceAccountScopedCredentials stores working credentials on an existing
// connection only if they read its pinned accounts, so no other account can be
// spliced into its history; brokers that cannot name accounts keep the no-op.
func (s *ConnectionService) replaceAccountScopedCredentials(
	ctx context.Context,
	existing *repository.ExchangeConnection,
	req *CreateConnectionRequest,
	normalizedExchange string,
) error {
	noop := fmt.Errorf("%w: %s", ErrConnectionAlreadyExists, ExistingConnectionNoopMessage)
	newConnector := s.connectorFor
	if newConnector == nil && s.factory != nil {
		newConnector = s.factory.Create
	}
	if newConnector == nil || !s.repo.IsTSSchema(ctx) || !s.repo.HasBrokerAccountsCol(ctx) {
		return noop
	}
	testConn, err := newConnector(&connector.Credentials{
		Exchange:   normalizedExchange,
		APIKey:     req.APIKey,
		APISecret:  req.APISecret,
		Passphrase: req.Passphrase,
	})
	if err != nil {
		return fmt.Errorf("create connector: %w", err)
	}
	scoped, ok := testConn.(connector.AccountScoped)
	if !ok {
		return noop
	}
	if !req.RebuildFrom.IsZero() {
		return ErrStartMonthSettled
	}

	s.holdToAccount(testConn, existing.UserUID, normalizedExchange, existing.Label)

	newHash := hashCredentials(req.APIKey, req.APISecret, req.Passphrase)
	if err := s.refuseCredentialsHeldElsewhere(ctx, existing, newHash); err != nil {
		return err
	}

	if err := testConn.TestConnection(ctx); err != nil {
		if fatal := reauthValidationOutcome(err); fatal != nil {
			return fatal
		}
		return fmt.Errorf("%w: %w", ErrAccountsUnverified, err)
	}
	accounts := scoped.MeasuredAccounts()
	if len(accounts) == 0 {
		return ErrAccountsUnverified
	}
	measured := pinBrokerAccounts(existing.UserUID, accounts)
	pinned, err := s.repo.BrokerAccounts(ctx, existing.ID)
	if err != nil {
		return fmt.Errorf("read pinned accounts: %w", err)
	}
	if pinned == "" {
		if err := s.checkLabelAccounts(ctx, existing.UserUID, normalizedExchange, existing.Label, measured); err != nil {
			return err
		}
		if err := s.checkBrokerAccountsFree(ctx, existing.UserUID, normalizedExchange, existing.Label, measured); err != nil {
			return err
		}
	} else if pinned != measured {
		return ErrBrokerAccountsChanged
	}

	bound, err := s.bindCredentials(existing, req.APIKey, req.APISecret, req.Passphrase)
	if err != nil {
		return err
	}
	if err := s.repo.ReplaceCredentials(ctx, existing.ID, bound, newHash); err != nil {
		return fmt.Errorf("store replaced credentials: %w", err)
	}
	if pinned == "" {
		s.pinReplacedConnection(ctx, existing, normalizedExchange, measured)
	}
	s.rememberCredentials(ctx, existing, normalizedExchange, newHash)
	req.RebuildHistory = false
	s.CaptureExchangeMetadata(ctx, existing.ID, testConn)

	if s.logger != nil {
		s.logger.Info("connection credentials replaced",
			zap.String("user_uid", existing.UserUID),
			zap.String("exchange", normalizedExchange),
			zap.String("label", existing.Label),
		)
	}
	s.dispatchReconnectHook(existing)
	return nil
}

// refuseCredentialsHeldElsewhere skips the connection's own row: the holder may retype what it holds.
func (s *ConnectionService) refuseCredentialsHeldElsewhere(ctx context.Context, existing *repository.ExchangeConnection, newHash string) error {
	if current, err := s.openConnection(ctx, existing); err == nil &&
		hashCredentials(current.APIKey, current.APISecret, current.Passphrase) == newHash {
		return nil
	}
	dup, err := s.repo.ExistsActiveByCredentialsHash(ctx, existing.UserUID, newHash)
	if err != nil {
		return fmt.Errorf("check duplicate credentials: %w", err)
	}
	if dup {
		return fmt.Errorf("%w: these exact credentials are already connected under another label", ErrConnectionAlreadyExists)
	}
	return nil
}

func (s *ConnectionService) pinReplacedConnection(ctx context.Context, conn *repository.ExchangeConnection, exchange, pinned string) {
	err := s.repo.SetBrokerAccounts(ctx, conn.ID, pinned)
	if err == nil {
		err = s.repo.RememberLabelAccounts(ctx, conn, pinned)
	}
	if err != nil && s.logger != nil {
		s.logger.Warn("pin broker accounts after credential replacement failed",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
	}
}
