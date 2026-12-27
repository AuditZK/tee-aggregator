package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// accountIdentityTimeout bounds asking a venue which account a key opens: the
// answer is worth a wait, never the connection or the day.
const accountIdentityTimeout = 10 * time.Second

// identifiesAccount returns conn as an AccountIdentifier when the pin of its
// account can be stored.
func (s *ConnectionService) identifiesAccount(ctx context.Context, conn connector.Connector) (connector.AccountIdentifier, bool) {
	if s == nil || s.repo == nil || !s.repo.HasBrokerAccountsCol(ctx) {
		return nil, false
	}
	identifier, ok := conn.(connector.AccountIdentifier)
	return identifier, ok
}

// statedAccountPin asks the venue which account a key opens and returns its
// pin, "" when the venue gave no usable answer. The cause is logged without
// the vendor's text, which can repeat the id.
func (s *ConnectionService) statedAccountPin(ctx context.Context, identifier connector.AccountIdentifier, userUID, exchange, label string) string {
	ctx, cancel := context.WithTimeout(ctx, accountIdentityTimeout)
	defer cancel()
	id, err := identifier.AccountID(ctx)
	if err == nil && id != "" {
		return pinBrokerAccounts(userUID, []string{id})
	}
	if s.logger != nil {
		s.logger.Warn("venue did not state the account a key opens",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
			zap.Bool("answered", err == nil),
		)
	}
	return ""
}

// keyAccountAtConnect is brokerAccountsAtConnect for a key that opens one
// account. A label whose account is recorded takes no key the venue would not
// name an account for, unless it is the very key the label last held.
func (s *ConnectionService) keyAccountAtConnect(ctx context.Context, identifier connector.AccountIdentifier, userUID, exchange, label, credentialsHash string) (string, error) {
	pinned := s.statedAccountPin(ctx, identifier, userUID, exchange, label)
	if pinned == "" {
		known, err := s.repo.LabelAccounts(ctx, userUID, exchange, label)
		if err != nil || known == "" {
			return "", err
		}
		memory, err := s.repo.LabelMemory(ctx, userUID, exchange, label)
		if err != nil {
			return "", err
		}
		if memory.CredentialsHash == "" || memory.CredentialsHash != credentialsHash {
			return "", ErrAccountUnread
		}
		pinned = known
	}
	if err := s.checkLabelAccounts(ctx, userUID, exchange, label, pinned); err != nil {
		return "", err
	}
	// A paused connection counts: resumed, it would measure the account twice.
	if err := s.checkAccountsFree(ctx, userUID, exchange, label, pinned, true); err != nil {
		return "", err
	}
	return pinned, nil
}

// PinKeyAccount records the account a key-based connection just read. The
// venue is asked once: a row keeps its key for life, so its pin cannot go
// stale. A connection already syncing is never stopped by it, since it may
// share its account with another one from before accounts were recorded.
func (s *ConnectionService) PinKeyAccount(ctx context.Context, conn connector.Connector, meta *repository.ExchangeConnection) error {
	identifier, ok := s.identifiesAccount(ctx, conn)
	if !ok {
		return nil
	}
	stored, err := s.repo.BrokerAccounts(ctx, meta.ID)
	if err != nil {
		return fmt.Errorf("read pinned accounts: %w", err)
	}
	if stored != "" {
		return s.repo.RememberLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, stored, meta.CreatedAt)
	}
	syncing, err := s.repo.HasSnapshotSince(ctx, meta, calendarDay(meta.CreatedAt.UTC()))
	if err != nil {
		return err
	}
	pinned := s.statedAccountPin(ctx, identifier, meta.UserUID, meta.Exchange, meta.Label)
	if pinned == "" {
		known, err := s.repo.LabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label)
		if err != nil || known == "" || syncing {
			return err
		}
		return ErrAccountUnread
	}
	if err := s.checkLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, pinned); err != nil {
		if errors.Is(err, ErrLabelHoldsOtherAccount) && syncing {
			s.logLeftUnpinned(meta, "the label is recorded on another account")
			return nil
		}
		return err
	}
	if err := s.checkBrokerAccountsFree(ctx, meta.UserUID, meta.Exchange, meta.Label, pinned); err != nil {
		if !errors.Is(err, ErrBrokerAccountMeasured) || !syncing {
			return err
		}
		s.logLeftUnpinned(meta, "another connection measures the same account")
	} else if err := s.repo.SetBrokerAccounts(ctx, meta.ID, pinned); err != nil {
		return fmt.Errorf("pin accounts: %w", err)
	}
	return s.repo.RememberLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, pinned, meta.CreatedAt)
}

func (s *ConnectionService) logLeftUnpinned(meta *repository.ExchangeConnection, reason string) {
	if s.logger == nil {
		return
	}
	s.logger.Warn("connection left unpinned",
		zap.String("user_uid", meta.UserUID),
		zap.String("exchange", meta.Exchange),
		zap.String("label", meta.Label),
		zap.String("reason", reason),
	)
}
