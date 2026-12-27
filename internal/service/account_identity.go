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
		pin := pinBrokerAccounts(userUID, []string{id})
		if holder, ok := identifier.(connector.HolderIdentifier); ok && holder.NamesHolderOnly() {
			return repository.HolderPin(pin)
		}
		return pin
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

// PinKeyAccount holds a key-based connection to the account it just read, and
// returns an error when a day of that account must not be written under its
// label. The venue is asked once, for a key opens one account for life; an
// AccountPicker is asked again, for its choice can change.
//
// A key that opens one account never stops a connection already syncing: it
// may share the account with a connection from before accounts were recorded,
// and a silent venue or a failed write proves nothing. A picker does, as soon
// as it reads another account than the label's or cannot say which one it read.
func (s *ConnectionService) PinKeyAccount(ctx context.Context, conn connector.Connector, meta *repository.ExchangeConnection) error {
	identifier, ok := s.identifiesAccount(ctx, conn)
	if !ok {
		return nil
	}
	picker, picks := identifier.(connector.AccountPicker)
	picks = picks && picker.PicksAccount()
	err := s.pinKeyAccount(ctx, identifier, meta, picks)
	switch {
	case err == nil,
		picks && (errors.Is(err, ErrBrokerAccountsChanged) || errors.Is(err, ErrLabelHoldsOtherAccount) || errors.Is(err, ErrAccountUnread)):
		return err
	case errors.Is(err, repository.ErrNotFound):
		// Deleted while it was read: saving its row says so.
		return nil
	}
	syncing, serr := s.repo.HasSnapshotSince(ctx, meta, calendarDay(meta.CreatedAt.UTC()))
	if serr != nil || !syncing {
		return err
	}
	if s.logger != nil {
		s.logger.Warn("account of a syncing connection not settled",
			zap.String("user_uid", meta.UserUID),
			zap.String("exchange", meta.Exchange),
			zap.String("label", meta.Label),
			zap.Error(err),
		)
	}
	return nil
}

func (s *ConnectionService) pinKeyAccount(ctx context.Context, identifier connector.AccountIdentifier, meta *repository.ExchangeConnection, picks bool) error {
	// The pin holds the connection by itself. The label's record is for the
	// next one, and is written again tomorrow: no day is worth losing for it.
	remember := func(pin string) error {
		err := s.repo.RememberLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, pin, meta.CreatedAt)
		if err != nil && s.logger != nil {
			s.logger.Warn("account of a label not recorded",
				zap.String("user_uid", meta.UserUID),
				zap.String("exchange", meta.Exchange),
				zap.String("label", meta.Label),
				zap.Error(err),
			)
		}
		return nil
	}
	stored, err := s.repo.BrokerAccounts(ctx, meta.ID)
	if err != nil {
		return fmt.Errorf("read pinned accounts: %w", err)
	}
	if stored != "" && !picks {
		return remember(stored)
	}
	read := s.statedAccountPin(ctx, identifier, meta.UserUID, meta.Exchange, meta.Label)
	if stored != "" {
		switch read {
		case stored:
			return remember(stored)
		case "":
			return ErrAccountUnread
		}
		return ErrBrokerAccountsChanged
	}
	if read == "" {
		known, err := s.repo.LabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label)
		if err == nil && known != "" {
			return ErrAccountUnread
		}
		return err
	}
	if err := s.checkLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, read); err != nil {
		return err
	}
	if err := s.checkAccountsFree(ctx, meta.UserUID, meta.Exchange, meta.Label, read, true); err != nil {
		if errors.Is(err, ErrBrokerAccountMeasured) {
			return errors.Join(err, s.rememberIfSyncing(ctx, meta, read))
		}
		return err
	}
	if err := s.repo.SetBrokerAccounts(ctx, meta.ID, read); err != nil {
		return fmt.Errorf("pin accounts: %w", err)
	}
	return remember(read)
}

// rememberIfSyncing records the account of a duplicate that goes on unpinned:
// its label must refuse another account all the same once it is deleted.
func (s *ConnectionService) rememberIfSyncing(ctx context.Context, meta *repository.ExchangeConnection, pin string) error {
	syncing, err := s.repo.HasSnapshotSince(ctx, meta, calendarDay(meta.CreatedAt.UTC()))
	if err != nil || !syncing {
		return err
	}
	return s.repo.RememberLabelAccounts(ctx, meta.UserUID, meta.Exchange, meta.Label, pin, meta.CreatedAt)
}
