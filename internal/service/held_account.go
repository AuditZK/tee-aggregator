package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// ErrAccountUnread refuses tokens whose account the broker could not name
// while the user has other labels on the exchange: stored blind, they could
// replace the ones of another account.
var ErrAccountUnread = fmt.Errorf("account_unread: the broker did not name the account: %w", connector.ErrTransient)

// refuseUnreadAccount turns an outage the connect path would tolerate into
// ErrAccountUnread when the account could belong under another label.
func (s *ConnectionService) refuseUnreadAccount(ctx context.Context, conn connector.Connector, userUID, exchange, label string, testErr error) error {
	if !isOAuthExchange(exchange) || reauthValidationOutcome(testErr) != nil {
		return nil
	}
	if scoped, ok := conn.(connector.AccountScoped); ok && len(scoped.MeasuredAccounts()) > 0 {
		return nil
	}
	others, err := s.repo.HasOtherLabel(ctx, userUID, exchange, label)
	if err != nil || !others {
		return err
	}
	if s.logger != nil {
		s.logger.Warn("broker unreachable and several labels on the exchange; tokens not stored",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
			zap.Error(testErr),
		)
	}
	return ErrAccountUnread
}

// holdToAccount makes a connector whose credentials reach several accounts read
// the one the connection is pinned to, or the one its label's history was
// measured on. When none matches it keeps its own choice, which the account
// checks then refuse.
func (s *ConnectionService) holdToAccount(conn connector.Connector, userUID, exchange, label string) {
	chooser, ok := conn.(connector.AccountChooser)
	if !ok {
		return
	}
	if sharer, ok := conn.(connector.AccountSharer); ok {
		sharer.SetMeasuredElsewhere(func(account string) (bool, error) {
			ctx, cancel := context.WithTimeout(context.Background(), brokerAccountGuardTimeout)
			defer cancel()
			return s.measuredElsewhere(ctx, userUID, exchange, label, account)
		})
	}
	chooser.SetAccountChooser(func(granted []string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), brokerAccountGuardTimeout)
		defer cancel()
		held, err := s.heldAccounts(ctx, userUID, exchange, label)
		if err != nil {
			// Not a verdict on the credentials being tested.
			return "", fmt.Errorf("%w: read held account: %w", connector.ErrTransient, err)
		}
		for _, account := range granted {
			// An IBKR account is pinned with its segment: either names the pair.
			if pinCovers(held, pinBrokerAccounts(userUID, []string{account})) {
				return account, nil
			}
		}
		return "", nil
	})
}

func (s *ConnectionService) heldAccounts(ctx context.Context, userUID, exchange, label string) (string, error) {
	if s.repo == nil || !s.repo.HasBrokerAccountsCol(ctx) {
		return "", nil
	}
	conn, err := s.repo.GetByUserExchangeLabel(ctx, userUID, exchange, label)
	if err != nil && !errors.Is(err, repository.ErrNotFound) {
		return "", err
	}
	if err == nil {
		if pinned, err := s.repo.BrokerAccounts(ctx, conn.ID); err != nil || pinned != "" {
			return pinned, err
		}
	}
	return s.repo.LabelAccounts(ctx, userUID, exchange, label)
}

// checkNoPausedUnpinned refuses a new label on an OAuth exchange while another
// one is paused with an account nobody recorded: it may be this one, and a
// paused connection never syncs to say so.
func (s *ConnectionService) checkNoPausedUnpinned(ctx context.Context, userUID, exchange, label, pinned string) error {
	if !isOAuthExchange(exchange) {
		return nil
	}
	known, err := s.repo.LabelAccounts(ctx, userUID, exchange, label)
	if err != nil || known == pinned {
		return err
	}
	paused, err := s.repo.HasPausedUnpinned(ctx, userUID, exchange, label)
	if err != nil {
		return err
	}
	if paused {
		return ErrConnectionPaused
	}
	return nil
}
