package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// errNothingAboveFloor stops a rebuild before its credentials leave the
// enclave when none of its days could be written.
var errNothingAboveFloor = errors.New("history floor leaves no day to import")

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// HistoryFloor is the first day an import may write under a label, zero when
// it has no limit.
func (s *ConnectionService) HistoryFloor(ctx context.Context, userUID, exchange, label string) (time.Time, error) {
	if s == nil || s.repo == nil {
		return time.Time{}, nil
	}
	memory, err := s.repo.LabelMemory(ctx, userUID, normalizeExchange(exchange), ConnectionLabel(exchange, label))
	return memory.Floor, err
}

func (s *SyncService) historyFloor(ctx context.Context, connMeta *repository.ExchangeConnection) (time.Time, error) {
	return s.connSvc.HistoryFloor(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
}

// flooredWindowStart keeps a live read from booking on today's row what
// happened on the account before the label's floor.
func (s *SyncService) flooredWindowStart(ctx context.Context, connMeta *repository.ExchangeConnection, startOfDay time.Time) (time.Time, error) {
	floor, err := s.historyFloor(ctx, connMeta)
	if err != nil {
		return time.Time{}, err
	}
	return laterOf(s.activityWindowStart(ctx, connMeta, startOfDay), floor), nil
}

// dropBeforeFloor removes the days dated before the label's floor, which it
// also returns.
func (s *SyncService) dropBeforeFloor(ctx context.Context, connMeta *repository.ExchangeConnection, days []*connector.HistoricalSnapshot) ([]*connector.HistoricalSnapshot, time.Time, error) {
	floor, err := s.historyFloor(ctx, connMeta)
	if err != nil {
		return nil, floor, err
	}
	kept := daysFrom(days, floor)
	if dropped := len(days) - len(kept); dropped > 0 {
		s.logger.Info("history import cut at the label's floor",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Int("days_dropped", dropped),
			zap.Time("floor", floor),
		)
	}
	return kept, floor, nil
}

func daysFrom(days []*connector.HistoricalSnapshot, floor time.Time) []*connector.HistoricalSnapshot {
	if floor.IsZero() {
		return days
	}
	return slices.DeleteFunc(slices.Clone(days), func(d *connector.HistoricalSnapshot) bool {
		return calendarDay(d.Date).Before(floor)
	})
}

// flooredRebuildStart is rebuildStart, never before the label's floor. The
// rebuilder's default window stays the default: a floor older than it would
// widen the request.
func (s *SyncService) flooredRebuildStart(ctx context.Context, asked time.Time, conn *repository.ExchangeConnection) (time.Time, error) {
	start := rebuildStart(asked, conn)
	floor, err := s.historyFloor(ctx, conn)
	if err != nil {
		return start, err
	}
	if !floor.Before(calendarDay(time.Now().UTC())) {
		return start, errNothingAboveFloor
	}
	if start.IsZero() {
		return start, nil
	}
	return laterOf(start, floor), nil
}

func (s *ConnectionService) rememberCredentials(ctx context.Context, conn *repository.ExchangeConnection, exchange, credentialsHash string) {
	err := s.repo.RememberLabelCredentials(ctx, conn.UserUID, exchange, ConnectionLabel(exchange, conn.Label), credentialsHash)
	if err != nil && s.logger != nil {
		s.logger.Warn("re-authorized connection: label memory not updated",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
	}
}

// heldToLabelAccounts reports whether conn can only read the accounts already
// recorded for its label: brokerAccountsAtConnect refused any other, and when
// the broker did not answer the test GuardBrokerAccounts will. A broker that
// answered without naming an account proves nothing, nor does one that names
// only the holder. A key that opens one account is held to it only by the pin
// its test just took.
func (s *ConnectionService) heldToLabelAccounts(ctx context.Context, testConn connector.Connector, tested bool, conn *repository.ExchangeConnection, pinned string) (bool, error) {
	if _, ok := s.identifiesAccount(ctx, testConn); ok {
		known, err := s.repo.LabelAccounts(ctx, conn.UserUID, conn.Exchange, conn.Label)
		return pinned != "" && known == pinned && !repository.IsHolderPin(pinned), err
	}
	scoped, ok := testConn.(connector.AccountScoped)
	if !ok || !s.repo.HasBrokerAccountsCol(ctx) || (tested && len(scoped.MeasuredAccounts()) == 0) {
		return false, nil
	}
	known, err := s.repo.LabelAccounts(ctx, conn.UserUID, conn.Exchange, conn.Label)
	return known != "", err
}

// checkPastAccounts vets a past statement of a connection not pinned yet: it
// may lack an account of the label's history, never add one.
func (s *ConnectionService) checkPastAccounts(ctx context.Context, userUID, exchange, label, current string) error {
	known, err := s.repo.LabelAccounts(ctx, userUID, exchange, label)
	if err != nil {
		return err
	}
	if known != "" && !pinCovers(known, current) {
		return ErrLabelHoldsOtherAccount
	}
	return nil
}

// checkReauthorizedAccount refuses new tokens that select another account than
// the connection is pinned to. Tokens the broker could not check, and a
// connection not pinned yet, are left to the next sync's guard.
func (s *ConnectionService) checkReauthorizedAccount(ctx context.Context, existing *repository.ExchangeConnection, exchange string, testConn connector.Connector) error {
	scoped, ok := testConn.(connector.AccountScoped)
	if !ok {
		return nil
	}
	accounts := scoped.MeasuredAccounts()
	if len(accounts) == 0 {
		return nil
	}
	current := pinBrokerAccounts(existing.UserUID, accounts)
	stored, err := s.repo.BrokerAccounts(ctx, existing.ID)
	if err != nil {
		return fmt.Errorf("read pinned accounts: %w", err)
	}
	if stored == "" {
		return s.checkLabelAccounts(ctx, existing.UserUID, exchange, existing.Label, current)
	}
	if stored != current {
		return ErrBrokerAccountsChanged
	}
	return nil
}

// keepsSyncingUnpinned lets an OAuth connection that was already syncing an
// account another one measures go on without a pin: both predate the pinning,
// and refusing one now would cut its history short.
func (s *ConnectionService) keepsSyncingUnpinned(ctx context.Context, conn *repository.ExchangeConnection) bool {
	if !isOAuthExchange(conn.Exchange) {
		return false
	}
	synced, err := s.repo.HasSnapshotSince(ctx, conn, calendarDay(conn.CreatedAt.UTC()))
	if err != nil || !synced {
		return false
	}
	if s.logger != nil {
		s.logger.Warn("connection left unpinned: another one measures the same account",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
		)
	}
	return true
}
