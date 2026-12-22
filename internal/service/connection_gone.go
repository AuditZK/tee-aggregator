package service

import (
	"context"
	"errors"

	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// errConnectionGone ends an import whose connection was deleted while it ran:
// its days would come back under a label the user gave up.
var errConnectionGone = errors.New("connection deleted while it was being read")

// saveOwned writes the days read through conn, or errConnectionGone.
func (s *SyncService) saveOwned(ctx context.Context, conn *repository.ExchangeConnection, days []*repository.Snapshot) error {
	for _, d := range days {
		d.ConnectionID = conn.ID
	}
	gone, err := s.snapshotRepo.UpsertOwned(ctx, days)
	if err != nil {
		return err
	}
	if len(gone) > 0 {
		s.logConnectionGone(conn.UserUID, conn.Exchange, len(days))
		return errConnectionGone
	}
	return nil
}

func (s *SyncService) logConnectionGone(userUID, exchange string, days int) {
	s.logger.Info("days not written: their connection was deleted while it was read",
		zap.String("user_uid", userUID),
		zap.String("exchange", exchange),
		zap.Int("days_dropped", days),
	)
}

// dropGone turns a sync whose connection was deleted into one that did
// nothing: no row, no status, no retry.
func (r *SyncResult) dropGone() {
	*r = SyncResult{
		UserUID: r.UserUID, Exchange: r.Exchange, Label: r.Label,
		Skipped: true, SkipReason: "connection deleted", connectionGone: true,
	}
}
