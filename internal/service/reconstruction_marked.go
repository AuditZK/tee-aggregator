package service

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/trackrecord/enclave/internal/repository"
)

// markedReconstruction reports whether an exchange's in-enclave reconstruction
// marks past positions on historical prices. Its balances are exact and its
// equity is an estimate, so a day the live sync measured outranks it: an admin
// reconstruction stops at the connection's first live day.
func markedReconstruction(exchange string) bool {
	return strings.EqualFold(exchange, "mt5")
}

func liveMeasurements(stored []*repository.Snapshot) []*repository.Snapshot {
	out := make([]*repository.Snapshot, 0, len(stored))
	for _, e := range stored {
		if isLiveMeasurement(e) {
			out = append(out, e)
		}
	}
	return out
}

// LiveDayOverlap sets a rebuilt day beside the live day of the same date. The
// rebuilt day is not written; the pair is the evidence the reconstruction
// describes the account the live sync measures.
type LiveDayOverlap struct {
	Day                time.Time
	RebuiltEquity      float64
	LiveEquity         float64
	RebuiltRealized    float64
	LiveRealized       float64
	RebuiltDeposits    float64
	LiveDeposits       float64
	RebuiltWithdrawals float64
	LiveWithdrawals    float64
	RebuiltFreeMargin  *float64
	LiveFreeMargin     *float64
}

// statedFreeMargin is a row's free margin, nil at zero: a margin the broker
// did not give is stored as zero.
func statedFreeMargin(sn *repository.Snapshot) *float64 {
	if sn.Breakdown == nil || sn.Breakdown.Global == nil || sn.Breakdown.Global.AvailableMargin == 0 {
		return nil
	}
	free := sn.Breakdown.Global.AvailableMargin
	return &free
}

// markedCut is a marked reconstruction split at the connection's first live
// day.
type markedCut struct {
	firstLive time.Time
	kept      []*repository.Snapshot
	dropped   int
	overlap   []LiveDayOverlap
	agree     int
	maxGap    float64
	// handover is the first live row with its connect-time inception deposit
	// replaced by the flows the reconstruction states for that date. Nil when
	// that row carries no such stamp or no rebuilt day precedes it.
	handover *repository.Snapshot
}

// rejected reports whether more live days contradict the reconstruction than
// reproduce it. A lone miss is expected: the connect-time row and a manual
// re-sync are measured mid-day, not at the midnight a rebuilt row holds.
func (c markedCut) rejected() bool { return len(c.overlap)-c.agree > c.agree }

// cutMarkedAtFirstLiveDay keeps the rebuilt days dated before the first live
// measurement and compares the rest with the live rows they would have met.
func cutMarkedAtFirstLiveDay(rebuilt, stored []*repository.Snapshot) markedCut {
	const day = 24 * time.Hour
	live := map[time.Time]*repository.Snapshot{}
	var first *repository.Snapshot
	for _, e := range stored {
		if !isLiveMeasurement(e) || e.TotalEquity <= 0 {
			continue
		}
		live[e.Timestamp.UTC().Truncate(day)] = e
		if first == nil || e.Timestamp.Before(first.Timestamp) {
			first = e
		}
	}
	if first == nil {
		return markedCut{kept: rebuilt}
	}

	c := markedCut{firstLive: first.Timestamp.UTC().Truncate(day)}
	ordered := append([]*repository.Snapshot(nil), rebuilt...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Timestamp.Before(ordered[j].Timestamp) })
	var onFirstLive *repository.Snapshot
	for _, r := range ordered {
		d := r.Timestamp.UTC().Truncate(day)
		if d.Before(c.firstLive) {
			c.kept = append(c.kept, r)
			continue
		}
		c.dropped++
		if d.Equal(c.firstLive) {
			onFirstLive = r
		}
		e, ok := live[d]
		if !ok {
			continue
		}
		c.overlap = append(c.overlap, LiveDayOverlap{
			Day:           d,
			RebuiltEquity: r.TotalEquity, LiveEquity: e.TotalEquity,
			RebuiltRealized: r.RealizedBalance, LiveRealized: e.RealizedBalance,
			RebuiltDeposits: r.Deposits, LiveDeposits: e.Deposits,
			RebuiltWithdrawals: r.Withdrawals, LiveWithdrawals: e.Withdrawals,
			RebuiltFreeMargin: statedFreeMargin(r), LiveFreeMargin: statedFreeMargin(e),
		})
		gap := math.Abs(r.TotalEquity-e.TotalEquity) / e.TotalEquity
		if gap > c.maxGap {
			c.maxGap = gap
		}
		if gap <= liveDayCutTolerance {
			c.agree++
		}
	}

	stamped := first.Deposits > 0 && math.Abs(first.Deposits-first.TotalEquity) <= inceptionStampEpsilon
	if stamped && len(c.kept) > 0 && onFirstLive != nil {
		handover := *first
		handover.Deposits, handover.Withdrawals = onFirstLive.Deposits, onFirstLive.Withdrawals
		c.handover = &handover
	}
	return c
}

// keepLiveDaysOfMarked applies cutMarkedAtFirstLiveDay to a reconstruction
// about to be written and refuses it when the live days contradict it. The
// stored rows must be read: without them nothing tells which days were
// measured.
func (s *SyncService) keepLiveDaysOfMarked(ctx context.Context, connMeta *repository.ExchangeConnection, rebuilt []*repository.Snapshot, opts reconstructOpts) ([]*repository.Snapshot, error) {
	existing, err := s.snapshotRepo.GetByUserAndDateRange(ctx, connMeta.UserUID, time.Unix(0, 0).UTC(), time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		s.logger.Error("history reconstruction not written — stored days unreadable, live days cannot be kept",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return nil, fmt.Errorf("read stored snapshots before keeping the live days: %w", err)
	}
	mine := make([]*repository.Snapshot, 0, len(existing))
	for _, e := range existing {
		if e.Exchange == connMeta.Exchange && e.Label == connMeta.Label {
			mine = append(mine, e)
		}
	}
	cut := cutMarkedAtFirstLiveDay(rebuilt, mine)
	if cut.firstLive.IsZero() {
		return rebuilt, nil
	}
	if opts.window.isSet() {
		// A bounded repair leaves the inception alone, as it does the stamp.
		cut.handover = nil
	}
	if opts.cut != nil {
		opts.cut(LiveDayCut{
			FirstLiveDay:        cut.firstLive,
			DaysKept:            len(cut.kept),
			DaysDropped:         cut.dropped,
			DaysDroppedOverLive: len(cut.overlap),
			MaxRelativeGap:      cut.maxGap,
			Overlap:             cut.overlap,
			InceptionHandedOver: cut.handover != nil,
		})
	}
	fields := []zap.Field{
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("first_live_day", cut.firstLive.Format("2006-01-02")),
		zap.Int("days_kept", len(cut.kept)),
		zap.Int("days_dropped", cut.dropped),
		zap.Int("live_days_compared", len(cut.overlap)),
		zap.Int("live_days_reproduced", cut.agree),
		zap.Bool("inception_handed_over", cut.handover != nil),
	}
	out := cut.kept
	if cut.handover != nil {
		out = append(out, cut.handover)
	}
	if cut.rejected() {
		if opts.dryRun {
			s.logger.Warn("history reconstruction DRY RUN — most live days contradict it (series follows)", fields...)
			return out, nil
		}
		s.logger.Error("history reconstruction rejected — most live days contradict it",
			append(fields, zap.String("hint", "the reconstruction did not reproduce the days the live sync measured; nothing was written"))...)
		return nil, fmt.Errorf("reconstruction contradicts %d of %d measured days after %s",
			len(cut.overlap)-cut.agree, len(cut.overlap), cut.firstLive.Format("2006-01-02"))
	}
	s.logger.Info("history reconstruction stopped at the first live day", fields...)
	return out, nil
}
