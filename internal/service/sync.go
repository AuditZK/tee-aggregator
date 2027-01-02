package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/trackrecord/enclave/internal/cache"
	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/errsanitize"
	"github.com/trackrecord/enclave/internal/errtrack"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/shape"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// QUAL-001: error format strings duplicated across the sync orchestrator.
const (
	errFmtGetConnections      = "get connections: %w"
	errFmtNoActiveConnections = "no active connections for user %s"

	// History-reconstruction source labels passed to persistHistoricalSnapshots.
	// sourceExternalRebuilder marks snapshots rebuilt OUTSIDE the SEV-SNP
	// perimeter by the history-rebuilder service — they must never enter a
	// signed report (SEC-001). sourceInEnclave covers IBKR Flex history, which
	// is reconstructed inside the enclave and is legitimately verifiable.
	sourceExternalRebuilder = "rebuilder-service"
	sourceInEnclave         = "in-enclave"
)

const (
	// defaultActivityWindow is the classic lookback for trades, cashflows and
	// funding fees: the 24h ending at the snapshot boundary. It stays the floor
	// — activityWindowStart only ever widens past it, never narrows.
	defaultActivityWindow = 24 * time.Hour

	// maxActivityLookback caps how far back a catch-up sync may reach. Several
	// connectors reject or heavily paginate very wide ranges, so a connection
	// dormant for a year must not ask for a year of trades in one call. Days
	// older than this stay unobserved — they are already lost to the gap that
	// created them.
	maxActivityLookback = 30 * 24 * time.Hour
)

// activityWindowStart returns the instant from which this sync pulls trades,
// cashflows and funding fees.
//
// This used to be a fixed `startOfDay - 24h`, which silently assumed the
// previous sync ran yesterday. Whenever a sync is missed — host reboot, outage,
// a rate-limited connector — the intervening days were never queried and their
// cashflows were lost for good. That is not merely missing detail: TWR computes
// adjustedEquity as `equity - deposits + withdrawals`, so a deposit nobody
// fetched is indistinguishable from trading profit, and an unfetched withdrawal
// reads as a loss. The equity curve absorbs the error permanently.
//
// Anchoring on the connection's last snapshot makes the window span exactly the
// unobserved period. Two deliberate bounds:
//
//   - Never NARROWER than defaultActivityWindow, except where the previous
//     snapshot's own read is known to have covered it (resumeAfterLastRead). A
//     snapshot written mid-day (a manual re-sync) must not shrink the window and
//     drop activity the previous snapshot never accounted for.
//   - Never WIDER than maxActivityLookback, so a long-dormant connection cannot
//     issue an unbounded history request.
//
// Trade-off worth knowing: after a gap, several days of trades land on the
// catch-up snapshot, inflating its trade count and volume. That is the right
// call — those trades were previously dropped entirely, and the cashflows they
// come with are what keep the return series honest.
func (s *SyncService) activityWindowStart(ctx context.Context, connMeta *repository.ExchangeConnection, startOfDay time.Time) time.Time {
	var last time.Time
	if s.snapshotRepo != nil && connMeta != nil {
		// A failed lookup deliberately degrades to the classic window rather
		// than reaching back blindly, so a flaky DB cannot turn every sync into
		// a month-wide history request.
		if latest, err := s.snapshotRepo.GetLatestByUserExchangeLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label); err == nil && latest != nil {
			last = latest.Timestamp.UTC()
		}
		// A sync rewriting today's own row reads from where the row before
		// today left off, not from today's row: the pass that first wrote
		// today read back to that row, past any missed days, and a rewrite
		// starting a day back would drop those days' flows from the row.
		if !last.IsZero() && !last.Before(startOfDay) {
			last = time.Time{}
			if prev, err := s.snapshotRepo.GetLatestByUserExchangeLabelBefore(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, startOfDay); err == nil && prev != nil {
				last = prev.Timestamp.UTC()
			}
			// A start older than the row before today belongs to a read that
			// rows written since (a gap repair) now cover: starting there
			// would book their flows a second time on today's row.
			if start := s.sameDayWindowStart(ctx, connMeta, startOfDay); start != nil && !last.IsZero() && !start.Before(last) {
				s.logger.Debug("same-day rewrite reads from where today's first write began",
					zap.String("user_uid", connMeta.UserUID),
					zap.String("exchange", connMeta.Exchange),
					zap.String("label", connMeta.Label),
					zap.Time("window_start", *start),
				)
				return *start
			}
		}
	}

	start, widened, clamped := resolveActivityWindow(startOfDay, last)
	if resumed := resumeAfterLastRead(start, startOfDay, last, s.lastLiveRead(ctx, connMeta)); resumed.After(start) {
		s.logger.Debug("activity window resumes where the previous live read stopped",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("last_snapshot", last),
			zap.Time("resumed_at", resumed),
		)
		return resumed
	}
	switch {
	case clamped:
		s.logger.Warn("activity window clamped — connection unsynced longer than the lookback cap",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("last_snapshot", last),
			zap.Duration("cap", maxActivityLookback),
		)
	case widened:
		s.logger.Info("activity window widened to cover a sync gap",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("last_snapshot", last),
			zap.Duration("window", startOfDay.Sub(start)),
		)
	}
	return start
}

// resolveActivityWindow is the policy behind activityWindowStart, split out as
// a pure function so the clamping rules are testable without a DB. A zero
// lastSnapshot means "no history known".
func resolveActivityWindow(startOfDay, lastSnapshot time.Time) (start time.Time, widened, clamped bool) {
	fallback := startOfDay.Add(-defaultActivityWindow)
	if lastSnapshot.IsZero() || !lastSnapshot.Before(fallback) {
		return fallback, false, false
	}
	if floor := startOfDay.Add(-maxActivityLookback); lastSnapshot.Before(floor) {
		return floor, true, true
	}
	return lastSnapshot, true, false
}

// instantLedgerExchanges are the venues whose cashflows carry the instant they
// happened and are filtered by that instant. Only for them can a window start
// mid-day: a ledger dated by day (IBKR Flex) stamps a flow at midnight, and a
// window resuming mid-morning would drop it for good.
var instantLedgerExchanges = map[string]bool{
	"alpaca":      true, // filtered on created_at, not on the settlement date
	"binance":     true,
	"bitget":      true,
	"bybit":       true,
	"hyperliquid": true,
	"ig":          true,
	"ig_demo":     true,
	"mexc":        true,
	"mt5":         true,
	"okx":         true,
	"polymarket":  true,
	"predictfun":  true,

	"kraken_futures": true,
}

// lastLiveRead is when the sync that wrote the connection's latest snapshot
// began, or nil when that is not known. sync_status keeps one stamp per
// connection and on an instant ledger only a sync that wrote its row moves it
// (recordSyncStatus), so it survives the attempts that failed or were skipped
// since. A stamp left by an attempt that wrote nothing carries no window start
// and reads as unknown.
func (s *SyncService) lastLiveRead(ctx context.Context, connMeta *repository.ExchangeConnection) *time.Time {
	if s.syncStatus == nil || connMeta == nil || !instantLedgerExchanges[normalizeExchange(connMeta.Exchange)] {
		return nil
	}
	st, err := s.syncStatus.GetByUserExchangeLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
	if err != nil || st.LastSyncTime == nil || (st.Status != "completed" && st.LastWindowStart == nil) {
		return nil
	}
	read := st.LastSyncTime.UTC()
	return &read
}

// sameDayWindowStart is where the pass that wrote today's row began reading,
// for a sync about to rewrite that row, or nil when that is not known.
//
// Starting such a rewrite at the previous row's midnight re-reads the hours
// that row already booked when it was itself written mid-day: deposit on X,
// manual sync on X, manual sync on D, and the deposit lands on X and on D. The
// stamp the midnight pass left says only when it ran, so the start is kept
// beside it (sync_statuses.last_window_start). A rewrite records the start it
// used, so repeated rewrites keep today's first start.
//
// Only an instant ledger can start mid-day (instantLedgerExchanges). A NULL
// column, a stamp from before today, or a start outside the lookback falls
// back to the previous row's midnight.
func (s *SyncService) sameDayWindowStart(ctx context.Context, connMeta *repository.ExchangeConnection, startOfDay time.Time) *time.Time {
	if s.syncStatus == nil || connMeta == nil || !instantLedgerExchanges[normalizeExchange(connMeta.Exchange)] {
		return nil
	}
	st, err := s.syncStatus.GetByUserExchangeLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
	// No status check: only a completed pass that wrote its row sets the
	// start, any other stamp clears it, and a failed attempt keeps the stamp
	// and the start of the pass that wrote today's row.
	if err != nil || st.LastSyncTime == nil || st.LastWindowStart == nil {
		return nil
	}
	if st.LastSyncTime.UTC().Before(startOfDay) {
		return nil
	}
	start := st.LastWindowStart.UTC()
	if !start.Before(startOfDay) || start.Before(startOfDay.Add(-maxActivityLookback)) {
		return nil
	}
	return &start
}

// resumeAfterLastRead moves the window start to where the previous live read
// began, when that read wrote the latest snapshot. A row lands on its day's
// midnight but reads activity up to the moment it is built, so the next pass,
// starting at that midnight, read the same hours twice. On a connect day that
// is every transfer made before connecting: an account funded in the morning
// and connected an hour later carried that transfer on its first two days.
//
// The read stamp is taken before the read starts, so the windows still touch
// by the few seconds a build takes rather than leave a gap: a flow nobody
// reads is booked as performance, which is the worse of the two errors.
func resumeAfterLastRead(start, startOfDay, lastSnapshot time.Time, lastRead *time.Time) time.Time {
	if lastRead == nil || lastSnapshot.IsZero() {
		return start
	}
	read := *lastRead
	// A stamp outside the latest row's own day belongs to some other write: a
	// sync of today rewriting today's row, or a status left by a skipped pass.
	if read.Before(lastSnapshot) || !read.Before(lastSnapshot.Add(24*time.Hour)) || !read.Before(startOfDay) {
		return start
	}
	if read.After(start) {
		return read
	}
	return start
}

// dayWindow restricts which reconstructed days persistHistoricalSnapshots is
// allowed to write. The zero value means "no restriction" — every day the
// provider or rebuilder returned is upserted, which is what the connect-time
// and midnight-recalibration paths want.
//
// A bounded window exists for gap repair (OPS-004): when a sync interruption
// leaves holes in an otherwise-correct timeline, a full reconstruct would
// upsert the provider's ENTIRE walk — which can span months — over days that
// were already correct. Restricting the write to the missing days repairs the
// hole without rewriting known-good history.
type dayWindow struct {
	from time.Time // inclusive, UTC midnight; zero = unbounded
	to   time.Time // inclusive, UTC midnight; zero = unbounded
}

func (w dayWindow) isSet() bool { return !w.from.IsZero() || !w.to.IsZero() }

// reconstructOpts carries the knobs the gap-repair entrypoints need. The zero
// value is the historical behaviour: full window, real write.
type reconstructOpts struct {
	window dayWindow
	// dryRun runs the whole reconstruct — including the rebuilder round-trip,
	// which for non-ZK exchanges still egresses credentials (SEC-ZK-001) — but
	// logs the resulting days instead of upserting them. Exists because some
	// rebuilder walks are RELATIVE (anchored on current equity), so splicing a
	// few rebuilt days between existing live snapshots can land on a different
	// calibration basis than its neighbours. Inspect, then write.
	dryRun bool
	// collect receives the days a dry run would have written. The log lines
	// cannot carry them: logredact masks every money field, on purpose, so a
	// diagnostic that reports through the log reports nothing. The days go to
	// the loopback caller that asked for them instead.
	collect func([]*repository.Snapshot)
	// rewrite carries a deep reconstruction through yesterday instead of
	// stopping at the earliest stored day: the stored days are read again,
	// for a connection whose accounts changed.
	rewrite bool
	// coveredFrom is the earliest instant the rebuild that produced these days
	// could see. It is the floor of the prune: a stored day above it that the
	// rebuild no longer produces is stale and goes, one below it was never
	// examined and stays. Zero means the rebuilder stated no horizon, and the
	// prune falls back to owning the whole rebuilt history.
	coveredFrom time.Time
	// since is the first day asked of the external rebuilder, zero for its
	// default window.
	since time.Time
	// notBefore drops the days dated before the connection's chosen start,
	// zero when it has none.
	notBefore time.Time
	// written receives the days a real run upserted, without the connect-time
	// row it superseded.
	written func([]*repository.Snapshot)
	// keepLiveDays stops an external rebuild, or a marked in-enclave one
	// (markedReconstruction), at the connection's first live day: every
	// rebuilt day dated on or after it is dropped before the witness gate and
	// the upsert (dropDaysFromFirstLive, keepLiveDaysOfMarked). Set only by the admin
	// reconstruct entrypoints. The connect-time backfill and the midnight
	// recalibration leave it false on purpose: there the rebuilt rows upsert
	// over the connect-day live row to retire its inception deposit.
	keepLiveDays bool
	// connecting marks the connect-time backfill, which sets keepLiveDays
	// itself when the label was measured before (measuredBefore).
	connecting bool
	// cut receives how keepLiveDays cut the series, when a live day is stored.
	// For the dry-run answer, which otherwise shows only the kept days.
	cut func(LiveDayCut)
	// diagnostics receives what an in-enclave provider reports about its own
	// run (connector.HistoryDiagnosticsReporter), failed or not.
	diagnostics func(any)
}

// rebuiltDays are the dates, UTC midnight, a reconstruction wrote in this pass.
type rebuiltDays map[time.Time]bool

func (d rebuiltDays) add(days []*repository.Snapshot) {
	for _, sn := range days {
		d[calendarDay(sn.Timestamp)] = true
	}
}

func (d rebuiltDays) has(t time.Time) bool { return d[calendarDay(t)] }

// calendarDay keys t by its own calendar date, the way the IBKR reconstruction
// files a trade or a cash flow under a day.
func calendarDay(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

// contains reports whether dayKey (a UTC midnight) falls inside the window.
func (w dayWindow) contains(dayKey time.Time) bool {
	if !w.from.IsZero() && dayKey.Before(w.from) {
		return false
	}
	if !w.to.IsZero() && dayKey.After(w.to) {
		return false
	}
	return true
}

// filter keeps only the snapshots whose day falls inside the window.
func (w dayWindow) filter(hs []*connector.HistoricalSnapshot) []*connector.HistoricalSnapshot {
	if !w.isSet() {
		return hs
	}
	out := make([]*connector.HistoricalSnapshot, 0, len(hs))
	for _, h := range hs {
		dayKey := time.Date(h.Date.Year(), h.Date.Month(), h.Date.Day(), 0, 0, 0, 0, time.UTC)
		if w.contains(dayKey) {
			out = append(out, h)
		}
	}
	return out
}

// SANITY-001 collapse guard: exchange backends can answer 200-with-zeros
// during their daily settlement window (observed: Binance fapi at 00:00 UTC
// read both futures-balance endpoints as empty with NO error — invisible to
// the transient-error guard — and two accounts persisted snapshots missing
// their whole USDⓈ-M wallet). When a fresh read collapses versus the last
// persisted snapshot of the SAME connection, re-read once after a delay and
// take the second reading: a transient zero heals, a real crash reads the
// same twice and stands.
const (
	collapseGuardRatio    = 0.5   // re-read when equity < 50% of the last snapshot
	collapseGuardFloorUSD = 100.0 // dust accounts skip the guard (noise)
	collapseGuardLookback = 5 * 24 * time.Hour
)

// collapseGuardDelay is long enough to exit a settlement window. A variable
// only so tests can run the guard without waiting it out.
var collapseGuardDelay = 2 * time.Minute

// ctraderRecurringReconstructDays bounds cTrader's every-sync reconstruction
// window. The deep historical backfill runs once at connect (since=zero); the
// recurring re-run fills recent days no sync wrote and corrects the flows of
// the days the live sync measured (mergeRealizedOnly). Must comfortably exceed
// the max plausible lag between a deposit and the next daily sync.
const ctraderRecurringReconstructDays = 14

// reconstructsEverySync reports whether an exchange's in-enclave history
// provider is re-run on every sync (not just at connect), over a bounded recent
// window (see everySyncReconstructSince). IBKR's statement states each day's
// close and flows, which the live row, holding the day before, cannot;
// cTrader's ledger's calendar-day flows see through a demo reset the live
// cash-flow read books at its raw size, and replace the mid-day measurement a
// connect or a manual re-sync leaves behind.
//
// IMPORTANT: only ever consulted INSIDE a conn.(connector.HistoricalSnapshotProvider)
// type assertion. Non-reconstructed exchanges (Hyperliquid/MEXC/Lighter) never
// satisfy that interface, so their mandatory live 24h cash-flow gap-deposit
// window is untouched. Do NOT promote this to a standalone gate.
func reconstructsEverySync(exchange string) bool {
	e := strings.ToLower(exchange)
	return e == "ibkr" || e == "ctrader"
}

// balanceReconciledExchanges lists exchanges whose live snapshots derive
// capital flows from the settled-balance residual rather than trusting the
// broker's cashflow report alone (see doc/plan-balance-reconciled-cashflow.md).
// An exchange belongs here only once its ledger is proven complete — realized
// P&L + charges reconcile to ~0 residual over an account's life —
// otherwise an under-reported fee would surface as a
// phantom withdrawal. IG earns it: its demo top-ups appear in NO transaction
// endpoint, so only the balance reveals them. Add others one at a time, each
// after its own reconciliation check. A demo connection is stored as ig_demo.
var balanceReconciledExchanges = []string{"ig", "ig_demo"}

func isBalanceReconciled(exchange string) bool {
	e := strings.ToLower(exchange)
	for _, x := range balanceReconciledExchanges {
		if x == e {
			return true
		}
	}
	return false
}

// everySyncReconstructSince returns the lookback for an every-sync
// reconstruction. Both venues bound it and read their history once, at connect
// or via the admin reconstruct endpoint: cTrader's walk is expensive (paginated
// deals + weekly cash-flow chunks), and an IBKR statement's generation time
// grows with its period (statementWindowStart, the statement backfill).
func (s *SyncService) everySyncReconstructSince(ctx context.Context, connMeta *repository.ExchangeConnection) time.Time {
	now := time.Now().UTC()
	switch strings.ToLower(connMeta.Exchange) {
	case "ctrader":
		return now.AddDate(0, 0, -ctraderRecurringReconstructDays)
	case "ibkr":
		return s.statementWindowStart(ctx, connMeta, now)
	}
	return time.Time{}
}

// SyncService orchestrates exchange synchronization.
type SyncService struct {
	// freeMarginPlans holds the free-margin rewrites a dry run computed,
	// which apply writes (free_margin_rewrite.go). Zero value ready.
	freeMarginPlans freeMarginPlanStore

	// positionShapes holds the day's position reading per connection
	// (shape.go). Zero value ready.
	positionShapes shape.Daily

	connSvc      *ConnectionService
	snapshotRepo *repository.SnapshotRepo
	syncStatus   *repository.SyncStatusRepo
	// rateLimitLog optionally journals throttle events (Flex 1018, stale-
	// statement skips) to sync_rate_limit_logs. Nil = log-only, no persistence.
	rateLimitLog *repository.SyncRateLimitLogRepo
	factory      *connector.Factory
	connCache    *cache.ConnectorCache
	logger       *zap.Logger
	// rebuilder is the optional non-ZK history-rebuilder client. When nil OR
	// not Configured(), connection-time rebuilds for non-IBKR exchanges are
	// silently skipped — keeps enclave-only dev environments functional.
	rebuilder *rebuilderclient.Client
	// historyNotifyURL, when set, is the base URL pinged after a connection's
	// history backfill completes (<url>/<userUID>). Best-effort, carries no
	// credentials, ignores the response — lets analytics run a per-user sync
	// without waiting for its daily cron. Empty = no ping.
	historyNotifyURL string
	// historyNotifyToken, when set, is sent as X-Internal-Token on that ping.
	// The endpoint it targets is a per-user sync trigger nginx exposes; a
	// shared secret is what stops anyone who can reach it from firing it.
	// Empty = no header, which is the pre-existing behaviour and keeps the
	// ping working against a receiver that does not check one yet (C6).
	historyNotifyToken string

	// deferredRetries dedups in-memory 6h rate-limit retries keyed by connection
	// ID, so a connection that 1018s on every daily pass (IBKR CTO+PEA sharing one
	// Flex token) doesn't stack overlapping timers. Guarded by deferMu.
	deferMu         sync.Mutex
	deferredRetries map[string]bool
	// deferAfter stands in for time.AfterFunc in tests.
	deferAfter func(time.Duration, func())
	// notifyRun runs a late-write analytics ping (notifyAnalyticsAsync); nil
	// = a goroutine of its own. Tests run it inline.
	notifyRun func(func())

	// backfills holds the connections whose statement backfill is running,
	// keyed user|exchange|label, so a sync and an admin call never read the
	// same year twice at once. Guarded by backfillMu.
	backfillMu sync.Mutex
	backfills  map[string]*backfillClaim

	// connectorGroup collapses concurrent builds of the SAME connector
	// (E-M1, CONN-11 residue 2). getOrCreateConnector was check-then-create:
	// two syncs racing on a cache miss each built an instance from the same
	// stored credentials, and for cTrader that means two connectors holding
	// the same single-use refresh token — whichever refreshes second is
	// rejected, and the pair the loser then persists is already dead.
	connectorGroup singleflight.Group

	// counters is optional; nil when the metrics server is off.
	counters counterIncrementer

	// fx converts accounts held in another currency than USD (fx.go). Nil =
	// stored as the connector reports them, with an error logged.
	fx fxRateSource
	// fxStoredDone remembers the connections whose stored days are all
	// converted (ensureStoredConverted), keyed user|exchange|label.
	fxStoredDone sync.Map
}

// counterIncrementer is the slice of the metrics server the service feeds.
type counterIncrementer interface {
	IncrCounter(name string, labels ...string)
}

// SetMetrics wires the Prometheus counters. Nil-safe.
func (s *SyncService) SetMetrics(c counterIncrementer) {
	s.counters = c
}

// NewSyncService creates a new sync service
func NewSyncService(
	connSvc *ConnectionService,
	snapshotRepo *repository.SnapshotRepo,
	connCache *cache.ConnectorCache,
	logger *zap.Logger,
) *SyncService {
	return &SyncService{
		connSvc:      connSvc,
		snapshotRepo: snapshotRepo,
		factory:      connector.NewFactory(),
		connCache:    connCache,
		logger:       logger,
	}
}

// SetRateLimitLogRepo configures optional rate-limit journaling. Nil-safe:
// without it, throttle events are logged but not persisted.
func (s *SyncService) SetRateLimitLogRepo(repo *repository.SyncRateLimitLogRepo) {
	s.rateLimitLog = repo
}

// recordRateLimitHit journals one throttle event (Flex 1018 race loss or
// stale-statement skip) to sync_rate_limit_logs. Best-effort: a failed insert
// only warns, it never blocks the sync path.
func (s *SyncService) recordRateLimitHit(ctx context.Context, conn *repository.ExchangeConnection) {
	if s.rateLimitLog == nil || conn == nil {
		return
	}
	if err := s.rateLimitLog.RecordHit(ctx, conn.UserUID, conn.Exchange, conn.Label, time.Now().UTC()); err != nil {
		s.logger.Warn("failed to journal rate-limit hit",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
	}
}

// SetSyncStatusRepo configures optional sync-status tracking.
func (s *SyncService) SetSyncStatusRepo(repo *repository.SyncStatusRepo) {
	s.syncStatus = repo
}

// SetRebuilderClient wires the (non-ZK) history-rebuilder-service client.
// Pass nil or an unconfigured client to disable connection-time rebuilds for
// non-IBKR exchanges (the enclave then writes nothing for HL, Lighter, … on
// connect; IBKR's in-enclave Flex rebuild is unaffected).
// SetFXSource sets where the USD rates of non-USD accounts come from.
func (s *SyncService) SetFXSource(src fxRateSource) {
	s.fx = src
}

func (s *SyncService) SetRebuilderClient(c *rebuilderclient.Client) {
	s.rebuilder = c
}

// SetHistoryNotify configures the best-effort "history rebuilt" ping: the base
// URL, and the shared secret sent as X-Internal-Token. An empty URL disables
// the ping (the enclave then stays fully blind — downstream services pick up
// new history on their own schedule). An empty token sends no header, so the
// ping keeps working against a receiver that does not check one yet.
func (s *SyncService) SetHistoryNotify(rawURL, token string) {
	s.historyNotifyURL = strings.TrimSpace(rawURL)
	s.historyNotifyToken = strings.TrimSpace(token)
}

// notifyHistoryRebuilt sends a best-effort POST to <historyNotifyURL>/<userUID>
// after a connection's historical backfill completes. It carries no payload
// and no credentials, and the response is ignored — the enclave only emits a
// ping, it never reaches into another service's data. On any failure the
// downstream service still catches up via its own cron. No-op when unset.
func (s *SyncService) notifyHistoryRebuilt(ctx context.Context, userUID string) {
	if s.historyNotifyURL == "" {
		return
	}

	endpoint := strings.TrimRight(s.historyNotifyURL, "/") + "/" + url.PathEscape(userUID)
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, nil)
	if err != nil {
		s.logger.Warn("history-rebuilt notify: build request failed", zap.Error(err))
		return
	}
	if s.historyNotifyToken != "" {
		req.Header.Set("X-Internal-Token", s.historyNotifyToken)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		s.logger.Warn("history-rebuilt notify failed",
			zap.String("user_uid", userUID), zap.Error(err))
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		s.logger.Warn("history-rebuilt notify rejected",
			zap.String("user_uid", userUID), zap.Int("status", resp.StatusCode))
		return
	}
	s.logger.Info("history-rebuilt notify sent", zap.String("user_uid", userUID))
}

// SetFactory replaces the connector factory. Used to inject a proxy-aware
// factory after construction (e.g. when EXCHANGE_HTTP_PROXY is configured).
func (s *SyncService) SetFactory(f *connector.Factory) {
	s.factory = f
}

// SyncResult holds the result of a sync operation
type SyncResult struct {
	UserUID           string    `json:"user_uid"`
	Exchange          string    `json:"exchange"`
	Label             string    `json:"label,omitempty"`
	Success           bool      `json:"success"`
	TradeCount        int       `json:"trade_count"`
	SnapshotEquity    float64   `json:"snapshot_equity"`
	SnapshotTimestamp time.Time `json:"snapshot_timestamp"`
	Error             string    `json:"error,omitempty"`

	// RateLimited is the typed form of "the broker is pacing us, retry
	// later". Error is sanitized before it is stored (egressSyncError), so
	// the text no longer carries the connector's own words and the string
	// predicate that used to arm the deferred retry stopped matching: the
	// loser of a shared Flex token race was recorded as
	// "get balance: sync failed" and never retried, and two accounts on one
	// token took turns having a day. Set from the RAW error at the failure
	// site, where the words are still there.
	RateLimited bool `json:"rate_limited,omitempty"`

	// CredentialsRejected marks a failure only the account holder can clear:
	// the broker answered and refused the stored credential for good. Set
	// from the RAW error at the failure site (isCredentialRejection), for the
	// same reason as RateLimited: the sanitized text no longer says why.
	CredentialsRejected bool `json:"credentials_rejected,omitempty"`

	// CapabilityWarnings carries key-scope gaps the connector discovered
	// while fetching the balance (connector.CapabilityWarner) — recorded in
	// sync_statuses.errorMessage under a "warning:" prefix with status still
	// "completed", mirrored to the frontend so the user is asked to widen
	// the key instead of silently publishing a partial equity.
	CapabilityWarnings []string `json:"capability_warnings,omitempty"`

	// RetryArmed marks a rate-limited result whose deferred retry IS
	// scheduled (atomic daily path only). recordSyncStatus keys off it to
	// write status "pending" instead of "error": a planned re-sync a few
	// hours out is a report, not a failure, and painting it red is exactly
	// the "blame the user's credentials" pattern this codebase keeps
	// re-learning.
	RetryArmed bool `json:"retry_armed,omitempty"`

	// Skipped marks a sync that intentionally wrote nothing because the
	// broker's freshest statement predates the last trading day — stamping it
	// with today's date would fabricate a phantom snapshot.
	// The gap is honest: a deferred retry re-syncs once the statement window
	// clears, and the nightly reconstruction fills the day regardless.
	Skipped    bool   `json:"skipped,omitempty"`
	SkipReason string `json:"skip_reason,omitempty"`

	// snapshot is the built snapshot for atomic batch saves (not serialized).
	snapshot *repository.Snapshot
	// backfillDue marks a connection whose statement backfill is still to
	// run; the caller starts it once the snapshot is saved
	// (startBackfillIfDue).
	backfillDue bool
	// historyWritten marks a sync whose every-sync reconstruction wrote days,
	// whatever became of the live row after it: those days are as new to
	// analytics as the row would have been.
	historyWritten bool
	// connectionGone marks a connection deleted while it was read (dropGone).
	connectionGone bool
	// windowStart is where this pass's activity window began, recorded with
	// the status of a pass that wrote its row (sameDayWindowStart).
	windowStart time.Time
	// readAt is taken just before this connection's balance is read. The
	// next window of an instant ledger resumes there (lastLiveRead).
	readAt time.Time
}

// SyncUser synchronizes all exchanges for a user (manual sync).
// Each exchange is individually checked for manual sync blocking.
func (s *SyncService) SyncUser(ctx context.Context, userUID string) ([]*SyncResult, error) {
	connections, err := s.connSvc.GetActiveConnections(ctx, userUID)
	if err != nil {
		return nil, fmt.Errorf(errFmtGetConnections, err)
	}

	if len(connections) == 0 {
		return nil, fmt.Errorf(errFmtNoActiveConnections, userUID)
	}

	var (
		results []*SyncResult
		mu      sync.Mutex
		wg      sync.WaitGroup
	)

	for _, conn := range connections {
		wg.Add(1)
		go func(c *repository.ExchangeConnection) {
			defer wg.Done()

			var result *SyncResult
			allowed, allowErr := s.isManualSyncAllowed(ctx, userUID, c.Exchange, c.Label)
			switch {
			case allowErr != nil:
				// ENG-001: fail closed — surface the DB error instead of
				// silently permitting the sync.
				result = &SyncResult{
					UserUID:  userUID,
					Exchange: c.Exchange,
					Label:    c.Label,
					Error:    egressSyncError("manual sync blocked", allowErr),
				}
			case !allowed:
				result = &SyncResult{
					UserUID:  userUID,
					Exchange: c.Exchange,
					Label:    c.Label,
					Error:    "manual sync blocked: snapshot already exists. Only the hourly scheduler can sync after initial snapshot.",
				}
			default:
				result = s.syncConnection(ctx, c)
			}

			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		}(conn)
	}

	wg.Wait()
	// A manual sync writes a connection's first snapshot, at any hour.
	if wantsAnalyticsNotify(results...) {
		s.notifyAnalyticsAsync(userUID, "manual sync")
	}
	return results, nil
}

// SyncExchange synchronizes a single exchange for a user (manual sync).
// If multiple labels exist for the same exchange, all matching connections are synced.
// Blocks if a snapshot already exists for this user+exchange+label (anti-cherry-picking).
func (s *SyncService) SyncExchange(ctx context.Context, userUID, exchange string) *SyncResult {
	connections, err := s.getConnectionsByExchange(ctx, userUID, exchange)
	if err != nil {
		return &SyncResult{
			UserUID:  userUID,
			Exchange: exchange,
			Error:    egressSyncError("", err),
		}
	}
	if len(connections) == 0 {
		return &SyncResult{
			UserUID:  userUID,
			Exchange: exchange,
			Error:    fmt.Sprintf("no active connection for exchange %s", exchange),
		}
	}

	for _, conn := range connections {
		allowed, allowErr := s.isManualSyncAllowed(ctx, userUID, conn.Exchange, conn.Label)
		if allowErr != nil {
			// ENG-001: fail closed on DB error.
			return &SyncResult{
				UserUID:  userUID,
				Exchange: conn.Exchange,
				Label:    conn.Label,
				Error:    egressSyncError("manual sync blocked", allowErr),
			}
		}
		if !allowed {
			return &SyncResult{
				UserUID:  userUID,
				Exchange: conn.Exchange,
				Label:    conn.Label,
				Error:    "manual sync blocked: snapshot already exists. Only the hourly scheduler can sync after initial snapshot.",
			}
		}
	}

	results := make([]*SyncResult, 0, len(connections))
	for _, conn := range connections {
		results = append(results, s.syncConnection(ctx, conn))
	}
	if wantsAnalyticsNotify(results...) {
		s.notifyAnalyticsAsync(userUID, "manual sync")
	}
	return aggregateSyncResults(userUID, exchange, results)
}

// SyncConnectionScheduledByLabel re-runs the scheduled sync pipeline for a
// single (user, exchange, label) connection, bypassing the manual-sync
// anti-cherry-pick guard (isManualSyncAllowed). Intended for one-off
// recovery of a missing snapshot when the daily scheduler failed for that
// specific connection (e.g. transient DNS/network/broker outage at 00:00
// UTC). Idempotent — Upsert overwrites today's snapshot if one already
// exists for the (userUid, timestamp, exchange, label) tuple.
//
// Uses connSvc.repo.GetByUserExchangeLabel directly (TRIM-tolerant exact
// lookup) instead of GetActiveConnections + filter, so a fresh capability
// detection on the underlying pool can't mask a real row.
//
// It runs at any hour (admin sync-connection), so analytics is told about
// what it wrote.
func (s *SyncService) SyncConnectionScheduledByLabel(ctx context.Context, userUID, exchange, label string) *SyncResult {
	result := s.syncConnectionByLabel(ctx, userUID, exchange, label)
	if wantsAnalyticsNotify(result) {
		s.notifyAnalyticsAsync(userUID, "connection re-synced")
	}
	return result
}

// SyncConnectionOnConnect takes a new or re-authorized connection's first live
// snapshot: the post-create hook's sync. Analytics is told about it now unless
// a history rebuild follows (rebuildFollows), or the statement backfill this
// sync starts: either pings once it ends, and a ping before that would publish
// the connection as imported with a single live day.
func (s *SyncService) SyncConnectionOnConnect(ctx context.Context, userUID, exchange, label string, rebuildFollows bool) *SyncResult {
	result := s.syncConnectionByLabel(ctx, userUID, exchange, label)
	if !rebuildFollows && wantsAnalyticsNotify(result) {
		s.notifyAnalyticsAsync(userUID, "first sync after connect")
	}
	return result
}

// SyncConnectionOnReconnect runs after an existing connection took new
// credentials. A day that already has its row keeps it, or retyping a key
// would choose when the day is measured (isManualSyncAllowed); only the
// failure the new credentials answer is then cleared.
func (s *SyncService) SyncConnectionOnReconnect(ctx context.Context, userUID, exchange, label string) *SyncResult {
	result := &SyncResult{UserUID: userUID, Exchange: exchange, Label: label}
	_, err := s.snapshotRepo.GetByUserExchangeLabelAndDate(ctx, userUID, exchange, label, calendarDay(time.Now().UTC()))
	if errors.Is(err, repository.ErrNotFound) {
		return s.SyncConnectionOnConnect(ctx, userUID, exchange, label, false)
	}
	if err != nil {
		result.Error = egressSyncError("read today's snapshot", err)
		return result
	}
	result.Skipped = true
	if err := s.clearSyncFailure(ctx, userUID, exchange, label); err != nil {
		result.Error = egressSyncError("clear sync failure", err)
	}
	return result
}

// clearSyncFailure ends a recorded failure without a sync: the stamps of the
// pass that wrote the last row stay, since the next read resumes from them.
func (s *SyncService) clearSyncFailure(ctx context.Context, userUID, exchange, label string) error {
	if s.syncStatus == nil {
		return nil
	}
	st, err := s.syncStatus.GetByUserExchangeLabel(ctx, userUID, exchange, label)
	if errors.Is(err, repository.ErrNotFound) || (err == nil && st.Status != "error") {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read sync status: %w", err)
	}
	if err := s.syncStatus.UpdateStatus(ctx, userUID, exchange, label, "completed", ""); err != nil {
		return fmt.Errorf("update sync status: %w", err)
	}
	s.notifyAnalyticsAsync(userUID, "connection reconnected")
	return nil
}

func (s *SyncService) syncConnectionByLabel(ctx context.Context, userUID, exchange, label string) *SyncResult {
	conn, err := s.connSvc.GetActiveConnectionByLabel(ctx, userUID, exchange, label)
	if err != nil {
		return &SyncResult{
			UserUID:  userUID,
			Exchange: exchange,
			Label:    label,
			Error:    egressSyncError("lookup connection", err),
		}
	}
	return s.syncConnection(ctx, conn)
}

// isManualSyncAllowed checks if a manual sync is permitted.
//
// Returns (allowed=false, err=nil) when a snapshot already exists for this
// user+exchange+label — the caller must refuse the sync (anti-cherry-pick).
// Returns (allowed=false, err=<db error>) when the DB lookup fails —
// the caller must also refuse and surface the error (ENG-001: fail closed,
// not open).
//
// Replaces a previous full-range scan over every historical snapshot with a
// targeted `SELECT 1 ... LIMIT 1` via ExistsForUserExchangeLabel.
func (s *SyncService) isManualSyncAllowed(ctx context.Context, userUID, exchange, label string) (bool, error) {
	exists, err := s.snapshotRepo.ExistsForUserExchangeLabel(ctx, userUID, exchange, label)
	if err != nil {
		// Fail closed: the caller surfaces the DB error to the operator
		// instead of silently letting a manual sync overwrite an
		// existing committed snapshot.
		return false, fmt.Errorf("anti-cherry-pick check failed: %w", err)
	}
	return !exists, nil
}

func (s *SyncService) getConnectionsByExchange(ctx context.Context, userUID, exchange string) ([]*repository.ExchangeConnection, error) {
	connections, err := s.connSvc.GetActiveConnections(ctx, userUID)
	if err != nil {
		return nil, fmt.Errorf(errFmtGetConnections, err)
	}
	targetExchange := normalizeExchange(exchange)
	matches := make([]*repository.ExchangeConnection, 0)
	for _, c := range connections {
		if normalizeExchange(c.Exchange) == targetExchange {
			matches = append(matches, c)
		}
	}
	return matches, nil
}

// syncConnection is the one-connection path (manual sync, deferred retry): the
// snapshot the scheduled pass would build, saved on its own, with its status.
// Both paths share buildConnectionSnapshot so a fix to one cannot miss the
// other (DUP-001).
func (s *SyncService) syncConnection(ctx context.Context, connMeta *repository.ExchangeConnection) *SyncResult {
	lastAttempt := time.Now().UTC()
	result := s.buildConnectionSnapshot(ctx, connMeta)
	defer s.startBackfillIfDue(connMeta, result)
	defer s.recordSyncStatus(ctx, connMeta, result, lastAttempt)
	if result.Error != "" || result.snapshot == nil {
		return result
	}

	if err := s.saveOwned(ctx, connMeta, []*repository.Snapshot{result.snapshot}); errors.Is(err, errConnectionGone) {
		result.dropGone()
		return result
	} else if err != nil {
		result.Error = egressSyncError("save snapshot", err)
		s.logger.Error("sync failed: save snapshot",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return result
	}

	result.Success = true
	s.logger.Info("sync completed",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Int("trades", result.TradeCount),
		zap.Float64("equity", result.SnapshotEquity),
	)
	return result
}

// SyncUserScheduledDueAtomic builds all snapshots first, then saves atomically.
// If any snapshot build fails, the successful ones are still saved.
// The save itself is transactional: all-or-nothing (TS parity).
func (s *SyncService) SyncUserScheduledDueAtomic(ctx context.Context, userUID string, now time.Time) ([]*SyncResult, error) {
	connections, err := s.connSvc.GetActiveConnections(ctx, userUID)
	if err != nil {
		return nil, fmt.Errorf(errFmtGetConnections, err)
	}

	if len(connections) == 0 {
		return nil, fmt.Errorf(errFmtNoActiveConnections, userUID)
	}

	// Phase 1: build snapshots with bounded concurrency.
	var (
		results []*SyncResult
		mu      sync.Mutex
		wg      sync.WaitGroup
	)

	// PERF-005: four connectors in parallel peak around 20 MB of heap and
	// divide a user's worst-case wall time by about four.
	connSem := make(chan struct{}, 4)
	// 5min bounds a user's slot in the midnight pass. An IBKR statement slower
	// than that is cut here and waited for by the deferred retry
	// (deferredRetryTimeout); other connectors are sub-second.
	const connTimeout = 5 * time.Minute

	// Most-stale-first, with a short launch stagger. Correctness against the
	// shared-token 1018 lives in the connector's token gate; this ordering
	// makes the gate's winner deterministic instead of a goroutine race. For
	// two accounts on one Flex token the pattern settles into stable slots:
	// the midnight winner stays 24h-stale at the next midnight and wins
	// again, while the other account keeps its own deferred-retry slot a few
	// hours later — both fresh daily, at predictable times.
	if s.syncStatus != nil {
		lastSync := make(map[string]time.Time, len(connections))
		if statuses, serr := s.syncStatus.GetByUser(ctx, userUID); serr == nil {
			for _, st := range statuses {
				if st.LastSyncTime != nil {
					lastSync[st.Exchange+"|"+st.Label] = *st.LastSyncTime
				}
			}
		}
		sort.SliceStable(connections, func(a, b int) bool {
			return lastSync[connections[a].Exchange+"|"+connections[a].Label].
				Before(lastSync[connections[b].Exchange+"|"+connections[b].Label])
		})
	}

	const launchStagger = 300 * time.Millisecond

	launchIdx := 0
	for _, conn := range connections {
		if !s.isConnectionDue(ctx, conn, now) {
			continue
		}

		wg.Add(1)
		go func(c *repository.ExchangeConnection, headStart time.Duration) {
			defer wg.Done()
			time.Sleep(headStart)
			connSem <- struct{}{}
			defer func() {
				<-connSem
			}()

			connCtx, cancel := context.WithTimeout(ctx, connTimeout)
			defer cancel()

			result := s.buildConnectionSnapshot(connCtx, c)
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		}(conn, time.Duration(launchIdx)*launchStagger)
		launchIdx++
	}

	wg.Wait()

	// Phase 2: Collect successful snapshots, log failures
	var snapshots []*repository.Snapshot
	for _, r := range results {
		if r.Error != "" {
			s.logger.Error(classifySyncError(r.Error),
				zap.String("user_uid", userUID),
				zap.String("exchange", r.Exchange),
				zap.String("label", r.Label),
				zap.String("error", r.Error),
			)
			continue
		}
		if r.snapshot != nil {
			snapshots = append(snapshots, r.snapshot)
		}
	}

	// Phase 3: Atomic save
	if len(snapshots) > 0 {
		gone, err := s.snapshotRepo.UpsertOwned(ctx, snapshots)
		if err != nil {
			s.logger.Error("atomic snapshot save failed - transaction rolled back",
				zap.String("user_uid", userUID),
				zap.Int("snapshots", len(snapshots)),
				zap.Error(err),
			)
			// Mark all as failed
			for _, r := range results {
				if r.snapshot != nil && r.Error == "" {
					r.Success = false
					r.Error = egressSyncError("atomic save failed", err)
				}
			}
		} else {
			for _, r := range results {
				if r.snapshot != nil && slices.Contains(gone, r.snapshot.ConnectionID) {
					s.logConnectionGone(userUID, r.Exchange, 1)
					r.dropGone()
				}
			}
			// Mark all with snapshots as success
			for _, r := range results {
				if r.snapshot != nil && r.Error == "" {
					r.Success = true
				}
			}
			s.logger.Info("atomic snapshot save completed",
				zap.String("user_uid", userUID),
				zap.Int("snapshots_saved", len(snapshots)-len(gone)),
			)
		}
	}

	// Phase 4: Record sync status for every result, failures included.
	//
	// Failures used to be logged here and dropped, which left a connection that
	// has NEVER synced with no row in sync_statuses at all. Nothing to mirror
	// into Neon, so the dashboard showed no error, no banner, no hint — just an
	// empty account, indefinitely. It only hits connections whose FIRST sync
	// fails, which means it only ever hit brand-new users, at the exact moment
	// they were deciding whether the product works: a connection could stay
	// silent through several daily passes with nothing on the site to say why.
	//
	// recordSyncStatus leaves lastSyncTime untouched on a failure, so this
	// stays compatible with the retry paths below, which rely on a failed
	// connection remaining due.
	for _, r := range results {
		// Phase 5 below schedules a deferred retry for exactly this
		// predicate, so the status can honestly say "pending" rather than
		// "error" — same contract as the skipped_stale case.
		if r.rateLimited() {
			r.RetryArmed = true
		}
		conn := findConnection(connections, r.Exchange, r.Label)
		if conn != nil {
			s.recordSyncStatus(ctx, conn, r, now)
			s.startBackfillIfDue(conn, r)
		}
	}

	// Phase 5: shared-token rate-limit recovery. IBKR enforces a token-level Flex
	// rate limit (1018). When two connections share one token (e.g. IBKR CTO+PEA)
	// the parallel daily pass races them and the loser gets 1018, leaving that
	// account stale until tomorrow. Retry the loser once after the token's window
	// clears (~6h) so both refresh the same day. A failed sync records its error
	// but not a lastSyncTime, so the connection stays "due" — the deferred retry,
	// or failing that the next daily pass, recovers it.
	for _, r := range results {
		if r.rateLimited() {
			if conn := findConnection(connections, r.Exchange, r.Label); conn != nil {
				s.recordRateLimitHit(ctx, conn)
				s.scheduleDeferredRetry(conn, rateLimitRetryDelay)
			}
		}
	}

	// The pass is analytics' nightly input only while it lands before the
	// nightly copy. One that runs past it, on a night of slow statements, or
	// that an operator starts by hand (admin sync-now), says what it wrote.
	if lateForNightlyAnalytics(lateWriteClock()) && wantsAnalyticsNotify(results...) {
		s.notifyAnalyticsAsync(userUID, "scheduled pass after the nightly copy")
	}

	return results, nil
}

// rateLimitRetryDelay is how long to wait before re-syncing a connection that
// lost a shared-token Flex race (IBKR 1018). It must exceed IBKR's ~3h
// token-level window with margin; 6h was chosen after 3h proved too tight.
const rateLimitRetryDelay = 6 * time.Hour

// deferredRetrySpacing staggers the retries one pass arms. Armed in the same
// second, they fired in the same second: of two connections on one Flex token
// the token's own pacing turned the second away, and a deferred retry never
// retries, so each kept a day out of two. Five minutes outlasts that pacing
// after a success and after two failures in a row.
const deferredRetrySpacing = 5 * time.Minute

// isRateLimitError reports whether a sync result error is one the same day can
// still recover from: IBKR's token-level rate limit (1018), the local token
// gate, or a statement IBKR declined to generate.
//
// That last one used to be excluded, on the grounds that 1001 and its siblings
// "clear in seconds, not hours". They do, in the middle of a trading day. The
// daily pass runs at 00:00 UTC, which is the middle of IBKR's own end-of-day
// processing, and a refusal there lasts through it. Excluded, the connection
// skipped the 6h retry that recovers every other IBKR account and waited a
// full day for the next pass, which landed in the same window and refused
// again: one account repeated that for three nights while its statements were
// being served normally in the afternoon.
//
// The match is the connector's own judgement, not a second list of codes here:
// it wraps exactly the refusals it considers transient in ErrTransient.
func isRateLimitError(errStr string) bool {
	return strings.Contains(errStr, "1018") || strings.Contains(errStr, "Too many requests") ||
		strings.Contains(errStr, "shared flex token cooling down") ||
		strings.Contains(errStr, connector.ErrTransient.Error()+": flex request failed:") ||
		strings.Contains(errStr, errsanitize.MsgRateLimited)
}

// rateLimited answers for a result whether its failure was pacing rather
// than breakage, from the typed flag first and the text as a fallback for
// results built by paths that only carry the text.
func (r *SyncResult) rateLimited() bool {
	return r.RateLimited || isRateLimitError(r.Error)
}

// lastExpectedStatementDate returns the most recent weekday (UTC) strictly
// before startOfDay — the newest statement date a daily-reporting broker can
// possibly have when the sync runs at startOfDay. Saturday, Sunday and Monday
// all expect Friday: over a weekend nothing trades, so a statement ending
// Friday is fully fresh and its close is the honest carry-forward value.
// Holidays are not modelled; the guard then skips one extra day, which the
// nightly reconstruction fills — a conservative, self-healing miss.
func lastExpectedStatementDate(startOfDay time.Time) time.Time {
	return connector.LastStatementDay(startOfDay)
}

// staleBalanceSkipReason returns a non-empty human-readable reason when conn's
// last GetBalance figure is too old to be stamped with startOfDay's date.
// Connectors that don't report freshness (everything except statement-based
// brokers) and statements without a parsable date fail open: empty reason.
//
// This is the root fix for the phantom-snapshot defect: the
// midnight sync used to write the statement's two-day-old equity under today's
// date; on weekend dates the backfill never revisits the row, so the stale
// value became a permanent fake ±N% zigzag in every derived metric.
func staleBalanceSkipReason(conn connector.Connector, startOfDay time.Time) string {
	fp, ok := conn.(connector.BalanceFreshnessProvider)
	if !ok {
		return ""
	}
	asOf := fp.BalanceAsOf()
	if asOf.IsZero() {
		return ""
	}
	expected := lastExpectedStatementDate(startOfDay)
	if asOf.Before(expected) {
		return fmt.Sprintf("stale statement: balance as of %s, need >= %s to stamp %s",
			asOf.Format("2006-01-02"), expected.Format("2006-01-02"), startOfDay.Format("2006-01-02"))
	}
	return ""
}

// warnOnAberrantDailyMove logs a WARN when a live snapshot implies a
// flow-adjusted daily move beyond ±50% versus the previous stored snapshot —
// the safety net recommended by AUDIT_HL_DAILY_GAIN_BUG.md (May 2026) that
// would have caught the phantom-snapshot defect a year earlier. Detection
// only: the snapshot is still written, an operator investigates.
func (s *SyncService) warnOnAberrantDailyMove(ctx context.Context, snap *repository.Snapshot) {
	if snap == nil || s.snapshotRepo == nil {
		return
	}
	prev, err := s.snapshotRepo.GetLatestByUserExchangeLabelBefore(ctx, snap.UserUID, snap.Exchange, snap.Label, snap.Timestamp)
	if err != nil || prev == nil || prev.TotalEquity <= 0 {
		return
	}
	base := prev.TotalEquity
	if snap.Deposits > 0 {
		base += snap.Deposits
	}
	if base <= 0 {
		return
	}
	move := (snap.TotalEquity - prev.TotalEquity - (snap.Deposits - snap.Withdrawals)) / base
	if move > 0.5 || move < -0.5 {
		s.logger.Warn("aberrant daily move on live snapshot (flow-adjusted > 50%)",
			zap.String("user_uid", snap.UserUID),
			zap.String("exchange", snap.Exchange),
			zap.String("label", snap.Label),
			zap.Time("day", snap.Timestamp),
			zap.Float64("move_pct", move*100),
			zap.Float64("prev_equity", prev.TotalEquity),
			zap.Float64("new_equity", snap.TotalEquity),
			zap.Float64("deposits", snap.Deposits),
			zap.Float64("withdrawals", snap.Withdrawals),
		)
	}
}

// scheduleDeferredRetry re-syncs a single connection once, after delay, to
// recover the loser of a shared-token Flex race so both accounts refresh the
// same day. The timer is in-memory: if the enclave restarts within the window it
// is lost, and the next daily pass retries (a failed sync records no status, so
// the connection stays "due"). Dedup'd per connection ID so repeated 1018s don't
// stack timers.
//
// The retry lands hours after analytics' nightly copy, so each retry that
// writes pings analytics for its user (finishDeferredRetry).
func (s *SyncService) scheduleDeferredRetry(conn *repository.ExchangeConnection, delay time.Duration) {
	if conn == nil {
		return
	}
	s.deferMu.Lock()
	if s.deferredRetries == nil {
		s.deferredRetries = make(map[string]bool)
	}
	if s.deferredRetries[conn.ID] {
		s.deferMu.Unlock()
		return // a retry is already pending for this connection
	}
	delay += time.Duration(len(s.deferredRetries)) * deferredRetrySpacing
	s.deferredRetries[conn.ID] = true
	after := s.deferAfter
	s.deferMu.Unlock()
	if after == nil {
		after = func(d time.Duration, f func()) { time.AfterFunc(d, f) }
	}

	s.logger.Info("scheduling deferred sync retry after rate limit",
		zap.String("user_uid", conn.UserUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
		zap.Duration("delay", delay),
	)

	after(delay, func() {
		wrote := false
		defer func() { s.finishDeferredRetry(conn, wrote) }()
		wrote = s.retryConnectionDeferred(conn)
	})
}

// deferredRetryTimeout holds the whole Flex poll plus the rest of the sync. The
// retry lands in IBKR's overnight batch, where a statement can need most of
// that poll; at five minutes flat the poll was cut and the day lost.
var deferredRetryTimeout = connector.FlexPollBudget() + 5*time.Minute

// retryConnectionDeferred re-syncs one connection out-of-band and saves its
// snapshot independently of the daily batch. It never schedules another deferral:
// one retry per daily cycle bounds the work, and if it still fails the next daily
// pass picks the connection up. Reports whether it wrote rows analytics has to
// hear about (wantsAnalyticsNotify).
func (s *SyncService) retryConnectionDeferred(conn *repository.ExchangeConnection) (wrote bool) {
	ctx, cancel := context.WithTimeout(context.Background(), deferredRetryTimeout)
	defer cancel()

	attempt := time.Now().UTC()
	result := s.buildConnectionSnapshot(ctx, conn)
	defer s.startBackfillIfDue(conn, result)
	// Decided once the save below is settled, on every return: the every-sync
	// reconstruction can have written days before a live read that failed.
	defer func() { wrote = wantsAnalyticsNotify(result) }()
	if result.Error != "" {
		s.logger.Warn("deferred rate-limit retry still failing",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.String("error", result.Error),
		)
		return
	}
	if result.snapshot == nil {
		return
	}
	if err := s.saveOwned(ctx, conn, []*repository.Snapshot{result.snapshot}); errors.Is(err, errConnectionGone) {
		result.dropGone()
		return
	} else if err != nil {
		s.logger.Error("deferred rate-limit retry save failed",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
		return
	}
	result.Success = true
	s.recordSyncStatus(ctx, conn, result, attempt)
	s.logger.Info("deferred rate-limit retry succeeded",
		zap.String("user_uid", conn.UserUID),
		zap.String("exchange", conn.Exchange),
		zap.String("label", conn.Label),
	)
	return
}

// buildConnectionSnapshot builds a snapshot without saving (for atomic batch).
func (s *SyncService) buildConnectionSnapshot(ctx context.Context, connMeta *repository.ExchangeConnection) (result *SyncResult) {
	defer func() {
		if v := recover(); v != nil {
			s.logger.Error("snapshot build panicked",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.String("panic", errtrack.SanitizeRecovered(v)),
			)
			failed := &SyncResult{
				UserUID:  connMeta.UserUID,
				Exchange: connMeta.Exchange,
				Label:    connMeta.Label,
				Error:    genericSyncFailure,
			}
			if result != nil {
				failed.backfillDue, failed.historyWritten = result.backfillDue, result.historyWritten
			}
			result = failed
		}
	}()
	start := time.Now()
	s.logger.Info("building snapshot",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
	)
	result = &SyncResult{
		UserUID:  connMeta.UserUID,
		Exchange: connMeta.Exchange,
		Label:    connMeta.Label,
	}

	conn, ok := s.connectorFor(ctx, connMeta, result, start)
	if !ok {
		return result
	}
	rebuilt, backfill, rerr := s.reconstructIfEverySync(ctx, connMeta, conn, result)
	if errors.Is(rerr, errConnectionGone) {
		result.dropGone()
		return result
	}
	result.backfillDue = backfill
	result.historyWritten = len(rebuilt) > 0
	if errors.Is(rerr, connector.ErrStatementNotPublished) {
		s.deferStatement(ctx, conn, connMeta, result, statementNotPublishedReason())
		return result
	}
	result.readAt = time.Now().UTC()
	balance, ok := s.liveBalance(ctx, conn, connMeta, result, start)
	if !ok {
		return result
	}
	if err := s.connSvc.PinKeyAccount(ctx, conn, connMeta); err != nil {
		result.Error = egressSyncError("check account", err)
		s.logger.Error("live snapshot refused: account not the connection's",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return result
	}

	// The snapshot lands at startOfDay (today 00:00 UTC), so trades and
	// cashflows come from the window before it: 24h, or back to the last
	// snapshot after a missed sync (activityWindowStart).
	now := time.Now().UTC()
	startOfDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	if s.skipStaleStatement(ctx, conn, connMeta, result, startOfDay) {
		return result
	}

	// An IBKR live row restates the statement this pass just rebuilt day by
	// day: a flow or a trade filed under one of those days is already booked
	// there, and booking it again here reads as a loss or a gain of its size.
	if !liveHoldsPreviousStatement(connMeta.Exchange) {
		rebuilt = nil
	}
	windowStart, err := s.flooredWindowStart(ctx, connMeta, startOfDay)
	if err != nil {
		result.Error = egressSyncError("read history floor", err)
		return result
	}
	result.windowStart = windowStart
	act := s.readActivity(ctx, conn, connMeta, result.windowStart, now, rebuilt)
	// After the cashflow read: Bybit and OKX find their gaps there.
	s.collectCapabilityWarnings(conn, connMeta, result)
	s.logEquityBasis(conn, connMeta)
	s.logBalanceCrossCheck(conn, connMeta)
	s.logBalanceDegradations(conn, connMeta)
	s.completeBreakdown(ctx, conn, connMeta, act.breakdown, balance)
	native := liveNative{deposits: act.deposits, withdrawals: act.withdrawals}
	// Everything below compares with stored rows, which are in USD: convert
	// first.
	fx, ok := s.convertLive(ctx, conn, connMeta, balance, &act, startOfDay, result)
	if !ok {
		return result
	}
	native.fx = fx

	deposits, withdrawals, ok := s.reconcileCapitalFlow(ctx, connMeta, startOfDay, act.trades, balance.Equity, balance.UnrealizedPnL, act.reconciliationCharges(), act.deposits, act.withdrawals, native, !act.unread)
	// A ledger that was read states the flows exactly. The published PnL is
	// only the fallback: its newest mark dips by unpaid winnings and leaves
	// out maker rebates, and either reads as a flow.
	if pp, published := conn.(connector.CumulativePnLProvider); published && !act.flowsStated {
		deposits, withdrawals, ok = s.flowsFromPublishedPnL(ctx, pp, connMeta, startOfDay, balance.Equity)
	} else if act.flowsUnread && !s.isFirstSync(ctx, connMeta) {
		ok = false
	}
	if !ok {
		s.deferUnreadLedger(connMeta, result)
		return result
	}
	if r, ok := conn.(connector.SettledBalanceRestater); ok && r.HidesCapitalFlows() {
		deposits, withdrawals = s.flowsFromRestatedBalance(ctx, r, connMeta, startOfDay, balance.Equity, deposits, withdrawals)
	}
	// UX-001: the first snapshot of a connection that reported no cashflow
	// books the balance it already holds as a deposit, so its returns have a
	// base and the equity curve an inception marker.
	if deposits == 0 && balance.Equity > 0 && s.isFirstSync(ctx, connMeta) {
		deposits = balance.Equity
	}

	result.snapshot = &repository.Snapshot{
		UserUID:      connMeta.UserUID,
		Exchange:     connMeta.Exchange,
		Label:        connMeta.Label,
		ConnectionID: connMeta.ID,
		Timestamp:    startOfDay,
		// equity == realized + unrealized. The available cash is not the
		// realized balance: on a margin account it can be deeply negative
		// while the equity is positive.
		TotalEquity:     balance.Equity,
		RealizedBalance: balance.Equity - balance.UnrealizedPnL,
		UnrealizedPnL:   balance.UnrealizedPnL,
		Deposits:        deposits,
		Withdrawals:     withdrawals,
		TotalTrades:     len(act.trades),
		TotalVolume:     act.breakdown.totalVolume(),
		TotalFees:       act.breakdown.totalFees(),
		Breakdown:       act.breakdown.toRepo(balance.Equity, balance.Available, len(act.trades)),
		// Explicit, so an upsert over a row once written as reconstructed
		// flips it back to live.
		IsHistorical: false,
	}
	stampFX(result.snapshot.Breakdown, fx.currency, fx.rate)
	result.TradeCount = len(act.trades)
	result.SnapshotEquity = balance.Equity
	result.SnapshotTimestamp = startOfDay

	// Safety net (AUDIT_HL_DAILY_GAIN_BUG.md): flag implausible daily moves
	// before they land in metrics. Detection only, the write still happens.
	s.warnOnAberrantDailyMove(ctx, result.snapshot)

	return result
}

// connectorFor decrypts the connection's credentials and returns its
// connector, or records the failure on result.
func (s *SyncService) connectorFor(ctx context.Context, connMeta *repository.ExchangeConnection, result *SyncResult, start time.Time) (connector.Connector, bool) {
	creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
	if err != nil {
		result.Error = egressSyncError("get credentials", err)
		s.logger.Error(classifySyncError("get credentials: "+err.Error()), zap.String("exchange", connMeta.Exchange), zap.String("step", "decrypt"), zap.Duration("elapsed", time.Since(start)), zap.Error(err))
		return nil, false
	}
	conn, err := s.getOrCreateConnector(connMeta.Exchange, connMeta.UserUID, connMeta.Label, creds)
	if err != nil {
		result.Error = egressSyncError("create connector", err)
		s.logger.Error(classifySyncError("create connector: "+err.Error()), zap.String("exchange", connMeta.Exchange), zap.String("step", "connector"), zap.Duration("elapsed", time.Since(start)), zap.Error(err))
		return nil, false
	}
	return conn, true
}

// reconstructIfEverySync re-runs the history reconstruction of the venues
// that do it on every sync, over a bounded recent window
// (everySyncReconstructSince): IBKR to state each day from its statement,
// cTrader to heal the live/reconstruction boundary deposit double-count. Every
// other venue reconstructs once, at connect (ReconstructHistoryOnConnect).
// Returns the days it wrote (none when it failed, was refused or did not run),
// whether the connection's statement backfill is still to run, which replaces
// the window until it has, and the reconstruction's error.
func (s *SyncService) reconstructIfEverySync(ctx context.Context, connMeta *repository.ExchangeConnection, conn connector.Connector, result *SyncResult) (rebuiltDays, bool, error) {
	hsp, ok := conn.(connector.HistoricalSnapshotProvider)
	if !ok || !reconstructsEverySync(connMeta.Exchange) {
		return nil, false, nil
	}
	written := rebuiltDays{}
	opts := reconstructOpts{written: written.add}
	if _, periodic := conn.(connector.PeriodHistoryProvider); periodic {
		if !s.historyBackfilled(ctx, connMeta) {
			return nil, true, nil
		}
		start, err := s.chosenHistoryStart(ctx, connMeta, time.Time{})
		if err != nil {
			noteReconstructionFailure(result, err)
			return nil, false, err
		}
		opts.notBefore = start
	}
	err := s.syncFromHistoricalProvider(ctx, connMeta, hsp, s.everySyncReconstructSince(ctx, connMeta), opts)
	if !errors.Is(err, connector.ErrStatementNotPublished) {
		noteReconstructionFailure(result, err)
	}
	return written, false, err
}

// liveBalance reads the balance through the collapse guard, or records the
// failure on result.
func (s *SyncService) liveBalance(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, result *SyncResult, start time.Time) (*connector.Balance, bool) {
	balance, err := s.fetchBalanceWithCollapseGuard(ctx, conn, connMeta)
	if errors.Is(err, connector.ErrStatementNotPublished) {
		s.deferStatement(ctx, conn, connMeta, result, statementNotPublishedReason())
		return nil, false
	}
	if err != nil {
		result.Error = egressSyncError("get balance", err)
		result.RateLimited = isRateLimitError(err.Error())
		// Never cleared here: an expired IBKR token is named by the reconstruction
		// that ran first, and this read only finds the token cooling down.
		if isCredentialRejection(err.Error()) {
			result.CredentialsRejected = true
		}
		s.logger.Error(classifySyncError("get balance: "+err.Error()), zap.String("exchange", connMeta.Exchange), zap.String("label", connMeta.Label), zap.String("step", "get_balance"), zap.Duration("elapsed", time.Since(start)), zap.Error(err))
		return nil, false
	}
	s.logger.Info("balance fetched", zap.String("exchange", connMeta.Exchange), zap.String("label", connMeta.Label), zap.Duration("elapsed", time.Since(start)))
	return balance, true
}

// skipStaleStatement refuses to stamp a statement older than the last
// trading day with today's date, which fabricated phantom snapshots. Writing
// nothing is honest: the reconstruction fills the day
// and the deferred retry picks up the fresh statement.
func (s *SyncService) skipStaleStatement(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, result *SyncResult, startOfDay time.Time) bool {
	reason := staleBalanceSkipReason(conn, startOfDay)
	if reason == "" {
		return false
	}
	s.deferStatement(ctx, conn, connMeta, result, reason)
	return true
}

// deferStatement skips the live snapshot of a statement that does not hold the
// last business day yet, and arms the retry that will find it published.
func (s *SyncService) deferStatement(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, result *SyncResult, reason string) {
	result.Skipped = true
	result.SkipReason = reason
	s.logger.Warn("skipping live snapshot: stale statement",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("reason", reason),
	)
	s.collectCapabilityWarnings(conn, connMeta, result)
	s.recordRateLimitHit(ctx, connMeta)
	s.scheduleDeferredRetry(connMeta, rateLimitRetryDelay)
}

// statementNotPublishedReason states, for sync_statuses, the statement IBKR
// has not published yet. IBKR's own wording stays in the log.
func statementNotPublishedReason() string {
	return fmt.Sprintf("stale statement: statement for %s not published yet",
		connector.LastStatementDay(time.Now()).Format("2006-01-02"))
}

// liveActivity is what a sync reads over its activity window.
type liveActivity struct {
	trades         []*connector.Trade
	breakdown      *aggregatedBreakdown
	fundingCharges float64
	// reconCharges is the funding over [from, now], the window the balance
	// reconciliation compares; fundingCharges, written on the row, covers the
	// closed days of fundingWindow. A balance-reconciled venue (IG) books a
	// charge in the balance the instant it is made, so its reconciliation
	// needs the instant window or a same-day rewrite reads a charge as a
	// withdrawal and the next row reads it back as a deposit.
	reconCharges float64
	deposits     float64
	withdrawals  float64
	// cashflows are the flows deposits and withdrawals were summed from,
	// kept so a non-USD account can convert each at its own day's rate.
	cashflows []*connector.Cashflow
	// flowsStated is true once the venue's cashflow ledger was read, even
	// empty. A venue without one may still derive its flows another way.
	flowsStated bool
	// flowsUnread is true when the venue has a cashflow ledger and its read
	// failed in a way a later one can cure: the flows are unknown, not zero.
	flowsUnread bool
	// unread is true when the read of the trades, the funding or the flows
	// failed: what is missing would pass for a capital flow in the balance
	// reconciliation.
	unread bool
}

// reconciliationCharges is the funding the balance reconciliation subtracts:
// the instant window's, not the closed days written on the row.
func (a liveActivity) reconciliationCharges() float64 { return a.reconCharges }

// fundingWindow is the funding a live row carries: whole closed UTC days,
// [midnight of the activity window's start, midnight of now), the rule the
// activity recount applies too (a row at D 00:00 carries [D-1 00:00, D
// 00:00)). The fills and flows keep the instant-to-instant window; funding
// cannot. Binance and Bybit stamp a settlement on the hour (00:00:00) and
// post it seconds to minutes later, while the midnight pass reads from
// 00:00:00 on and the next window resumes at that pass's start stamp:
// a 00:00 settlement posted after the read fell before every later window
// and was never counted. On whole days it belongs to the day it opens and
// is read a day after it was posted. The windows are half-open and touch, so
// each row counts once, and a pass that rewrites its own day reads the same
// window again over the same row.
func fundingWindow(from, now time.Time) (time.Time, time.Time) {
	return calendarDay(from.UTC()), calendarDay(now.UTC())
}

// readActivity reads the window's trades, funding fees and cashflows, leaving
// out those filed under a day in booked. Trades and funding fees are
// best-effort.
func (s *SyncService) readActivity(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, from, now time.Time, booked rebuiltDays) liveActivity {
	var act liveActivity
	var swapSymbols []string
	// A connector may hand back the fills it read before failing; they are
	// kept. The gap itself reaches the sync status through the connector's
	// CapabilityWarner marker (Binance Portfolio Margin: pm_trades_unreadable).
	trades, terr := conn.GetTrades(ctx, from, now)
	if terr != nil {
		s.logger.Warn("trade fetch failed; the window's trades, volume and fees may be short",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Int("trades_read", len(trades)),
			zap.Error(terr),
		)
		act.unread = true
	}
	act.trades = trades
	act.trades = slices.DeleteFunc(act.trades, func(t *connector.Trade) bool { return booked.has(t.Timestamp) })
	for _, t := range act.trades {
		if t.MarketType == connector.MarketSwap {
			swapSymbols = appendUnique(swapSymbols, t.Symbol)
		}
	}
	act.breakdown = s.aggregateTrades(act.trades)
	if fl, ok := conn.(connector.FeeLedgerFetcher); ok {
		if fees, err := fl.GetNetTradingFees(ctx, from, now); err != nil {
			s.logger.Warn("fee ledger read failed; the window's fees are the fills' own",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.Error(err),
			)
		} else {
			act.breakdown.getOrCreateMarket(primaryMarketType(connMeta.Exchange)).fees += fees
		}
	}

	if ffFetcher, ok := conn.(connector.FundingFeesFetcher); ok {
		fFrom, fTo := fundingWindow(from, now)
		if fees, err := ffFetcher.GetFundingFees(ctx, swapSymbols, fFrom); err != nil {
			act.unread = true
			s.logger.Debug("funding fee read failed; the window's funding is missing",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.Error(err),
			)
		} else {
			for _, f := range fees {
				if !f.Timestamp.UTC().Before(from) {
					act.reconCharges += f.Amount
				}
			}
			fees = slices.DeleteFunc(fees, func(f *connector.FundingFee) bool {
				ts := f.Timestamp.UTC()
				return ts.Before(fFrom) || !ts.Before(fTo)
			})
			act.fundingCharges = applyFundingFees(act.breakdown, connMeta.Exchange, fees)
		}
	}
	s.readCashflows(ctx, conn, connMeta, from, booked, &act)
	return act
}

// readCashflows sums the window's deposits and withdrawals into act, those
// filed under a day in booked left out, and marks the ledger as read. A failed
// read is logged and leaves the window without flows.
func (s *SyncService) readCashflows(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, from time.Time, booked rebuiltDays, act *liveActivity) {
	cfFetcher, ok := conn.(connector.CashflowFetcher)
	if !ok {
		return
	}
	cashflows, err := cfFetcher.GetCashflows(ctx, from)
	if err != nil {
		if !errors.Is(err, connector.ErrNoCashflowLedger) {
			s.warnCashflowFetchFailed(connMeta, err)
			act.unread = true
			act.flowsUnread = !errors.Is(err, connector.ErrCashflowsRefused)
		}
		return
	}
	act.cashflows = slices.DeleteFunc(cashflows, func(cf *connector.Cashflow) bool { return booked.has(cf.Timestamp) })
	for _, cf := range act.cashflows {
		if cf.Amount > 0 {
			act.deposits += cf.Amount
		} else {
			act.withdrawals -= cf.Amount
		}
	}
	act.flowsStated = true
}

// deferUnreadLedger writes no row for a day whose flows could not be
// established, and arms the retry. Written without them, the row is marked
// complete with a deposit counted as a gain, or on a balance-reconciled venue
// with the missing P&L counted as a flow, and the next row starts after it.
// Skipped, the next read goes back to the last row written.
func (s *SyncService) deferUnreadLedger(connMeta *repository.ExchangeConnection, result *SyncResult) {
	result.Skipped = true
	result.SkipReason = "ledger not read"
	s.logger.Warn("skipping live snapshot: the day's deposits and withdrawals could not be established",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
	)
	s.scheduleDeferredRetry(connMeta, rateLimitRetryDelay)
}

// completeBreakdown fills each market's equity from the connector when it
// reports one, and otherwise gives the whole equity to the venue's primary
// market: breakdown_by_market must always carry equity, the gRPC mapper
// builds the global aggregate from it.
func (s *SyncService) completeBreakdown(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection, breakdown *aggregatedBreakdown, balance *connector.Balance) {
	if bmFetcher, ok := conn.(connector.BalanceByMarketFetcher); ok {
		if marketBalances, err := bmFetcher.GetBalanceByMarket(ctx); err == nil {
			s.enrichBreakdownWithBalances(breakdown, marketBalances)
		} else {
			s.logger.Debug("balance by market fetch failed (non-critical)",
				zap.String("exchange", connMeta.Exchange),
				zap.Error(err),
			)
		}
	}
	if !breakdown.hasAnyEquity() {
		m := breakdown.getOrCreateMarket(primaryMarketType(connMeta.Exchange))
		m.equity = balance.Equity
		m.availableMargin = balance.Available
	}
}

// Only a first row, or one whose key may not read the ledger, is still written
// after this: a missed deposit reads as performance for the day.
func (s *SyncService) warnCashflowFetchFailed(connMeta *repository.ExchangeConnection, err error) {
	s.logger.Warn("cashflow fetch failed; the window's deposits and withdrawals are unknown",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Error(err),
	)
}

// collectCapabilityWarnings forwards the connector's key-scope gaps to the sync
// status. It runs once every read that can report one is done, and before an
// early return, so it adds only what the result does not carry yet (the
// reconstruction step may have recorded its own, E-M4).
func (s *SyncService) collectCapabilityWarnings(conn connector.Connector, connMeta *repository.ExchangeConnection, result *SyncResult) {
	cw, ok := conn.(connector.CapabilityWarner)
	if !ok {
		return
	}
	var added []string
	for _, w := range cw.CapabilityWarnings() {
		if !slices.Contains(result.CapabilityWarnings, w) {
			result.CapabilityWarnings = append(result.CapabilityWarnings, w)
			added = append(added, w)
		}
	}
	if len(added) > 0 {
		s.logger.Warn("connector reported capability gaps",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Strings("warnings", added),
		)
	}
}

func findConnection(connections []*repository.ExchangeConnection, exchange, label string) *repository.ExchangeConnection {
	for _, c := range connections {
		if c.Exchange == exchange && c.Label == label {
			return c
		}
	}
	return nil
}

func (s *SyncService) isConnectionDue(ctx context.Context, conn *repository.ExchangeConnection, now time.Time) bool {
	if s.syncStatus == nil {
		return true
	}

	intervalMinutes := conn.SyncIntervalMinutes

	status, err := s.syncStatus.GetByUserExchangeLabel(ctx, conn.UserUID, conn.Exchange, conn.Label)
	if err != nil {
		if err == repository.ErrNotFound {
			return true
		}
		s.logger.Warn("failed to load sync status; treating as due",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
		return true
	}

	if status.LastSyncTime == nil {
		return true
	}

	return isDueByInterval(status.LastSyncTime, intervalMinutes, now)
}

func isDueByInterval(lastSync *time.Time, intervalMinutes int, now time.Time) bool {
	if intervalMinutes <= 0 {
		intervalMinutes = 1440
	}
	if lastSync == nil {
		return true
	}

	last := lastSync.UTC()
	current := now.UTC()
	if current.Before(last) {
		return false
	}

	// Daily sync (1440 min): use calendar-day comparison instead of 24h delta.
	// This prevents drift when sync runs at 00:58 then 01:15 then 01:30 etc.
	// A connection is due if the current UTC date is after the last sync UTC date.
	if intervalMinutes >= 1440 {
		lastDate := last.Truncate(24 * time.Hour)
		currentDate := current.Truncate(24 * time.Hour)
		return currentDate.After(lastDate)
	}

	return current.Sub(last) >= time.Duration(intervalMinutes)*time.Minute
}

// syncStatusStamp returns the lastSyncTime to persist for a finished attempt.
//
// A failure returns nil, which the repository coalesces so the stored value
// survives. That matters twice over. Stamping an error would make the
// connection look freshly synced and drop it out of the due set the deferred
// rate-limit retry and the next daily pass rely on, and it would let a
// connection that has never once succeeded advertise a "last synced" time it
// never earned.
func syncStatusStamp(status string, attempt time.Time) *time.Time {
	if status == "error" {
		return nil
	}
	return &attempt
}

func (s *SyncService) recordSyncStatus(ctx context.Context, conn *repository.ExchangeConnection, result *SyncResult, lastAttempt time.Time) {
	if s.syncStatus == nil || conn == nil || result == nil || result.connectionGone {
		return
	}

	status, errMsg := syncStatusRow(result)

	stamp := syncStatusStamp(status, lastAttempt)
	// On an instant ledger the stamp is where the next read resumes: only a
	// pass that wrote its row moves it, to the instant that row was read. A
	// skipped or deferred attempt stamped here sent the retry back to the
	// previous row's midnight, over hours that row had already booked.
	if instantLedgerExchanges[normalizeExchange(conn.Exchange)] {
		switch {
		case status != "completed":
			stamp = nil
		case !result.readAt.IsZero():
			stamp = &result.readAt
		}
	}

	record := &repository.SyncStatus{
		UserUID:      conn.UserUID,
		Exchange:     conn.Exchange,
		Label:        conn.Label,
		LastSyncTime: stamp,
		Status:       status,
		TotalTrades:  result.TradeCount,
		ErrorMessage: errMsg,
	}
	// Only a pass that wrote its row says where that row's read began; any
	// other stamp is written with a NULL start (sameDayWindowStart).
	if status == "completed" && result.snapshot != nil && !result.windowStart.IsZero() {
		ws := result.windowStart.UTC()
		record.LastWindowStart = &ws
	}

	if err := s.syncStatus.Upsert(ctx, record); err != nil {
		s.logger.Warn("failed to persist sync status",
			zap.String("user_uid", conn.UserUID),
			zap.String("exchange", conn.Exchange),
			zap.String("label", conn.Label),
			zap.Error(err),
		)
	}
}

// syncStatusRow decides the status and errorMessage a sync result is recorded
// with in sync_statuses. errorMessage carries machine-readable prefixes that
// analytics mirrors into exchange_status (sync-status-mapping.ts): keep the
// two vocabularies in step.
func syncStatusRow(result *SyncResult) (status, errMsg string) {
	status = "error"
	errMsg = result.Error
	switch {
	case result.CredentialsRejected && !result.Success:
		// The broker answered and refused the stored credential for good
		// (an expired Flex token, a revoked key, a changed password). The
		// sanitized text stays the generic one, because the same words at
		// connect mean a typo rather than an expiry; the marker alone tells
		// analytics this connection waits on its holder (needs_reauth), which
		// is what the frontend emails them about. Ahead of the deferral
		// cases: on IBKR the refusal comes with a "cooling down" on the live
		// read, and no retry clears an expired token.
		errMsg = "reauth_required: " + credentialsRejectedMsg
	case result.Skipped:
		// Surfaced as non-"completed" so a stale-statement skip is visible in
		// sync_statuses instead of the silent success that hid the
		// phantom-snapshot defect for months. The column is backed by the
		// legacy Postgres enum SyncStatusEnum (pending|syncing|completed|error
		// — absent from every current Prisma schema but still constraining the
		// column), so a literal 'skipped_stale' is rejected (22P02).
		// 'pending' is the honest member: the
		// day's fresh statement is not available yet and a retry is armed.
		// The machine-readable marker lives in errorMessage.
		status = "pending"
		errMsg = "skipped_stale: " + result.SkipReason
	case result.RetryArmed && result.Error != "":
		// Rate-limited with a deferred retry armed (shared Flex token). Same
		// enum constraint as above: "pending" is the honest member — the
		// re-sync is scheduled, the data is complete up to yesterday, and
		// nothing is wrong with the user's credentials. Machine-readable
		// marker in errorMessage, mirroring the skipped_stale contract.
		status = "pending"
		errMsg = "deferred_rate_limit: " + result.Error
	case syncStatusMarker(result.Error) != "":
		// E-H5 / C4: a machine-readable marker in errorMessage, same shape as
		// skipped_stale:/deferred_rate_limit:/warning: above. Without it, a
		// dead OAuth token and a dropped TCP connection both landed in
		// sync_statuses as "get balance: sync failed", so nothing downstream
		// could tell "reconnect your account" (only the user can fix it) from
		// "we will retry tonight" (nobody needs to do anything). Analytics
		// maps reauth_required: onto exchange_status.status = needs_reauth.
		// The status column stays "error": the sync did fail.
		errMsg = syncStatusMarker(result.Error) + ": " + result.Error
	case result.Success:
		status = "completed"
		// A successful sync can still carry key-scope warnings — recorded in
		// errorMessage under a stable machine-readable prefix ("warning:")
		// so the analytics mirror and the frontend can key off it without a
		// schema change; status stays "completed" (the sync DID succeed on
		// what the key covers).
		if errMsg == "" && len(result.CapabilityWarnings) > 0 {
			errMsg = "warning: " + strings.Join(result.CapabilityWarnings, ",")
		}
	}
	return status, errMsg
}

// reconcileCapitalFlow returns the snapshot's deposits/withdrawals. For eligible
// exchanges it replaces the broker-reported figures with balance-reconciled
// ones: the settled balance is truth, and any change the ledger (realized P&L +
// charges) and the reported flow do not explain is a hidden capital movement —
// the failure a demo top-up that appears in no transaction endpoint would
// otherwise cause. See doc/plan-balance-reconciled-cashflow.md. Falls back to
// the reported figures when the exchange is not eligible, no prior snapshot
// exists (first sync — inception-deposit handles that), or the lookup fails.
//
// The reconciliation runs in the account's own currency: the trades and the
// charges are in it, and two days' balances converted at two days' rates
// differ by the rate's move, which would read as a flow every day.
//
// It explains the balance's move since the previous row with the ledger read
// since that row, so it needs that ledger whole. ok is false when ledgerRead
// says a read failed: the caller writes no row.
func (s *SyncService) reconcileCapitalFlow(
	ctx context.Context,
	connMeta *repository.ExchangeConnection,
	before time.Time,
	trades []*connector.Trade,
	equity, unrealizedPnL, fundingCharges, reportedDeposits, reportedWithdrawals float64,
	native liveNative,
	ledgerRead bool,
) (deposits, withdrawals float64, ok bool) {
	if !isBalanceReconciled(connMeta.Exchange) {
		return reportedDeposits, reportedWithdrawals, true
	}
	prev, err := s.snapshotRepo.GetLatestByUserExchangeLabelBefore(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, before)
	if err != nil || prev == nil {
		return reportedDeposits, reportedWithdrawals, true
	}
	if !ledgerRead {
		return 0, 0, false
	}

	var realizedPnL float64
	for _, tr := range trades {
		realizedPnL += tr.RealizedPnL
	}
	rate := native.rate()
	dep, wd := InferCapitalFlow(
		ReconInputs{SettledBalance: nativeSettledBalance(prev, native.fx.currency, rate)},
		ReconInputs{
			SettledBalance: (equity - unrealizedPnL) / rate,
			RealizedPnL:    realizedPnL,
			Charges:        fundingCharges,
			ReportedFlow:   native.deposits - native.withdrawals,
		},
		reconThreshold(equity/rate),
	)
	if dep != native.deposits || wd != native.withdrawals {
		s.logger.Info("capital flow reconciled from balance",
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Float64("reported_deposits", native.deposits),
			zap.Float64("reported_withdrawals", native.withdrawals),
			zap.Float64("reconciled_deposits", dep),
			zap.Float64("reconciled_withdrawals", wd),
		)
	}
	return dep * rate, wd * rate, true
}

// liveNative is what a live reading's flows were in the account's own
// currency, before convertLive, and how the reading was converted.
type liveNative struct {
	deposits, withdrawals float64
	fx                    liveFX
}

// rate is the USD value of one unit of the account currency, 1 when the
// reading was not converted.
func (n liveNative) rate() float64 {
	if n.fx.rate > 0 {
		return n.fx.rate
	}
	return 1
}

// nativeSettledBalance is a stored row's settled balance in the account's
// currency. A row with no conversion stamp was written before the conversion
// existed, in that currency already; a stamped one is divided by its own
// day's rate.
func nativeSettledBalance(prev *repository.Snapshot, currency string, rate float64) float64 {
	var g *repository.MarketMetrics
	if prev.Breakdown != nil {
		g = prev.Breakdown.Global
	}
	switch {
	case g == nil || g.NativeCurrency == "":
		return prev.RealizedBalance
	case g.NativeCurrency == currency && g.FXRateToUSD > 0:
		return prev.RealizedBalance / g.FXRateToUSD
	default:
		return prev.RealizedBalance / rate
	}
}

// publishedPnLNoise is the share of equity below which a derived flow is read
// as noise. The venue's PnL comes in hourly points and the read lands minutes
// after one, so an active account drifts a few dollars between the two; booked,
// that drift is a deposit or a withdrawal every day.
const publishedPnLNoise = 0.0025

// flowsFromPublishedPnL derives the capital flows of a venue that reports none:
// whatever moved the equity since the previous read without moving the PnL the
// venue publishes. The previous read is the latest stored row, at the instant
// its sync read the account when that is known, since the connect-time row is
// stamped at midnight but read hours later.
//
// A first sync has no previous read and leaves the inception rule to book the
// starting equity. A PnL the venue cannot state at that instant books nothing
// and says so, rather than turning the whole move into a flow. ok is false when
// the PnL could not be read at all: the flows are unknown until it is.
func (s *SyncService) flowsFromPublishedPnL(ctx context.Context, pp connector.CumulativePnLProvider, connMeta *repository.ExchangeConnection, startOfDay time.Time, equity float64) (deposits, withdrawals float64, ok bool) {
	prev, err := s.snapshotRepo.GetLatestByUserExchangeLabelBefore(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, startOfDay)
	if err != nil || prev == nil {
		return 0, 0, true
	}
	measured := s.readInstant(ctx, connMeta, prev, startOfDay)
	before, err := pp.CumulativePnL(ctx, measured)
	if err == nil {
		var now float64
		if now, err = pp.CumulativePnL(ctx, time.Time{}); err == nil {
			deposits, withdrawals = InferCapitalFlow(
				ReconInputs{SettledBalance: prev.TotalEquity},
				ReconInputs{SettledBalance: equity, RealizedPnL: now - before},
				math.Max(reconThreshold(equity), publishedPnLNoise*math.Abs(equity)),
			)
		}
	}
	if err != nil {
		s.logger.Warn("capital flow not derived from the published pnl",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return 0, 0, errors.Is(err, connector.ErrPnLNotCovered)
	}
	if deposits != 0 || withdrawals != 0 {
		s.logger.Info("capital flow derived from the published pnl",
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("previous_read", measured),
			zap.Float64("deposits", deposits),
			zap.Float64("withdrawals", withdrawals),
		)
	}
	return deposits, withdrawals, true
}

// readInstant is when the account was read for prev, the latest row before
// today's: the instant its sync ran when that is known, its midnight otherwise.
func (s *SyncService) readInstant(ctx context.Context, connMeta *repository.ExchangeConnection, prev *repository.Snapshot, startOfDay time.Time) time.Time {
	measured := prev.Timestamp.UTC()
	if read := s.lastLiveRead(ctx, connMeta); read != nil && !read.Before(measured) && read.Before(measured.Add(24*time.Hour)) && read.Before(startOfDay) {
		return *read
	}
	if start := s.sameDayWindowStart(ctx, connMeta, startOfDay); start != nil && !start.Before(measured) && start.Before(measured.Add(24*time.Hour)) && !s.previousRowRebuilt(ctx, connMeta, prev) {
		// A rewrite of today's row: the stamp is today's, but the pass that
		// first wrote the row started where the previous row was read, and
		// kept that instant. Measuring from the previous row's midnight
		// instead puts the PnL made before its read on today's row as a flow.
		// A row the rebuilder has since rewritten holds its midnight equity,
		// not the equity of that read, so it keeps the midnight.
		return *start
	}
	return measured
}

// flowsFromRestatedBalance completes the flows a venue reported with what its
// ledger left out: the gap between the previous row's settled balance and what
// the account would have held then had only its trading moved it since.
//
// A balance that cannot be restated keeps the reported flows and says so.
func (s *SyncService) flowsFromRestatedBalance(ctx context.Context, r connector.SettledBalanceRestater, connMeta *repository.ExchangeConnection, startOfDay time.Time, equity, reportedDeposits, reportedWithdrawals float64) (deposits, withdrawals float64) {
	prev, err := s.snapshotRepo.GetLatestByUserExchangeLabelBefore(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, startOfDay)
	if err != nil || prev == nil {
		return reportedDeposits, reportedWithdrawals
	}
	restated, err := r.SettledBalanceAt(ctx, s.readInstant(ctx, connMeta, prev, startOfDay))
	if err != nil {
		s.logger.Warn("capital flow not cross-checked with the balance; an unlisted deposit would count as performance",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return reportedDeposits, reportedWithdrawals
	}
	missing := restated - prev.RealizedBalance - (reportedDeposits - reportedWithdrawals)
	if math.Abs(missing) < math.Max(reconThreshold(equity), publishedPnLNoise*math.Abs(equity)) {
		return reportedDeposits, reportedWithdrawals
	}
	deposits = reportedDeposits + math.Max(missing, 0)
	withdrawals = reportedWithdrawals + math.Max(-missing, 0)
	s.logger.Info("capital flow the venue did not list, read from the balance",
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Float64("deposits", deposits),
		zap.Float64("withdrawals", withdrawals),
	)
	return deposits, withdrawals
}

// previousRowRebuilt reports whether prev was written by the external
// rebuilder (the midnight recalibration rewrites the connect-day row at its
// midnight equity). A failed lookup answers true, which keeps the midnight.
func (s *SyncService) previousRowRebuilt(ctx context.Context, connMeta *repository.ExchangeConnection, prev *repository.Snapshot) bool {
	if prev.FromExternalRebuilder {
		return true
	}
	rebuilt, err := s.snapshotRepo.IsFromExternalRebuilder(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, prev.Timestamp)
	return err != nil || rebuilt
}

// enrichBreakdownWithBalances populates equity and available_margin per market
// from the connector's BalanceByMarketFetcher, matching TS parity.
func (s *SyncService) enrichBreakdownWithBalances(agg *aggregatedBreakdown, balances []*connector.MarketBalance) {
	for _, mb := range balances {
		if mb.Equity == 0 && mb.AvailableMargin == 0 {
			continue
		}
		ma := agg.getOrCreateMarket(mb.MarketType)
		ma.equity = mb.Equity
		ma.availableMargin = mb.AvailableMargin
	}
}

// ReconstructHistoryOnConnect runs the historical snapshot backfill triggered
// by a freshly created connection (wired via ConnectionService.SetPostCreateHook).
//
// Decrypts the credentials, builds the connector, and — if the connector
// implements HistoricalSnapshotProvider — fetches the daily timeline and
// upserts it as is_historical=true rows. Best-effort: errors are logged, never
// returned (the caller is a goroutine with no surface to surface them on).
//
// Runs once at connection time. Subsequent syncs only produce live snapshots,
// except for IBKR which keeps an every-sync Flex refresh handled in
// syncConnection (Flex returns the full window cheaply and can carry
// retroactive corrections).
func (s *SyncService) ReconstructHistoryOnConnect(ctx context.Context, userUID, exchange, label string) {
	s.reconstructHistoryFor(ctx, userUID, exchange, label, reconstructOpts{connecting: true})
}

// measuredBefore reports whether the label holds a day the live sync measured
// before this connection was made: reconnected under a new key, it keeps those
// days instead of having them rebuilt. A failed read keeps them too.
func (s *SyncService) measuredBefore(ctx context.Context, connMeta *repository.ExchangeConnection) bool {
	created := calendarDay(connMeta.CreatedAt.UTC())
	stored, err := s.snapshotRepo.GetByUserAndDateRange(ctx, connMeta.UserUID, time.Unix(0, 0).UTC(), created)
	if err != nil {
		return true
	}
	for _, sn := range stored {
		if sn.Exchange != connMeta.Exchange || sn.Label != connMeta.Label || !sn.Timestamp.Before(created) {
			continue
		}
		if markedReconstruction(connMeta.Exchange) {
			if isLiveMeasurement(sn) {
				return true
			}
		} else if !sn.FromExternalRebuilder {
			return true
		}
	}
	return false
}

// ReconstructHistoryAdmin is the full reconstruction an operator asks for on an
// existing connection (POST /api/v1/admin/reconstruct without a window). Same
// routing as ReconstructHistoryOnConnect, except that an external rebuild
// stops at the connection's first live day: by then the connection has days
// the live sync measured, and the report starts the verifiable record right
// after the last reconstructed row, so a rebuilt row written over a live day
// takes that day out of the verified period.
func (s *SyncService) ReconstructHistoryAdmin(ctx context.Context, userUID, exchange, label string, since time.Time) {
	s.reconstructHistoryFor(ctx, userUID, exchange, label, reconstructOpts{keepLiveDays: true, since: since})
}

// ReconstructHistoryRange backfills ONLY the days in [from, to] (inclusive,
// UTC midnights). Same routing and same credential handling as
// ReconstructHistoryOnConnect — the only difference is that days outside the
// window are discarded before the upsert, so existing snapshots on either
// side are left untouched.
//
// This is the gap-repair entrypoint (OPS-004): use it when a sync outage left
// holes in an otherwise-correct timeline. A zero from/to degrades to the full
// reconstruct, so callers that mean "only these days" must pass both.
// dryRun performs the full reconstruct but logs the resulting days instead of
// writing them — use it before committing a splice into an existing timeline.
//
// Admin only, like ReconstructHistoryAdmin: an external rebuild writes no day
// on or after the connection's first live day, inside the window or not.
func (s *SyncService) ReconstructHistoryRange(ctx context.Context, userUID, exchange, label string, from, to time.Time, dryRun bool, since time.Time) {
	s.reconstructHistoryFor(ctx, userUID, exchange, label, reconstructOpts{
		window: dayWindow{
			from: time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, time.UTC),
			to:   time.Date(to.Year(), to.Month(), to.Day(), 0, 0, 0, 0, time.UTC),
		},
		dryRun:       dryRun,
		keepLiveDays: true,
		since:        since,
	})
}

// DryRunReconstructRange runs a reconstruction without writing and hands back
// the days it would have persisted, so they can be compared against what is
// already stored. Synchronous, unlike ReconstructHistoryRange: the caller is
// waiting for the answer, not for confirmation that work started.
//
// The cut is how the run stopped at the connection's first live day, nil when
// no live day is stored: with it the caller can tell an empty answer cut whole
// from a rebuild that returned nothing.
func (s *SyncService) DryRunReconstructRange(ctx context.Context, userUID, exchange, label string, from, to, since time.Time) ([]*repository.Snapshot, *LiveDayCut) {
	out, cut, _ := s.DryRunReconstruct(ctx, userUID, exchange, label, from, to, since)
	return out, cut
}

// DryRunReconstruct is DryRunReconstructRange with what the provider reports
// about its own run. A zero from and to previews the full reconstruction,
// inception rule included, which a window leaves out.
func (s *SyncService) DryRunReconstruct(ctx context.Context, userUID, exchange, label string, from, to, since time.Time) ([]*repository.Snapshot, *LiveDayCut, any) {
	var out []*repository.Snapshot
	var cut *LiveDayCut
	var diagnostics any
	s.reconstructHistoryFor(ctx, userUID, exchange, label, reconstructOpts{
		window: dayWindow{
			from: time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, time.UTC),
			to:   time.Date(to.Year(), to.Month(), to.Day(), 0, 0, 0, 0, time.UTC),
		},
		dryRun:       true,
		collect:      func(sn []*repository.Snapshot) { out = sn },
		keepLiveDays: true,
		since:        since,
		cut:          func(c LiveDayCut) { cut = &c },
		diagnostics:  func(d any) { diagnostics = d },
	})
	return out, cut, diagnostics
}

// reconstructHistoryFor pings analytics once when it ends, whatever it wrote,
// unless it was a dry run. At connect it is also the ping for the live row the
// first sync left to it (SyncConnectionOnConnect): pinging only after a
// successful write left that row unmirrored whenever the rebuild failed or the
// exchange had none, until the nightly copy. When a statement backfill is
// already running it reads nothing itself and still pings; the backfill pings
// again once it ends (startStatementBackfill).
func (s *SyncService) reconstructHistoryFor(ctx context.Context, userUID, exchange, label string, opts reconstructOpts) {
	if !opts.dryRun {
		defer s.notifyHistoryRebuilt(context.WithoutCancel(ctx), userUID)
	}
	connMeta, err := s.connSvc.GetActiveConnectionByLabel(ctx, userUID, exchange, label)
	if err != nil {
		s.logger.Error("history backfill: connection lookup failed",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
			zap.Error(err),
		)
		return
	}
	if opts.since, err = s.flooredRebuildStart(ctx, opts.since, connMeta); errors.Is(err, errNothingAboveFloor) {
		s.logger.Info("history backfill skipped: the label's floor leaves no day to import",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
		)
		return
	} else if err != nil {
		s.logger.Error("history backfill: history floor not read, nothing imported",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
			zap.Error(err),
		)
		return
	}
	creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, userUID, exchange, label)
	if err != nil {
		s.logger.Error("history backfill: credential decrypt failed",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.String("label", label),
			zap.Error(err),
		)
		return
	}
	conn, err := s.getOrCreateConnector(connMeta.Exchange, connMeta.UserUID, label, creds)
	if err != nil {
		s.logger.Error("history backfill: connector create failed",
			zap.String("user_uid", userUID),
			zap.String("exchange", exchange),
			zap.Error(err),
		)
		return
	}
	if !opts.dryRun {
		// The first sync may have refused the account: nor may its past be written.
		if err := s.connSvc.PinKeyAccount(ctx, conn, connMeta); err != nil {
			s.logger.Error("history backfill refused: account not the connection's",
				zap.String("user_uid", userUID),
				zap.String("exchange", exchange),
				zap.String("label", label),
				zap.Error(err),
			)
			return
		}
	}
	if opts.connecting {
		opts.keepLiveDays = s.measuredBefore(ctx, connMeta)
	}
	s.reconstructHistory(ctx, connMeta, conn, creds, opts)
}

// reconstructHistory routes a freshly built connection to its history
// backfill path. Connectors implementing HistoricalSnapshotProvider (IBKR)
// reconstruct in-enclave — signed by the report chain, never leaving the
// SEV-SNP perimeter. Every other connector hands off to the external
// rebuilder, which is where plaintext credentials cross the perimeter
// (SEC-ZK-001). Split from ReconstructHistoryOnConnect so this routing —
// the decision that governs whether credentials leave the enclave — is
// unit-testable without a DB-backed ConnectionService.
//
// It does not ping analytics; its caller does (reconstructHistoryFor).
func (s *SyncService) reconstructHistory(ctx context.Context, connMeta *repository.ExchangeConnection, conn connector.Connector, creds *Credentials, opts reconstructOpts) {
	if pp, ok := conn.(connector.PeriodHistoryProvider); ok {
		// A statement broker reads its year a month at a time (the statement
		// backfill); a window reads only its own days.
		s.reconstructFromStatements(ctx, connMeta, pp, opts)
		return
	}
	if hsp, ok := conn.(connector.HistoricalSnapshotProvider); ok {
		// IBKR (and any future ZK-native provider) keeps the in-enclave path:
		// signed by the report chain, stays inside the SEV-SNP perimeter.
		// since=zero => full backfill (connect time + admin reconstruct); the
		// every-sync path uses a bounded window.
		// Connect-time reconstruction: the failure is already logged at Error
		// and there is no SyncResult to hang a warning on here — the caller is
		// the post-create hook, not a sync.
		_ = s.syncFromHistoricalProvider(ctx, connMeta, hsp, time.Time{}, opts)
		return
	}

	// SEC-ZK-001: fallback for non-ZK exchanges (Hyperliquid, Lighter, …) —
	// hand off to the external history-rebuilder-go. Plaintext creds leave
	// the enclave here. Explicitly accepted tradeoff: historical data is
	// NOT sold as verifiable, the live snapshot path stays in-enclave.
	//
	// The external rebuilder is request/response: it fetches exchange
	// data, computes the daily timeline, and returns the snapshots in the
	// HTTP response. The aggregator (this code) is the sole writer of
	// user_snapshots — the rebuilder never touches the aggregator's DB.
	if s.rebuilder == nil || !s.rebuilder.Configured() {
		s.logger.Debug("history backfill: rebuilder not configured, skipping",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
		)
		return
	}
	// Dispatch only what the deployed rebuilder registers. Without this gate an
	// unsupported exchange still shipped plaintext credentials out of the
	// enclave for a call that can only answer HTTP 400 — egress with zero
	// payoff. Warn, not error: the user's connection is fine, only the
	// optional backfill is unavailable.
	if !externalRebuilderSupports(connMeta.Exchange) {
		s.logger.Warn("history backfill: exchange not supported by the deployed rebuilder, skipping",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
		)
		return
	}
	if !externalRebuilderReads(connMeta.Exchange, creds.Demo) {
		s.logger.Info("history backfill: demo account not read by the rebuilder, skipping",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
		)
		return
	}
	// Anchor: the freshest live row when one exists (the connect hook runs the
	// first live sync before this dispatch). The MTM-walk rebuilders calibrate
	// their curve on it exactly as the midnight pass does; the absolute-
	// statement family (binance, bitget, …) never calibrates on it but uses it
	// as the anchor-gate witness — a rebuilt tail that contradicts it (net of
	// flows) is refused instead of persisted. Zero when no row exists yet:
	// the rebuilder falls back to its own live valuation, as before.
	var endEquity float64
	if s.snapshotRepo != nil {
		if latest, lerr := s.snapshotRepo.GetLatestByUserExchangeLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label); lerr == nil && latest != nil {
			endEquity = latest.TotalEquity
		}
	}
	s.logger.Info("history backfill: dispatching to external rebuilder",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.Float64("end_equity_anchor", endEquity),
		zap.String("since", rebuildSince(opts.since)),
	)
	res, err := s.rebuilder.Rebuild(ctx, rebuilderclient.RebuildRequest{
		UserUID:  connMeta.UserUID,
		Exchange: connMeta.Exchange,
		Label:    connMeta.Label,
		Credentials: rebuilderclient.Credentials{
			// LOG-CREDS-001: this struct holds plaintext credentials. Once
			// Rebuild returns, the local reference (`creds`) is dropped
			// below; never log this struct or fmt.Sprintf it.
			WalletAddress: creds.APIKey, // HL stores wallet in APIKey; harmless for others (rebuilder picks the right field per exchange)
			APIKey:        creds.APIKey,
			APISecret:     creds.APISecret,
			Passphrase:    creds.Passphrase,
		},
		EndEquityOverride: endEquity,
		Since:             rebuildSince(opts.since),
	})
	// LOG-CREDS-001: drop the local reference promptly. Best-effort — Go
	// strings are immutable so the original heap allocation may live until
	// GC, but this prevents accidental reuse of `creds` later in this scope.
	creds = nil
	if err != nil {
		s.logger.Error("history backfill: rebuilder request failed",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.Error(err),
		)
		return
	}
	s.logger.Info("history backfill: rebuilder returned snapshots",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.Int("snapshot_count", len(res.Snapshots)),
		zap.Int64("rebuild_duration_ms", res.DurationMs),
	)

	if !opts.dryRun && !opts.window.isSet() && nothingBeforeConnection(res.Snapshots, connMeta.CreatedAt) {
		if err := s.finalizeEmptyRebuild(ctx, connMeta); err != nil {
			s.logger.Warn("history backfill: finalize failed, retried at midnight",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.Error(err),
			)
		}
		return
	}

	opts.coveredFrom = res.CoveredFrom
	firstSync := s.isFirstSync(ctx, connMeta)
	s.persistHistoricalSnapshots(ctx, connMeta, res.Snapshots, firstSync, sourceExternalRebuilder, opts)
}

// nothingBeforeConnection reports a rebuild that answered and found no funded
// day before the one the connection was made on: the live rows already hold
// the whole account. An empty answer is not one, it may be a failed read.
func nothingBeforeConnection(days []*connector.HistoricalSnapshot, createdAt time.Time) bool {
	days = withoutLeadingEmptyDays(days)
	if len(days) == 0 || createdAt.IsZero() {
		return false
	}
	connected := calendarDay(createdAt.UTC())
	return !slices.ContainsFunc(days, func(d *connector.HistoricalSnapshot) bool {
		return calendarDay(d.Date.UTC()).Before(connected)
	})
}

// finalizeEmptyRebuild closes a rebuild that has nothing to import. Left open,
// analytics shows the import as running for a day, and the midnight pass sends
// the credentials out again for a connect day whose close rarely matches the
// mid-day reading stored for it.
func (s *SyncService) finalizeEmptyRebuild(ctx context.Context, connMeta *repository.ExchangeConnection) error {
	if s.connSvc == nil {
		return nil
	}
	if err := s.connSvc.MarkRebuildFinalized(ctx, connMeta.ID, time.Now().UTC()); err != nil {
		return fmt.Errorf("mark finalized: %w", err)
	}
	s.logger.Info("history rebuild finalized: no day before the connection",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
	)
	return nil
}

// externalRebuilderExchanges lists the exchanges the deployed rebuilder
// actually supports AND that we've validated end-to-end for midnight
// recalibration. MUST stay a subset of the rebuilder's live registry —
// listing an exchange the deployed rebuilder doesn't register makes it answer
// HTTP 400 "unsupported exchange" on every nightly tick (no MarkFinalized on
// failure → retried forever), one failed recalibration per connection per
// tick. Re-add each exchange here only after it's both
// (a) committed + deployed in the rebuilder registry and (b) confirmed to
// honour EndEquityOverride with an MTM-walk offset that depends on endEquity.
//
// Exchanges NOT in this list rebuild in-enclave or not at all. IBKR reads its
// daily equity straight off the broker statement. MT5 walks its own deals:
// the balance and the credit of each midnight are exact and anchored on the
// account itself, the open positions are marked on hourly bars. Neither has a
// calibration that drifts, so there is nothing to recalibrate at midnight.
//
// bitget: the rebuilder's walk is ABSOLUTE (account bills carry balance-after
// values, statement-is-truth like IBKR) and deliberately ignores
// EndEquityOverride — the midnight pass is therefore not a re-anchor but an
// idempotent refresh (re-walk with bills that now include the connect day)
// whose real purpose is MarkRebuildFinalized, so bitget connections follow
// the same rebuild→finalize lifecycle as hyperliquid instead of sitting
// unfinalized until they age out of the retry window.
//
// binance: same absolute family as bitget — the rebuilder reads Binance's
// own daily accountSnapshot statements (30-day retention, so the rebuilt
// window is shorter than bitget's 90) and likewise ignores EndEquityOverride.
// The rebuilt rows upsert over the connect-day live snapshot, which also
// retires that day's UX-001 inception deposit (deposits recomputed from the
// on-chain + universal-transfer ledger instead of deposits=equity).
//
// okx: same absolute family — unified-account bills carry balance-after per
// currency (statement-is-truth, EndEquityOverride ignored), so the midnight
// pass is the idempotent re-walk that finalizes, as with bitget. A key
// IP-locked to the enclave egress reaches OKX from the rebuilder host only
// through the rebuilder's OKX_EGRESS_PROXY tunnel; without it the rebuild fails
// 50110 and never finalizes.
//
// alpaca: statement-is-truth like IBKR — the broker's /account/portfolio/history
// is an authoritative end-of-day equity series (no MTM walk, no offset, so
// EndEquityOverride is irrelevant). Cash flows/fees/trades are folded from
// /account/activities on top. The midnight pass is the idempotent re-fetch that
// finalizes.
// bybit: same absolute family — the unified-account transaction log carries
// cashBalance per currency (statement-is-truth, EndEquityOverride ignored), so
// the midnight pass is the idempotent re-walk that finalizes, as with bitget.
// Its reach is 2 years, deeper than any other rebuilder we run, but only 7 days
// per query, so a first rebuild is slow and the module truncates to the span it
// managed rather than failing. Bybit CloudFront country-blocks THIS enclave's
// region, which is why the live connector proxies (see factory.go); the
// rebuilder host reaches api.bybit.com directly and needs no tunnel. A key
// IP-locked to the enclave egress will still be refused from the rebuilder.
//
// mexc: its module honours EndEquityOverride exactly like hyperliquid (calibrated
// MTM walk anchored on the midnight snapshot), which is the condition (b)
// above.
//
// lighter: absolute family. The module reads the venue's own public portfolio
// series (cumulative flows and marked PnL per midnight), so a wallet address
// rebuilds as well as a read-only token and EndEquityOverride is ignored. The
// midnight pass is the idempotent re-read that finalizes.
var externalRebuilderExchanges = []string{"hyperliquid", "bitget", "binance", "okx", "alpaca", "bybit", "kraken", "mexc", "lighter", "kraken_futures"}

// externalRebuilderSupports reports whether the deployed rebuilder registers
// this exchange — the gate for every dispatch that carries plaintext
// credentials out of the enclave.
func externalRebuilderSupports(exchange string) bool {
	e := strings.ToLower(strings.TrimSpace(exchange))
	for _, supported := range externalRebuilderExchanges {
		if e == supported {
			return true
		}
	}
	return false
}

// externalRebuilderReads is false for the demo account of a venue the
// rebuilder reads on its live host alone: that host refuses the key, and
// sending it out could bring nothing back.
func externalRebuilderReads(exchange string, demo bool) bool {
	return !demo || normalizeExchange(exchange) != "bybit"
}

// maxRebuildRetryDays bounds how long the midnight recalibration keeps retrying
// a consenting connection that never finalizes (SEC-08): past this many days
// from creation it ages out of ListUnfinalizedExternalRebuilds instead of
// re-egressing credentials to the rebuilder on every nightly tick forever.
const maxRebuildRetryDays = 7

// recalibrationErrorAfterNights: one failed night is routine, a venue
// hiccup the next night repairs. A second is raised to Error so errtrack
// shows it before the retry window closes on it without a word (OPS-02:
// failures used to go unseen for days).
const recalibrationErrorAfterNights = 2

// nightsUnfinalized counts the midnight passes a connection has been through
// since it was created, the day it was created excluded.
func nightsUnfinalized(createdAt, cutoff time.Time) int {
	created := createdAt.UTC().Truncate(24 * time.Hour)
	return int(cutoff.Sub(created) / (24 * time.Hour))
}

// ErrHistoryNotDeletable is returned for a connection whose history was
// reconstructed inside the perimeter. Those rows are indistinguishable from
// live ones on the production schema, so there is nothing safe to delete.
var ErrHistoryNotDeletable = errors.New("history reconstruction is not deletable for this exchange")

// historyReconstructedInEnclave reports whether an exchange's backfill runs
// through a HistoricalSnapshotProvider rather than the external rebuilder.
// Deliberately separate from reconstructsEverySync, which carries its own
// narrow contract and must not become a general gate.
func historyReconstructedInEnclave(exchange string) bool {
	switch strings.ToLower(exchange) {
	case "ibkr", "ctrader", "polymarket", "predictfun", "mt5":
		return true
	default:
		return false
	}
}

// DeleteRebuiltHistory drops a connection's out-of-perimeter rebuilt snapshots
// and returns how many were removed. Live snapshots are untouched: the origin
// column separates them, so days synced since the rebuild survive even when
// they fall inside the rebuilt window.
//
// Consent is withdrawn before the rows go, not after. The nightly
// recalibration pass selects on rebuild_requested_at, so a failure between the
// two steps leaves it disarmed and the history intact — the caller retries.
// The reverse order leaves a window in which the pass re-fetches and re-upserts
// everything that was just deleted.
func (s *SyncService) DeleteRebuiltHistory(ctx context.Context, userUID, exchange, label string) (int64, error) {
	if historyReconstructedInEnclave(exchange) {
		return 0, ErrHistoryNotDeletable
	}

	target, err := s.connSvc.GetHistoryTarget(ctx, userUID, exchange, label)
	if err != nil {
		return 0, fmt.Errorf("load connection: %w", err)
	}

	if err := s.connSvc.ClearRebuildConsent(ctx, target.ID); err != nil {
		return 0, fmt.Errorf("withdraw rebuild consent: %w", err)
	}

	// The live branch owns every day from the connection's own day onward, and
	// reconstruction never writes today's bucket, so this cutoff drops nothing
	// the rebuilder produced while protecting days a later pass re-stamped.
	liveFrom := target.CreatedAt.UTC().Truncate(24 * time.Hour)

	deleted, err := s.snapshotRepo.DeleteExternalRebuilderHistory(ctx, userUID, exchange, label, liveFrom)
	if err != nil {
		return 0, err
	}

	s.logger.Info("rebuilt history deleted",
		zap.String("user_uid", userUID),
		zap.String("exchange", exchange),
		zap.Int64("snapshots", deleted))
	// Analytics' mirror prunes the rows on its next copy; until then the
	// deleted days stay in the user's stats.
	if deleted > 0 {
		s.notifyAnalyticsAsync(userUID, "rebuilt history deleted")
	}
	return deleted, nil
}

// RecalibrateRebuiltHistories re-runs the external rebuilder for connections
// whose initial rebuild was anchored on the imprecise connect-time live
// equity (= live perp+spot fetched at e.g. 14:32 UTC, when the user clicked
// "Rebuild full history"). Uses the just-written midnight snapshot equity as
// EndEquityOverride so the MTM walk's offset calibration aligns to the exact
// 00:00 UTC ground truth.
//
// Called by SyncScheduler.executeDailySync AFTER all live syncs complete —
// by that point today's snapshots are in DB and provide the anchor.
//
// SECURITY (SEC-ZK-001): identical credential path to reconstructHistory's
// first-time rebuild. Each connection's creds live only inside recalibrateOne's
// scope and are dropped after the rebuilder call returns. No new surface area
// vs the existing connect-time rebuild flow.
//
// Sequential processing (no concurrency) bounds exchange-API pressure: at
// most one rebuilder request in flight across the entire user base. Failures
// per connection log + skip + DO NOT MarkFinalized — that connection naturally
// retries on the next nightly tick.
//
// No-op cases (silent early return):
//   - Rebuilder client not configured (dev environment)
//   - rebuild_finalized_at column missing (migration not applied)
//   - No unfinalized connections matching the filter
func (s *SyncService) RecalibrateRebuiltHistories(ctx context.Context) {
	if s.rebuilder == nil || !s.rebuilder.Configured() {
		return
	}
	// Cutoff = today's midnight. Connections created AFTER today_midnight
	// (i.e. earlier today, post-tick) skip this pass — their first midnight
	// snapshot doesn't exist yet, so there's nothing to anchor on. They'll be
	// picked up on the next nightly tick.
	cutoff := time.Now().UTC().Truncate(24 * time.Hour)
	// SEC-08 retry window: only recalibrate connections created within the last
	// maxRebuildRetryDays so a perpetually-failing connection ages out rather
	// than re-egressing credentials to the rebuilder every night forever.
	createdAfter := cutoff.AddDate(0, 0, -maxRebuildRetryDays)

	conns, err := s.connSvc.ListUnfinalizedExternalRebuilds(ctx, cutoff, createdAfter, externalRebuilderExchanges)
	if err != nil {
		s.logger.Error("midnight recalibration: list unfinalized failed", zap.Error(err))
		return
	}
	if len(conns) == 0 {
		return
	}

	s.logger.Info("midnight recalibration: starting", zap.Int("count", len(conns)))
	start := time.Now()
	var success, failed int

	for _, conn := range conns {
		if err := s.recalibrateOne(ctx, conn); err != nil {
			failed++
			if s.counters != nil {
				s.counters.IncrCounter("recalibration_failures_total")
			}
			nights := nightsUnfinalized(conn.CreatedAt, cutoff)
			log := s.logger.Warn
			if nights >= recalibrationErrorAfterNights {
				log = s.logger.Error
			}
			// LOG-CREDS-001: identifiers only — recalibrateOne wraps every
			// error so the resulting string never contains plaintext creds.
			log("midnight recalibration: connection failed",
				zap.String("user_uid", conn.UserUID),
				zap.String("exchange", conn.Exchange),
				zap.String("label", conn.Label),
				zap.Int("nights_unfinalized", nights),
				zap.Int("retried_for_nights", maxRebuildRetryDays),
				zap.Error(err),
			)
			continue
		}
		success++
	}

	s.logger.Info("midnight recalibration: done",
		zap.Int("success", success),
		zap.Int("failed", failed),
		zap.Duration("duration", time.Since(start)),
	)
}

// recalibrateOne re-runs one connection's external rebuild with the
// EndEquityOverride anchor. Returns an error so the caller can log/count;
// the caller is responsible for the next-connection retry policy.
//
// SEC-ZK-001: the decrypted `creds` value is dropped after the rebuilder
// call. Errors returned from this function never embed `creds` (rebuilder
// errors carry HTTP status only, decryption errors carry the encryption
// library's message which never echoes the ciphertext).
func (s *SyncService) recalibrateOne(ctx context.Context, conn *repository.ExchangeConnection) error {
	// 1. Read the just-written midnight live snapshot as ground-truth anchor.
	latest, err := s.snapshotRepo.GetLatestByUserExchangeLabel(ctx, conn.UserUID, conn.Exchange, conn.Label)
	if err != nil {
		return fmt.Errorf("get latest snapshot: %w", err)
	}
	// An older day is no anchor, and may be all a refused account left.
	if latest == nil || latest.TotalEquity <= 0 || latest.Timestamp.Before(calendarDay(time.Now().UTC())) {
		return fmt.Errorf("no usable midnight snapshot (equity zero or missing)")
	}

	since, err := s.flooredRebuildStart(ctx, time.Time{}, conn)
	if err != nil {
		return err
	}

	// 2. Decrypt credentials. Identical path to reconstructHistory.
	creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, conn.UserUID, conn.Exchange, conn.Label)
	if err != nil {
		return fmt.Errorf("decrypt credentials: %w", err)
	}
	if !externalRebuilderReads(conn.Exchange, creds.Demo) {
		return s.finalizeEmptyRebuild(ctx, conn)
	}

	// 3. Dispatch to rebuilder with EndEquityOverride. Skips fetchLiveEquity
	// on the rebuilder side — anchors the walk's offset on latest.TotalEquity.
	res, err := s.rebuilder.Rebuild(ctx, rebuilderclient.RebuildRequest{
		UserUID:  conn.UserUID,
		Exchange: conn.Exchange,
		Label:    conn.Label,
		Credentials: rebuilderclient.Credentials{
			// HL stores wallet in APIKey; harmless for other exchanges (the
			// rebuilder picks the right credential field per its registry).
			WalletAddress: creds.APIKey,
			APIKey:        creds.APIKey,
			APISecret:     creds.APISecret,
			Passphrase:    creds.Passphrase,
		},
		EndEquityOverride: latest.TotalEquity,
		Since:             rebuildSince(since),
	})
	// LOG-CREDS-001: drop the local plaintext reference promptly. Best-effort
	// (Go strings are immutable — the original heap allocation may live until
	// GC) but prevents accidental reuse of `creds` later in this scope.
	creds = nil
	if err != nil {
		return fmt.Errorf("rebuilder request: %w", err)
	}

	if nothingBeforeConnection(res.Snapshots, conn.CreatedAt) {
		if err := s.finalizeEmptyRebuild(ctx, conn); err != nil {
			return err
		}
		s.notifyHistoryRebuilt(ctx, conn.UserUID)
		return nil
	}

	// 4. Overwrite the previously-rebuilt snapshots with the recalibrated ones.
	// persistHistoricalSnapshots is upsert — re-writing the same date keys
	// just updates equity/breakdown in place. firstSync=false because we
	// know history already exists (we wouldn't be in this list otherwise).
	// SEC-08: only finalize after the snapshots actually persist. A persist
	// failure leaves rebuild_finalized_at NULL so the connection retries on the
	// next tick (bounded by maxRebuildRetryDays) instead of being silently
	// marked done with no recalibrated history written.
	if err := s.persistHistoricalSnapshots(ctx, conn, res.Snapshots, false, sourceExternalRebuilder, reconstructOpts{coveredFrom: res.CoveredFrom, keepLiveDays: s.measuredBefore(ctx, conn)}); errors.Is(err, errConnectionGone) {
		return nil
	} else if err != nil {
		return fmt.Errorf("persist recalibrated snapshots: %w", err)
	}

	// 5. Stamp finalized so we don't reprocess this connection.
	if err := s.connSvc.MarkRebuildFinalized(ctx, conn.ID, time.Now().UTC()); err != nil {
		return fmt.Errorf("mark finalized: %w", err)
	}

	// 6. Nudge analytics like every other rebuild path does — without this
	// the finalized (re-anchored) history sits in the enclave DB while Neon
	// serves the pre-recalibration metrics until the analytics cron catches
	// up. Best-effort by design.
	s.notifyHistoryRebuilt(ctx, conn.UserUID)
	return nil
}

// syncIbkrFromFlex upserts every daily snapshot returned by the user's Flex
// Query, EXCEPT today's bucket — that one is built by the live branch
// (GetBalance + 24h trades) right after this call returns, so writing it
// from Flex first would be overwritten and would race the live writer.
//
// Each Flex-derived snapshot is marked is_historical=true so consumers can
// distinguish reconstructed days (daily summary, no per-trade detail) from
// live days (full trade breakdown).
//
// The period is the sync's, not the one saved in the user's Flex Query: since
// to the last published business day. We log "history reconstruction
// detected" the first time the provider goes further back than what we
// already have.
func (s *SyncService) syncFromHistoricalProvider(ctx context.Context, connMeta *repository.ExchangeConnection, provider connector.HistoricalSnapshotProvider, since time.Time, opts reconstructOpts) error {
	firstSync := s.isFirstSync(ctx, connMeta)
	if firstSync {
		s.logger.Info("history backfill — first sync",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
		)
	} else {
		s.logger.Info("history reconstruction sync",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
		)
	}

	historicalSnapshots, err := provider.GetHistoricalSnapshots(ctx, since)
	if r, ok := provider.(connector.HistoryDiagnosticsReporter); ok && opts.diagnostics != nil {
		opts.diagnostics(r.HistoryDiagnostics())
	}
	if err != nil {
		if errors.Is(err, connector.ErrFlexTokenBusy) {
			// Planned pacing on a shared Flex token, not a failure — the
			// deferred retry owns the recovery. Error-level here would page
			// someone every midnight for a mechanism working as designed.
			s.logger.Info("historical snapshots deferred (shared flex token)",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.Error(err),
			)
			return nil
		}
		if errors.Is(err, connector.ErrStatementNotPublished) {
			// Every midnight: the business day that just closed comes out
			// during IBKR's night. The caller defers the whole sync.
			s.logger.Info("historical snapshots deferred (statement not published yet)",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
			)
			return err
		}
		s.logger.Error("historical snapshots fetch failed",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.Error(err),
		)
		s.logHistoryCoverage(connMeta, provider, 0)
		// E-M4: every caller used to discard this. The live snapshot still
		// got written and the sync was recorded "completed", so a
		// reconstruction failing every night — the boundary self-heal for
		// cTrader, the whole Flex window for IBKR — left no trace anywhere a
		// human looks.
		return err
	}

	s.logHistoryCoverage(connMeta, provider, len(historicalSnapshots))

	// In USD before the gate compares it with stored days and anything is
	// written (fx.go).
	historicalSnapshots, err = s.convertHistoryToUSD(ctx, connMeta, historicalSnapshots)
	if err != nil {
		s.logger.Error("history reconstruction not converted to USD; nothing written",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Error(err),
		)
		return err
	}

	return s.persistHistoricalSnapshots(ctx, connMeta, historicalSnapshots, firstSync, sourceInEnclave, opts)
}

// logHistoryCoverage logs what a provider that counts its reads went through.
// Counts only: after a refused reconstruction they are all there is to go on.
func (s *SyncService) logHistoryCoverage(connMeta *repository.ExchangeConnection, provider connector.HistoricalSnapshotProvider, days int) {
	r, ok := provider.(connector.HistoryCoverageReporter)
	if !ok {
		return
	}
	c := r.HistoryCoverage()
	s.logger.Info("history reconstruction coverage",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Int("ledger_lines", c.LedgerLines),
		zap.Time("oldest_line", c.OldestLine),
		zap.Int("held_positions", c.HeldPositions),
		zap.Int("instruments", c.Instruments),
		zap.Int("price_points", c.PricePoints),
		zap.Int("price_allowance_left", c.PriceAllowanceLeft),
		zap.Int("days", days),
	)
}

// checkAgainstStoredDays holds a reconstruction to the days already stored for
// the connection before anything is written. A realized-only in-enclave
// reconstruction is folded into them (mergeRealizedOnly); any other must
// reproduce every measured equity (contradictedDay).
func (s *SyncService) checkAgainstStoredDays(ctx context.Context, connMeta *repository.ExchangeConnection, snapshots []*repository.Snapshot, source string, opts reconstructOpts, todayKey time.Time) ([]*repository.Snapshot, error) {
	existing, rerr := s.snapshotRepo.GetByUserAndDateRange(ctx, connMeta.UserUID, time.Unix(0, 0).UTC(), time.Now().UTC().Add(24*time.Hour))
	mine := make([]*repository.Snapshot, 0, len(existing))
	for _, e := range existing {
		if e.Exchange == connMeta.Exchange && e.Label == connMeta.Label {
			mine = append(mine, e)
		}
	}

	if source == sourceInEnclave && realizedOnlyReconstruction(connMeta.Exchange) {
		// Writing without the stored rows would overwrite the history the
		// merge exists to keep.
		if rerr != nil {
			return nil, fmt.Errorf("read stored snapshots before merging the reconstruction: %w", rerr)
		}
		return s.mergeRealizedReconstruction(connMeta, snapshots, mine, opts, todayKey)
	}
	if rerr != nil {
		return snapshots, nil
	}
	if source == sourceInEnclave && markedReconstruction(connMeta.Exchange) {
		// Its own earlier rows are stored without a flag saying so, and a
		// reconstruction is no witness against itself.
		mine = liveMeasurements(mine)
	}
	if from, to, ok := rewritesInAnotherCurrency(snapshots, mine, connMeta.Exchange, connMeta.Label); ok {
		// No stored day can witness it: the old ones are in another unit, and
		// the few written since the change (an IBKR live day holds the
		// statement before it) are not the days the reconstruction states.
		s.logger.Info("reconstruction rewrites a history stored in another currency",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.String("stored", from),
			zap.String("statement", to),
			zap.Int("days", len(snapshots)),
		)
		return snapshots, nil
	}
	if opts.rewrite {
		repin, err := s.connSvc.awaitsRepin(ctx, connMeta.ID)
		if err != nil {
			return nil, err
		}
		if repin {
			// Every stored day measured the accounts the connection was pinned
			// to before the operator cleared it: an added IB-UKL segment
			// contradicts all of them from the day it first held anything.
			s.logger.Info("reconstruction rewrites a history measured on another account set",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.Int("days", len(snapshots)),
			)
			return snapshots, nil
		}
	}

	if source == sourceExternalRebuilder && !opts.window.isSet() {
		mine = withoutConfirmedConnectDay(snapshots, mine, connMeta.CreatedAt)
	}

	day, measured, bad := contradictedDayOf(snapshots, mine, liveHoldsPreviousStatement(connMeta.Exchange))
	if !bad {
		return snapshots, nil
	}
	// A dry run exists to inspect a disagreement, so returning here silenced
	// the dump in exactly the case worth dumping: the operator saw one
	// rejected day and never the series around it.
	if opts.dryRun {
		s.logger.Warn("history reconstruction DRY RUN — contradicts a measured day (series follows)",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.String("day", day.Timestamp.Format("2006-01-02")),
			zap.Float64("rebuilt_equity", day.TotalEquity),
			zap.Float64("measured_equity", measured),
		)
		return snapshots, nil
	}
	s.logger.Error("history reconstruction rejected — contradicts a measured day",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("source", source),
		zap.String("day", day.Timestamp.Format("2006-01-02")),
		zap.Float64("rebuilt_equity", day.TotalEquity),
		zap.Float64("measured_equity", measured),
		zap.Int("days_discarded", len(snapshots)),
		zap.String("hint", "the reconstruction did not reproduce a day the live sync measured; nothing was written"),
	)
	return nil, fmt.Errorf("reconstruction contradicts the measured equity on %s", day.Timestamp.Format("2006-01-02"))
}

// mergeRealizedReconstruction folds a realized-only reconstruction into the
// stored rows, or refuses it when most measured days contradict it. A dry run
// logs the refusal and carries on, like the equity witness, so the series
// around it still reaches the operator.
func (s *SyncService) mergeRealizedReconstruction(connMeta *repository.ExchangeConnection, rebuilt, stored []*repository.Snapshot, opts reconstructOpts, todayKey time.Time) ([]*repository.Snapshot, error) {
	m := mergeRealizedOnly(rebuilt, stored, todayKey)
	if !m.rejected() {
		return m.write, nil
	}

	fields := []zap.Field{
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("day", m.contradicted.Timestamp.Format("2006-01-02")),
		zap.Float64("rebuilt_realized", m.rebuiltAt),
		zap.Float64("measured_realized", m.contradicted.RealizedBalance),
		zap.Int("days_reproduced", m.agree),
		zap.Int("days_contradicted", m.disagree),
	}
	switch {
	case opts.dryRun:
		s.logger.Warn("history reconstruction DRY RUN — most measured days contradict it (series follows)", fields...)
		return m.write, nil
	case m.agree+m.disagree == 1:
		// The day after a connect, the only measured day is the connect
		// itself, taken mid-day: alone it cannot tell that from another
		// account. The next midnight sync adds the day that settles it.
		s.logger.Info("history reconstruction deferred — its only measured day disagrees", fields...)
		return nil, nil
	default:
		s.logger.Error("history reconstruction rejected — most measured days contradict its realized balance",
			append(fields, zap.String("hint", "the reconstruction does not describe the account the live sync measures; nothing was written"))...)
		return nil, fmt.Errorf("reconstruction contradicts the measured realized balance on %d of %d days", m.disagree, m.agree+m.disagree)
	}
}

// noteReconstructionFailure records a failed history reconstruction on the
// live sync's result. The snapshot itself is fine, so this must not fail the
// sync: it rides in CapabilityWarnings, which recordSyncStatus writes into
// sync_statuses.errorMessage under the "warning:" prefix with the status left
// "completed" — the one channel analytics already propagates (E-M4).
func noteReconstructionFailure(result *SyncResult, err error) {
	if result == nil || err == nil {
		return
	}
	result.CapabilityWarnings = append(result.CapabilityWarnings, "history_reconstruction_failed")
	// On IBKR the reconstruction spends the token's Flex slot first, so an
	// expired token is refused HERE in its own words and the live balance
	// that follows only sees the token gate's "cooling down". Missed here, the
	// connection read as rate limited every night, forever.
	if isCredentialRejection(err.Error()) {
		result.CredentialsRejected = true
	}
}

// persistHistoricalSnapshots is the upsert loop shared between the
// in-enclave IBKR path and the external rebuilder path. The aggregator
// owns the writes to snapshot_data — neither the connector nor the
// external rebuilder writes user data directly.
func (s *SyncService) persistHistoricalSnapshots(
	ctx context.Context,
	connMeta *repository.ExchangeConnection,
	historicalSnapshots []*connector.HistoricalSnapshot,
	firstSync bool,
	source string,
	opts reconstructOpts,
) error {
	// Today is owned by the live branch — never reconstruct it.
	now := time.Now().UTC()
	todayKey := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)

	historicalSnapshots, floor, err := s.dropBeforeFloor(ctx, connMeta, historicalSnapshots)
	if err != nil {
		return err
	}
	historicalSnapshots = daysFrom(historicalSnapshots, opts.notBefore)

	// Gap repair: drop everything outside the requested days BEFORE anything
	// else, so the expansion log, the inception rule and the upsert all see
	// only the days we intend to write.
	if opts.window.isSet() {
		before := len(historicalSnapshots)
		historicalSnapshots = opts.window.filter(historicalSnapshots)
		s.logger.Info("history reconstruction restricted to a day window",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("window_from", opts.window.from),
			zap.Time("window_to", opts.window.to),
			zap.Int("days_returned", before),
			zap.Int("days_kept", len(historicalSnapshots)),
		)
		if len(historicalSnapshots) == 0 {
			s.logger.Warn("history reconstruction: provider returned nothing inside the window — nothing written",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
			)
			return nil
		}
	}

	s.logHistoryExpansion(ctx, connMeta, historicalSnapshots, firstSync)

	snapshots, skippedToday := buildHistoricalSnapshots(connMeta, historicalSnapshots, todayKey, source == sourceExternalRebuilder)
	if len(snapshots) == 0 {
		return nil
	}

	// Admin reconstruction: the days the live sync measured stay as measured.
	// Cut before the inception rule and the witness, so both see only the days
	// this run may write. An in-enclave rebuild writes the same origin flag as
	// the live branch on the production schema, so this cut is for external
	// rebuilds; a marked one tells its rows apart by their breakdown, below.
	if opts.keepLiveDays && source == sourceExternalRebuilder {
		kept, err := s.dropDaysFromFirstLive(ctx, connMeta, snapshots, opts)
		if err != nil {
			return err
		}
		if len(kept) == 0 {
			return nil
		}
		snapshots = kept
	}
	if opts.keepLiveDays && source == sourceInEnclave && markedReconstruction(connMeta.Exchange) {
		kept, err := s.keepLiveDaysOfMarked(ctx, connMeta, snapshots, opts)
		if err != nil {
			return err
		}
		if len(kept) == 0 {
			return nil
		}
		snapshots = kept
	}

	// A bounded repair window cannot be the account's inception by
	// construction — it targets days surrounded by existing history. Skipping
	// keeps UX-001 from stamping the window's first day as starting capital,
	// which would book the whole account as a deposit on that day.
	var superseded *repository.Snapshot
	if !opts.window.isSet() {
		superseded = s.applyInceptionDeposit(ctx, connMeta, snapshots)
	}
	// The connect hook runs the live sync BEFORE this reconstruction, on
	// purpose (it writes the equity anchor the rebuild dispatch reads). That
	// live row is the connection's first, so it stamped the inception deposit
	// on TODAY — and the reconstruction then stamps the real inception day
	// underneath it, because applyInceptionDeposit only looks for snapshots
	// EARLIER than its own earliest. Both guards pass, both stamp, and the
	// account reports roughly twice the capital it was ever given. Riding in
	// the same batch keeps the correction atomic with the history that
	// supersedes it.
	if superseded != nil {
		snapshots = append(snapshots, superseded)
		s.logger.Info("clearing the connect-time inception deposit superseded by reconstructed history",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("cleared_day", superseded.Timestamp),
		)
	}

	snapshots, err = s.checkAgainstStoredDays(ctx, connMeta, snapshots, source, opts, todayKey)
	if err != nil {
		return err
	}
	if len(snapshots) == 0 && !opts.dryRun {
		return nil
	}

	// Dry run: everything above already happened (including, for non-ZK
	// exchanges, the rebuilder round-trip) — we just stop short of the write
	// and log what WOULD have been persisted so it can be compared against the
	// live snapshots bracketing the gap.
	if opts.dryRun {
		if opts.collect != nil {
			opts.collect(snapshots)
		}
		for _, sn := range snapshots {
			s.logger.Info("history reconstruction DRY RUN — would upsert",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.String("day", sn.Timestamp.Format("2006-01-02")),
				zap.Float64("total_equity", sn.TotalEquity),
				zap.Float64("realized_balance", sn.RealizedBalance),
				zap.Float64("deposits", sn.Deposits),
				zap.Float64("withdrawals", sn.Withdrawals),
				zap.Int("total_trades", sn.TotalTrades),
			)
		}
		s.logger.Info("history reconstruction DRY RUN — nothing written",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Int("days", len(snapshots)),
		)
		return nil
	}

	// ENG-002: write the whole reconstructed series in ONE transaction. The
	// previous per-row Upsert loop left a silent hole in the timeline when a
	// single day failed, and a holed series quietly skews the report's TWR.
	// UpsertBatch is all-or-nothing — and the non-IBKR backfill fires only once
	// at connection time and is never re-attempted — so absorb a transient DB
	// blip with a bounded retry rather than permanently leaving the connection
	// without history. IBKR re-runs every sync and self-heals regardless.
	gone := false
	err = retryWithBackoff(ctx, 3, time.Second, func() error {
		err := s.saveOwned(ctx, connMeta, snapshots)
		if errors.Is(err, errConnectionGone) {
			gone = true
			return nil
		}
		return err
	})
	if gone {
		return errConnectionGone
	}
	if err != nil {
		s.logger.Error("history reconstruction failed — transaction rolled back, no snapshots written",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.String("source", source),
			zap.Int("total_days", len(snapshots)),
			zap.String("hint", "transient retries exhausted; re-create the connection to re-run the backfill"),
			zap.Error(err),
		)
		return err
	}
	if opts.written != nil {
		opts.written(slices.DeleteFunc(slices.Clone(snapshots), func(sn *repository.Snapshot) bool { return sn == superseded }))
	}

	// A reconstruction that moves dates leaves its own previous output behind:
	// the upsert rewrites the days it still emits and cannot know about the
	// ones it stopped emitting. Only the external rebuilder's rows can be
	// pruned — an in-enclave rebuild writes the same origin flag as the live
	// branch, so there is nothing to tell them apart by.
	if source == sourceExternalRebuilder {
		keep := make([]time.Time, 0, len(snapshots))
		for _, sn := range snapshots {
			keep = append(keep, sn.Timestamp)
		}
		// A bounded repair owns only its window. A full run owns everything the
		// rebuild could actually see — not the beginning of time: the venue
		// rations its ledger, and a day older than the rebuild's horizon was
		// never examined. Deleting those would truncate a customer's record to
		// the venue's retention on every reconstruction, and nothing could
		// bring them back.
		pruneFrom := opts.coveredFrom
		if opts.window.isSet() {
			pruneFrom = opts.window.from
		}
		pruneFrom = laterOf(pruneFrom, floor)
		switch pruned, perr := s.snapshotRepo.PruneRebuiltDaysOutside(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label, pruneFrom, keep); {
		case perr != nil && !errors.Is(perr, repository.ErrOriginUnavailable):
			// The series that matters is written; a stale day left behind is
			// worth a warning, not a failed reconstruction.
			s.logger.Warn("history reconstruction: stale rebuilt days not pruned",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.Error(perr),
			)
		case perr == nil && pruned > 0:
			s.logger.Info("history reconstruction pruned days it no longer produces",
				zap.String("user_uid", connMeta.UserUID),
				zap.String("exchange", connMeta.Exchange),
				zap.String("label", connMeta.Label),
				zap.Int64("days_pruned", pruned),
			)
		}
	}

	s.logger.Info("history reconstruction completed",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("source", source),
		zap.Int("snapshots_upserted", len(snapshots)),
		zap.Int("skipped_today", skippedToday),
		zap.Int("total_days", len(historicalSnapshots)),
	)
	return nil
}

// dropDaysFromFirstLive keeps the rebuilt days dated strictly before the
// connection's first live day and drops the rest (keepLiveDays). The stored
// rows must be read: without them nothing tells which days were measured, and
// writing anyway is the overwrite this guard exists to prevent.
func (s *SyncService) dropDaysFromFirstLive(ctx context.Context, connMeta *repository.ExchangeConnection, rebuilt []*repository.Snapshot, opts reconstructOpts) ([]*repository.Snapshot, error) {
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
	cut := cutAtFirstLiveDay(rebuilt, mine)
	if cut.firstLive.IsZero() {
		return rebuilt, nil
	}
	if opts.cut != nil {
		opts.cut(LiveDayCut{
			FirstLiveDay:        cut.firstLive,
			DaysKept:            len(cut.kept),
			DaysDropped:         cut.dropped,
			DaysDroppedOverLive: cut.overLive,
			MaxRelativeGap:      cut.maxGap,
		})
	}
	fields := []zap.Field{
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("first_live_day", cut.firstLive.Format("2006-01-02")),
		zap.Int("days_kept", len(cut.kept)),
		zap.Int("days_dropped", cut.dropped),
		zap.Int("days_dropped_over_live", cut.overLive),
		zap.Float64("max_relative_gap", cut.maxGap),
	}
	// The kept days never meet a measured day, so the witness cannot judge
	// them: the dropped days that do meet one are the only evidence the
	// rebuild describes this account. A basis difference (Binance PM, 0.14%)
	// passes; a rebuild of another wallet set, a fifth off, does not.
	if cut.overLive > 0 && cut.maxGap > liveDayCutTolerance {
		if opts.dryRun {
			s.logger.Warn("history reconstruction DRY RUN — contradicts the live days it stops at (series follows)", fields...)
			return cut.kept, nil
		}
		s.logger.Error("history reconstruction rejected — contradicts the live days it stops at",
			append(fields,
				zap.Int("days_discarded", len(rebuilt)),
				zap.String("hint", "the rebuild did not reproduce the days the live sync measured; nothing was written"))...)
		return nil, fmt.Errorf("reconstruction contradicts the measured equity by %.2f%% after %s",
			cut.maxGap*100, cut.firstLive.Format("2006-01-02"))
	}
	s.logger.Info("history reconstruction stopped at the first live day", fields...)
	return cut.kept, nil
}

// liveDayCutTolerance is how far a rebuilt day may sit from the live day it is
// dropped in favour of before the whole admin reconstruction is refused. Wider
// than reproductionTolerance on purpose: those days are not written, so a
// difference of equity basis between the two instruments is no reason to
// refuse the days before them; a different account is.
const liveDayCutTolerance = 0.02

// LiveDayCut reports how an admin reconstruction was cut at the connection's
// first live day, for the dry-run answer.
type LiveDayCut struct {
	FirstLiveDay        time.Time
	DaysKept            int
	DaysDropped         int
	DaysDroppedOverLive int
	MaxRelativeGap      float64
	// Overlap pairs each dropped day with the live day it met, and
	// InceptionHandedOver says the first live row gives up its connect-time
	// inception deposit. Marked in-enclave reconstructions only.
	Overlap             []LiveDayOverlap
	InceptionHandedOver bool
}

// liveDayCut is a rebuilt series split at the connection's first live day.
type liveDayCut struct {
	firstLive time.Time // UTC midnight; zero when no live day is stored
	kept      []*repository.Snapshot
	dropped   int
	overLive  int     // dropped days that fall on a stored live day
	maxGap    float64 // largest |rebuilt - live| / live over those days
}

// cutAtFirstLiveDay keeps the rebuilt days dated strictly before the first
// stored live day. A live day is what the witness counts as measured: neither
// reconstructed flag, and funded (contradictedDayOf).
func cutAtFirstLiveDay(rebuilt, stored []*repository.Snapshot) liveDayCut {
	live := make(map[time.Time]float64, len(stored))
	var first time.Time
	for _, e := range stored {
		if e.IsHistorical || e.FromExternalRebuilder || e.TotalEquity <= 0 {
			continue
		}
		day := e.Timestamp.UTC().Truncate(24 * time.Hour)
		live[day] = e.TotalEquity
		if first.IsZero() || day.Before(first) {
			first = day
		}
	}
	c := liveDayCut{firstLive: first}
	if first.IsZero() {
		c.kept = rebuilt
		return c
	}
	c.kept = make([]*repository.Snapshot, 0, len(rebuilt))
	for _, r := range rebuilt {
		day := r.Timestamp.UTC().Truncate(24 * time.Hour)
		if day.Before(first) {
			c.kept = append(c.kept, r)
			continue
		}
		c.dropped++
		if m, ok := live[day]; ok {
			c.overLive++
			if g := math.Abs(r.TotalEquity-m) / m; g > c.maxGap {
				c.maxGap = g
			}
		}
	}
	return c
}

// applyInceptionDeposit stamps the inception-deposit convention (UX-001) on a
// reconstructed series: when the EARLIEST day of the batch carries equity but
// no deposit AND no older snapshot exists for this connection, that equity is
// the account's starting capital — record it as a deposit, or the aggregated
// view books it as pure gain the day the connection joins (observed: an IBKR
// PEA funded by an in-kind transfer predating the Flex window showed +73% the
// day it appeared, inflating the user's TWR from ~83% to 216%). The
// no-older-row check makes the rule stable as the Flex window rolls forward:
// the old first day stays in DB, so later window starts never get a phantom
// mid-series deposit. Best-effort — a failed history lookup changes nothing.
// Returns the pre-existing snapshot whose own inception stamp this series
// supersedes, with its deposit already zeroed, for the caller to persist in the
// same batch. Nil when there is nothing to correct.
func (s *SyncService) applyInceptionDeposit(ctx context.Context, connMeta *repository.ExchangeConnection, snapshots []*repository.Snapshot) *repository.Snapshot {
	earliest := earliestFundedDay(snapshots)
	if earliest == nil {
		return nil
	}
	// One read of the connection's whole existing timeline serves both checks:
	// whether history already reaches further back (then this is not inception)
	// and whether a connect-time stamp is now superseded.
	existing, err := s.snapshotRepo.GetByUserAndDateRange(ctx, connMeta.UserUID, time.Unix(0, 0).UTC(), time.Now().UTC().Add(24*time.Hour))
	if err != nil {
		return nil
	}
	mine := make([]*repository.Snapshot, 0, len(existing))
	for _, p := range existing {
		if p.Exchange == connMeta.Exchange && p.Label == connMeta.Label {
			mine = append(mine, p)
		}
	}
	stamp, superseded := resolveInception(earliest, mine)
	if stamp {
		earliest.Deposits = earliest.TotalEquity
		s.logger.Info("inception deposit stamped on reconstructed series (UX-001)",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.Time("inception_day", earliest.Timestamp),
			zap.Float64("deposit", earliest.Deposits),
		)
	}
	return superseded
}

// reproductionTolerance separates two instruments measuring one account from
// two instruments measuring different accounts. It is not a judgement about how
// wrong a reconstruction may be — a cent-exact match is unreachable, because
// the live path and the rebuilder price the same holdings from different
// sources at different instants.
//
// Read off the first live run of this gate rather than picked: the observed
// divergences fell in two clumps with two decades of empty space between them,
// thousandths of a percent on one side, a percent and more on the other.
// Anything inside the first clump is the instruments disagreeing about a price;
// anything past it is them disagreeing about the account. The 50% the
// rebuilder's own gate carried sat far above both, which is why it published a
// day off by a fifth.
const reproductionTolerance = 0.001

// withoutConfirmedConnectDay drops the connect day from the stored days when the
// next midnight's live row confirms its rebuilt close. The row of that day was
// read mid-day, so an account that moved since contradicts every rebuild. Both
// rows booking a flow keeps it a witness: the midnight row resumed at the
// connect-time read, and a full day written beside it books the evening twice.
func withoutConfirmedConnectDay(rebuilt, stored []*repository.Snapshot, createdAt time.Time) []*repository.Snapshot {
	if createdAt.IsZero() {
		return stored
	}
	connected := calendarDay(createdAt.UTC())
	on := func(days []*repository.Snapshot, day time.Time) *repository.Snapshot {
		i := slices.IndexFunc(days, func(sn *repository.Snapshot) bool { return calendarDay(sn.Timestamp.UTC()).Equal(day) })
		if i < 0 {
			return nil
		}
		return days[i]
	}
	closing, midnight := on(rebuilt, connected), on(stored, connected.AddDate(0, 0, 1))
	if closing == nil || midnight == nil || midnight.IsHistorical || midnight.FromExternalRebuilder || midnight.TotalEquity <= 0 {
		return stored
	}
	if math.Abs(closing.TotalEquity-midnight.TotalEquity)/midnight.TotalEquity > liveDayCutTolerance {
		return stored
	}
	if booksFlow(closing) && booksFlow(midnight) {
		return stored
	}
	return slices.DeleteFunc(slices.Clone(stored), func(sn *repository.Snapshot) bool {
		return calendarDay(sn.Timestamp.UTC()).Equal(connected)
	})
}

func booksFlow(sn *repository.Snapshot) bool { return sn.Deposits != 0 || sn.Withdrawals != 0 }

// contradictedDay reports the first day a reconstruction disagrees with a day
// we measured directly, and by how much.
//
// The gate this feeds replaces asking "is the gap small enough", which needs a
// threshold somebody has to pick and defend. Reproduction is decidable: where a
// rebuilt day and a live day describe the same date, they describe the same
// account on that date, so they must agree. When they do not, the
// reconstruction measured something else — a wallet the live path cannot see, a
// window that ran out, a walk anchored wrong — and every OTHER day it produced
// is built the same way. Rejecting the batch whole is the only honest read.
//
// A rebuild once wrote a day about a fifth above what the live sync had
// measured, and the rebuilder's own witness gate passed it, tolerating up to
// 50%.
func contradictedDay(rebuilt, existing []*repository.Snapshot) (*repository.Snapshot, float64, bool) {
	return contradictedDayOf(rebuilt, existing, false)
}

// liveHoldsPreviousStatement reports a venue whose live row and rebuilt row of
// one date hold different days. An IBKR live row, stamped at 00:00 UTC, holds
// the statement of the business day before; a rebuilt row holds its own date's.
// The production schema has no is_historical to tell which kind a stored row
// is, and a stored history holds both, so the gate rejected every rebuild of
// an account that moved: the history never filled the days it was missing.
func liveHoldsPreviousStatement(exchange string) bool {
	return strings.EqualFold(exchange, "ibkr")
}

// statesStoredEquity reports whether a rebuilt day states the equity a stored
// day holds, in their own currency when both carry the same one: a day converted
// at its date's rate and one converted at the day before's differ by the rate,
// not by the account.
func statesStoredEquity(r, e *repository.Snapshot) bool {
	got, want := r.TotalEquity, e.TotalEquity
	if rr, er := stampedRate(r), stampedRate(e); rr > 0 && er > 0 && stampedDenomination(r) == stampedDenomination(e) {
		got, want = got/rr, want/er
	}
	return reproduces(got, want)
}

func stampedRate(r *repository.Snapshot) float64 {
	if r == nil || r.Breakdown == nil || r.Breakdown.Global == nil {
		return 0
	}
	return r.Breakdown.Global.FXRateToUSD
}

// contradictedDayOf is contradictedDay for a venue whose stored day may hold
// the statement before its date (lagged): that day is reproduced by the
// rebuilt day of its date or by the rebuilt day before it.
func contradictedDayOf(rebuilt, existing []*repository.Snapshot, lagged bool) (*repository.Snapshot, float64, bool) {
	measured := make(map[time.Time]*repository.Snapshot, len(existing))
	denomination := make(map[time.Time]string, len(existing))
	for _, e := range existing {
		if e.IsHistorical || e.FromExternalRebuilder {
			// Reconstructed too — nothing independent to check against. The
			// external rebuilder's rows carry from_external_rebuilder rather
			// than is_historical; holding a fresh reconstruction to them
			// rejected every rebuild that changed its own method (the first
			// mark-to-market pass on a history was thrown out against the
			// realized-only pass published hours earlier).
			continue
		}
		if e.TotalEquity <= 0 {
			// A live row at zero is far more often a degenerate sync than a
			// funded account measured empty, and the rest of the service
			// already refuses to anchor on one (recalibrateOne). Witnessing
			// against it rejected a whole reconstruction over a day nobody
			// trusts — observed on the first live run of this gate.
			continue
		}
		measured[e.Timestamp.UTC().Truncate(24*time.Hour)] = e
		denomination[e.Timestamp.UTC().Truncate(24*time.Hour)] = storedDayDenomination(e)
	}
	ordered := append([]*repository.Snapshot(nil), rebuilt...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Timestamp.Before(ordered[j].Timestamp) })
	for i, r := range ordered {
		day := r.Timestamp.UTC().Truncate(24 * time.Hour)
		e, ok := measured[day]
		if !ok {
			continue
		}
		// A day stored in another currency than the reconstruction's is the
		// same account in another unit: compared, a rebased IBKR account
		// failed every rebuild by the gap between two rate sources. It is
		// rewritten instead of witnessed against.
		if d := stampedDenomination(r); d != "" && denomination[day] != d {
			continue
		}
		if statesStoredEquity(r, e) {
			continue
		}
		if lagged && i > 0 && statesStoredEquity(ordered[i-1], e) {
			continue
		}
		return r, e.TotalEquity, true
	}
	return nil, 0, false
}

// clampAvailableMargin holds the invariant that free margin cannot exceed the
// equity it is drawn from. Venues report the two on different bases: Binance
// derives availableBalance from the wallet while equity is the margin balance,
// and an MT5 account whose free margin is not known gives its balance instead
// — so an account sitting on an unrealized loss came out with more margin free
// than it owned. Every offending row was off by exactly the unrealized loss. A
// venue that genuinely lends beyond equity (an MT5 credit line) is flattened to
// equity here too; representing that would take a field of its own rather than
// a free-margin figure the dashboard reads against equity.
func clampAvailableMargin(available, equity float64) float64 {
	if available > equity {
		return equity
	}
	return available
}

// earliestFundedDay returns the batch's first day that carries equity, which
// is the day the account actually starts. Taking the first day outright let a
// zero-padded reconstruction abandon the whole inception rule — including the
// clearing of the connect-time stamp sitting above it, which then survived as
// a phantom deposit worth the entire balance. Nil when nothing is funded.
func earliestFundedDay(snapshots []*repository.Snapshot) *repository.Snapshot {
	var earliest *repository.Snapshot
	for _, sn := range snapshots {
		if sn.TotalEquity <= 0 {
			continue
		}
		if earliest == nil || sn.Timestamp.Before(earliest.Timestamp) {
			earliest = sn
		}
	}
	return earliest
}

// resolveInception decides, for a reconstructed series landing on a
// connection's existing rows, whether its earliest day needs the UX-001 stamp
// and whether a connect-time stamp beneath it is now superseded.
//
// The two are independent. A series whose earliest day already carries its
// deposit (the external rebuilder reads it off the ledger) needs no stamp, but
// the connect-time stamp it lands under is superseded all the same. Coupling
// the clearing to the stamping left such a stamp in place: a whole balance
// booked as a mid-series deposit, read as -31% on the day.
func resolveInception(earliest *repository.Snapshot, mine []*repository.Snapshot) (stamp bool, superseded *repository.Snapshot) {
	for _, p := range mine {
		if p.Timestamp.Before(earliest.Timestamp) {
			return false, nil // history extends further back — this is not the inception day
		}
	}
	return earliest.Deposits == 0, supersededConnectStamp(mine, earliest.Timestamp)
}

// inceptionStampEpsilon is how close deposits must sit to equity to read as a
// stamp rather than a transfer that happens to land near the balance.
const inceptionStampEpsilon = 1e-6

// supersededConnectStamp picks out the inception deposit the connect-time live
// sync wrote moments earlier, now that real history exists beneath it.
//
// Deliberately narrow: EXACTLY ONE pre-existing row. That is the signature of
// the connect flow, where the live sync writes a single day and the
// reconstruction follows. A connection with a longer live history is a
// different situation (IBKR re-emits its whole Flex window every sync, and a
// widened window leaves its own stale stamp behind) and is left alone rather
// than guessed at.
//
// A deposit equal to the day's entire equity is what the stamp looks like; a
// real transfer of exactly the full balance would mean an account emptied to
// zero and refunded in full on the one day it was already being reconstructed.
func supersededConnectStamp(existing []*repository.Snapshot, inception time.Time) *repository.Snapshot {
	if len(existing) != 1 {
		return nil
	}
	live := existing[0]
	if !live.Timestamp.After(inception) {
		return nil
	}
	if live.Deposits <= 0 || math.Abs(live.Deposits-live.TotalEquity) > inceptionStampEpsilon {
		return nil
	}
	cleared := *live
	cleared.Deposits = 0
	return &cleared
}

// retryWithBackoff calls fn up to maxAttempts times, sleeping attempt*base
// between tries and aborting early if ctx is cancelled. Returns nil on the
// first success, otherwise the error from the final attempt.
func retryWithBackoff(ctx context.Context, maxAttempts int, base time.Duration, fn func() error) error {
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		if attempt == maxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * base):
		}
	}
	return err
}

// withoutLeadingEmptyDays drops the run of empty days a reconstruction emits
// ahead of the account's real history: the external rebuilder pads the whole
// window it was asked for, so a 90-day request against a 9-day-old account
// arrives with 81 zero-equity days in front. Persisted, they draw months of
// flat zero on the dashboard and leave the batch's earliest day carrying no
// equity, which is how applyInceptionDeposit came to skip clearing a
// connect-time stamp. Interior empty days are kept — an account emptied
// mid-history is real data.
func withoutLeadingEmptyDays(hs []*connector.HistoricalSnapshot) []*connector.HistoricalSnapshot {
	ordered := make([]*connector.HistoricalSnapshot, len(hs))
	copy(ordered, hs)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Date.Before(ordered[j].Date) })
	for i, h := range ordered {
		if !isEmptyReconstructedDay(h) {
			return ordered[i:]
		}
	}
	return nil
}

func isEmptyReconstructedDay(h *connector.HistoricalSnapshot) bool {
	return h.TotalEquity == 0 && h.RealizedBalance == 0 &&
		h.Deposits == 0 && h.Withdrawals == 0 && h.TotalTrades == 0
}

// buildHistoricalSnapshots maps connector daily summaries to repo Snapshots
// marked is_historical=true, skipping the today bucket (owned by the live
// branch). Pure function — no IO — to keep the upsert loop testable.
func buildHistoricalSnapshots(
	connMeta *repository.ExchangeConnection,
	hs []*connector.HistoricalSnapshot,
	todayKey time.Time,
	fromExternalRebuilder bool,
) (snapshots []*repository.Snapshot, skippedToday int) {
	for _, h := range withoutLeadingEmptyDays(hs) {
		dayKey := time.Date(h.Date.Year(), h.Date.Month(), h.Date.Day(), 0, 0, 0, 0, time.UTC)
		if dayKey.Equal(todayKey) {
			skippedToday++
			continue
		}

		breakdown := &repository.MarketBreakdown{}
		totalAvailMargin := h.AvailableMargin
		for mt, mb := range h.Breakdown {
			metrics := &repository.MarketMetrics{
				Equity:          mb.Equity,
				AvailableMargin: mb.AvailableMargin,
			}
			totalAvailMargin += mb.AvailableMargin
			switch mt {
			case connector.MarketStocks:
				breakdown.Stocks = metrics
			case connector.MarketOptions:
				breakdown.Options = metrics
			case connector.MarketFutures:
				breakdown.Futures = metrics
			case connector.MarketCFD:
				breakdown.CFD = metrics
			case connector.MarketForex:
				breakdown.Forex = metrics
			case connector.MarketSwap:
				breakdown.Swap = metrics
			case connector.MarketSpot:
				breakdown.Spot = metrics
			}
		}
		// TS-compat global aggregate: dashboard reads breakdown.global.equity
		// (without it IBKR equity shows as 0 on the frontend) AND
		// breakdown.global.volume / .trades / .trading_fees for the per-day
		// activity widgets. The rebuilder doesn't split volume/trades per
		// market type, so they live only at the global level for historical
		// snapshots; live-sync still populates per-market breakdowns from
		// the actual fill stream.
		breakdown.Global = &repository.MarketMetrics{
			Equity:          h.TotalEquity,
			AvailableMargin: clampAvailableMargin(totalAvailMargin, h.TotalEquity),
			Volume:          h.TotalVolume,
			Trades:          h.TotalTrades,
			TradingFees:     h.TotalFees,
			FundingFees:     h.FundingFees,
			LongTrades:      h.LongTrades,
			ShortTrades:     h.ShortTrades,
			LongVolume:      h.LongVolume,
			ShortVolume:     h.ShortVolume,
		}
		if h.FXRateToUSD > 0 {
			currency, _ := fiatToConvert(h.Currency)
			stampFX(breakdown, currency, h.FXRateToUSD)
		}

		snapshots = append(snapshots, &repository.Snapshot{
			UserUID:         connMeta.UserUID,
			Exchange:        connMeta.Exchange,
			Label:           connMeta.Label,
			Timestamp:       dayKey,
			TotalEquity:     h.TotalEquity,
			RealizedBalance: h.RealizedBalance,
			UnrealizedPnL:   h.TotalEquity - h.RealizedBalance,
			Deposits:        h.Deposits,
			Withdrawals:     h.Withdrawals,
			TotalTrades:     h.TotalTrades,
			TotalVolume:     h.TotalVolume,
			TotalFees:       h.TotalFees,
			Breakdown:       breakdown,
			IsHistorical:    true,
			// PayloadVersion 1.3 surfaces this flag per-day in signed reports;
			// the report builder labels each daily return as
			// "rebuilder-service" or "in-enclave" accordingly so verifiers
			// can apply their own trust policy.
			FromExternalRebuilder: fromExternalRebuilder,
		})
	}

	// Inception-deposit convention (UX-001) moved to applyInceptionDeposit in
	// persistHistoricalSnapshots: stamping the BATCH-earliest day here was
	// wrong for rolling reconstruction windows — every re-run whose window
	// start had advanced stamped a NEW day while the previous stamp stayed in
	// DB, compounding phantom deposits day after day (observed: an account
	// carrying twice its equity in "deposits" across two consecutive days). The
	// replacement checks the DB for older rows and stamps only the true
	// inception day.

	return snapshots, skippedToday
}

// isFirstSync returns true only when this connection has NEVER produced any
// snapshot, live or rebuilt. It reads snapshot_data, not sync_statuses: a first
// attempt that failed leaves a status row and no snapshot, and the first row
// written afterwards still needs its inception deposit (UX-001). Rebuilt rows
// count too, or a re-added connection with rebuilt history would book its
// whole equity as a deposit a second time on the next daily run.
//
// Falls back to "not first" when the repo is not wired or the lookup errors:
// a missed inception marker is better than a spurious deposit.
func (s *SyncService) isFirstSync(ctx context.Context, connMeta *repository.ExchangeConnection) bool {
	if s.snapshotRepo == nil {
		return false
	}
	hasAny, err := s.snapshotRepo.ExistsForUserExchangeLabel(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
	return err == nil && !hasAny
}

// logHistoryExpansion compares the earliest day Flex returned to the earliest
// day already in the DB for this connection. If Flex now reaches further
// back, log it — that signals the user widened their Flex query window and
// the aggregator is reconstructing the new days.
func (s *SyncService) logHistoryExpansion(ctx context.Context, connMeta *repository.ExchangeConnection, hs []*connector.HistoricalSnapshot, firstSync bool) {
	if firstSync || len(hs) == 0 {
		return
	}

	var minFlex time.Time
	for _, h := range hs {
		if minFlex.IsZero() || h.Date.Before(minFlex) {
			minFlex = h.Date
		}
	}

	minDB, err := s.snapshotRepo.GetEarliestTimestamp(ctx, connMeta.UserUID, connMeta.Exchange, connMeta.Label)
	if err != nil {
		// ErrNotFound here means firstSync slipped through (e.g. sync_status
		// missing for an existing user). Either way nothing to compare.
		return
	}

	if minFlex.Before(minDB) {
		s.logger.Info("IBKR Flex: history reconstruction detected",
			zap.String("user_uid", connMeta.UserUID),
			zap.String("exchange", connMeta.Exchange),
			zap.String("label", connMeta.Label),
			zap.String("db_min", minDB.Format("2006-01-02")),
			zap.String("flex_min", minFlex.Format("2006-01-02")),
			zap.Int("days_added", int(minDB.Sub(minFlex).Hours()/24)),
		)
	}
}

// aggregatedBreakdown holds aggregated trade data
type aggregatedBreakdown struct {
	stocks      marketAgg
	spot        marketAgg
	swap        marketAgg
	futures     marketAgg
	options     marketAgg
	margin      marketAgg
	earn        marketAgg
	cfd         marketAgg
	forex       marketAgg
	commodities marketAgg
}

type marketAgg struct {
	equity          float64
	availableMargin float64
	volume          float64
	trades          int
	fees            float64
	fundingFees     float64
	longTrades      int
	shortTrades     int
	longVolume      float64
	shortVolume     float64
}

// fetchBalanceWithCollapseGuard reads the balance and, when it collapses
// below collapseGuardRatio of this connection's last persisted snapshot,
// re-reads once after collapseGuardDelay and returns the second reading.
// See the SANITY-001 constants for the rationale. Best-effort on the
// history lookup: no prior snapshot (fresh connection) means no guard.
func (s *SyncService) fetchBalanceWithCollapseGuard(ctx context.Context, conn connector.Connector, connMeta *repository.ExchangeConnection) (*connector.Balance, error) {
	balance, err := conn.GetBalance(ctx)
	if err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	startOfDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	prior, herr := s.snapshotRepo.GetByUserAndDateRange(ctx, connMeta.UserUID, now.Add(-collapseGuardLookback), now)
	if herr != nil {
		return balance, nil
	}
	var lastEquity float64
	var lastAt time.Time
	for _, snap := range prior {
		// Same connection only, and exclude today's own row — it may itself
		// be the poisoned reading this guard exists to prevent.
		if snap.Exchange != connMeta.Exchange || snap.Label != connMeta.Label || !snap.Timestamp.Before(startOfDay) {
			continue
		}
		if snap.Timestamp.After(lastAt) {
			lastAt = snap.Timestamp
			lastEquity = snap.TotalEquity
		}
	}
	if lastEquity < collapseGuardFloorUSD || balance.Equity >= lastEquity*collapseGuardRatio {
		return balance, nil
	}

	s.logger.Warn("balance collapsed vs last snapshot — re-reading once (SANITY-001)",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Float64("read_equity", balance.Equity),
		zap.Float64("last_equity", lastEquity),
		zap.Duration("delay", collapseGuardDelay),
	)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(collapseGuardDelay):
	}
	second, err2 := conn.GetBalance(ctx)
	if err2 != nil {
		return nil, fmt.Errorf("collapse-guard re-read: %w", err2)
	}
	log, msg := s.logger.Info, "collapse-guard re-read result (SANITY-001)"
	if second.Equity < lastEquity*collapseGuardRatio {
		// Persisted as measured: a liquidation reads exactly like this, and
		// refusing it would hide a real loss. Operator-only, on purpose: any
		// sync-status marker but an `_unpriced:` one tells the user to
		// recreate their key, which is the wrong message after a crash.
		log, msg = s.logger.Warn, "balance collapse confirmed on re-read, persisted as measured (SANITY-001)"
	}
	log(msg,
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.Float64("first_equity", balance.Equity),
		zap.Float64("second_equity", second.Equity),
		zap.Float64("last_equity", lastEquity),
	)
	return second, nil
}

func (s *SyncService) aggregateTrades(trades []*connector.Trade) *aggregatedBreakdown {
	agg := &aggregatedBreakdown{}

	for _, t := range trades {
		volume := t.Notional()
		ma := &agg.spot

		switch t.MarketType {
		case connector.MarketStocks:
			ma = &agg.stocks
		case connector.MarketSwap:
			ma = &agg.swap
		case connector.MarketFutures:
			ma = &agg.futures
		case connector.MarketOptions:
			ma = &agg.options
		case connector.MarketMargin:
			ma = &agg.margin
		case connector.MarketEarn:
			ma = &agg.earn
		case connector.MarketCFD:
			ma = &agg.cfd
		case connector.MarketForex:
			ma = &agg.forex
		case connector.MarketCommodities:
			ma = &agg.commodities
		}

		ma.volume += volume
		ma.trades++
		ma.fees += t.Fee

		// Venues spell the side in their own case (Binance futures "BUY",
		// Bybit "Buy"); an unmatched spelling silently zeroes the split.
		switch strings.ToLower(t.Side) {
		case "buy", "long":
			ma.longTrades++
			ma.longVolume += volume
		case "sell", "short":
			ma.shortTrades++
			ma.shortVolume += volume
		}
	}

	return agg
}

func (m *marketAgg) toRepoMetrics() *repository.MarketMetrics {
	return &repository.MarketMetrics{
		Equity:          m.equity,
		AvailableMargin: m.availableMargin,
		Volume:          m.volume,
		Trades:          m.trades,
		TradingFees:     m.fees,
		FundingFees:     m.fundingFees,
		LongTrades:      m.longTrades,
		ShortTrades:     m.shortTrades,
		LongVolume:      m.longVolume,
		ShortVolume:     m.shortVolume,
	}
}

// connectorCacheHash keys the connector cache. A live connector cached for
// these keys must never serve a demo row, so the mode is part of the key.
func connectorCacheHash(creds *Credentials) []byte {
	passphrase := creds.Passphrase
	if creds.Demo {
		passphrase += "\x00demo"
	}
	return cache.HashCredentials(creds.APIKey, creds.APISecret, passphrase)
}

// connectorKeyFor adds the label where connections may hold the same
// credentials: a connector reads the account of the one it was built for.
func connectorKeyFor(exchange, label string, creds *Credentials) []byte {
	if !sharesCredentials(exchange) {
		return connectorCacheHash(creds)
	}
	own := *creds
	own.Passphrase += "\x00label:" + strings.TrimSpace(label)
	return connectorCacheHash(&own)
}

// getOrCreateConnector returns a cached connector or creates a new one.
// TS parity: UniversalConnectorCache with SHA-256 credentials hash.
func (s *SyncService) getOrCreateConnector(exchange, userUID, label string, creds *Credentials) (connector.Connector, error) {
	credsHash := connectorKeyFor(exchange, label, creds)

	// Check cache first
	if s.connCache != nil {
		if cached := s.connCache.Get(exchange, userUID, credsHash); cached != nil {
			return cached, nil
		}
	}

	// E-M1: collapse concurrent misses on the same connection. The check
	// above and the create below used to be a plain check-then-create, so two
	// syncs racing on a cold cache each built a connector from the same
	// stored credentials. For cTrader that hands the same single-use refresh
	// token to two instances: the second refresh is rejected, and the token
	// the loser persists is already dead.
	key := fmt.Sprintf("%s:%s:%x", exchange, userUID, credsHash[:8])
	built, err, _ := s.connectorGroup.Do(key, func() (any, error) {
		// Re-check under the flight: a winner may have just populated it.
		if s.connCache != nil {
			if cached := s.connCache.Get(exchange, userUID, credsHash); cached != nil {
				return cached, nil
			}
		}

		conn, err := s.factory.Create(&connector.Credentials{
			Exchange:   exchange,
			APIKey:     creds.APIKey,
			APISecret:  creds.APISecret,
			Passphrase: creds.Passphrase,
			Demo:       creds.Demo,
			DemoStored: true,
		})
		if err != nil {
			return nil, err
		}

		// Wire token persistence for OAuth connectors so refreshed tokens
		// survive container restarts. Without this, every boot starts from the
		// original (possibly expired) access_token stored in DB.
		if tr, ok := conn.(connector.TokenRefreshable); ok && s.connSvc != nil {
			tr.SetTokenPersister(func(ctx context.Context, accessToken, refreshToken string) error {
				return s.connSvc.PersistOAuthTokens(ctx, userUID, exchange, label, accessToken, refreshToken)
			})
		}
		if scoped, ok := conn.(connector.AccountScoped); ok && s.connSvc != nil {
			scoped.SetAccountGuard(func(accounts []string, past bool) error {
				ctx, cancel := context.WithTimeout(context.Background(), brokerAccountGuardTimeout)
				defer cancel()
				return s.connSvc.GuardBrokerAccounts(ctx, userUID, exchange, label, accounts, past)
			})
			s.connSvc.holdToAccount(conn, userUID, exchange, label)
		}

		if s.connCache != nil {
			s.connCache.Put(exchange, userUID, credsHash, conn)
		}
		return conn, nil
	})
	if err != nil {
		return nil, err
	}
	conn, ok := built.(connector.Connector)
	if !ok || conn == nil {
		return nil, fmt.Errorf("build connector for %s: empty result", exchange)
	}
	return conn, nil
}

// ExchangeMetadataRefresh reports what one connection's metadata probe stored.
type ExchangeMetadataRefresh struct {
	Exchange string `json:"exchange"`
	Label    string `json:"label,omitempty"`
	IsPaper  bool   `json:"is_paper"`
	// PaperProbed false means the broker was never asked — the connector has no
	// paper detector, or the probe failed. IsPaper is then meaningless.
	PaperProbed bool `json:"paper_probed"`
	// Err is raw; the egress layer sanitizes it into Error.
	Err   error  `json:"-"`
	Error string `json:"error,omitempty"`
}

// RefreshExchangeMetadata re-probes paper/live status for a user's
// active connections and stores the result. Detection otherwise runs only at
// connect time, so a connection created before its connector gained a probe —
// or one whose stored flags never took — keeps whatever its row was created
// with, and false is indistinguishable from never-written.
//
// exchange and label narrow the pass; empty means every active connection.
func (s *SyncService) RefreshExchangeMetadata(ctx context.Context, userUID, exchange, label string) ([]*ExchangeMetadataRefresh, error) {
	if s.connSvc == nil {
		return nil, fmt.Errorf("connection service not configured")
	}

	conns, err := s.connSvc.GetActiveConnections(ctx, userUID)
	if err != nil {
		return nil, fmt.Errorf("list connections: %w", err)
	}

	wantExchange := strings.ToLower(strings.TrimSpace(exchange))
	wantLabel := strings.TrimSpace(label)

	out := make([]*ExchangeMetadataRefresh, 0, len(conns))
	for _, c := range conns {
		if wantExchange != "" && strings.ToLower(c.Exchange) != wantExchange {
			continue
		}
		if wantLabel != "" && c.Label != wantLabel {
			continue
		}

		item := &ExchangeMetadataRefresh{Exchange: c.Exchange, Label: c.Label}
		out = append(out, item)

		creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, userUID, c.Exchange, c.Label)
		if err != nil {
			item.Err = err
			continue
		}

		conn, err := s.getOrCreateConnector(strings.ToLower(c.Exchange), userUID, c.Label, creds)
		if err != nil {
			item.Err = err
			continue
		}

		captured := s.connSvc.CaptureExchangeMetadata(ctx, c.ID, conn)
		item.IsPaper = captured.IsPaper
		item.PaperProbed = captured.PaperProbed
		item.Err = captured.Err
	}

	return out, nil
}

func appendUnique(slice []string, s string) []string {
	for _, v := range slice {
		if v == s {
			return slice
		}
	}
	return append(slice, s)
}

// hasAnyEquity reports whether at least one market bucket has equity data.
// Used to decide whether the breakdown needs a fallback equity assignment.
func (a *aggregatedBreakdown) hasAnyEquity() bool {
	return a.stocks.equity > 0 || a.spot.equity > 0 || a.swap.equity > 0 ||
		a.futures.equity > 0 || a.options.equity > 0 || a.margin.equity > 0 ||
		a.earn.equity > 0 || a.cfd.equity > 0 || a.forex.equity > 0 || a.commodities.equity > 0
}

// primaryMarketType returns the canonical market type for a given exchange.
// Used as fallback when BalanceByMarketFetcher is not implemented — equity is
// assigned to this bucket so breakdown_by_market.global is never nil.
func primaryMarketType(exchange string) string {
	switch strings.ToLower(exchange) {
	case "alpaca", "ibkr", "tastytrade":
		return connector.MarketStocks
	case "ctrader", "mt4", "mt5", "ig", "ig_demo":
		return connector.MarketCFD
	case "okx", "bybit":
		// Both read their SWAP fills in GetTrades, so every trade is typed swap,
		// while the unified-account equity has no per-market split to follow.
		// Left on the spot default, equity filed under spot with the trades
		// under swap: one bucket carried the equity with no trades, the other
		// the trades with no equity, and per-market return divided by that
		// zero. Send equity where the trades already are.
		return connector.MarketSwap
	case "kraken_futures":
		// Perpetuals carry the account and type their fills swap. A dated
		// contract's fills are typed futures and have no equity of their own.
		return connector.MarketSwap
	default:
		return connector.MarketSpot
	}
}

func (m *marketAgg) hasData() bool {
	// fundingFees counts: a market can carry a real cost with no trade and no
	// equity of its own (a position opened last window and still held charges
	// funding every night). Omitting it dropped the whole bucket at
	// persistence, so the cost was fetched and then thrown away.
	return m.trades > 0 || m.equity > 0 || m.availableMargin > 0 || m.fundingFees != 0 || m.fees != 0
}

// fundingMarketType names the bucket an exchange's funding charges belong in —
// the same bucket its trades land in, or the cost sits alone in a market the
// account never traded. Perp venues fund swaps, which is why that is the
// default; CFD brokers charge the same overnight cost on a CFD position.
func fundingMarketType(exchange string) string {
	switch strings.ToLower(exchange) {
	case "ig", "ig_demo", "ctrader", "mt4", "mt5":
		return connector.MarketCFD
	default:
		return connector.MarketSwap
	}
}

func (a *aggregatedBreakdown) getOrCreateMarket(marketType string) *marketAgg {
	switch marketType {
	case connector.MarketStocks:
		return &a.stocks
	case connector.MarketSwap:
		return &a.swap
	case connector.MarketFutures:
		return &a.futures
	case connector.MarketOptions:
		return &a.options
	case connector.MarketMargin:
		return &a.margin
	case connector.MarketEarn:
		return &a.earn
	case connector.MarketCFD:
		return &a.cfd
	case connector.MarketForex:
		return &a.forex
	case connector.MarketCommodities:
		return &a.commodities
	default:
		return &a.spot
	}
}

// markets returns every market, for the conversions that touch them all.
func (a *aggregatedBreakdown) markets() []*marketAgg {
	return []*marketAgg{&a.stocks, &a.spot, &a.swap, &a.futures, &a.options,
		&a.margin, &a.earn, &a.cfd, &a.forex, &a.commodities}
}

func (a *aggregatedBreakdown) totalVolume() float64 {
	return a.stocks.volume + a.spot.volume + a.swap.volume + a.futures.volume + a.options.volume +
		a.margin.volume + a.earn.volume + a.cfd.volume + a.forex.volume + a.commodities.volume
}

func (a *aggregatedBreakdown) totalFees() float64 {
	return a.stocks.fees + a.spot.fees + a.swap.fees + a.futures.fees + a.options.fees +
		a.margin.fees + a.earn.fees + a.cfd.fees + a.forex.fees + a.commodities.fees
}

func (a *aggregatedBreakdown) totalFundingFees() float64 {
	return a.stocks.fundingFees + a.spot.fundingFees + a.swap.fundingFees + a.futures.fundingFees + a.options.fundingFees +
		a.margin.fundingFees + a.earn.fundingFees + a.cfd.fundingFees + a.forex.fundingFees + a.commodities.fundingFees
}

// applyFundingFees books a window's funding on the breakdown and returns it
// signed as connectors report it, negative when charged. The breakdown stores
// it as a cost, positive when paid, the sign of trading_fees and of the
// rebuilt days: every reader adds the two into the fees it shows.
func applyFundingFees(agg *aggregatedBreakdown, exchange string, fees []*connector.FundingFee) float64 {
	charges := 0.0
	for _, f := range fees {
		charges += f.Amount
	}
	if charges != 0 {
		agg.getOrCreateMarket(fundingMarketType(exchange)).fundingFees = -charges
	}
	return charges
}

func (a *aggregatedBreakdown) totalLongTrades() int {
	return a.stocks.longTrades + a.spot.longTrades + a.swap.longTrades + a.futures.longTrades + a.options.longTrades +
		a.margin.longTrades + a.earn.longTrades + a.cfd.longTrades + a.forex.longTrades + a.commodities.longTrades
}

func (a *aggregatedBreakdown) totalShortTrades() int {
	return a.stocks.shortTrades + a.spot.shortTrades + a.swap.shortTrades + a.futures.shortTrades + a.options.shortTrades +
		a.margin.shortTrades + a.earn.shortTrades + a.cfd.shortTrades + a.forex.shortTrades + a.commodities.shortTrades
}

func (a *aggregatedBreakdown) totalLongVolume() float64 {
	return a.stocks.longVolume + a.spot.longVolume + a.swap.longVolume + a.futures.longVolume + a.options.longVolume +
		a.margin.longVolume + a.earn.longVolume + a.cfd.longVolume + a.forex.longVolume + a.commodities.longVolume
}

func (a *aggregatedBreakdown) totalShortVolume() float64 {
	return a.stocks.shortVolume + a.spot.shortVolume + a.swap.shortVolume + a.futures.shortVolume + a.options.shortVolume +
		a.margin.shortVolume + a.earn.shortVolume + a.cfd.shortVolume + a.forex.shortVolume + a.commodities.shortVolume
}

// toRepo converts the aggregated breakdown to repository format and, if
// globalEquity > 0, populates the `global` aggregate that TS consumers
// (frontend dashboard, analytics-service) read to get total equity, volume
// and fees. Without global, the breakdown is Go-only and the dashboard
// displays 0 for users synced by the Go enclave.
func (a *aggregatedBreakdown) toRepo(globalEquity, globalAvailableMargin float64, totalTrades int) *repository.MarketBreakdown {
	breakdown := &repository.MarketBreakdown{}

	if a.stocks.hasData() {
		breakdown.Stocks = a.stocks.toRepoMetrics()
	}

	if a.spot.hasData() {
		breakdown.Spot = a.spot.toRepoMetrics()
	}

	if a.swap.hasData() {
		breakdown.Swap = a.swap.toRepoMetrics()
	}

	if a.futures.hasData() {
		breakdown.Futures = a.futures.toRepoMetrics()
	}

	if a.options.hasData() {
		breakdown.Options = a.options.toRepoMetrics()
	}

	if a.margin.hasData() {
		breakdown.Margin = a.margin.toRepoMetrics()
	}

	if a.earn.hasData() {
		breakdown.Earn = a.earn.toRepoMetrics()
	}

	if a.cfd.hasData() {
		breakdown.CFD = a.cfd.toRepoMetrics()
	}

	if a.forex.hasData() {
		breakdown.Forex = a.forex.toRepoMetrics()
	}

	if a.commodities.hasData() {
		breakdown.Commodities = a.commodities.toRepoMetrics()
	}

	// TS-compat global aggregate: dashboard reads breakdown.global.equity
	// (falls back from .totalEquityUsd), so we must always set it when we
	// know the total equity.
	if globalEquity > 0 || totalTrades > 0 {
		breakdown.Global = &repository.MarketMetrics{
			Equity:          globalEquity,
			AvailableMargin: clampAvailableMargin(globalAvailableMargin, globalEquity),
			Volume:          a.totalVolume(),
			Trades:          totalTrades,
			TradingFees:     a.totalFees(),
			FundingFees:     a.totalFundingFees(),
			LongTrades:      a.totalLongTrades(),
			ShortTrades:     a.totalShortTrades(),
			LongVolume:      a.totalLongVolume(),
			ShortVolume:     a.totalShortVolume(),
		}
	}

	return breakdown
}

func aggregateSyncResults(userUID, exchange string, results []*SyncResult) *SyncResult {
	out := &SyncResult{
		UserUID:  userUID,
		Exchange: exchange,
		Success:  false,
	}
	if len(results) == 0 {
		out.Error = "no sync results"
		return out
	}

	var latest *SyncResult
	var errs []string
	for _, r := range results {
		if r == nil {
			continue
		}
		out.TradeCount += r.TradeCount
		if r.Success {
			out.Success = true
			if latest == nil || r.SnapshotTimestamp.After(latest.SnapshotTimestamp) {
				latest = r
			}
		}
		if r.Error != "" {
			errs = append(errs, fmt.Sprintf("%s/%s: %s", r.Exchange, r.Label, r.Error))
		}
	}

	if latest != nil {
		out.SnapshotEquity = latest.SnapshotEquity
		out.SnapshotTimestamp = latest.SnapshotTimestamp
	}
	if len(errs) > 0 {
		out.Error = strings.Join(errs, " | ")
	}
	if !out.Success && out.Error == "" {
		out.Error = "sync failed for all connections"
	}

	return out
}

// logEquityBasis logs, once per sync, the basis the connector valued part of
// the account on and the residual to the venue's own figure for it (Binance
// Portfolio Margin: the pool at market value against actualEquity), and why
// the venue's figure was kept when it was. The exchange is named, the account
// is not, and the residual is the only figure in the line.
func (s *SyncService) logEquityBasis(conn connector.Connector, connMeta *repository.ExchangeConnection) {
	r, ok := conn.(connector.EquityBasisReporter)
	if !ok {
		return
	}
	note, ok := r.EquityBasisNote()
	if !ok {
		return
	}
	fields := []zap.Field{
		zap.String("exchange", connMeta.Exchange),
		zap.String("check", note.Name),
		zap.String("basis", note.Basis),
		zap.Float64("residual_usd", note.Residual),
		zap.Float64("residual_share", note.ResidualShare),
	}
	if note.Fallback != "" {
		fields = append(fields, zap.String("fallback", note.Fallback))
	}
	s.logger.Info("equity basis", fields...)
}

// logBalanceCrossCheck logs, once per sync, the venue's own figure for part
// of the equity next to what the connector measured (Binance Portfolio
// Margin Pro: actualEquity against the pool). Operators read the residual;
// nothing is stored.
func (s *SyncService) logBalanceCrossCheck(conn connector.Connector, connMeta *repository.ExchangeConnection) {
	cc, ok := conn.(connector.BalanceCrossChecker)
	if !ok {
		return
	}
	check, ok := cc.BalanceCrossCheck()
	if !ok {
		return
	}
	residual := check.Measured - check.Reference
	share := 0.0
	if check.Reference != 0 {
		share = residual / check.Reference
	}
	s.logger.Info("balance cross-check",
		zap.String("user_uid", connMeta.UserUID),
		zap.String("exchange", connMeta.Exchange),
		zap.String("label", connMeta.Label),
		zap.String("check", check.Name),
		zap.Float64("measured", check.Measured),
		zap.Float64("reference", check.Reference),
		zap.Float64("residual", residual),
		zap.Float64("residual_share", share),
	)
}

// logBalanceDegradations logs, at Warn, each cause the connector's balance
// read fell back to a coarser reading for. The exchange is named, the account
// is not: the causes are for operators, and no marker reaches the user.
func (s *SyncService) logBalanceDegradations(conn connector.Connector, connMeta *repository.ExchangeConnection) {
	dr, ok := conn.(connector.BalanceDegradationReporter)
	if !ok {
		return
	}
	for _, cause := range dr.BalanceDegradations() {
		s.logger.Warn("balance read degraded",
			zap.String("exchange", connMeta.Exchange),
			zap.String("cause", cause),
		)
	}
}

// rebuildStart is the first day a rebuild asks for: the caller's, else the one
// stored on the connection. A rebuild that states no horizon prunes the rebuilt
// days it does not produce, so falling back to the default window would delete
// the older days a deeper rebuild wrote.
func rebuildStart(asked time.Time, conn *repository.ExchangeConnection) time.Time {
	if asked.IsZero() && conn.RebuildFrom != nil {
		return conn.RebuildFrom.UTC()
	}
	return asked
}

func rebuildSince(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format("2006-01-02")
}
