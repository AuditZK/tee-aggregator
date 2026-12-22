package service

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
)

const rebuilderToken = "synthetic-internal-token"

type fakeRebuilder struct {
	fail     bool
	dates    []time.Time // days answered; nil answers the three before today
	deposits map[time.Time]float64
	calls    atomic.Int32
	override atomic.Value
	since    atomic.Value
	onCall   func()
}

func (f *fakeRebuilder) serve(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		if r.Header.Get("X-Internal-Token") != rebuilderToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req rebuilderclient.RebuildRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.override.Store(req.EndEquityOverride)
		f.since.Store(req.Since)
		if f.onCall != nil {
			f.onCall()
		}
		if f.fail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		today := startOfTodayUTC()
		days := []map[string]any{}
		dates := f.dates
		if dates == nil {
			dates = []time.Time{today.AddDate(0, 0, -3), today.AddDate(0, 0, -2), today.AddDate(0, 0, -1)}
		}
		for _, d := range dates {
			i := int(today.Sub(d) / (24 * time.Hour))
			days = append(days, map[string]any{
				"date":            d,
				"totalEquity":     1000 - float64(i),
				"realizedBalance": 1000 - float64(i),
				"deposits":        f.deposits[d],
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"exchange":    req.Exchange,
			"count":       len(days),
			"snapshots":   days,
			"coveredFrom": today.AddDate(0, 0, -3),
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

// seedRecalibrationCandidate leaves a connection in the state the midnight
// pass looks for: created before today, rebuild consented, today's live
// snapshot written.
func (h *dbHarness) seedRecalibrationCandidate(t *testing.T, consented bool) *repository.ExchangeConnection {
	t.Helper()
	return h.seedRecalibrationCandidateCreated(t, consented, startOfTodayUTC().Add(-12*time.Hour))
}

func (h *dbHarness) seedRecalibrationCandidateCreated(t *testing.T, consented bool, createdAt time.Time) *repository.ExchangeConnection {
	t.Helper()
	h.seedConnection(t, "binance", "main", dbKey, dbSecret)
	conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "binance", "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = $1`, createdAt); err != nil {
		t.Fatal(err)
	}
	if consented {
		if err := h.conns.MarkRebuildRequested(h.ctx, conn.ID, startOfTodayUTC().Add(-12*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "binance", Label: "main", Timestamp: startOfTodayUTC(),
		TotalEquity: 1000, RealizedBalance: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	return conn
}

func (h *dbHarness) finalizedAt(t *testing.T) *time.Time {
	t.Helper()
	var at *time.Time
	if err := h.pool.QueryRow(h.ctx, `SELECT "rebuildFinalizedAt" FROM exchange_connections`).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func TestDBRecalibrationRewritesHistoryAndFinalizes(t *testing.T) {
	h := newDBHarness(t)
	h.seedRecalibrationCandidate(t, true)
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

	h.sync.RecalibrateRebuiltHistories(h.ctx)

	if got, _ := fake.override.Load().(float64); got != 1000 {
		t.Errorf("endEquityOverride = %v, want today's live equity 1000", got)
	}
	if h.finalizedAt(t) == nil {
		t.Error("connection not stamped finalized after a successful recalibration")
	}
	// Read the way the report signer and contradictedDay do: only this range
	// query surfaces from_external_rebuilder on the production schema.
	rows, err := h.snaps.GetByUserAndDateRange(h.ctx, dbUser, startOfTodayUTC().AddDate(0, 0, -7), startOfTodayUTC())
	if err != nil {
		t.Fatal(err)
	}
	byDay := map[time.Time]*repository.Snapshot{}
	for _, s := range rows {
		byDay[s.Timestamp.UTC()] = s
	}
	if len(byDay) != 4 {
		t.Fatalf("stored days = %d, want 3 recalibrated + today", len(byDay))
	}
	if d := byDay[startOfTodayUTC().AddDate(0, 0, -1)]; d == nil || d.TotalEquity != 999 || !d.FromExternalRebuilder {
		t.Errorf("recalibrated day = %+v, want equity 999 marked external", d)
	}
	if d := byDay[startOfTodayUTC()]; d == nil || d.TotalEquity != 1000 || d.FromExternalRebuilder {
		t.Errorf("today's live row = %+v, want untouched", d)
	}
}

type countingMetrics struct{ counts map[string]int }

func (c *countingMetrics) IncrCounter(name string, _ ...string) { c.counts[name]++ }

func TestDBRecalibrationFailureLeavesConnectionForRetry(t *testing.T) {
	cases := []struct {
		name      string
		createdAt time.Time
		level     zapcore.Level
	}{
		{"first night stays a warning", startOfTodayUTC().Add(-12 * time.Hour), zapcore.WarnLevel},
		{"third night is raised", startOfTodayUTC().Add(-60 * time.Hour), zapcore.ErrorLevel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.DebugLevel)
			h := newDBHarness(t)
			h.sync.logger = zap.New(core)
			counters := &countingMetrics{counts: map[string]int{}}
			h.sync.SetMetrics(counters)
			h.seedRecalibrationCandidateCreated(t, true, tc.createdAt)
			fake := &fakeRebuilder{fail: true}
			h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

			h.sync.RecalibrateRebuiltHistories(h.ctx)

			if fake.calls.Load() != 1 {
				t.Fatalf("rebuilder calls = %d, want 1", fake.calls.Load())
			}
			if at := h.finalizedAt(t); at != nil {
				t.Errorf("failed recalibration stamped finalized at %v", at)
			}
			failed := logs.FilterMessage("midnight recalibration: connection failed").All()
			if len(failed) != 1 || failed[0].Level != tc.level {
				t.Fatalf("failure log = %+v, want one at %v", failed, tc.level)
			}
			if got := counters.counts["recalibration_failures_total"]; got != 1 {
				t.Errorf("recalibration_failures_total += %d, want 1", got)
			}
		})
	}
}

func TestDBRecalibrationSkipsConnectionsWithoutConsent(t *testing.T) {
	h := newDBHarness(t)
	h.seedRecalibrationCandidate(t, false)
	fake := &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

	h.sync.RecalibrateRebuiltHistories(h.ctx)

	if n := fake.calls.Load(); n != 0 {
		t.Errorf("credentials left the enclave %d time(s) for a connection that never consented", n)
	}
}

// The midnight pass rebuilds the whole history again, so it asks for the
// month stored at connect: with the default window its prune would delete the
// older days the connect-time rebuild wrote.
func TestDBRecalibrationAsksForTheStoredMonth(t *testing.T) {
	stored := utcDay(2025, 3, 1)
	for _, tc := range []struct {
		name   string
		stored *time.Time
		want   string
	}{
		{"stored month", &stored, "2025-03-01"},
		{"none stored", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			conn := h.seedRecalibrationCandidate(t, true)
			if tc.stored != nil {
				if err := h.conns.SetRebuildFrom(h.ctx, conn.ID, *tc.stored); err != nil {
					t.Fatal(err)
				}
			}
			fake := &fakeRebuilder{}
			h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

			h.sync.RecalibrateRebuiltHistories(h.ctx)

			if fake.calls.Load() != 1 {
				t.Fatalf("rebuilder calls = %d, want 1", fake.calls.Load())
			}
			if got, _ := fake.since.Load().(string); got != tc.want {
				t.Errorf("since = %q, want %q", got, tc.want)
			}
		})
	}
}

// An account opened the day it was connected has nothing to import. Its close
// differs from the mid-day reading stored for that day, so the pass rejected
// the rebuild every night and the import never ended.
func TestDBRecalibrationFinalizesWhenNothingPredatesTheConnection(t *testing.T) {
	yesterday := startOfTodayUTC().AddDate(0, 0, -1)
	h := newDBHarness(t)
	h.seedRecalibrationCandidate(t, true)
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: "binance", Label: "main", Timestamp: yesterday,
		TotalEquity: 1200, RealizedBalance: 1200, Deposits: 1200,
	}); err != nil {
		t.Fatal(err)
	}
	fake := &fakeRebuilder{dates: []time.Time{yesterday}}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

	h.sync.RecalibrateRebuiltHistories(h.ctx)

	if fake.calls.Load() != 1 {
		t.Fatalf("rebuilder calls = %d, want 1", fake.calls.Load())
	}
	if h.finalizedAt(t) == nil {
		t.Error("connection not finalized, want the import closed")
	}
	row, err := h.snaps.GetLatestByUserExchangeLabelBefore(h.ctx, dbUser, "binance", "main", startOfTodayUTC())
	if err != nil || row == nil || row.TotalEquity != 1200 || row.Deposits != 1200 {
		t.Errorf("connect-day row = %+v (%v), want the live reading untouched", row, err)
	}
}

func TestDBConnectRebuildFinalizesOnlyWhenNothingPredatesTheConnection(t *testing.T) {
	today := startOfTodayUTC()
	for _, tc := range []struct {
		name      string
		fail      bool
		dates     []time.Time
		finalized bool
	}{
		{"only the connect day", false, []time.Time{today}, true},
		{"older days", false, []time.Time{today.AddDate(0, 0, -1), today}, false},
		{"empty answer", false, []time.Time{}, false},
		{"failed rebuild", true, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedRecalibrationCandidateCreated(t, true, today.Add(time.Minute))
			h.plant(dbKey, dbSecret, &scriptedConnector{exchange: "binance", balances: []connector.Balance{{Equity: 1000, Available: 1000}}})
			fake := &fakeRebuilder{fail: tc.fail, dates: tc.dates}
			h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

			h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "binance", "main")

			if fake.calls.Load() != 1 {
				t.Fatalf("rebuilder calls = %d, want 1", fake.calls.Load())
			}
			if got := h.finalizedAt(t) != nil; got != tc.finalized {
				t.Errorf("finalized = %v, want %v", got, tc.finalized)
			}
		})
	}
}

// The rebuilt connect day is a close, the stored one a mid-day reading: the next
// midnight's live row is what confirms it. Every other measured day still judges.
func TestDBRecalibrationJudgesTheConnectDayByTheNextMidnight(t *testing.T) {
	today := startOfTodayUTC()
	yesterday, before := today.AddDate(0, 0, -1), today.AddDate(0, 0, -2)
	row := func(day time.Time, equity, deposits float64) *repository.Snapshot {
		return &repository.Snapshot{
			UserUID: dbUser, Exchange: "binance", Label: "main", Timestamp: day,
			TotalEquity: equity, RealizedBalance: equity, Deposits: deposits,
		}
	}
	for _, tc := range []struct {
		name     string
		stored   []*repository.Snapshot
		deposits map[time.Time]float64
		accepted bool
	}{
		{"the account moved after the connection", []*repository.Snapshot{row(yesterday, 1200, 1200), row(today, 1000, 0)}, nil, true},
		{"funded before the connection", []*repository.Snapshot{row(yesterday, 1200, 1200), row(today, 1000, 0)}, map[time.Time]float64{yesterday: 300}, true},
		{"a flow only the midnight row books", []*repository.Snapshot{row(yesterday, 1200, 1200), row(today, 1000, 200)}, nil, true},
		{"funded again in the evening, on both rows", []*repository.Snapshot{row(yesterday, 700, 700), row(today, 1000, 300)}, map[time.Time]float64{yesterday: 300}, false},
		{"another account, off at midnight too", []*repository.Snapshot{row(yesterday, 1200, 1200), row(today, 1250, 0)}, nil, false},
		{"an older measured day contradicts it", []*repository.Snapshot{row(before, 1500, 0), row(yesterday, 1200, 0), row(today, 1000, 0)}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedRecalibrationCandidate(t, true)
			if err := h.snaps.UpsertBatch(h.ctx, tc.stored); err != nil {
				t.Fatal(err)
			}
			fake := &fakeRebuilder{deposits: tc.deposits}
			h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))

			h.sync.RecalibrateRebuiltHistories(h.ctx)

			if fake.calls.Load() != 1 {
				t.Fatalf("rebuilder calls = %d, want 1", fake.calls.Load())
			}
			if got := h.finalizedAt(t) != nil; got != tc.accepted {
				t.Errorf("finalized = %v, want %v", got, tc.accepted)
			}
			rows, err := h.snaps.GetByUserAndDateRange(h.ctx, dbUser, today.AddDate(0, 0, -7), today)
			if err != nil {
				t.Fatal(err)
			}
			byDay := map[time.Time]*repository.Snapshot{}
			for _, s := range rows {
				byDay[s.Timestamp.UTC()] = s
			}
			if !tc.accepted {
				if len(byDay) != len(tc.stored) {
					t.Errorf("stored days = %d, want the %d seeded", len(byDay), len(tc.stored))
				}
				for _, want := range tc.stored {
					if got := byDay[want.Timestamp]; got == nil || got.TotalEquity != want.TotalEquity || got.Deposits != want.Deposits {
						t.Errorf("%s = %+v, want it untouched", want.Timestamp.Format("2006-01-02"), got)
					}
				}
				return
			}
			if got := byDay[yesterday]; got == nil || got.TotalEquity != 999 || got.Deposits != tc.deposits[yesterday] || !got.FromExternalRebuilder {
				t.Errorf("connect day = %+v, want the rebuilt close without the inception deposit", got)
			}
			if got, want := byDay[today], tc.stored[len(tc.stored)-1]; got == nil || got.TotalEquity != want.TotalEquity || got.Deposits != want.Deposits {
				t.Errorf("midnight row = %+v, want it untouched", got)
			}
		})
	}
}
