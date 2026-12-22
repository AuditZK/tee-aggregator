package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

// testedConnector is a broker that accepts any key; accounts, when set, are
// the ones its connection test read.
type testedConnector struct {
	stubOAuthConnector
	onTest func() error
}

func (c *testedConnector) TestConnection(context.Context) error {
	if c.onTest != nil {
		return c.onTest()
	}
	return nil
}

type testedScopedConnector struct {
	testedConnector
	accounts []string
}

func (c *testedScopedConnector) SetAccountGuard(func([]string, bool) error) {}
func (c *testedScopedConnector) MeasuredAccounts() []string                 { return c.accounts }

// connectVia makes every connection test go through onTest and counts them.
func (h *dbHarness) connectVia(onTest func() error) *atomic.Int32 {
	calls := &atomic.Int32{}
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		calls.Add(1)
		return &testedConnector{onTest: onTest}, nil
	}
	return calls
}

// connectScoped makes every connection test read the given accounts.
func (h *dbHarness) connectScoped(accounts ...string) {
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		return &testedScopedConnector{accounts: accounts}, nil
	}
}

func createRequest(exchange, label string, places int) *CreateConnectionRequest {
	req := &CreateConnectionRequest{
		UserUID: dbUser, Exchange: exchange, Label: label,
		APIKey: "synthetic-key-" + exchange + label, APISecret: "synthetic-secret",
	}
	if places > 0 {
		req.Places = &places
	}
	return req
}

func (h *dbHarness) pause(t *testing.T, exchange, label string) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "isActive" = false WHERE exchange = $1 AND label = $2`, exchange, label); err != nil {
		t.Fatal(err)
	}
}

func (h *dbHarness) remove(t *testing.T, exchange, label string) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `DELETE FROM exchange_connections WHERE exchange = $1 AND label = $2`, exchange, label); err != nil {
		t.Fatal(err)
	}
}

func (h *dbHarness) storeDay(t *testing.T, exchange, label string, day time.Time) {
	t.Helper()
	if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
		UserUID: dbUser, Exchange: exchange, Label: label, Timestamp: day, TotalEquity: 1000, RealizedBalance: 1000,
	}); err != nil {
		t.Fatal(err)
	}
}

func (h *dbHarness) rowCount(t *testing.T) int {
	t.Helper()
	var n int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM exchange_connections`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func placesHarness(t *testing.T) *dbHarness {
	t.Helper()
	h := newDBHarness(t)
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *dbHarness) seedFourAndOnePaused(t *testing.T) {
	t.Helper()
	for _, label := range []string{"a", "b", "c", "d", "e"} {
		h.seedConnection(t, "binance", label, "synthetic-key-"+label, "synthetic-secret")
	}
	h.pause(t, "binance", "e")
}

func TestDBCreate_CountsPlaces(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prep   func(t *testing.T, h *dbHarness)
		label  string
		places int
		want   error
	}{
		{"four active and one paused", nil, "new", 5, ErrPlanPlacesExceeded},
		{"one deleted with snapshots", func(t *testing.T, h *dbHarness) {
			h.storeDay(t, "binance", "e", startOfTodayUTC())
			h.remove(t, "binance", "e")
		}, "new", 5, ErrPlanPlacesExceeded},
		{"one deleted without snapshots", func(t *testing.T, h *dbHarness) { h.remove(t, "binance", "e") }, "new", 5, nil},
		{"existing label at the cap", func(t *testing.T, h *dbHarness) {
			h.storeDay(t, "binance", "e", startOfTodayUTC())
			h.remove(t, "binance", "e")
		}, "e", 5, nil},
		{"the consolidated series is no place", func(t *testing.T, h *dbHarness) {
			h.storeDay(t, "all", "", startOfTodayUTC())
			h.remove(t, "binance", "e")
		}, "new", 5, nil},
		{"token without places", nil, "new", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := placesHarness(t)
			h.seedFourAndOnePaused(t)
			if tc.prep != nil {
				tc.prep(t, h)
			}
			calls := h.connectVia(nil)
			before := h.rowCount(t)
			err := h.connSvc.Create(h.ctx, createRequest("binance", tc.label, tc.places))
			if !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			created := 0
			if tc.want == nil {
				created = 1
			} else if calls.Load() != 0 {
				t.Error("the broker was called for a refused connection")
			}
			if got := h.rowCount(t) - before; got != created {
				t.Errorf("%d rows created, want %d", got, created)
			}
		})
	}
}

func TestDBCreate_FreePlan(t *testing.T) {
	h := placesHarness(t)
	h.connectVia(nil)
	if err := h.connSvc.Create(h.ctx, createRequest("binance", "main", 1)); err != nil {
		t.Fatalf("first connection: %v", err)
	}
	if err := h.connSvc.Create(h.ctx, createRequest("okx", "main", 1)); !errors.Is(err, ErrPlanPlacesExceeded) {
		t.Fatalf("second label: error %v, want ErrPlanPlacesExceeded", err)
	}
	if err := h.connSvc.Create(h.ctx, createRequest("binance", " main ", 1)); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("active label again: error %v, want today's no-op", err)
	}
	h.storeDay(t, "binance", "main", startOfTodayUTC())
	h.remove(t, "binance", "main")
	if err := h.connSvc.Create(h.ctx, createRequest("binance", "main", 1)); err != nil {
		t.Fatalf("same label after a deletion: %v", err)
	}
}

func TestDBCreate_PausedAndCaseVariantStopBeforeTheBroker(t *testing.T) {
	h := placesHarness(t)
	h.seedConnection(t, "binance", "Main", dbKey, dbSecret)
	h.seedConnection(t, "ctrader", "broker", "synthetic-access", "synthetic-refresh")
	h.pause(t, "ctrader", "broker")
	calls := h.connectVia(nil)
	if err := h.connSvc.Create(h.ctx, createRequest("binance", "MAIN", 20)); !errors.Is(err, ErrLabelCaseVariant) {
		t.Errorf("case variant: error %v, want ErrLabelCaseVariant", err)
	}
	h.pause(t, "binance", "Main")
	for _, exchange := range []string{"binance", "ctrader"} {
		label := map[string]string{"binance": "Main", "ctrader": "broker"}[exchange]
		for _, places := range []int{0, 1, 20} {
			if err := h.connSvc.Create(h.ctx, createRequest(exchange, label, places)); !errors.Is(err, ErrConnectionPaused) {
				t.Errorf("%s paused, %d places: error %v, want ErrConnectionPaused", exchange, places, err)
			}
		}
	}
	if calls.Load() != 0 || h.rowCount(t) != 2 {
		t.Fatalf("%d broker calls and %d rows, want none and the 2 seeded", calls.Load(), h.rowCount(t))
	}
}

// Both creations pass the first check before either is stored: only the count
// under the lock can tell them apart.
func TestDBCreate_TwoAtOnceForTheLastPlace(t *testing.T) {
	h := placesHarness(t)
	h.seedConnection(t, "binance", "first", dbKey, dbSecret)
	var both sync.WaitGroup
	both.Add(2)
	h.connectVia(func() error {
		both.Done()
		both.Wait()
		return nil
	})
	errs := make(chan error, 2)
	for _, label := range []string{"second", "third"} {
		go func() { errs <- h.connSvc.Create(h.ctx, createRequest("binance", label, 2)) }()
	}
	var created, refused int
	for range 2 {
		switch err := <-errs; {
		case err == nil:
			created++
		case errors.Is(err, ErrPlanPlacesExceeded):
			refused++
		default:
			t.Errorf("unexpected error: %v", err)
		}
	}
	if created != 1 || refused != 1 || h.rowCount(t) != 2 {
		t.Fatalf("created %d, refused %d, %d rows: want one of each and 2 rows", created, refused, h.rowCount(t))
	}
}

func TestDBCreate_HoldsNoDatabaseConnectionDuringTheBrokerTest(t *testing.T) {
	h := placesHarness(t)
	held := int32(-1)
	h.connectVia(func() error {
		held = h.pool.Stat().AcquiredConns()
		return nil
	})
	if err := h.connSvc.Create(h.ctx, createRequest("binance", "main", 1)); err != nil {
		t.Fatal(err)
	}
	if held != 0 {
		t.Fatalf("%d database connections held during the broker test", held)
	}
}

func TestDBCreate_EmptyLabelIsStoredAsTheDefault(t *testing.T) {
	h := placesHarness(t)
	h.connectVia(nil)
	if err := h.connSvc.Create(h.ctx, createRequest("exness", "", 1)); err != nil {
		t.Fatal(err)
	}
	if conn := h.connection(t, "mt5", "mt5 account"); conn == nil {
		t.Fatal("not stored under the default label")
	}
}

func TestDBCreate_WithoutTheMigration(t *testing.T) {
	h := placesHarness(t)
	if _, err := h.pool.Exec(h.ctx, `DROP TABLE label_history_floors`); err != nil {
		t.Fatal(err)
	}
	h.connectVia(nil)
	h.storeDay(t, "binance", "main", startOfTodayUTC().AddDate(0, 0, -3))
	fired := make(chan struct{}, 1)
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) { fired <- struct{}{} })

	req := createRequest("binance", "main", 1)
	req.RebuildHistory = true
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fired:
	case <-time.After(5 * time.Second):
		t.Fatal("the rebuild asked for never ran")
	}
	if !req.RebuildHistory {
		t.Error("the rebuild was dropped without a floor to justify it")
	}
	if err := h.connSvc.Create(h.ctx, createRequest("okx", "main", 1)); !errors.Is(err, ErrPlanPlacesExceeded) {
		t.Fatalf("error %v, want places counted without the table", err)
	}
	day := startOfTodayUTC().AddDate(0, 0, -2)
	conn := h.connection(t, "binance", "main")
	if err := h.sync.syncFromHistoricalProvider(h.ctx, conn, fixedHistory{{Date: day, TotalEquity: 1000, RealizedBalance: 1000}}, time.Time{}, reconstructOpts{}); err != nil {
		t.Fatalf("import: %v", err)
	}
	if _, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "binance", "main", day); err != nil {
		t.Fatalf("day not imported: %v", err)
	}
}
