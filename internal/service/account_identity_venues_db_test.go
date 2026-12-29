package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/cache"
	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

type venueNet func(*http.Request) (int, string)

func (f venueNet) RoundTrip(r *http.Request) (*http.Response, error) {
	status, body := f(r)
	return &http.Response{
		StatusCode: status, Request: r, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(body)),
	}, nil
}

// onNet puts the real connectors in front of a scripted venue.
func onNet(t *testing.T, f venueNet) {
	t.Helper()
	old := http.DefaultTransport
	http.DefaultTransport = f
	t.Cleanup(func() { http.DefaultTransport = old })
}

func keyRequest(exchange, label, key, secret, passphrase string) *CreateConnectionRequest {
	req := createRequest(exchange, label, 5)
	req.APIKey, req.APISecret, req.Passphrase, req.RebuildHistory = key, secret, passphrase, true
	return req
}

func (h *dbHarness) equityToday(t *testing.T, exchange string) float64 {
	t.Helper()
	return h.snapshotToday(t, exchange, "main").TotalEquity
}

func bingxNet(liveFunded *bool) venueNet {
	return func(r *http.Request) (int, string) {
		vst := strings.Contains(r.URL.Host, "vst")
		switch p := r.URL.Path; {
		case strings.Contains(p, "/account/v1/uid"):
			return 200, `{"code":0,"data":{"uid":42000001}}`
		case strings.Contains(p, "allAccountBalance"):
			if *liveFunded {
				return 200, `{"code":0,"data":[{"accountType":"usdtMPerp","usdtBalance":"700"}]}`
			}
			return 200, `{"code":0,"data":[]}`
		case strings.Contains(p, "fund/v1/account/balance"):
			return 200, `{"code":0,"data":{"assets":[]}}`
		case strings.Contains(p, "user/income"):
			if vst {
				return 200, `{"code":0,"data":[{"incomeType":"REALIZED_PNL"}]}`
			}
			return 200, `{"code":0,"data":[]}`
		case strings.Contains(p, "swap/v2/user/balance"):
			if vst {
				return 200, `{"code":0,"data":{"balance":{"balance":"100000","equity":"100000","unrealizedProfit":"0","availableMargin":"100000"}}}`
			}
			return 200, `{"code":0,"data":{"balance":{"balance":"700","equity":"700","unrealizedProfit":"0","availableMargin":"700"}}}`
		case strings.Contains(p, "spot/v1/account/balance"):
			return 200, `{"code":0,"data":{"balances":[]}}`
		case strings.Contains(p, "allOrders"):
			return 200, `{"code":0,"data":{"orders":[]}}`
		}
		return 200, `{"code":0,"data":[]}`
	}
}

// One BingX key reads the demo account while the live one is empty, and the
// live one once it is funded: two accounts, one uid.
func TestDBKeyAccountVenue_BingXDemoThenLive(t *testing.T) {
	live := false
	onNet(t, bingxNet(&live))
	h := placesHarness(t)
	if err := h.connSvc.Create(h.ctx, keyRequest("bingx", "main", "k1", "s", "")); err != nil {
		t.Fatal(err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bingx", "main"); !res.Success || h.equityToday(t, "bingx") != 100000 {
		t.Fatalf("demo sync: %+v", res)
	}
	h.remove(t, "bingx", "main")
	if err := h.connSvc.Create(h.ctx, keyRequest("bingx", "main", "k2", "s", "")); err != nil {
		t.Fatalf("a new key of the demo account: %v", err)
	}
	h.remove(t, "bingx", "main")
	live = true
	if err := h.connSvc.Create(h.ctx, keyRequest("bingx", "main", "k3", "s", "")); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("the live account under the demo's label: %v", err)
	}
}

// A demo connection from before accounts were recorded, pinned by its sync.
func TestDBKeyAccountVenue_BingXStoredDemoKeepsItsLabel(t *testing.T) {
	live := false
	onNet(t, bingxNet(&live))
	h := placesHarness(t)
	h.seedConnection(t, "bingx", "main", "k1", "s")
	if err := h.conns.UpdateIsPaper(h.ctx, h.connection(t, "bingx", "main").ID, true); err != nil {
		t.Fatal(err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bingx", "main"); !res.Success {
		t.Fatalf("sync: %+v", res)
	}
	h.remove(t, "bingx", "main")
	if err := h.connSvc.Create(h.ctx, keyRequest("bingx", "main", "k1", "s", "")); err != nil {
		t.Fatalf("the same key: %v", err)
	}
}

// namingBridge is a bridge whose broker names its server.
func namingBridge(t *testing.T) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data any = []any{}
		switch {
		case r.URL.Path == "/api/v1/connect":
			data = map[string]any{"session_id": "s1"}
		case strings.HasSuffix(r.URL.Path, "/account-info"):
			data = map[string]any{"balance": 1000.0, "equity": 1000.0, "currency": "USD", "server": "Example-MT5Real8", "account_type": "real", "server_offset_seconds": 0}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
	}))
	t.Cleanup(srv.Close)
	t.Setenv("MT_BRIDGE_URL", srv.URL)
}

// The address of a server names no broker; the account frame does.
func TestDBKeyAccountVenue_MetaTraderByAddress(t *testing.T) {
	namingBridge(t)
	h := placesHarness(t)
	const login, address, name = "1000001", "mt5.example.test", "Example-MT5Real8"
	if err := h.connSvc.Create(h.ctx, keyRequest("mt5", "main", login, "pw1", address)); err != nil {
		t.Fatal(err)
	}
	if err := h.connSvc.Create(h.ctx, keyRequest("mt5", "copy", login, "pw1", name)); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("the same login by the server's name: %v", err)
	}
	for _, server := range []string{address, name} {
		h.remove(t, "mt5", "main")
		if err := h.connSvc.Create(h.ctx, keyRequest("mt5", "main", login, "pw-"+server, server)); err != nil {
			t.Fatalf("a new password through %s: %v", server, err)
		}
	}
	h.remove(t, "mt5", "main")
	if err := h.connSvc.Create(h.ctx, keyRequest("mt5", "main", "1000002", "pw", address)); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("another login: %v", err)
	}
}

// The venue decides which account comes first, and can change its mind.
func TestDBKeyAccountVenue_PickedAccountMoves(t *testing.T) {
	var moved bool
	order := func(a, b string) string {
		if moved {
			return b + "," + a
		}
		return a + "," + b
	}
	closed := func(first bool) string {
		if moved == first {
			return "true"
		}
		return "false"
	}
	for _, tc := range []struct {
		exchange string
		request  *CreateConnectionRequest
		venue    venueNet
	}{
		{"tradestation", keyRequest("tradestation", "main", "id", "s", "refresh"), func(r *http.Request) (int, string) {
			switch p := r.URL.Path; {
			case strings.Contains(p, "oauth/token"):
				return 200, `{"access_token":"synthetic","expires_in":1200}`
			case strings.HasSuffix(p, "/brokerage/accounts"):
				return 200, `{"Accounts":[` + order(`{"AccountID":"111"}`, `{"AccountID":"222"}`) + `]}`
			case strings.Contains(p, "/111/balances"):
				return 200, `{"Balances":[{"CashBalance":1000,"Equity":1000}]}`
			case strings.Contains(p, "/222/balances"):
				return 200, `{"Balances":[{"CashBalance":900,"Equity":900}]}`
			}
			return 200, `{"Orders":[]}`
		}},
		{"tastytrade", keyRequest("tastytrade", "main", "a.b.c", "s", ""), func(r *http.Request) (int, string) {
			switch p := r.URL.Path; {
			case strings.Contains(p, "oauth/token"):
				return 200, `{"access_token":"synthetic","expires_in":900}`
			case strings.HasSuffix(p, "/customers/me/accounts"):
				return 200, `{"data":{"items":[{"account":{"account-number":"5AA00001","is-closed":` + closed(true) + `}},{"account":{"account-number":"5BB00002","is-closed":` + closed(false) + `}}]}}`
			case strings.Contains(p, "5AA00001/balances"):
				return 200, `{"data":{"currency":"USD","net-liquidating-value":"1000","derivative-buying-power":"1000"}}`
			case strings.Contains(p, "5BB00002/balances"):
				return 200, `{"data":{"currency":"USD","net-liquidating-value":"900","derivative-buying-power":"900"}}`
			}
			return 200, `{"data":{"items":[]}}`
		}},
	} {
		t.Run(tc.exchange, func(t *testing.T) {
			moved = false
			onNet(t, tc.venue)
			h := placesHarness(t)
			if err := h.connSvc.Create(h.ctx, tc.request); err != nil {
				t.Fatal(err)
			}
			if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, tc.exchange, "main"); !res.Success || h.equityToday(t, tc.exchange) != 1000 {
				t.Fatalf("first day: %+v", res)
			}
			moved = true
			h.sync.connCache = cache.NewConnectorCache() // a restart
			t.Cleanup(h.sync.connCache.Stop)
			if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, tc.exchange, "main"); res.Success {
				t.Error("the next account's day was taken")
			}
			if got := h.equityToday(t, tc.exchange); got != 1000 {
				t.Errorf("equity %v, want the first account's", got)
			}
		})
	}
}

// pickedAccount is a venue that chooses which account its key reads.
type pickedAccount struct{ *keyAccount }

func (*pickedAccount) PicksAccount() bool { return true }

// Unnamed, the account a picker read may not be the label's.
func TestDBKeyAccount_PickedAccountUnnamed(t *testing.T) {
	h, conn := placesHarness(t), &pickedAccount{opens(accountA)}
	if _, err := h.connectKey("main", "key-1", conn); err != nil {
		t.Fatal(err)
	}
	h.cache.Put("bybit", dbUser, cache.HashCredentials("key-1", "synthetic-secret", ""), conn)
	conn.id = ""
	if res := h.syncKey(t, "main"); res.Success {
		t.Error("a day was written for an account nobody named")
	}
	conn.id = accountA
	if res := h.syncKey(t, "main"); !res.Success {
		t.Errorf("named again, still refused: %s", res.Error)
	}
}

type deletedWhileRead struct {
	*keyAccount
	onRead func()
}

func (d *deletedWhileRead) GetBalance(ctx context.Context) (*connector.Balance, error) {
	d.onRead()
	return d.keyAccount.GetBalance(ctx)
}

func TestDBKeyAccount_DeletedWhileReadLeavesNoTrace(t *testing.T) {
	for _, p := range syncPaths {
		t.Run(p.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
			h.plant(dbKey, dbSecret, &deletedWhileRead{opens(accountA), func() { h.remove(t, "bybit", "main") }})
			p.run(h, "bybit", "main")
			if n := h.statusCount(t); n != 0 {
				t.Errorf("%d status rows for a deleted connection", n)
			}
		})
	}
}

func TestDBKeyAccount_FailedRecordCostsNoDay(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	h.plant(dbKey, dbSecret, opens(accountA))
	if res := h.syncKey(t, "main"); !res.Success {
		t.Fatalf("%+v", res)
	}
	if _, err := h.pool.Exec(h.ctx, `DELETE FROM snapshot_data;
		CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'synthetic'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON label_broker_accounts FOR EACH ROW EXECUTE FUNCTION refuse()`); err != nil {
		t.Fatal(err)
	}
	if res := h.syncKey(t, "main"); !res.Success || !h.hasToday("main") {
		t.Fatalf("day lost: %+v", res)
	}
}

type meetsAnother struct {
	*keyAccount
	both *sync.WaitGroup
}

func (m *meetsAnother) AccountID(ctx context.Context) (string, error) {
	m.both.Done()
	m.both.Wait()
	return m.keyAccount.AccountID(ctx)
}

func TestDBKeyAccount_TwoConnectsAtOnce(t *testing.T) {
	h := placesHarness(t)
	var both sync.WaitGroup
	both.Add(2)
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) {
		return &meetsAnother{opens(accountA), &both}, nil
	}
	errs := make(chan error, 2)
	for _, label := range []string{"main", "copy"} {
		go func() { errs <- h.connSvc.Create(h.ctx, keyRequest("bybit", label, "key-"+label, "s", "")) }()
	}
	a, b := <-errs, <-errs
	if (a == nil) == (b == nil) || !errors.Is(errors.Join(a, b), ErrBrokerAccountMeasured) || h.rowCount(t) != 1 {
		t.Fatalf("errors %v and %v, %d connections: want one taken, one refused", a, b, h.rowCount(t))
	}
}

// While a connect waits for the user's lock, its label can take the history of
// another account: what it checked before waiting no longer holds.
func TestDBKeyAccount_LabelTakenWhileWaiting(t *testing.T) {
	for _, tc := range []struct {
		name  string
		names string // the account the venue names for the waiting key
		want  error
	}{
		{"another account", accountB, ErrLabelHoldsOtherAccount},
		{"an account nobody named", "", ErrAccountUnread},
		{"the same account", accountA, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := placesHarness(t)
			tx, err := h.pool.Begin(h.ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(h.ctx) }()
			if _, err := tx.Exec(h.ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "connection-places:"+dbUser); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := h.connectKey("main", "key-2", opens(tc.names))
				done <- err
			}()
			for waiting, tries := false, 0; !waiting; tries++ {
				if err := h.pool.QueryRow(h.ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid)
					WHERE l.locktype = 'advisory' AND NOT l.granted AND a.datname = current_database())`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if tries > 1000 {
					t.Fatal("the connect never reached the lock")
				}
				time.Sleep(5 * time.Millisecond)
			}
			earlier := &repository.ExchangeConnection{UserUID: dbUser, Exchange: "bybit", Label: "main", CreatedAt: time.Now()}
			if err := h.conns.RememberLabelAccounts(h.ctx, earlier, pinBrokerAccounts(dbUser, []string{accountA})); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(h.ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; !errors.Is(err, tc.want) {
				t.Errorf("error %v, want %v", err, tc.want)
			}
		})
	}
}

// Two connections from before accounts were recorded read the same one: the
// second goes on unpinned, and must stop once the venue moves it elsewhere.
func TestDBKeyAccount_UnpinnedCopyMoves(t *testing.T) {
	h := newDBHarness(t)
	copied := &pickedAccount{opens(accountA)}
	for label, conn := range map[string]connector.Connector{"main": opens(accountA), "copy": copied} {
		h.seedConnection(t, "bybit", label, "key-"+label, dbSecret)
		h.storeDay(t, "bybit", label, startOfTodayUTC())
		h.cache.Put("bybit", dbUser, cache.HashCredentials("key-"+label, dbSecret, ""), conn)
	}
	for _, label := range []string{"main", "copy"} {
		if res := h.syncKey(t, label); !res.Success {
			t.Fatalf("%s: %s", label, res.Error)
		}
	}
	copied.id = accountB
	if res := h.syncKey(t, "copy"); res.Success {
		t.Error("the copy took a day of the account the venue moved it to")
	}
}

func rebuilding(t *testing.T) (*dbHarness, *fakeRebuilder) {
	t.Helper()
	h, fake := placesHarness(t), &fakeRebuilder{}
	h.sync.SetRebuilderClient(rebuilderclient.New(fake.serve(t).URL, rebuilderToken, zap.NewNop()))
	return h, fake
}

// A new key of the same account may import a past, not rebuild measured days.
func TestDBKeyAccount_NewKeyKeepsMeasuredDays(t *testing.T) {
	for _, key := range []string{"key-1", "key-2"} {
		t.Run(key, func(t *testing.T) {
			h, fake := rebuilding(t)
			if _, err := h.connectKey("main", "key-1", opens(accountA)); err != nil {
				t.Fatal(err)
			}
			for i := 1; i <= 3; i++ {
				e := 1000 - float64(i)
				if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
					UserUID: dbUser, Exchange: "bybit", Label: "main", Timestamp: startOfTodayUTC().AddDate(0, 0, -i), TotalEquity: e, RealizedBalance: e,
				}); err != nil {
					t.Fatal(err)
				}
			}
			h.remove(t, "bybit", "main")
			if req, err := h.connectKey("main", key, opens(accountA)); err != nil || !req.RebuildHistory {
				t.Fatalf("error %v, rebuild %v", err, req.RebuildHistory)
			}
			h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "bybit", "main")
			if fake.calls.Load() == 0 {
				t.Fatal("the rebuild never ran")
			}
			var rebuilt int
			if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM snapshot_data WHERE from_external_rebuilder AND timestamp >= $1`, startOfTodayUTC().AddDate(0, 0, -3)).Scan(&rebuilt); err != nil {
				t.Fatal(err)
			}
			if rebuilt != 0 {
				t.Errorf("%d measured days replaced by rebuilt ones", rebuilt)
			}
		})
	}
}

func TestDBKeyAccount_NoImportForARefusedAccount(t *testing.T) {
	h, fake := rebuilding(t)
	if _, err := h.connectKey("main", "key-1", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.connectKey("copy", "key-2", opens("")); err != nil {
		t.Fatal(err)
	}
	h.cache.Put("bybit", dbUser, cache.HashCredentials("key-2", "synthetic-secret", ""), opens(accountA))
	if res := h.syncKey(t, "copy"); res.Success {
		t.Fatal("a second copy of the account synced")
	}
	h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "bybit", "copy")
	if days := h.daysUnder(t, "bybit", "copy"); len(days) != 0 || fake.calls.Load() != 0 {
		t.Errorf("%d days imported in %d calls", len(days), fake.calls.Load())
	}
}

func TestDBKeyAccount_UnpinsAPausedConnection(t *testing.T) {
	h := placesHarness(t)
	if _, err := h.connectKey("main", "key-1", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	h.pause(t, "bybit", "main")
	if err := h.connSvc.UnpinBrokerAccounts(h.ctx, dbUser, "bybit", "main"); err != nil {
		t.Fatal(err)
	}
	var pin *string
	if err := h.pool.QueryRow(h.ctx, `SELECT "brokerAccounts" FROM exchange_connections`).Scan(&pin); err != nil {
		t.Fatal(err)
	}
	if pin != nil {
		t.Error("a paused connection kept its pin")
	}
}

func TestDBKeyAccount_UnpinNeedsALabel(t *testing.T) {
	h := labelLeftBy(t, opens(accountA))
	if err := h.connSvc.UnpinBrokerAccounts(h.ctx, dbUser, "bybit", "mian"); !errors.Is(err, repository.ErrNotFound) {
		t.Errorf("a mistyped label: %v, want ErrNotFound", err)
	}
}

// midnight runs the recalibration of a connection made the day before.
func (h *dbHarness) midnight(t *testing.T, label string) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = $2, "rebuildRequestedAt" = $3 WHERE label = $1`, label, startOfTodayUTC().Add(-12*time.Hour), startOfTodayUTC().Add(-12*time.Hour)); err != nil {
		t.Fatal(err)
	}
	h.sync.RecalibrateRebuiltHistories(h.ctx)
}

func TestDBKeyAccount_MidnightKeepsMeasuredDays(t *testing.T) {
	h, fake := rebuilding(t)
	if _, err := h.connectKey("main", "key-1", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	for i := 2; i <= 3; i++ {
		e := 1000 - float64(i) // what the rebuilder answers for that day
		if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
			UserUID: dbUser, Exchange: "bybit", Label: "main", Timestamp: startOfTodayUTC().AddDate(0, 0, -i), TotalEquity: e, RealizedBalance: e,
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.remove(t, "bybit", "main")
	if _, err := h.connectKey("main", "key-2", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	h.cache.Put("bybit", dbUser, cache.HashCredentials("key-2", "synthetic-secret", ""), opens(accountA))
	if res := h.syncKey(t, "main"); !res.Success {
		t.Fatal(res.Error)
	}
	h.midnight(t, "main")
	if fake.calls.Load() == 0 {
		t.Fatal("the midnight pass never ran")
	}
	var kept int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) FROM snapshot_data WHERE timestamp < $1 AND NOT from_external_rebuilder`, startOfTodayUTC()).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 2 {
		t.Errorf("%d measured days of 2 left after midnight", kept)
	}
}

// A refused night leaves an old day as the latest: midnight must not take it
// for the account's own and import the past of the refused one.
func TestDBKeyAccount_MidnightImportsNothingAfterARefusal(t *testing.T) {
	h, fake := rebuilding(t)
	conn := &pickedAccount{opens(accountA)}
	if _, err := h.connectKey("main", "key-1", conn); err != nil {
		t.Fatal(err)
	}
	h.cache.Put("bybit", dbUser, cache.HashCredentials("key-1", "synthetic-secret", ""), conn)
	if res := h.syncKey(t, "main"); !res.Success {
		t.Fatal(res.Error)
	}
	if _, err := h.pool.Exec(h.ctx, `UPDATE snapshot_data SET timestamp = timestamp - interval '3 days'`); err != nil {
		t.Fatal(err)
	}
	conn.id = accountB
	if res := h.syncKey(t, "main"); res.Success {
		t.Fatal("the account the venue moved to was written")
	}
	h.midnight(t, "main")
	if days := h.daysUnder(t, "bybit", "main"); len(days) != 1 || fake.calls.Load() != 0 {
		t.Errorf("%d days stored after %d rebuilds, want the one measured", len(days), fake.calls.Load())
	}
}
