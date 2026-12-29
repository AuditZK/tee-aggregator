package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
	"go.uber.org/zap"
)

// bybitNet serves two accounts on two hosts. A host knows only the keys made
// on it and refuses any other the way the venue does: a bare 401 on the
// account endpoints, retCode 10003 on the key's own.
func bybitNet(r *http.Request) (int, string) {
	demo := r.URL.Host == "api-demo.bybit.com"
	known := strings.HasPrefix(r.Header.Get("X-BAPI-API-KEY"), "demo") == demo
	equity, uid := "700", "42000001"
	if demo {
		equity, uid = "50000", "42000002"
	}
	switch r.URL.Path {
	case "/v5/user/query-api":
		if !known {
			return 200, `{"retCode":10003,"retMsg":"API key is invalid."}`
		}
		return 200, `{"retCode":0,"result":{"userID":` + uid + `}}`
	case "/v5/account/wallet-balance":
		if !known {
			return 401, ""
		}
		return 200, `{"retCode":0,"result":{"list":[{"totalEquity":"` + equity + `","totalWalletBalance":"` + equity + `","totalPerpUPL":"0","totalAvailableBalance":"` + equity + `"}]}}`
	}
	if !known {
		return 401, ""
	}
	return 200, `{"retCode":0,"result":{"nextPageCursor":"","list":[]}}`
}

// countingRebuilder starts a rebuilder and returns its client. Call it before
// onNet: the client takes the default transport as it finds it.
func countingRebuilder(t *testing.T) (*rebuilderclient.Client, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`{"count":0,"snapshots":[]}`))
	}))
	t.Cleanup(srv.Close)
	return rebuilderclient.New(srv.URL, "internal-token-0123456789", zap.NewNop()), &hits
}

func (h *dbHarness) rebuildConsented(t *testing.T) (consented bool) {
	t.Helper()
	if err := h.pool.QueryRow(h.ctx, `SELECT "rebuildRequestedAt" IS NOT NULL FROM exchange_connections`).Scan(&consented); err != nil {
		t.Fatal(err)
	}
	return consented
}

func TestDBBybitDemo_ConnectsSyncsAndNeverRebuilds(t *testing.T) {
	onNet(t, bybitNet)
	h := placesHarness(t)
	rebuilds := make(chan struct{}, 1)
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) { rebuilds <- struct{}{} })
	synced := make(chan bool, 1)
	h.connSvc.SetPostCreateSyncHook(func(_ context.Context, _, _, _ string, rebuildFollows bool) { synced <- rebuildFollows })

	req := keyRequest("bybit", "main", "demo-key", "s", "")
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	if req.RebuildHistory || h.rebuildConsented(t) || <-synced {
		t.Fatal("a rebuild was announced for a demo account")
	}
	if conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "bybit", "main"); err != nil || !conn.IsPaper {
		t.Fatalf("connection not stored as paper: %v", err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); !res.Success || h.equityToday(t, "bybit") != 50000 {
		t.Fatalf("demo sync: %+v", res)
	}
	select {
	case <-rebuilds:
		t.Fatal("the rebuild hook ran")
	default:
	}

	h.remove(t, "bybit", "main")
	if err := h.connSvc.Create(h.ctx, keyRequest("bybit", "main", "live-key", "s", "")); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("the live account under the demo's label: %v", err)
	}
}

// The paper flag is detected but its write fails: the key stays a demo key.
func TestDBBybitDemo_UnstoredFlagStillStopsTheRebuild(t *testing.T) {
	onNet(t, bybitNet)
	h := placesHarness(t)
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) {})
	if _, err := h.pool.Exec(h.ctx, `
		CREATE FUNCTION refuse_paper() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
		CREATE TRIGGER refuse_paper BEFORE UPDATE OF "isPaper" ON exchange_connections
			FOR EACH ROW WHEN (NEW."isPaper") EXECUTE FUNCTION refuse_paper();`); err != nil {
		t.Fatal(err)
	}
	req := keyRequest("bybit", "main", "demo-key", "s", "")
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	if conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "bybit", "main"); err != nil || conn.IsPaper {
		t.Fatalf("the flag was stored, the case is not covered (error: %v)", err)
	}
	if req.RebuildHistory || h.rebuildConsented(t) {
		t.Fatal("a rebuild was announced for a demo account")
	}
}

func TestDBBybitLive_StaysLiveAndRebuilds(t *testing.T) {
	onNet(t, bybitNet)
	h := placesHarness(t)
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) {})
	req := keyRequest("bybit", "main", "live-key", "s", "")
	if err := h.connSvc.Create(h.ctx, req); err != nil {
		t.Fatal(err)
	}
	if !req.RebuildHistory || !h.rebuildConsented(t) {
		t.Fatal("the live account lost its history import")
	}
	if conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "bybit", "main"); err != nil || conn.IsPaper {
		t.Fatalf("live connection stored as paper (error: %v)", err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); !res.Success || h.equityToday(t, "bybit") != 700 {
		t.Fatalf("live sync: %+v", res)
	}
}

// A demo key whose paper flag was never written fails its syncs until the
// metadata refresh reads it; only then does the connection read the demo host.
func TestDBBybitDemo_RefreshRepairsALostFlag(t *testing.T) {
	onNet(t, bybitNet)
	h := placesHarness(t)
	h.seedConnection(t, "bybit", "main", "demo-key", "s")
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); res.Success {
		t.Fatal("a connection stored as live read the demo account")
	}
	got, err := h.sync.RefreshExchangeMetadata(h.ctx, dbUser, "bybit", "main")
	if err != nil || len(got) != 1 || !got[0].PaperProbed || !got[0].IsPaper {
		t.Fatalf("refresh = %+v, %v", got, err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); !res.Success || h.equityToday(t, "bybit") != 50000 {
		t.Fatalf("sync after the refresh: %+v", res)
	}
}

// Consent recorded before the flag: neither the midnight pass nor an operator
// sends a demo key to the rebuilder.
func TestDBBybitDemo_NoRebuildPathSendsTheKey(t *testing.T) {
	rebuilder, hits := countingRebuilder(t)
	onNet(t, bybitNet)
	h := placesHarness(t)
	h.sync.rebuilder = rebuilder
	h.seedConnection(t, "bybit", "main", "demo-key", "s")
	if err := h.conns.UpdateIsPaper(h.ctx, h.connection(t, "bybit", "main").ID, true); err != nil {
		t.Fatal(err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); !res.Success {
		t.Fatalf("sync: %+v", res)
	}

	h.midnight(t, "main")
	h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "bybit", "main")
	if _, err := h.sync.rebuildForFreeMargin(h.ctx, h.connection(t, "bybit", "main")); err == nil {
		t.Error("the free margin rewrite accepted a demo account")
	}
	if n := hits.Load(); n != 0 {
		t.Fatalf("the rebuilder received %d requests for a demo account", n)
	}
	var finalized bool
	if err := h.pool.QueryRow(h.ctx, `SELECT "rebuildFinalizedAt" IS NOT NULL FROM exchange_connections`).Scan(&finalized); err != nil || !finalized {
		t.Fatalf("the midnight pass would come back every night (error: %v)", err)
	}
}

func TestReconstructHistory_DemoAccounts(t *testing.T) {
	for _, tc := range []struct {
		exchange string
		demo     bool
		want     int32
	}{
		{"bybit", true, 0},
		{"Bybit", true, 0},
		{"bybit", false, 1},
		{"alpaca", true, 1},
	} {
		rebuilder, hits := countingRebuilder(t)
		svc := &SyncService{logger: zap.NewNop(), rebuilder: rebuilder}
		var conn connector.Connector = &fakeHistConnector{exchange: tc.exchange}
		svc.reconstructHistory(context.Background(), &repository.ExchangeConnection{UserUID: "u1", Exchange: tc.exchange, Label: "main"},
			conn, &Credentials{APIKey: "k", APISecret: "s", Demo: tc.demo}, reconstructOpts{})
		if got := hits.Load(); got != tc.want {
			t.Errorf("%s demo=%v: %d requests to the rebuilder, want %d", tc.exchange, tc.demo, got, tc.want)
		}
	}
}
