package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

// keyAccount is a venue whose key opens one account and says which.
type keyAccount struct {
	scriptedConnector
	id      string
	idErr   error
	testErr error
	asked   int
}

func (k *keyAccount) TestConnection(context.Context) error { return k.testErr }

func (k *keyAccount) AccountID(context.Context) (string, error) {
	k.asked++
	return k.id, k.idErr
}

const (
	accountA = "synthetic-account-a"
	accountB = "synthetic-account-b"
)

func opens(id string) *keyAccount {
	return &keyAccount{id: id, scriptedConnector: scriptedConnector{exchange: "bybit", balances: []connector.Balance{{Equity: 5000, Available: 5000}}}}
}

func (h *dbHarness) connectKey(label, apiKey string, conn connector.Connector) (*CreateConnectionRequest, error) {
	h.connSvc.connectorFor = func(*connector.Credentials) (connector.Connector, error) { return conn, nil }
	req := createRequest("bybit", label, 5)
	req.APIKey, req.RebuildHistory = apiKey, true
	return req, h.connSvc.Create(h.ctx, req)
}

func (h *dbHarness) keyPin(t *testing.T, label string) string {
	t.Helper()
	conn, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "bybit", label)
	if err != nil {
		t.Fatalf("look up %s: %v", label, err)
	}
	pinned, err := h.conns.BrokerAccounts(h.ctx, conn.ID)
	if err != nil {
		t.Fatal(err)
	}
	return pinned
}

// labelLeftBy connects a key under "main", stores a past day and deletes the
// connection: what a holder leaves behind before connecting again.
func labelLeftBy(t *testing.T, conn *keyAccount) *dbHarness {
	t.Helper()
	h := placesHarness(t)
	if _, err := h.connectKey("main", "key-1", conn); err != nil {
		t.Fatal(err)
	}
	h.storeDay(t, "bybit", "main", startOfTodayUTC().AddDate(0, 0, -5))
	h.remove(t, "bybit", "main")
	return h
}

func TestDBKeyAccount_ReconnectingALabel(t *testing.T) {
	outage := errors.New("synthetic outage")
	today := startOfTodayUTC()
	for _, tc := range []struct {
		name   string
		before *keyAccount
		key    string
		after  *keyAccount
		want   error
		floor  time.Time
		pinned bool
	}{
		{"a new key of the same account", opens(accountA), "key-2", opens(accountA), nil, time.Time{}, true},
		{"a key of another account", opens(accountA), "key-2", opens(accountB), ErrLabelHoldsOtherAccount, time.Time{}, false},
		{"the same key", opens(accountA), "key-1", opens(accountA), nil, time.Time{}, true},
		{"the same key, venue silent", opens(accountA), "key-1", &keyAccount{idErr: outage}, nil, time.Time{}, true},
		{"a new key, venue silent", opens(accountA), "key-2", &keyAccount{idErr: outage}, ErrAccountUnread, time.Time{}, false},
		{"a new key, account not named", opens(accountA), "key-2", opens(""), ErrAccountUnread, time.Time{}, false},
		{"venue down, account named by the credentials", opens(accountA), "key-2", &keyAccount{id: accountA, testErr: connector.ErrTransient}, nil, time.Time{}, true},
		{"venue down, credentials of another account", opens(accountA), "key-2", &keyAccount{id: accountB, testErr: connector.ErrTransient}, ErrLabelHoldsOtherAccount, time.Time{}, false},
		{"venue down, account unknown", opens(accountA), "key-2", &keyAccount{idErr: outage, testErr: connector.ErrTransient}, ErrAccountUnread, time.Time{}, false},
		// Nothing was recorded for the label: it stays open, without an import.
		{"account never recorded, now named", opens(""), "key-2", opens(accountB), nil, today, true},
		{"account never recorded, still not named", opens(""), "key-2", opens(""), nil, today, false},
		{"account never recorded, same key", opens(""), "key-1", opens(""), nil, time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := labelLeftBy(t, tc.before)
			req, err := h.connectKey("main", tc.key, tc.after)
			if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
			if days := h.daysUnder(t, "bybit", "main"); len(days) != 1 {
				t.Fatalf("%d stored days, want the one left behind", len(days))
			}
			if tc.want != nil {
				if n := h.rowCount(t); n != 0 {
					t.Fatalf("%d connections stored after a refusal", n)
				}
				return
			}
			if got := h.floorOf(t, "bybit", "main"); !got.Equal(tc.floor) || req.RebuildHistory != tc.floor.IsZero() {
				t.Errorf("floor %v, rebuild %v, want floor %v", got, req.RebuildHistory, tc.floor)
			}
			if got := h.keyPin(t, "main"); (got != "") != tc.pinned {
				t.Errorf("pin %q, want pinned=%v", got, tc.pinned)
			}
		})
	}
}

// A refusal must leave the way back open: the right key is taken next.
func TestDBKeyAccount_RefusalThenTheRightKey(t *testing.T) {
	h := labelLeftBy(t, opens(accountA))
	if _, err := h.connectKey("main", "key-2", opens(accountB)); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("error %v", err)
	}
	if _, err := h.connectKey("second", "key-2", opens(accountB)); err != nil {
		t.Fatalf("the other account under its own name: %v", err)
	}
	if _, err := h.connectKey("main", "key-3", opens(accountA)); err != nil {
		t.Fatalf("the label's account: %v", err)
	}
	if h.keyPin(t, "main") == h.keyPin(t, "second") {
		t.Error("two accounts share a pin")
	}
}

func TestDBKeyAccount_OneAccountUnderTwoLabels(t *testing.T) {
	h := placesHarness(t)
	if _, err := h.connectKey("main", "key-1", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.connectKey("copy", "key-2", opens(accountA)); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("error %v, want ErrBrokerAccountMeasured", err)
	}
	if _, err := h.connectKey("sub", "key-3", opens(accountB)); err != nil {
		t.Fatalf("another account of the user: %v", err)
	}
	h.pause(t, "bybit", "main")
	if _, err := h.connectKey("copy", "key-2", opens(accountA)); !errors.Is(err, ErrBrokerAccountMeasured) {
		t.Fatalf("first connection paused: error %v, want ErrBrokerAccountMeasured", err)
	}
	h.remove(t, "bybit", "main")
	if _, err := h.connectKey("copy", "key-2", opens(accountA)); err != nil {
		t.Fatalf("once the first connection is gone: %v", err)
	}
}

// Support's way out of a wrong refusal, when the connection is already deleted.
func TestDBKeyAccount_UnpinFreesADeletedLabel(t *testing.T) {
	h := labelLeftBy(t, opens(accountA))
	if err := h.connSvc.UnpinBrokerAccounts(h.ctx, dbUser, "bybit", "main"); err != nil {
		t.Fatal(err)
	}
	req, err := h.connectKey("main", "key-2", opens(accountB))
	if err != nil {
		t.Fatal(err)
	}
	if got := h.floorOf(t, "bybit", "main"); !got.Equal(startOfTodayUTC()) || req.RebuildHistory {
		t.Errorf("floor %v, rebuild %v: the account is still not proven the same", got, req.RebuildHistory)
	}
}

func TestDBKeyAccount_TwoUsersOfOneAccount(t *testing.T) {
	if pinBrokerAccounts("user-one", []string{accountA}) == pinBrokerAccounts("user-two", []string{accountA}) {
		t.Error("the fingerprint tells that two users share an account")
	}
}

func (h *dbHarness) syncKey(t *testing.T, label string) *SyncResult {
	t.Helper()
	return h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", label)
}

func (h *dbHarness) hasToday(label string) bool {
	_, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "bybit", label, startOfTodayUTC())
	return err == nil
}

func TestDBKeyAccount_SyncPinsOnceAndAsksOnce(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	h.storeDay(t, "bybit", "main", startOfTodayUTC().AddDate(0, 0, -1))
	conn := opens(accountA)
	h.plant(dbKey, dbSecret, conn)
	for range 3 {
		if res := h.syncKey(t, "main"); !res.Success {
			t.Fatalf("sync: %+v", res)
		}
	}
	if conn.asked != 1 {
		t.Errorf("asked %d times, want once for the life of the key", conn.asked)
	}
	if got, want := h.keyPin(t, "main"), pinBrokerAccounts(dbUser, []string{accountA}); got != want {
		t.Errorf("pin %q, want %q", got, want)
	}
	h.remove(t, "bybit", "main")
	if _, err := h.connectKey("main", "key-2", opens(accountB)); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Errorf("a label pinned by its sync took another account: %v", err)
	}
}

func TestDBKeyAccount_SyncGoesOnWhenTheVenueIsSilent(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	conn := opens("")
	conn.idErr = errors.New("synthetic outage")
	h.plant(dbKey, dbSecret, conn)
	if res := h.syncKey(t, "main"); !res.Success || !h.hasToday("main") {
		t.Fatalf("the day was lost: %+v", res)
	}
	conn.id, conn.idErr = accountA, nil
	if res := h.syncKey(t, "main"); !res.Success || h.keyPin(t, "main") == "" {
		t.Fatalf("not pinned once the venue answers: %+v", res)
	}
}

func TestDBKeyAccount_DeadKeyIsNotAskedForItsAccount(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	conn := opens(accountA)
	conn.balanceErr = errors.New("HTTP 401: ")
	h.plant(dbKey, dbSecret, conn)
	if res := h.syncKey(t, "main"); res.Success || conn.asked != 0 {
		t.Fatalf("asked %d times, result %+v", conn.asked, res)
	}
}

// Two connections of one account from before accounts were recorded: both
// keep their days, and the second stays unpinned.
func TestDBKeyAccount_OldDuplicatesKeepSyncing(t *testing.T) {
	h := newDBHarness(t)
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	h.seedConnection(t, "bybit", "copy", "other-key", dbSecret)
	h.storeDay(t, "bybit", "main", startOfTodayUTC())
	h.storeDay(t, "bybit", "copy", startOfTodayUTC())
	h.plant(dbKey, dbSecret, opens(accountA))
	h.plant("other-key", dbSecret, opens(accountA))
	for range 2 {
		for _, label := range []string{"main", "copy"} {
			if res := h.syncKey(t, label); !res.Success {
				t.Fatalf("%s: %+v", label, res)
			}
		}
	}
	if h.keyPin(t, "main") == "" || h.keyPin(t, "copy") != "" {
		t.Errorf("pins %q and %q, want the first alone", h.keyPin(t, "main"), h.keyPin(t, "copy"))
	}
}

// A connection stored while its account could not be checked writes nothing
// under a label that holds another one.
func TestDBKeyAccount_UncheckedConnectionWritesNothing(t *testing.T) {
	outage := errors.New("synthetic outage")
	for _, tc := range []struct {
		name  string
		conn  *keyAccount
		wrote bool
	}{
		{"another account", opens(accountB), false},
		{"account not said", func() *keyAccount { k := opens(""); k.idErr = outage; return k }(), false},
		{"the label's account", opens(accountA), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := labelLeftBy(t, opens(accountA))
			h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
			h.plant(dbKey, dbSecret, tc.conn)
			res := h.syncKey(t, "main")
			if res.Success != tc.wrote || h.hasToday("main") != tc.wrote {
				t.Fatalf("result %+v, row written %v, want %v", res, h.hasToday("main"), tc.wrote)
			}
			if days := h.daysUnder(t, "bybit", "main"); !days[startOfTodayUTC().AddDate(0, 0, -5)] {
				t.Error("the history left behind is gone")
			}
		})
	}
}

func TestDBKeyAccount_TheIDStaysInMemory(t *testing.T) {
	h := newDBHarness(t)
	logs := h.observe()
	h.connSvc.logger = h.sync.logger
	h.seedConnection(t, "bybit", "main", dbKey, dbSecret)
	conn := opens(accountA)
	h.plant(dbKey, dbSecret, conn)
	if res := h.syncKey(t, "main"); !res.Success {
		t.Fatalf("sync: %+v", res)
	}
	conn = opens("")
	conn.idErr = errors.New("refused for " + accountB)
	if _, err := h.connectKey("second", "key-2", conn); err != nil {
		t.Fatal(err)
	}
	if logs.FilterMessage("venue did not state the account a key opens").Len() != 1 {
		t.Error("a silent venue left no trace")
	}
	for _, e := range logs.All() {
		for key, value := range e.ContextMap() {
			if s, ok := value.(string); ok && strings.Contains(s, "synthetic-account") {
				t.Errorf("log %q carries an account id in %s", e.Message, key)
			}
		}
	}
	var stored string
	if err := h.pool.QueryRow(h.ctx, `SELECT string_agg(accounts, ',') FROM label_broker_accounts`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored == "" || strings.Contains(stored, "synthetic") {
		t.Errorf("label record %q, want a fingerprint", stored)
	}
}

// Same account within the grace: the watched period goes on, as for IBKR.
func TestDBKeyAccount_NewKeyKeepsTheWatchedPeriod(t *testing.T) {
	h := labelLeftBy(t, opens(accountA))
	since := startOfTodayUTC().AddDate(0, 0, -40)
	if _, err := h.pool.Exec(h.ctx, `UPDATE label_broker_accounts SET watched_since = $1, last_read_at = $2`, since, startOfTodayUTC().AddDate(0, 0, -3)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.connectKey("main", "key-2", opens(accountA)); err != nil {
		t.Fatal(err)
	}
	var got time.Time
	if err := h.pool.QueryRow(h.ctx, `SELECT watched_since FROM label_broker_accounts WHERE label = 'main'`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !got.UTC().Equal(since) {
		t.Errorf("watched since %v, want %v", got, since)
	}
}
