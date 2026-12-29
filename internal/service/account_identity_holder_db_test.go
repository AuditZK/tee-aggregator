package service

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/trackrecord/enclave/internal/repository"
)

const (
	holderA = "4920183"
	holderB = "7730264"
	// A key without a holder is one the venue names nobody for.
	unnamedKey = "sub-1-unnamed"
)

// bitstampKeys are the keys of the scripted venue: "main" and the "sub-n" are
// one holder's, "stranger" is another's.
var bitstampKeys = map[string]struct{ holder, equity string }{
	"main":      {holderA, "1000"},
	"sub-1":     {holderA, "2000"},
	"sub-1-new": {holderA, "2000"},
	"sub-2":     {holderA, "3000"},
	"stranger":  {holderB, "9000"},
	unnamedKey:  {"", "2000"},
}

func bitstampNet(t *testing.T) venueNet {
	return func(r *http.Request) (int, string) {
		if r.URL.Path == "/api/v2/ticker/" {
			return 200, `[{"pair":"BTC/USD","last":"50000"}]`
		}
		key, ok := bitstampKeys[strings.TrimPrefix(r.Header.Get("X-Auth"), "BITSTAMP ")]
		if !ok {
			t.Errorf("unknown key on %s", r.URL.Path)
			return 403, `{"status":"error","code":"API0001"}`
		}
		switch r.URL.Path {
		case "/api/v2/account_balances/":
			return 200, `[{"currency":"usd","total":"` + key.equity + `","available":"` + key.equity + `"}]`
		case "/api/v2/websockets_token/":
			if key.holder == "" {
				return 403, `{"status":"error","reason":"No permission found","code":"API0003"}`
			}
			return 200, `{"token":"synthetic-stream-token","valid_sec":60,"user_id":` + key.holder + `}`
		}
		return 200, `[]`
	}
}

func bitstampHarness(t *testing.T) *dbHarness {
	t.Helper()
	onNet(t, bitstampNet(t))
	return placesHarness(t)
}

func (h *dbHarness) connectBitstamp(label, key string) (*CreateConnectionRequest, error) {
	req := keyRequest("bitstamp", label, key, "s", "")
	return req, h.connSvc.Create(h.ctx, req)
}

func (h *dbHarness) syncBitstamp(t *testing.T, label string, equity float64) {
	t.Helper()
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bitstamp", label); !res.Success {
		t.Fatalf("sync %s: %+v", label, res)
	}
	if got := h.snapshotToday(t, "bitstamp", label).TotalEquity; got != equity {
		t.Fatalf("%s measured %v, want %v", label, got, equity)
	}
}

func (h *dbHarness) watchedDay(t *testing.T, label string) time.Time {
	t.Helper()
	days, err := h.connSvc.ConnectionDays(h.ctx, dbUser)
	if err != nil {
		t.Fatal(err)
	}
	return days[snapshotConnectionKey("bitstamp", label)]
}

func TestDBHolderVenue_AnotherHolderIsRefused(t *testing.T) {
	h := bitstampHarness(t)
	if _, err := h.connectBitstamp("main", "sub-1"); err != nil {
		t.Fatal(err)
	}
	h.syncBitstamp(t, "main", 2000)
	h.remove(t, "bitstamp", "main")
	if _, err := h.connectBitstamp("main", "stranger"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("a stranger's key: %v, want ErrLabelHoldsOtherAccount", err)
	}
	if _, err := h.conns.GetByUserExchangeLabel(h.ctx, dbUser, "bitstamp", "main"); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("the refused connection was stored: %v", err)
	}
	if _, err := h.connectBitstamp("stranger", "stranger"); err != nil {
		t.Fatalf("under its own label: %v", err)
	}
}

// Two sub-accounts give the same id and are two accounts all the same.
func TestDBHolderVenue_SubAccountsSideBySide(t *testing.T) {
	h := bitstampHarness(t)
	for label, key := range map[string]string{"main": "main", "first": "sub-1", "second": "sub-2"} {
		if _, err := h.connectBitstamp(label, key); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	h.syncBitstamp(t, "main", 1000)
	h.syncBitstamp(t, "first", 2000)
	h.syncBitstamp(t, "second", 3000)

	h.pause(t, "bitstamp", "first")
	h.remove(t, "bitstamp", "second")
	if _, err := h.connectBitstamp("second", "sub-2"); err != nil {
		t.Fatalf("with a sub-account paused: %v", err)
	}
}

// Connections from before accounts were recorded are pinned by their sync.
func TestDBHolderVenue_OldSubAccountsArePinnedByTheirSync(t *testing.T) {
	h := bitstampHarness(t)
	h.seedConnection(t, "bitstamp", "first", "sub-1", "s")
	h.seedConnection(t, "bitstamp", "second", "sub-2", "s")
	h.syncBitstamp(t, "first", 2000)
	h.syncBitstamp(t, "second", 3000)
	for _, label := range []string{"first", "second"} {
		pin, err := h.conns.BrokerAccounts(h.ctx, h.connection(t, "bitstamp", label).ID)
		if err != nil || !repository.IsHolderPin(pin) || strings.Contains(pin, holderA) {
			t.Errorf("%s pinned to %q (%v), want the holder's fingerprint", label, pin, err)
		}
		h.remove(t, "bitstamp", label)
		if _, err := h.connectBitstamp(label, "stranger"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
			t.Errorf("%s took a stranger's key: %v", label, err)
		}
	}
}

// An unpinned connection under a label another holder's days were measured for.
func TestDBHolderVenue_FirstReadOfAnotherHolder(t *testing.T) {
	h := bitstampHarness(t)
	h.seedConnection(t, "bitstamp", "main", "sub-1", "s")
	theirs := repository.HolderPin(pinBrokerAccounts(dbUser, []string{holderB}))
	if err := h.conns.RememberLabelAccounts(h.ctx, &repository.ExchangeConnection{UserUID: dbUser, Exchange: "bitstamp", Label: "main", CreatedAt: time.Now()}, theirs); err != nil {
		t.Fatal(err)
	}
	if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bitstamp", "main"); res.Success {
		t.Fatal("a day of one holder was written under the label of another")
	}
	if _, err := h.snaps.GetByUserExchangeLabelAndDate(h.ctx, dbUser, "bitstamp", "main", startOfTodayUTC()); err == nil {
		t.Fatal("the refused day was stored")
	}
}

// The same holder is not the same account: another key brings no past with it
// and does not go on with the period the label was watched for.
func TestDBHolderVenue_SameHolderProvesNoAccount(t *testing.T) {
	today := startOfTodayUTC()
	for name, tc := range map[string]struct {
		key  string
		same bool
	}{
		"the same key":               {"sub-1", true},
		"a new key, nobody can tell": {"sub-1-new", false},
		"another sub-account":        {"sub-2", false},
	} {
		t.Run(name, func(t *testing.T) {
			h := bitstampHarness(t)
			if _, err := h.connectBitstamp("main", "sub-1"); err != nil {
				t.Fatal(err)
			}
			h.storeDay(t, "bitstamp", "main", today.AddDate(0, 0, -1))
			if _, err := h.pool.Exec(h.ctx, `UPDATE label_broker_accounts SET watched_since = $1, last_read_at = $2`, today.AddDate(0, 0, -40), today.AddDate(0, 0, -1)); err != nil {
				t.Fatal(err)
			}
			h.remove(t, "bitstamp", "main")
			req, err := h.connectBitstamp("main", tc.key)
			if err != nil {
				t.Fatal(err)
			}
			if cut := h.floorOf(t, "bitstamp", "main").Equal(today); cut == tc.same || req.RebuildHistory != tc.same {
				t.Errorf("past days cut %v, rebuild kept %v; proven the same: %v", cut, req.RebuildHistory, tc.same)
			}
			h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bitstamp", "main")
			if got := h.watchedDay(t, "main"); !got.Equal(today) {
				t.Errorf("watched since %v, want the day this connection was made", got)
			}
		})
	}
}

func TestDBHolderVenue_UnnamedHolder(t *testing.T) {
	h := bitstampHarness(t)
	if _, err := h.connectBitstamp("fresh", unnamedKey); err != nil {
		t.Fatalf("a label without a history: %v", err)
	}
	h.syncBitstamp(t, "fresh", 2000)
	h.remove(t, "bitstamp", "fresh")

	if _, err := h.connectBitstamp("main", "sub-1"); err != nil {
		t.Fatal(err)
	}
	h.remove(t, "bitstamp", "main")
	if _, err := h.connectBitstamp("main", unnamedKey); !errors.Is(err, ErrAccountUnread) {
		t.Fatalf("a key nobody could check, on a label whose holder is known: %v, want ErrAccountUnread", err)
	}
}

func TestDBHolderVenue_NothingOfTheAnswerIsLogged(t *testing.T) {
	h := bitstampHarness(t)
	core, logs := observer.New(zapcore.DebugLevel)
	h.sync.logger, h.connSvc.logger = zap.New(core), zap.New(core)
	if _, err := h.connectBitstamp("main", "sub-1"); err != nil {
		t.Fatal(err)
	}
	h.syncBitstamp(t, "main", 2000)
	h.remove(t, "bitstamp", "main")
	_, _ = h.connectBitstamp("main", "stranger")
	for _, e := range logs.All() {
		line := e.Message + fmt.Sprint(e.ContextMap())
		for _, secret := range []string{holderA, holderB, "synthetic-stream-token"} {
			if strings.Contains(line, secret) {
				t.Errorf("%q logs what the venue answered", e.Message)
			}
		}
	}
}
