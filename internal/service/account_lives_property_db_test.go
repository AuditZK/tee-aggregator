package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"pgregory.net/rapid"

	"github.com/trackrecord/enclave/internal/cache"
	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/rebuilderclient"
	"github.com/trackrecord/enclave/internal/repository"
)

// lifeAccounts are the accounts one simulated holder owns. Equity tells which
// one wrote a stored row; they stay close, or the collapse guard of the
// balance read would wait between two reads at every switch.
const lifeAccounts = 3

const lifeSecret = "synthetic-secret"

type lifeKey struct {
	account int
	revoked bool
}

// life is one holder on one venue: what really happened, kept apart from what
// the enclave stored.
type life struct {
	h    *dbHarness
	uid  string
	keys map[string]*lifeKey

	// silent: the venue reads balances and does not name the account.
	// down: it answers nothing. offline: the credentials name the account.
	silent, down, offline bool
	// picks: the venue chooses which account a key reads, and may change it.
	picks bool
	// holders: the venue names who holds an account, not the account. The
	// first two are then one holder's, the last a stranger's.
	holders bool
	// deaf: the enclave cannot write what it remembers of labels.
	deaf bool

	conns   map[string]*lifeConn
	lastKey map[string]string
	minted  int
	seen    map[string]int // how often each situation came up
}

type lifeConn struct {
	key    string
	paused bool
	wrote  bool // wrote a row since it was created
	days   int  // since it was created
}

// lifeDay is a stored day: the account behind it, and whether the live sync
// measured it or a rebuild imported it.
type lifeDay struct {
	account  int
	measured bool
}

var errLifeRevoked = errors.New("synthetic: invalid credentials")

type lifeVenue struct {
	scriptedConnector
	life *life
	key  *lifeKey
}

func (v *lifeVenue) reach() error {
	switch {
	case v.life.down:
		return fmt.Errorf("%w: synthetic outage", connector.ErrTransient)
	case v.key.revoked:
		return errLifeRevoked
	}
	return nil
}

func (v *lifeVenue) TestConnection(context.Context) error { return v.reach() }

func (v *lifeVenue) GetBalance(context.Context) (*connector.Balance, error) {
	if err := v.reach(); err != nil {
		return nil, err
	}
	e := lifeEquity(v.key.account)
	return &connector.Balance{Equity: e, Available: e}, nil
}

func (v *lifeVenue) AccountID(context.Context) (string, error) {
	id := lifeAccountID(v.life.told(v.key.account))
	if v.life.offline {
		return id, nil
	}
	if err := v.reach(); err != nil {
		return "", fmt.Errorf("%w for %s", err, id)
	}
	if v.life.silent {
		return "", nil
	}
	return id, nil
}

func (v *lifeVenue) PicksAccount() bool    { return v.life.picks }
func (v *lifeVenue) NamesHolderOnly() bool { return v.life.holders }

// told is the account the venue makes of one: the first of its holder when it
// names nothing closer.
func (l *life) told(account int) int {
	if l.holders && account < lifeAccounts {
		return 1
	}
	return account
}

func lifeEquity(account int) float64   { return 1000 + float64(account) }
func lifeAccountID(account int) string { return fmt.Sprintf("synthetic-account-%d", account) }

func (l *life) named(key string) bool {
	return l.offline || (!l.silent && !l.down && !l.keys[key].revoked)
}

func (l *life) pinOf(account int) string {
	pin := pinBrokerAccounts(l.uid, []string{lifeAccountID(l.told(account))})
	if l.holders {
		return repository.HolderPin(pin)
	}
	return pin
}

// sharing are the connections among pins that measure what account is told as.
func (l *life) sharing(pins map[string]int, label string, account int) []string {
	var out []string
	for other, a := range pins {
		if other != label && a == l.told(account) && !l.holders {
			out = append(out, other)
		}
	}
	return out
}

// record is the account the enclave recorded for a label, as told, 0 without one.
func (l *life) record(t *rapid.T, label string) int {
	stored, err := l.h.conns.LabelAccounts(l.h.ctx, l.uid, "bybit", label)
	if err != nil {
		t.Fatalf("read label record: %v", err)
	}
	return l.accountOf(t, stored)
}

func (l *life) accountOf(t *rapid.T, pin string) int {
	if pin == "" {
		return 0
	}
	for a := 1; a <= lifeAccounts; a++ {
		if l.pinOf(a) == pin {
			return a
		}
	}
	t.Fatalf("stored pin %q is no account's fingerprint", pin)
	return 0
}

// pins maps every connection of the holder to the account it is pinned to.
func (l *life) pins(t *rapid.T) map[string]int {
	rows, err := l.h.pool.Query(l.h.ctx, `SELECT label, coalesce("brokerAccounts", '') FROM exchange_connections WHERE "userUid" = $1`, l.uid)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var label, pin string
		if err := rows.Scan(&label, &pin); err != nil {
			t.Fatal(err)
		}
		out[label] = l.accountOf(t, pin)
	}
	return out
}

// written is the account behind each stored day of a label.
func (l *life) written(t *rapid.T, label string) map[time.Time]lifeDay {
	rows, err := l.h.pool.Query(l.h.ctx, `SELECT timestamp, "totalEquity", NOT from_external_rebuilder FROM snapshot_data WHERE "userUid" = $1 AND label = $2`, l.uid, label)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[time.Time]lifeDay{}
	for rows.Next() {
		var at time.Time
		var equity float64
		var measured bool
		if err := rows.Scan(&at, &equity, &measured); err != nil {
			t.Fatal(err)
		}
		out[at.UTC()] = lifeDay{account: int(equity) - 1000, measured: measured}
	}
	return out
}

func (l *life) exec(t *rapid.T, sql string, args ...any) {
	if _, err := l.h.pool.Exec(l.h.ctx, sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (l *life) remove(t *rapid.T, label string) {
	l.exec(t, `DELETE FROM exchange_connections WHERE "userUid" = $1 AND label = $2`, l.uid, label)
	delete(l.conns, label)
}

func (l *life) mint(account int) string {
	l.minted++
	key := fmt.Sprintf("%s-key-%d", l.uid, l.minted)
	l.keys[key] = &lifeKey{account: account}
	l.h.cache.Put("bybit", l.uid, cache.HashCredentials(key, lifeSecret, ""), l.venue(key))
	return key
}

func (l *life) venue(key string) *lifeVenue {
	return &lifeVenue{scriptedConnector: scriptedConnector{exchange: "bybit"}, life: l, key: l.keys[key]}
}

func (l *life) floor(t *rapid.T, label string) time.Time {
	m, err := l.h.conns.LabelMemory(l.h.ctx, l.uid, "bybit", label)
	if err != nil {
		t.Fatal(err)
	}
	return m.Floor
}

func (l *life) connect(t *rapid.T, label, key string) {
	account := l.told(l.keys[key].account)
	before, rowsBefore := l.record(t, label), l.written(t, label)
	pinsBefore, floorBefore := l.pins(t), l.floor(t, label)
	sameKey := l.lastKey[label] == key
	named := l.named(key)

	req := &CreateConnectionRequest{UserUID: l.uid, Exchange: "bybit", Label: label, APIKey: key, APISecret: lifeSecret, RebuildHistory: true}
	err := l.h.connSvc.Create(l.h.ctx, req)
	if err != nil {
		l.seen["connection refused"]++
		for _, known := range []error{ErrAccountUnread, ErrLabelHoldsOtherAccount, ErrBrokerAccountMeasured} {
			if errors.Is(err, known) {
				name, _, _ := strings.Cut(known.Error(), ":")
				l.seen["refused as "+name]++
			}
		}
		if after := l.record(t, label); after != before {
			t.Fatalf("a refused connection moved the record of %q from %d to %d (%v)", label, before, after, err)
		}
		if after := l.pins(t); len(after) != len(pinsBefore) {
			t.Fatalf("a refused connection changed the stored ones: %v, %v", pinsBefore, after)
		}
		l.mayRefuse(t, label, key, before, pinsBefore, named, sameKey, err)
		return
	}
	l.seen["connection taken"]++
	l.conns[label] = &lifeConn{key: key}
	l.lastKey[label] = key

	// The last key again, unnamed: a picker is compared at its first read.
	unchecked := l.picks && sameKey && !named
	if before != 0 && before != account && !unchecked {
		t.Fatalf("%q holds account %d and took a key of account %d", label, before, account)
	}
	if got := l.pins(t)[label]; unchecked && got != before {
		t.Fatalf("%q holds account %d and is pinned to %d on a key nobody could check", label, before, got)
	}
	if before != 0 && !named && !sameKey {
		t.Fatalf("%q holds account %d and took a key nobody could check", label, before)
	}
	if named {
		if others := l.sharing(pinsBefore, label, account); others != nil {
			t.Fatalf("account %d connected under %q while %q measures it", account, label, others)
		}
		if got := l.pins(t)[label]; got != account {
			t.Fatalf("%q pinned to account %d, want %d", label, got, account)
		}
	}
	proven := sameKey || (before == account && named && !l.holders)
	today := startOfTodayUTC()
	if len(rowsBefore) > 0 && !proven && (!l.floor(t, label).Equal(today) || req.RebuildHistory) {
		t.Fatalf("%q may import the past of an account not proven the same", label)
	}
	if proven && !l.floor(t, label).Equal(floorBefore) {
		t.Fatalf("the same account under %q had its history cut", label)
	}
	if rapid.Bool().Draw(t, "hookRuns") { // or the enclave restarted before it
		l.sync(t, label)
		if req.RebuildHistory {
			l.imports(t, "connect", func() { l.h.sync.ReconstructHistoryOnConnect(l.h.ctx, l.uid, "bybit", label) })
		}
	}
}

// imports runs a rebuild and checks every day it wrote.
func (l *life) imports(t *rapid.T, which string, run func()) {
	before, records, pins := map[string]map[time.Time]lifeDay{}, map[string]int{}, l.pins(t)
	for label := range l.conns {
		before[label], records[label] = l.written(t, label), l.record(t, label)
	}
	run()
	for label, c := range l.conns {
		born := startOfTodayUTC().AddDate(0, 0, -c.days)
		after, account, floor := l.written(t, label), l.keys[c.key].account, l.floor(t, label)
		measuredBefore := false
		for day, d := range before[label] {
			measuredBefore = measuredBefore || (d.measured && day.Before(born))
		}
		for day, d := range before[label] {
			// The days of the connection itself, on a label nobody measured
			// before, are what a first rebuild may put right.
			if d.measured && after[day] != d && (measuredBefore || day.Before(born) || which == "operator") {
				t.Fatalf("the %s rebuild replaced a measured day of %q: %v, was %v", which, label, after[day], d)
			}
		}
		imported := 0
		for day, d := range after {
			if was, stored := before[label][day]; stored && was == d {
				continue
			}
			imported++
			switch {
			case d.account != account:
				t.Fatalf("the %s rebuild of %q wrote account %d, its key opens %d", which, label, d.account, account)
			case records[label] != 0 && records[label] != l.told(account):
				t.Fatalf("%q holds account %d and the %s rebuild imported account %d", label, records[label], which, account)
			case pins[label] != 0 && pins[label] != l.told(account):
				t.Fatalf("%q is pinned to account %d and the %s rebuild imported account %d", label, pins[label], which, account)
			case day.Before(floor):
				t.Fatalf("the %s rebuild of %q wrote %s, below its floor", which, label, day)
			}
			if others := l.sharing(pins, label, account); others != nil && !c.wrote {
				t.Fatalf("the %s rebuild imported under %q the account %q measures", which, label, others)
			}
		}
		if imported > 0 {
			l.seen["days imported by the "+which+" rebuild"] += imported
		}
	}
}

// serveRebuilds answers as the rebuilder would: the three days before today of
// whatever account the key opens now.
func (l *life) serveRebuilds(w http.ResponseWriter, r *http.Request) {
	var req rebuilderclient.RebuildRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	k := l.keys[req.Credentials.APIKey]
	if k == nil || k.revoked || l.down {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	today, days := startOfTodayUTC(), []map[string]any{}
	for i := 3; i >= 1; i-- {
		days = append(days, map[string]any{"date": today.AddDate(0, 0, -i), "totalEquity": lifeEquity(k.account), "realizedBalance": lifeEquity(k.account)})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"exchange": req.Exchange, "count": len(days), "snapshots": days, "coveredFrom": today.AddDate(0, 0, -3)})
}

// mayRefuse fails when an honest holder was turned away.
func (l *life) mayRefuse(t *rapid.T, label, key string, record int, pins map[string]int, named, sameKey bool, err error) {
	k := l.keys[key]
	if _, taken := l.conns[label]; taken {
		return
	}
	for _, c := range l.conns {
		if c.key == key {
			return // these exact credentials are connected already
		}
	}
	if (k.revoked && !l.down) || (l.deaf && err != nil && strings.Contains(err.Error(), "remember label accounts")) {
		return
	}
	if !named {
		if record != 0 && !sameKey && errors.Is(err, ErrAccountUnread) {
			return
		}
		// The key the label last held: its account is known without the venue.
		if sameKey && record != 0 && l.sharing(pins, label, record) != nil && errors.Is(err, ErrBrokerAccountMeasured) {
			return
		}
		t.Fatalf("%q refused while the venue names nobody and nothing contradicts the key: %v", label, err)
	}
	if record != 0 && record != l.told(k.account) {
		if !errors.Is(err, ErrLabelHoldsOtherAccount) {
			t.Fatalf("%q: another account refused as %v", label, err)
		}
		return
	}
	if others := l.sharing(pins, label, k.account); others != nil {
		if !errors.Is(err, ErrBrokerAccountMeasured) {
			t.Fatalf("%q: an account %q measures refused as %v", label, others, err)
		}
		return
	}
	t.Fatalf("an honest holder was refused %q: %v", label, err)
}

func (l *life) sync(t *rapid.T, label string) {
	c := l.conns[label]
	account := l.told(l.keys[c.key].account)
	before := l.record(t, label)
	pins := l.pins(t)
	pinned := pins[label] != 0
	if pinned && pins[label] != account && !l.picks {
		t.Fatalf("%q pinned to account %d reads account %d", label, pins[label], account)
	}
	res := l.h.sync.SyncConnectionScheduledByLabel(l.h.ctx, l.uid, "bybit", label)
	if l.down || l.keys[c.key].revoked {
		if res.Success {
			t.Fatalf("%q synced through a dead venue or key", label)
		}
		l.seen["day lost to the venue"]++
		return
	}
	if res.Success {
		l.seen["day written"]++
		c.wrote = true
		if before != 0 && before != account {
			t.Fatalf("%q holds account %d and got a day of account %d", label, before, account)
		}
		if pinned && pins[label] != account {
			t.Fatalf("%q is pinned to account %d and got a day of account %d", label, pins[label], account)
		}
		if l.named(c.key) && !l.deaf && l.record(t, label) != account {
			t.Fatalf("%q synced on a named account and recorded %d, want %d", label, l.record(t, label), account)
		}
		return
	}
	l.seen["day refused for its account"]++
	switch {
	case l.picks && pinned && (pins[label] != account || !l.named(c.key)):
		return // the venue moved the connection to another account, or may have
	case l.picks && before != 0 && (before != account || !l.named(c.key)):
		return
	case c.wrote:
		t.Fatalf("a syncing connection lost its day on %q: %s", label, res.Error)
	case pinned:
		t.Fatalf("a pinned connection lost its day on %q: %s", label, res.Error)
	case before != 0 && (before != account || !l.named(c.key)):
		return
	}
	if l.sharing(pins, label, account) != nil {
		return
	}
	t.Fatalf("%q lost its day for nothing: %s", label, res.Error)
}

// checkWatch fails when a connection is said to be watched since before it was
// made, on a venue where nothing proves the label kept its account.
func (l *life) checkWatch(t *rapid.T) {
	days, err := l.h.connSvc.ConnectionDays(l.h.ctx, l.uid)
	if err != nil {
		t.Fatal(err)
	}
	shared := map[int]bool{}
	for label, account := range l.pins(t) {
		if shared[account] && account != 0 {
			l.seen["sub-accounts side by side"]++
		}
		shared[account] = true
		want := startOfTodayUTC().AddDate(0, 0, -l.conns[label].days)
		if got := days[snapshotConnectionKey("bybit", label)]; !got.Equal(want) {
			t.Fatalf("%q watched since %s, its connection was made %s", label, got, want)
		}
	}
}

// dayPasses moves everything stored one day into the past.
func (l *life) dayPasses(t *rapid.T) {
	for _, q := range []string{
		// In two steps: a row must not land on the day of the next one.
		`UPDATE snapshot_data SET timestamp = timestamp - interval '1000 days' WHERE "userUid" = $1`,
		`UPDATE snapshot_data SET timestamp = timestamp + interval '999 days' WHERE "userUid" = $1`,
		`UPDATE exchange_connections SET "createdAt" = "createdAt" - interval '1 day' WHERE "userUid" = $1`,
		`UPDATE label_broker_accounts SET watched_since = watched_since - interval '1 day', last_read_at = last_read_at - interval '1 day'
			WHERE user_uid = $1 AND NOT EXISTS (SELECT 1 FROM deaf WHERE uid = $1)`,
		`UPDATE label_history_floors SET floor = floor - 1 WHERE user_uid = $1`,
		`UPDATE sync_statuses SET "lastSyncTime" = "lastSyncTime" - interval '1 day' WHERE "userUid" = $1`,
	} {
		l.exec(t, q, l.uid)
	}
	for _, c := range l.conns {
		c.days++
	}
}

// TestDBPropertyALabelStaysOnItsAccount plays random holders: keys renewed or
// swapped, connections deleted, paused and made again, a venue that goes down
// or stops naming accounts, days passing, histories rebuilt. Whatever the
// order, a label whose account is known never gets a day of another one, live
// or rebuilt, a measured day stays as measured, nobody honest is refused, and
// no working connection loses a day.
//
// Longer hunts: go test -run ALabelStaysOnItsAccount -rapid.checks=5000
func TestDBPropertyALabelStaysOnItsAccount(t *testing.T) {
	h := newDBHarness(t)
	if _, err := h.pool.Exec(h.ctx, `CREATE TABLE deaf (uid text PRIMARY KEY);
		CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN
			IF EXISTS (SELECT 1 FROM deaf WHERE uid = NEW.user_uid) THEN RAISE EXCEPTION 'synthetic'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON label_broker_accounts FOR EACH ROW EXECUTE FUNCTION refuse()`); err != nil {
		t.Fatal(err)
	}
	core, logs := observer.New(zapcore.DebugLevel)
	h.sync.logger, h.connSvc.logger = zap.New(core), zap.New(core)
	var current *life
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.serveRebuilds(w, r) }))
	t.Cleanup(srv.Close)
	h.sync.SetRebuilderClient(rebuilderclient.New(srv.URL, rebuilderToken, zap.NewNop()))
	// Wired, or no consent would be stored; the simulation runs it itself.
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) {})
	run, seen := 0, map[string]int{}

	rapid.Check(t, func(t *rapid.T) {
		run++
		l := &life{
			h: h, uid: fmt.Sprintf("life-%d", run),
			offline: rapid.Bool().Draw(t, "accountInCredentials"), picks: rapid.Bool().Draw(t, "venuePicksAccount"),
			holders: rapid.IntRange(0, 2).Draw(t, "venueNamesHolders") == 0,
			keys:    map[string]*lifeKey{}, conns: map[string]*lifeConn{}, lastKey: map[string]string{}, seen: seen,
		}
		l.picks = l.picks && !l.holders // no venue does both
		current = l
		defer func() { // the midnight pass reads every connection there is
			_, _ = h.pool.Exec(h.ctx, `DELETE FROM exchange_connections WHERE "userUid" = $1`, l.uid)
		}()
		if _, err := h.users.GetOrCreate(h.ctx, l.uid); err != nil {
			t.Fatal(err)
		}
		h.connSvc.connectorFor = func(creds *connector.Credentials) (connector.Connector, error) { return l.venue(creds.APIKey), nil }
		labels := []string{"main", "second"}
		label := func(t *rapid.T) string { return rapid.SampledFrom(labels).Draw(t, "label") }
		connected := func(t *rapid.T, want func(*lifeConn) bool) string {
			name := label(t)
			if c := l.conns[name]; c == nil || !want(c) {
				t.Skip("no such connection")
			}
			return name
		}
		running := func(c *lifeConn) bool { return !c.paused }

		t.Repeat(map[string]func(*rapid.T){
			"": func(t *rapid.T) {
				l.seen["steps"]++
				if l.holders {
					l.checkWatch(t)
					return
				}
				holder := map[int]string{}
				for name, account := range l.pins(t) {
					if other, twice := holder[account]; twice && account != 0 {
						t.Fatalf("%q and %q are both pinned to account %d", name, other, account)
					}
					holder[account] = name
				}
			},
			"connect a new key": func(t *rapid.T) {
				name := label(t)
				if l.conns[name] != nil && rapid.IntRange(0, 9).Draw(t, "overATakenLabel") != 0 {
					t.Skip("label taken")
				}
				l.connect(t, name, l.mint(rapid.IntRange(1, lifeAccounts).Draw(t, "account")))
			},
			"connect the last key again": func(t *rapid.T) {
				name := label(t)
				if l.lastKey[name] == "" || l.conns[name] != nil {
					t.Skip("never connected, or still")
				}
				l.connect(t, name, l.lastKey[name])
			},
			"replace the key": func(t *rapid.T) {
				name := connected(t, func(*lifeConn) bool { return true })
				l.remove(t, name)
				l.connect(t, name, l.mint(rapid.IntRange(1, lifeAccounts).Draw(t, "account")))
			},
			"sync": func(t *rapid.T) { l.sync(t, connected(t, running)) },
			"night": func(t *rapid.T) {
				l.dayPasses(t)
				for _, name := range labels {
					if c := l.conns[name]; c != nil && running(c) {
						l.sync(t, name)
					}
				}
				l.imports(t, "midnight", func() { h.sync.RecalibrateRebuiltHistories(h.ctx) })
			},
			"operator rebuild": func(t *rapid.T) {
				name := connected(t, running)
				l.imports(t, "operator", func() { h.sync.ReconstructHistoryAdmin(h.ctx, l.uid, "bybit", name, time.Time{}) })
			},
			"delete": func(t *rapid.T) { l.remove(t, connected(t, func(*lifeConn) bool { return true })) },
			"pause or resume": func(t *rapid.T) {
				name := connected(t, func(*lifeConn) bool { return true })
				c := l.conns[name]
				c.paused = !c.paused
				l.exec(t, `UPDATE exchange_connections SET "isActive" = $3 WHERE "userUid" = $1 AND label = $2`, l.uid, name, !c.paused)
			},
			"revoke a key": func(t *rapid.T) { l.keys[l.conns[connected(t, running)].key].revoked = true },
			"the venue's state": func(t *rapid.T) {
				state := rapid.SampledFrom([]string{"fine", "fine", "silent", "silent", "down"}).Draw(t, "state")
				l.silent, l.down = state == "silent", state == "down"
			},
			"the enclave's memory": func(t *rapid.T) {
				deaf := rapid.SampledFrom([]bool{false, false, true}).Draw(t, "deaf")
				if deaf == l.deaf {
					return
				}
				l.deaf = deaf
				if deaf {
					l.exec(t, `INSERT INTO deaf VALUES ($1)`, l.uid)
				} else {
					l.exec(t, `DELETE FROM deaf WHERE uid = $1`, l.uid)
				}
			},
			"the venue picks another account": func(t *rapid.T) {
				if !l.picks {
					t.Skip("keys open one account here")
				}
				k := l.keys[l.conns[connected(t, running)].key]
				k.account = rapid.IntRange(1, lifeAccounts).Draw(t, "account")
			},
			"support unpins a label": func(t *rapid.T) {
				name := label(t)
				if l.conns[name] == nil && l.record(t, name) == 0 {
					t.Skip("nothing to unpin")
				}
				if err := h.connSvc.UnpinBrokerAccounts(h.ctx, l.uid, "bybit", name); err != nil {
					t.Fatalf("unpin %q: %v", name, err)
				}
				if l.record(t, name) != 0 || l.pins(t)[name] != 0 {
					t.Fatalf("%q still held after support unpinned it", name)
				}
			},
			// A connection from before accounts were recorded.
			"old connection": func(t *rapid.T) {
				name := label(t)
				if l.conns[name] != nil || l.record(t, name) != 0 {
					t.Skip("the label has a life since")
				}
				key := l.mint(rapid.IntRange(1, lifeAccounts).Draw(t, "account"))
				encKey, err := h.enc.EncryptTSString(key)
				if err != nil {
					t.Fatal(err)
				}
				encSecret, err := h.enc.EncryptTSString(lifeSecret)
				if err != nil {
					t.Fatal(err)
				}
				if err := h.conns.Create(h.ctx, &repository.ExchangeConnection{
					UserUID: l.uid, Exchange: "bybit", Label: name, EncryptedAPIKey: encKey, EncryptedAPISecret: encSecret,
					CredentialsHash: hashCredentials(key, lifeSecret, ""),
				}); err != nil {
					t.Fatal(err)
				}
				e := lifeEquity(l.keys[key].account)
				if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{UserUID: l.uid, Exchange: "bybit", Label: name, Timestamp: startOfTodayUTC(), TotalEquity: e, RealizedBalance: e}); err != nil {
					t.Fatal(err)
				}
				if err := h.conns.RememberLabelCredentials(h.ctx, l.uid, "bybit", name, hashCredentials(key, lifeSecret, "")); err != nil {
					t.Fatal(err)
				}
				l.conns[name] = &lifeConn{key: key, wrote: true}
				l.lastKey[name] = key
			},
		})
	})

	t.Logf("%d holders: %v", run, seen)
	for _, must := range []string{"connection taken", "connection refused", "day written", "days imported by the connect rebuild", "sub-accounts side by side"} {
		if seen[must] == 0 {
			t.Errorf("never simulated: %s", must)
		}
	}
	for _, e := range logs.All() {
		line := e.Message + fmt.Sprint(e.ContextMap())
		if strings.Contains(line, "synthetic-account") {
			t.Fatalf("an account id reached the log: %s", e.Message)
		}
	}
}

// TestDBPropertyAccountsHeldUnderFire runs the same holder from several places
// at once: tabs connecting, reads under way while their connection is deleted
// and made again on another account. In a world where every account is named, a
// label must only ever hold the days of one.
func TestDBPropertyAccountsHeldUnderFire(t *testing.T) {
	t.Run("the venue names accounts", func(t *testing.T) { underFire(t, false) })
	t.Run("the venue names holders", func(t *testing.T) { underFire(t, true) })
}

func underFire(t *testing.T, holders bool) {
	const hands, moves = 6, 40
	world := &life{holders: holders}
	h := newDBHarness(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l := &life{keys: map[string]*lifeKey{}}
		body, _ := io.ReadAll(r.Body)
		for a := 1; a <= lifeAccounts; a++ {
			if key := fmt.Sprintf("fire-key-%d", a); strings.Contains(string(body), key) {
				l.keys[key] = &lifeKey{account: a}
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		l.serveRebuilds(w, r)
	}))
	t.Cleanup(srv.Close)
	h.sync.SetRebuilderClient(rebuilderclient.New(srv.URL, rebuilderToken, zap.NewNop()))
	h.connSvc.SetPostCreateRebuildHook(func(context.Context, string, string, string) {})
	h.connSvc.connectorFor = func(creds *connector.Credentials) (connector.Connector, error) {
		var account int
		if _, err := fmt.Sscanf(creds.APIKey, "fire-key-%d", &account); err != nil {
			return nil, err
		}
		return &lifeVenue{scriptedConnector: scriptedConnector{exchange: "bybit"}, life: world, key: &lifeKey{account: account}}, nil
	}
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatal(err)
	}
	for a := 1; a <= lifeAccounts; a++ {
		key := fmt.Sprintf("fire-key-%d", a)
		conn, err := h.connSvc.connectorFor(&connector.Credentials{APIKey: key})
		if err != nil {
			t.Fatal(err)
		}
		h.cache.Put("bybit", dbUser, cache.HashCredentials(key, lifeSecret, ""), conn)
	}

	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	var wg sync.WaitGroup
	var taken, written atomic.Int64
	for hand := range hands {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(seed, uint64(hand)))
			for range moves {
				label := []string{"main", "second"}[rng.IntN(2)]
				switch rng.IntN(6) {
				case 0, 1:
					if h.connSvc.Create(h.ctx, &CreateConnectionRequest{
						UserUID: dbUser, Exchange: "bybit", Label: label, RebuildHistory: true,
						APIKey: fmt.Sprintf("fire-key-%d", 1+rng.IntN(lifeAccounts)), APISecret: lifeSecret,
					}) == nil {
						taken.Add(1)
					}
				case 2, 3:
					if h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", label).Success {
						written.Add(1)
					}
				case 4:
					h.sync.ReconstructHistoryOnConnect(h.ctx, dbUser, "bybit", label)
				case 5:
					if _, err := h.pool.Exec(h.ctx, `DELETE FROM exchange_connections WHERE label = $1`, label); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()

	if taken.Load() == 0 {
		t.Fatal("no connection was taken")
	}
	rows, err := h.pool.Query(h.ctx, `SELECT DISTINCT label, "totalEquity" FROM snapshot_data`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	held := map[string]int{}
	for rows.Next() {
		var label string
		var equity float64
		if err := rows.Scan(&label, &equity); err != nil {
			t.Fatal(err)
		}
		told := world.told(int(equity) - 1000)
		if other, ok := held[label]; ok && other != told {
			t.Errorf("%q holds the days of accounts %d and %d", label, other, told)
		}
		held[label] = told
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	var twice int
	if err := h.pool.QueryRow(h.ctx, `SELECT count(*) - count(DISTINCT "brokerAccounts") FROM exchange_connections WHERE "brokerAccounts" IS NOT NULL`).Scan(&twice); err != nil {
		t.Fatal(err)
	}
	if twice != 0 && !holders {
		t.Error("two connections are pinned to one account")
	}
	t.Logf("%d connections taken, %d days written", taken.Load(), written.Load())
}
