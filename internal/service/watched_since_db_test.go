package service

import (
	"os"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

const oneDay = 24 * time.Hour

func (h *dbHarness) read(t *testing.T, label string, accounts ...string) {
	t.Helper()
	if err := h.connSvc.GuardBrokerAccounts(h.ctx, dbUser, "ibkr", label, accounts, false); err != nil {
		t.Fatalf("read %s: %v", label, err)
	}
}

// connectedAgo seeds a connection as if it had been created that long ago.
func (h *dbHarness) connectedAgo(t *testing.T, label string, ago time.Duration) {
	t.Helper()
	h.seedConnection(t, "ibkr", label, dbKey, dbSecret)
	at := time.Now().UTC().Add(-ago)
	if _, err := h.pool.Exec(h.ctx, `UPDATE exchange_connections SET "createdAt" = $1 WHERE id = $2`, at, h.connection(t, "ibkr", label).ID); err != nil {
		t.Fatalf("date %s: %v", label, err)
	}
}

// reprobe forgets the columns the repository found, as a restart does.
func (h *dbHarness) reprobe() {
	h.conns = repository.NewConnectionRepo(h.pool)
	h.connSvc = NewConnectionService(h.conns, h.enc)
}

func (h *dbHarness) lastReadAgo(t *testing.T, ago time.Duration) {
	t.Helper()
	if _, err := h.pool.Exec(h.ctx, `UPDATE label_broker_accounts SET last_read_at = $1`, time.Now().UTC().Add(-ago)); err != nil {
		t.Fatalf("date last read: %v", err)
	}
}

func (h *dbHarness) wantWatchedSince(t *testing.T, label string, ago time.Duration) {
	t.Helper()
	days, err := h.connSvc.ConnectionDays(h.ctx, dbUser)
	if err != nil {
		t.Fatalf("connection days: %v", err)
	}
	got, want := days[snapshotConnectionKey("ibkr", label)], calendarDay(time.Now().UTC().Add(-ago))
	if !got.Equal(want) {
		t.Fatalf("watched since %s, want %s", got.Format(dateFormat), want.Format(dateFormat))
	}
}

func TestDBWatchedSince_ReplacedConnection(t *testing.T) {
	cases := []struct {
		name    string
		silence time.Duration
		want    time.Duration
	}{
		{"same account, soon", 3 * oneDay, 60 * oneDay},
		{"same account, just within the two weeks", 14*oneDay - time.Hour, 60 * oneDay},
		{"same account, past the two weeks", 14*oneDay + time.Hour, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newDBHarness(t)
			h.connectedAgo(t, "main", 60*oneDay)
			h.read(t, "main", "U0000001")
			h.wantWatchedSince(t, "main", 60*oneDay)
			h.lastReadAgo(t, c.silence)
			h.dropConnection(t, "main")

			h.connectedAgo(t, "main", 0)
			h.wantWatchedSince(t, "main", 0) // nothing says yet which account it reads
			h.read(t, "main", "U0000001")
			h.wantWatchedSince(t, "main", c.want)
			h.read(t, "main", "U0000001")
			h.wantWatchedSince(t, "main", c.want)
		})
	}
}

// The silence ends when the connection is created, not at its first statement:
// the broker may take days to produce one.
func TestDBWatchedSince_CountsToTheReconnectionNotItsFirstStatement(t *testing.T) {
	h := newDBHarness(t)
	h.connectedAgo(t, "main", 60*oneDay)
	h.read(t, "main", "U0000001")
	h.lastReadAgo(t, 16*oneDay)
	h.dropConnection(t, "main")

	h.connectedAgo(t, "main", 4*oneDay)
	h.read(t, "main", "U0000001")
	h.wantWatchedSince(t, "main", 60*oneDay)
}

// A token replaced twice keeps the first day; a second silence that lasts
// starts again whatever the first replacement kept.
func TestDBWatchedSince_SuccessiveReplacements(t *testing.T) {
	h := newDBHarness(t)
	h.connectedAgo(t, "main", 60*oneDay)
	h.read(t, "main", "U0000001")
	for range 2 {
		h.lastReadAgo(t, 5*oneDay)
		h.dropConnection(t, "main")
		h.connectedAgo(t, "main", 2*oneDay)
		h.read(t, "main", "U0000001")
		h.wantWatchedSince(t, "main", 60*oneDay)
	}
	h.lastReadAgo(t, 20*oneDay)
	h.dropConnection(t, "main")
	h.connectedAgo(t, "main", 0)
	h.read(t, "main", "U0000001")
	h.wantWatchedSince(t, "main", 0)
}

// Staying connected is not a replacement, however long the broker was silent.
func TestDBWatchedSince_SameConnectionReadAgainLater(t *testing.T) {
	h := newDBHarness(t)
	h.connectedAgo(t, "main", 60*oneDay)
	h.read(t, "main", "U0000001")
	h.lastReadAgo(t, 30*oneDay)
	h.read(t, "main", "U0000001")
	h.wantWatchedSince(t, "main", 60*oneDay)
}

// The same account under another label, or another account set after an
// operator's unpin, is a new watch.
func TestDBWatchedSince_AnotherLabelOrAccountStartsAgain(t *testing.T) {
	h := newDBHarness(t)
	h.connectedAgo(t, "main", 60*oneDay)
	h.read(t, "main", "U0000001")
	h.dropConnection(t, "main")
	h.connectedAgo(t, "renamed", 0)
	h.read(t, "renamed", "U0000001")
	h.wantWatchedSince(t, "renamed", 0)
	h.dropConnection(t, "renamed")

	h.connectedAgo(t, "main", 1*oneDay)
	if err := h.sync.UnpinBrokerAccounts(h.ctx, dbUser, "ibkr", "main"); err != nil {
		t.Fatalf("unpin: %v", err)
	}
	h.read(t, "main", "U0000002")
	h.wantWatchedSince(t, "main", 1*oneDay)
}

// Before the migration a reconnection starts again and no read fails.
func TestDBWatchedSince_AbsentColumns(t *testing.T) {
	h := newDBHarness(t)
	if _, err := h.pool.Exec(h.ctx, `ALTER TABLE label_broker_accounts DROP COLUMN watched_since, DROP COLUMN last_read_at`); err != nil {
		t.Fatalf("drop columns: %v", err)
	}
	h.connectedAgo(t, "main", 60*oneDay)
	h.read(t, "main", "U0000001")
	h.dropConnection(t, "main")
	h.connectedAgo(t, "main", 0)
	h.read(t, "main", "U0000001")
	h.wantWatchedSince(t, "main", 0)
}

// The migration dates a connection whose token expired before it, which no
// statement will ever record.
func TestDBWatchedSince_MigrationSeedsAnExpiredConnection(t *testing.T) {
	sql, err := os.ReadFile("../../migrations/026_add_label_watched_since.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name     string
		lastSeen time.Duration
		want     time.Duration
	}{
		{"expired this week", 4 * oneDay, 60 * oneDay},
		{"expired a month ago", 30 * oneDay, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newDBHarness(t)
			if _, err := h.pool.Exec(h.ctx, `ALTER TABLE label_broker_accounts DROP COLUMN watched_since, DROP COLUMN last_read_at`); err != nil {
				t.Fatalf("drop columns: %v", err)
			}
			h.connectedAgo(t, "main", 60*oneDay)
			if err := h.conns.SetBrokerAccounts(h.ctx, h.connection(t, "ibkr", "main").ID, pinBrokerAccounts(dbUser, []string{"U0000001"})); err != nil {
				t.Fatalf("pin: %v", err)
			}
			if _, err := h.pool.Exec(h.ctx, `INSERT INTO snapshot_data (id, "userUid", timestamp, exchange, label, "totalEquity", "realizedBalance", "unrealizedPnL", "updatedAt")
				VALUES ('s1', $1, $2, 'ibkr', 'main', 1000, 1000, 0, now())`, dbUser, calendarDay(time.Now().UTC().Add(-c.lastSeen))); err != nil {
				t.Fatalf("snapshot: %v", err)
			}
			for range 2 {
				if _, err := h.pool.Exec(h.ctx, string(sql)); err != nil {
					t.Fatalf("migration: %v", err)
				}
			}
			h.reprobe()
			h.wantWatchedSince(t, "main", 60*oneDay)
			h.dropConnection(t, "main")
			h.connectedAgo(t, "main", 0)
			h.read(t, "main", "U0000001")
			h.wantWatchedSince(t, "main", c.want)
		})
	}
}
