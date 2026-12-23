package repository_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/trackrecord/enclave/internal/db"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/testdb"
	"go.uber.org/zap"
)

const placesUser = "user_places0000001"

// nativePool is a database built by the Go migrations instead of the
// production schema.
func nativePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public`); err != nil {
		t.Fatalf("empty the database: %v", err)
	}
	if err := db.ApplyMigrations(ctx, pool, applicableMigrations(t), zap.NewNop()); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	return pool
}

// applicableMigrations copies the migrations with 011's array comparison cast:
// as written, Postgres refuses it (name[] = text[]) and nothing after applies.
func applicableMigrations(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("list migrations: %d files, error %v", len(files), err)
	}
	dir := t.TempDir()
	for _, f := range files {
		script, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		fixed := strings.Replace(string(script), "array_agg(att.attname ORDER", "array_agg(att.attname::text ORDER", 1)
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(f)), []byte(fixed), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func onBothSchemas(t *testing.T, test func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo)) {
	for name, open := range map[string]func(*testing.T) *pgxpool.Pool{
		"production schema": func(t *testing.T) *pgxpool.Pool { return testdb.New(t) },
		"go migrations":     nativePool,
	} {
		t.Run(name, func(t *testing.T) {
			pool := open(t)
			if _, err := repository.NewUserRepo(pool).GetOrCreate(context.Background(), placesUser); err != nil {
				t.Fatalf("create user: %v", err)
			}
			conns := repository.NewConnectionRepo(pool)
			if got, want := conns.IsTSSchema(context.Background()), name == "production schema"; got != want {
				t.Fatalf("camelCase schema = %v, want %v", got, want)
			}
			test(t, pool, conns)
		})
	}
}

func placeConn(exchange, label string) *repository.ExchangeConnection {
	return &repository.ExchangeConnection{
		ID: repository.NewConnectionID(), UserUID: placesUser, Exchange: exchange, Label: label,
		EncryptedAPIKey: "synthetic", EncryptedAPISecret: "synthetic", CredentialsHash: "hash-" + label,
	}
}

func accept(memory repository.LabelMemory) func([]repository.PlaceRow, repository.LabelMemory) (repository.LabelMemory, error) {
	return func([]repository.PlaceRow, repository.LabelMemory) (repository.LabelMemory, error) {
		return memory, nil
	}
}

func TestDBPlaceRows_ConnectionsInAnyStateAndOrphanSnapshots(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		for _, label := range []string{"active", "paused"} {
			if err := conns.Create(ctx, placeConn("binance", label)); err != nil {
				t.Fatal(err)
			}
		}
		col := "is_active"
		if conns.IsTSSchema(ctx) {
			col = `"isActive"`
		}
		if _, err := pool.Exec(ctx, `UPDATE exchange_connections SET `+col+` = false WHERE label = 'paused'`); err != nil {
			t.Fatal(err)
		}
		snaps := repository.NewSnapshotRepo(pool)
		for _, s := range [][2]string{{"binance", "active"}, {"okx", "deleted"}, {"okx", "Deleted"}, {"okx", ""}, {"all", "active"}} {
			if err := snaps.Upsert(ctx, &repository.Snapshot{
				UserUID: placesUser, Exchange: s[0], Label: s[1], Timestamp: time.Now().UTC().Truncate(24 * time.Hour), TotalEquity: 1, RealizedBalance: 1,
			}); err != nil {
				t.Fatal(err)
			}
		}

		got, err := conns.PlaceRows(ctx, placesUser)
		if err != nil {
			t.Fatal(err)
		}
		want := []repository.PlaceRow{
			{Exchange: "binance", Label: "active", Active: true},
			{Exchange: "binance", Label: "paused", Paused: true},
			{Exchange: "binance", Label: "active", HasSnapshots: true},
			{Exchange: "okx", Label: "deleted", HasSnapshots: true},
			{Exchange: "okx", Label: "Deleted", HasSnapshots: true},
			{Exchange: "okx", Label: "", HasSnapshots: true},
		}
		if len(got) != len(want) {
			t.Fatalf("rows %+v, want %+v", got, want)
		}
		for _, w := range want {
			if !slices.Contains(got, w) {
				t.Errorf("missing %+v in %+v", w, got)
			}
		}
		if other, err := conns.PlaceRows(ctx, "user_places0000002"); err != nil || len(other) != 0 {
			t.Fatalf("another user's places %+v, error %v", other, err)
		}
	})
}

func TestDBCreateInPlace_FloorNeverMovesBack(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		late := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
		create := func(memory repository.LabelMemory) {
			t.Helper()
			if _, err := pool.Exec(ctx, `DELETE FROM exchange_connections`); err != nil {
				t.Fatal(err)
			}
			if err := conns.CreateInPlace(ctx, placeConn("binance", "main"), accept(memory)); err != nil {
				t.Fatal(err)
			}
		}
		read := func() repository.LabelMemory {
			t.Helper()
			m, err := conns.LabelMemory(ctx, placesUser, "binance", "main")
			if err != nil {
				t.Fatal(err)
			}
			return m
		}

		if got := read(); got != (repository.LabelMemory{}) {
			t.Fatalf("memory %+v before any connection", got)
		}
		create(repository.LabelMemory{CredentialsHash: "h1"})
		if got := read(); !got.Floor.IsZero() || got.CredentialsHash != "h1" {
			t.Fatalf("memory %+v, want the hash and no floor", got)
		}
		create(repository.LabelMemory{Floor: late, CredentialsHash: "h2"})
		for _, earlier := range []time.Time{late.AddDate(0, 0, -30), {}} {
			create(repository.LabelMemory{Floor: earlier, CredentialsHash: "h3"})
			if got := read(); !got.Floor.Equal(late) || got.CredentialsHash != "h3" {
				t.Fatalf("memory %+v after a write at %v, want the floor kept at %v", got, earlier, late)
			}
		}
		if err := conns.RememberLabelCredentials(ctx, placesUser, "binance", "main", "h4"); err != nil {
			t.Fatal(err)
		}
		if got := read(); !got.Floor.Equal(late) || got.CredentialsHash != "h4" {
			t.Fatalf("memory %+v after a credential change", got)
		}
	})
}

func TestDBCreateInPlace_RefusalLeavesNothing(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		refused := errors.New("synthetic refusal")
		err := conns.CreateInPlace(ctx, placeConn("binance", "main"), func([]repository.PlaceRow, repository.LabelMemory) (repository.LabelMemory, error) {
			return repository.LabelMemory{}, refused
		})
		if !errors.Is(err, refused) {
			t.Fatalf("error %v, want the refusal", err)
		}
		if rows, err := conns.PlaceRows(ctx, placesUser); err != nil || len(rows) != 0 {
			t.Fatalf("places %+v, error %v after a refusal", rows, err)
		}

		if err := conns.CreateInPlace(ctx, placeConn("binance", "main"), accept(repository.LabelMemory{CredentialsHash: "first"})); err != nil {
			t.Fatal(err)
		}
		err = conns.CreateInPlace(ctx, placeConn("binance", "main"), accept(repository.LabelMemory{CredentialsHash: "second"}))
		if !errors.Is(err, repository.ErrAlreadyExists) {
			t.Fatalf("error %v, want ErrAlreadyExists", err)
		}
		if m, _ := conns.LabelMemory(ctx, placesUser, "binance", "main"); m.CredentialsHash != "first" {
			t.Fatalf("memory %+v rewritten by a connection that was not created", m)
		}
	})
}

// The second creation must not count before the first one is stored.
func TestDBCreateInPlace_OneUserAtATime(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, placesUser); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)

	inside, release := make(chan struct{}), make(chan struct{})
	first, second := make(chan error, 1), make(chan error, 1)
	counted := make(chan int, 1)
	go func() {
		first <- conns.CreateInPlace(ctx, placeConn("binance", "one"), func([]repository.PlaceRow, repository.LabelMemory) (repository.LabelMemory, error) {
			close(inside)
			<-release
			return repository.LabelMemory{}, nil
		})
	}()
	<-inside
	go func() {
		second <- conns.CreateInPlace(ctx, placeConn("binance", "two"), func(rows []repository.PlaceRow, _ repository.LabelMemory) (repository.LabelMemory, error) {
			counted <- len(rows)
			return repository.LabelMemory{}, nil
		})
	}()
	select {
	case n := <-counted:
		t.Errorf("the second creation counted %d places while the first was open", n)
		counted <- n
	case <-time.After(500 * time.Millisecond):
	}
	close(release)
	if err := errors.Join(<-first, <-second); err != nil {
		t.Fatal(err)
	}
	if n := <-counted; n != 1 {
		t.Fatalf("the second creation counted %d places, want the first one's", n)
	}
}

func TestDBLabelFloors_AbsentTable(t *testing.T) {
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, _ *repository.ConnectionRepo) {
		ctx := context.Background()
		if _, err := pool.Exec(ctx, `DROP TABLE label_history_floors`); err != nil {
			t.Fatal(err)
		}
		conns := repository.NewConnectionRepo(pool)
		if conns.HasLabelFloors(ctx) {
			t.Fatal("the dropped table is reported present")
		}
		if err := conns.CreateInPlace(ctx, placeConn("binance", "main"), accept(repository.LabelMemory{Floor: time.Now()})); err != nil {
			t.Fatalf("create: %v", err)
		}
		if err := conns.RememberLabelCredentials(ctx, placesUser, "binance", "main", "h"); err != nil {
			t.Fatalf("remember: %v", err)
		}
		if m, err := conns.LabelMemory(ctx, placesUser, "binance", "main"); err != nil || m != (repository.LabelMemory{}) {
			t.Fatalf("memory %+v, error %v", m, err)
		}
	})
}

// Connections older than the table are the only ones that cannot have written
// their hash to it.
func TestDBMigration027_SeedsExistingConnections(t *testing.T) {
	script, err := os.ReadFile(filepath.Join("..", "..", "migrations", "027_add_label_history_floors.sql"))
	if err != nil {
		t.Fatal(err)
	}
	onBothSchemas(t, func(t *testing.T, pool *pgxpool.Pool, conns *repository.ConnectionRepo) {
		ctx := context.Background()
		if err := conns.Create(ctx, placeConn("exness", "main")); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `DROP TABLE label_history_floors`); err != nil {
			t.Fatal(err)
		}
		// Applied twice: it runs by hand in production.
		for range 2 {
			if _, err := pool.Exec(ctx, string(script)); err != nil {
				t.Fatalf("apply 027: %v", err)
			}
		}
		if m, err := conns.LabelMemory(ctx, placesUser, "mt5", "main"); err != nil || m.CredentialsHash != "hash-main" || !m.Floor.IsZero() {
			t.Fatalf("memory %+v, error %v, want the stored hash and no floor", m, err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM exchange_connections; DELETE FROM users`); err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM label_history_floors`).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("%d rows left after erasing the user, error %v", rows, err)
		}
	})
}
