package repository_test

import (
	"context"
	"testing"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/testdb"
)

const startsTestUser = "test-user-connection-starts"

func TestConnectionStartsByUserListsPausedConnections(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	if _, err := repository.NewUserRepo(pool).GetOrCreate(ctx, startsTestUser); err != nil {
		t.Fatal(err)
	}
	conns := repository.NewConnectionRepo(pool)
	live := &repository.ExchangeConnection{
		UserUID: startsTestUser, Exchange: "ibkr", Label: "main",
		EncryptedAPIKey: "synthetic-key-a", EncryptedAPISecret: "synthetic-secret",
	}
	paused := &repository.ExchangeConnection{
		UserUID: startsTestUser, Exchange: "ibkr", Label: "spare",
		EncryptedAPIKey: "synthetic-key-b", EncryptedAPISecret: "synthetic-secret",
	}
	for _, c := range []*repository.ExchangeConnection{live, paused} {
		if err := conns.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	if err := conns.Deactivate(ctx, paused.ID); err != nil {
		t.Fatal(err)
	}

	starts, err := conns.ConnectionStartsByUser(ctx, startsTestUser)
	if err != nil {
		t.Fatalf("ConnectionStartsByUser: %v", err)
	}
	if len(starts) != 2 {
		t.Fatalf("got %d connections, want the live and the paused one", len(starts))
	}
	for _, s := range starts {
		if s.Exchange != "ibkr" || s.CreatedAt.IsZero() {
			t.Errorf("start = %+v", s)
		}
	}
}
