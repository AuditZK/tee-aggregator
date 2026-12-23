package grpc

// Deleting a connection drops its row and keeps its snapshots and its portfolio
// stays. A signed portfolio report must keep counting it in connectionsTotal,
// or deleting an account that is not in the portfolio would hide it from the
// reader.
//
// Runs only under scripts/test-db.sh (TEST_DATABASE_URL).

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/signing"
	"github.com/trackrecord/enclave/internal/testdb"
	"go.uber.org/zap"
)

func TestPortfolioReportCountsDeletedConnections_DB(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatalf("encryption: %v", err)
	}
	conns := repository.NewConnectionRepo(pool)
	snaps := repository.NewSnapshotRepo(pool)
	connSvc := service.NewConnectionService(conns, enc)
	metricsSvc := service.NewMetricsService(snaps)
	reportSvc := service.NewReportService(metricsSvc, snaps, signing.MustNewReportSignerGenerate())
	portfolios := service.NewPortfolioService(repository.NewPortfolioRepo(pool), connSvc)

	srv := NewServer(zap.NewNop(), Services{
		ConnSvc:      connSvc,
		MetricsSvc:   metricsSvc,
		ReportSvc:    reportSvc,
		SnapshotRepo: snaps,
		UserRepo:     repository.NewUserRepo(pool),
		PortfolioSvc: portfolios,
	}, ServerOptions{})
	client, cleanup := newBufconnClient(t, srv)
	defer cleanup()

	const uid = "user_del1234567890"
	for _, label := range []string{"alpha", "beta", "outside"} {
		resp, err := client.CreateUserConnection(ctx, &pb.CreateUserConnectionRequest{
			UserUid: uid, Exchange: "mock", Label: label,
			ApiKey: "synthetic-key-" + label, ApiSecret: "synthetic-secret-" + label,
		})
		if err != nil || !resp.Success {
			t.Fatalf("CreateUserConnection(%s): err=%v resp=%+v", label, err, resp)
		}
	}

	day0 := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -10)
	const days = 6
	for i := 0; i < days; i++ {
		for _, label := range []string{"alpha", "beta", "outside"} {
			if err := snaps.Upsert(ctx, &repository.Snapshot{
				UserUID: uid, Exchange: "mock", Label: label, Timestamp: day0.AddDate(0, 0, i),
				TotalEquity: 1000 + float64(i), RealizedBalance: 1000 + float64(i),
			}); err != nil {
				t.Fatalf("upsert: %v", err)
			}
		}
	}

	portfolio, err := portfolios.Create(ctx, uid, "Book B", []repository.ConnectionRef{
		{Exchange: "mock", Label: "alpha"}, {Exchange: "mock", Label: "beta"},
	})
	if err != nil {
		t.Fatalf("create portfolio: %v", err)
	}

	composition := func() (included, total int) {
		t.Helper()
		rep, err := client.GenerateSignedReport(ctx, &pb.ReportRequest{
			UserUid: uid, PortfolioId: portfolio.ID,
			StartDate: day0.Format("2006-01-02"), EndDate: day0.AddDate(0, 0, days-1).Format("2006-01-02"),
		})
		if err != nil || !rep.Success {
			t.Fatalf("GenerateSignedReport: err=%v resp.Error=%q", err, rep.GetError())
		}
		var payload struct {
			Portfolio struct {
				ConnectionsIncluded int `json:"connectionsIncluded"`
				ConnectionsTotal    int `json:"connectionsTotal"`
			} `json:"portfolio"`
		}
		if err := json.Unmarshal([]byte(rep.SignedPayload), &payload); err != nil {
			t.Fatalf("signed payload: %v", err)
		}
		return payload.Portfolio.ConnectionsIncluded, payload.Portfolio.ConnectionsTotal
	}

	// What the gateway's user-facing delete does: the row goes, the history stays.
	deleteConnection := func(label string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `DELETE FROM exchange_connections WHERE "userUid" = $1 AND label = $2`, uid, label); err != nil {
			t.Fatalf("delete %s: %v", label, err)
		}
	}

	if inc, tot := composition(); inc != 2 || tot != 3 {
		t.Fatalf("before any delete: %d of %d, want 2 of 3", inc, tot)
	}

	deleteConnection("outside")
	if inc, tot := composition(); inc != 2 || tot != 3 {
		t.Errorf("after deleting the account outside the portfolio: %d of %d, want 2 of 3", inc, tot)
	}

	deleteConnection("beta")
	if inc, tot := composition(); inc > tot || tot != 3 {
		t.Errorf("after deleting a member too: %d of %d, want a total of 3 and never more included than total", inc, tot)
	}
}
