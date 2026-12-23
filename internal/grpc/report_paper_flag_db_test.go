package grpc

// A signed report states which accounts are paper. In production the flag is
// null for every venue that has no way to tell a demo account.
//
// Runs only under scripts/test-db.sh (TEST_DATABASE_URL).

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/encryption"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/signing"
	"github.com/trackrecord/enclave/internal/testdb"
	"go.uber.org/zap"
)

func TestSignedReportReadsAnUnsetPaperFlag_DB(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	enc, err := encryption.New(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatalf("encryption: %v", err)
	}
	snaps := repository.NewSnapshotRepo(pool)
	metricsSvc := service.NewMetricsService(snaps)
	reportSvc := service.NewReportService(metricsSvc, snaps, signing.MustNewReportSignerGenerate())
	reportSvc.SetConnectionService(service.NewConnectionService(repository.NewConnectionRepo(pool), enc))
	client, cleanup := newBufconnClient(t, NewServer(zap.NewNop(), Services{
		MetricsSvc: metricsSvc, ReportSvc: reportSvc, SnapshotRepo: snaps, UserRepo: repository.NewUserRepo(pool),
	}, ServerOptions{}))
	defer cleanup()

	if _, err := pool.Exec(ctx, `INSERT INTO users (id, uid, "updatedAt") VALUES ($1, $1, now())`, measuredUID); err != nil {
		t.Fatalf("insert user: %v", err)
	}
	for exchange, paper := range map[string]any{"okx": nil, "alpaca": true} {
		if _, err := pool.Exec(ctx, `INSERT INTO exchange_connections
			(id, "userUid", exchange, label, "encryptedApiKey", "encryptedApiSecret", "updatedAt", "isPaper")
			VALUES ($1, $2, $1, 'main', 'x', 'x', now(), $3)`, exchange, measuredUID, paper); err != nil {
			t.Fatalf("insert %s: %v", exchange, err)
		}
		for i, day := range []string{"2026-03-03", "2026-03-04", "2026-03-05"} {
			store(t, snaps, exchange, utc(day), 1000+float64(i), false)
		}
	}

	rep, err := client.GenerateSignedReport(ctx, &pb.ReportRequest{UserUid: measuredUID, StartDate: "2026-03-02", EndDate: "2026-03-04"})
	if err != nil || !rep.Success {
		t.Fatalf("report: err=%v resp.Error=%q", err, rep.GetError())
	}
	var signed struct {
		ExchangeDetails []struct {
			Name    string `json:"name"`
			IsPaper bool   `json:"isPaper"`
		} `json:"exchangeDetails"`
	}
	if err := json.Unmarshal([]byte(rep.SignedPayload), &signed); err != nil {
		t.Fatalf("signed payload: %v", err)
	}
	paper := map[string]bool{}
	for _, d := range signed.ExchangeDetails {
		paper[d.Name] = d.IsPaper
	}
	if len(paper) != 2 || paper["okx"] || !paper["alpaca"] {
		t.Fatalf("paper flags = %v, want alpaca alone", paper)
	}
}
