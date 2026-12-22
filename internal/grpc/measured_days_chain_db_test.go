package grpc

// The days a signed report states, over the wire, against a real Postgres
// carrying the production schema: rows are stored on the day after the one they
// describe, and the report, its benchmark and the time series the period picker
// reads all carry the day described.
//
// Runs only under scripts/test-db.sh (TEST_DATABASE_URL).

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pb "github.com/trackrecord/enclave/api/proto"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/signing"
	"github.com/trackrecord/enclave/internal/testdb"
	"go.uber.org/zap"
)

const measuredUID = "user_abc1234567890"

func utc(day string) time.Time {
	at, err := time.Parse("2006-01-02", day)
	if err != nil {
		panic(err)
	}
	return at
}

// closedIn lists the days US exchanges were closed over the period tested.
func closedIn(day time.Time) bool {
	switch day.Format("2006-01-02") {
	case "2025-12-25", "2026-01-01", "2026-01-19":
		return true
	}
	return day.Weekday() == time.Saturday || day.Weekday() == time.Sunday
}

// spyClose rises by one every calendar day, so each session has its own return.
func spyClose(day time.Time) float64 { return 600 + day.Sub(utc("2025-12-01")).Hours()/24 }

func measuredChain(t *testing.T) (pb.EnclaveServiceClient, *repository.SnapshotRepo, func(sql string, args ...any)) {
	t.Helper()
	pool := testdb.New(t)
	snaps := repository.NewSnapshotRepo(pool)

	prices := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		type point struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
		}
		points := []point{}
		end := utc(r.URL.Query().Get("endDate"))
		for day := utc(r.URL.Query().Get("startDate")); !day.After(end); day = day.AddDate(0, 0, 1) {
			if !closedIn(day) {
				points = append(points, point{day.Format("2006-01-02"), spyClose(day)})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": map[string]any{"symbol": "SPY", "data": points}})
	}))
	t.Cleanup(prices.Close)

	metricsSvc := service.NewMetricsService(snaps)
	srv := NewServer(zap.NewNop(), Services{
		MetricsSvc: metricsSvc,
		ReportSvc: service.NewReportServiceFull(metricsSvc, snaps, repository.NewSignedReportRepo(pool),
			signing.MustNewReportSignerGenerate(), service.NewBenchmarkService(prices.URL, ""), zap.NewNop()),
		SnapshotRepo: snaps,
		UserRepo:     repository.NewUserRepo(pool),
	}, ServerOptions{})
	client, cleanup := newBufconnClient(t, srv)
	t.Cleanup(cleanup)

	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`INSERT INTO users (id, uid, "updatedAt") VALUES ($1, $1, now())`, measuredUID)
	return client, snaps, exec
}

func store(t *testing.T, snaps *repository.SnapshotRepo, exchange string, stored time.Time, equity float64, rebuilt bool) {
	t.Helper()
	if err := snaps.Upsert(context.Background(), &repository.Snapshot{
		UserUID: measuredUID, Exchange: exchange, Label: "main", Timestamp: stored,
		TotalEquity: equity, RealizedBalance: equity, FromExternalRebuilder: rebuilt,
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
}

type signedDays struct {
	PeriodStart    string `json:"periodStart"`
	PeriodEnd      string `json:"periodEnd"`
	VerifiedFrom   string `json:"verifiedFrom"`
	MonthlyReturns []struct {
		Date      string  `json:"date"`
		NetReturn float64 `json:"netReturn"`
	} `json:"monthlyReturns"`
	DailyReturns []struct {
		Date               string  `json:"date"`
		NetReturn          float64 `json:"netReturn"`
		BenchmarkReturn    float64 `json:"benchmarkReturn"`
		CumulativeReturn   float64 `json:"cumulativeReturn"`
		VerifiabilityClass string  `json:"verifiabilityClass"`
	} `json:"dailyReturns"`
}

func signDays(t *testing.T, client pb.EnclaveServiceClient, start, end string) signedDays {
	t.Helper()
	rep, err := client.GenerateSignedReport(context.Background(), &pb.ReportRequest{
		UserUid: measuredUID, StartDate: start, EndDate: end, Benchmark: "SPY",
	})
	if err != nil || !rep.Success {
		t.Fatalf("report %s..%s: err=%v resp.Error=%q", start, end, err, rep.GetError())
	}
	var out signedDays
	if err := json.Unmarshal([]byte(rep.SignedPayload), &out); err != nil {
		t.Fatalf("signed payload: %v", err)
	}
	return out
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

// storeAlpacaWinter records an Alpaca account from 2025-12-19 to 2026-02-05:
// 1% a session, and a 0.2% revision every day the exchange is closed. It returns
// the equity held at the end of each day.
func storeAlpacaWinter(t *testing.T, snaps *repository.SnapshotRepo) map[string]float64 {
	t.Helper()
	equity, held := 10000.0, map[string]float64{}
	for day := utc("2025-12-19"); !day.After(utc("2026-02-05")); day = day.AddDate(0, 0, 1) {
		if closedIn(day) {
			equity *= 1.002
		} else {
			equity *= 1.01
		}
		held[day.Format("2006-01-02")] = equity
		store(t, snaps, "alpaca", day.AddDate(0, 0, 1), equity, day.Before(utc("2026-01-13")))
	}
	return held
}

func TestSignedReportCarriesTheDaysTheBrokerReports_DB(t *testing.T) {
	client, snaps, _ := measuredChain(t)
	held := storeAlpacaWinter(t, snaps)

	got := signDays(t, client, "2026-01-01", "2026-01-31")

	if got.PeriodStart[:10] != "2026-01-01" || got.PeriodEnd[:10] != "2026-01-31" {
		t.Errorf("period = %s..%s, want the month asked for", got.PeriodStart, got.PeriodEnd)
	}
	if n := len(got.DailyReturns); n != 31 || got.DailyReturns[0].Date != "2026-01-01" || got.DailyReturns[n-1].Date != "2026-01-31" {
		t.Fatalf("%d days, want the 31 of January", n)
	}
	growth := 1.0
	for _, d := range got.DailyReturns {
		day := utc(d.Date)
		growth *= 1 + d.NetReturn
		if closedIn(day) {
			if d.NetReturn != 0 || d.BenchmarkReturn != 0 {
				t.Errorf("%s: the exchange is closed, moved %v, benchmark %v", d.Date, d.NetReturn, d.BenchmarkReturn)
			}
			continue
		}
		if d.NetReturn < 0.0099 {
			t.Errorf("%s: session moved %v, want at least 1%%", d.Date, d.NetReturn)
		}
		before := day.AddDate(0, 0, -1)
		for closedIn(before) {
			before = before.AddDate(0, 0, -1)
		}
		if want := spyClose(day)/spyClose(before) - 1; !near(d.BenchmarkReturn, want) {
			t.Errorf("%s: benchmark %v, want the session's own %v", d.Date, d.BenchmarkReturn, want)
		}
		wantClass := signing.VerifiabilityClassLive
		if day.Before(utc("2026-01-13")) {
			wantClass = signing.VerifiabilityClassRebuilderService
		}
		if d.VerifiabilityClass != wantClass {
			t.Errorf("%s labelled %s, want %s", d.Date, d.VerifiabilityClass, wantClass)
		}
	}
	// From the close of 31 December, revised on the holiday, to the close of
	// 30 January, revised until Sunday.
	want := held["2026-02-01"]/held["2026-01-01"] - 1
	if !near(growth-1, want) || len(got.MonthlyReturns) != 1 || !near(got.MonthlyReturns[0].NetReturn, want) {
		t.Errorf("january = %v, monthly %+v, want %v", growth-1, got.MonthlyReturns, want)
	}
	if got.VerifiedFrom != "2026-01-13" {
		t.Errorf("verifiedFrom = %q, want the first day not rebuilt", got.VerifiedFrom)
	}
}

// Months put end to end make the whole record: no day falls between two reports.
func TestSignedMonthsAddUpToTheRecord_DB(t *testing.T) {
	client, snaps, _ := measuredChain(t)
	held := storeAlpacaWinter(t, snaps)

	growth := 1.0
	for _, period := range [][2]string{{"2025-12-19", "2025-12-31"}, {"2026-01-01", "2026-01-31"}, {"2026-02-01", "2026-02-05"}} {
		for _, d := range signDays(t, client, period[0], period[1]).DailyReturns {
			growth *= 1 + d.NetReturn
		}
	}
	// The first session is the record's starting point, with the weekend after it.
	if want := held["2026-02-05"] / held["2025-12-21"]; !near(growth, want) {
		t.Fatalf("months compound to %v, want %v", growth, want)
	}
}

// With no date asked for, the report and the time series the period picker
// reads start and end on the same described days.
func TestDefaultPeriodAndTimeSeriesAreOnMeasuredDays_DB(t *testing.T) {
	client, snaps, _ := measuredChain(t)
	storeAlpacaWinter(t, snaps)

	got := signDays(t, client, "", "")
	if got.PeriodStart[:10] != "2025-12-19" || got.PeriodEnd[:10] != "2026-02-05" {
		t.Errorf("default period = %s..%s, want 2025-12-19..2026-02-05", got.PeriodStart, got.PeriodEnd)
	}

	series, err := client.GetSnapshotTimeSeries(context.Background(), &pb.SnapshotTimeSeriesRequest{
		UserUid: measuredUID, StartDate: utc("2026-01-01").UnixMilli(), EndDate: utc("2026-01-31").UnixMilli(),
	})
	if err != nil {
		t.Fatalf("time series: %v", err)
	}
	var days []string
	for _, s := range series.Snapshots {
		days = append(days, time.UnixMilli(s.Timestamp).UTC().Format("2006-01-02"))
	}
	if len(days) != 31 || days[0] != "2026-01-01" || days[30] != "2026-01-31" {
		t.Errorf("time series = %v, want January", days)
	}
	if series.Snapshots[1].TotalEquity != series.Snapshots[2].TotalEquity || series.Snapshots[2].TotalEquity != series.Snapshots[3].TotalEquity {
		t.Errorf("the weekend of 3 January moved: %+v", series.Snapshots[1:4])
	}
}

// The period picker reads the whole record with a start alone, dated before any
// account: a cap on that request would leave every report without a range.
func TestTimeSeriesFromAStartAloneIsTheWholeRecord_DB(t *testing.T) {
	client, snaps, _ := measuredChain(t)
	store(t, snaps, "okx", utc("2016-03-02"), 1000, true)
	store(t, snaps, "okx", utc("2026-02-05"), 1100, false)

	series, err := client.GetSnapshotTimeSeries(context.Background(), &pb.SnapshotTimeSeriesRequest{
		UserUid: measuredUID, StartDate: utc("2000-01-01").UnixMilli(),
	})
	if err != nil {
		t.Fatalf("time series: %v", err)
	}
	var days []string
	for _, s := range series.Snapshots {
		days = append(days, time.UnixMilli(s.Timestamp).UTC().Format("2006-01-02"))
	}
	if len(days) != 2 || days[0] != "2016-03-01" || days[1] != "2026-02-04" {
		t.Errorf("time series = %v, want both days of the record", days)
	}
}

// A row the live sync wrote for IBKR is told from a statement by when it was
// written, which the stored date alone does not say.
func TestSignedReportTellsLiveIBKRRowsFromStatements_DB(t *testing.T) {
	client, snaps, exec := measuredChain(t)
	for _, r := range []struct {
		date, written string
		equity        float64
	}{
		{"2026-01-07", "2026-01-08 06:00", 1000},
		{"2026-01-08", "2026-01-09 06:00", 1010},
		{"2026-01-09", "2026-01-09 00:05", 1010}, // the statement of the 8th, read live
		{"2026-01-12", "2026-01-13 06:00", 1030},
	} {
		store(t, snaps, "ibkr", utc(r.date), r.equity, false)
		exec(`UPDATE snapshot_data SET "updatedAt" = $1::timestamp WHERE exchange = 'ibkr' AND timestamp = $2`, r.written, utc(r.date))
	}
	got := ""
	for _, d := range signDays(t, client, "2026-01-07", "2026-01-12").DailyReturns {
		got += fmt.Sprintf("%s %.4f ", d.Date, d.NetReturn)
	}
	if want := "2026-01-08 0.0100 2026-01-10 0.0000 2026-01-11 0.0000 2026-01-12 0.0198 "; got != want {
		t.Fatalf("days = %q, want %q", got, want)
	}
}

// A cached report is signed again when a row describing its last days changed,
// though that row is stored past the end of its period.
func TestCachedReportFollowsTheRowsOfItsLastDays_DB(t *testing.T) {
	client, snaps, _ := measuredChain(t)
	storeAlpacaWinter(t, snaps)

	before := signDays(t, client, "2026-01-05", "2026-01-30")
	time.Sleep(10 * time.Millisecond)
	store(t, snaps, "alpaca", utc("2026-02-02"), 99999, false)
	after := signDays(t, client, "2026-01-05", "2026-01-30")
	last := len(after.DailyReturns) - 1
	if near(before.DailyReturns[last].NetReturn, after.DailyReturns[last].NetReturn) {
		t.Fatal("served the report signed before its last session was revised")
	}
}

// Every annualised figure is stated on a 365-day year, so a year of statements
// must hold 365 days, and the index 365 days beside it. Each figure is computed
// again here from the signed days alone, as a reader would.
func TestAYearOfSessionsIsSignedAs365Days_DB(t *testing.T) {
	client, snaps, exec := measuredChain(t)
	equity, first, last := 10000.0, utc("2025-12-19"), utc("2026-02-05")
	for day := first; !day.After(last); day = day.AddDate(0, 0, 1) {
		if closedIn(day) {
			continue
		}
		equity *= 1 + 0.01*math.Sin(float64(day.YearDay()))
		store(t, snaps, "ibkr", day, equity, false)
	}
	exec(`UPDATE snapshot_data SET "updatedAt" = '2026-02-20 09:00'::timestamp`)

	rep, err := client.GenerateSignedReport(context.Background(), &pb.ReportRequest{
		UserUid: measuredUID, StartDate: "2025-12-19", EndDate: "2026-02-05", Benchmark: "SPY", IncludeRiskMetrics: true,
	})
	if err != nil || !rep.Success {
		t.Fatalf("report: err=%v resp.Error=%q", err, rep.GetError())
	}
	var signed struct {
		Metrics struct {
			Volatility, SharpeRatio, AnnualizationDays float64
			BenchmarkMetrics                           struct{ Alpha, TrackingError, InformationRatio float64 }
		} `json:"metrics"`
		DailyReturns []struct {
			Date                       string
			NetReturn, BenchmarkReturn float64
		} `json:"dailyReturns"`
	}
	if err := json.Unmarshal([]byte(rep.SignedPayload), &signed); err != nil {
		t.Fatalf("signed payload: %v", err)
	}

	if want := int(last.Sub(first).Hours() / 24); len(signed.DailyReturns) != want {
		t.Fatalf("%d signed days, want the %d of the calendar", len(signed.DailyReturns), want)
	}
	var account, index, active []float64
	for _, d := range signed.DailyReturns {
		if closedIn(utc(d.Date)) && (d.NetReturn != 0 || d.BenchmarkReturn != 0) {
			t.Errorf("%s: the exchange is closed, moved %v, benchmark %v", d.Date, d.NetReturn, d.BenchmarkReturn)
		}
		account, index, active = append(account, d.NetReturn), append(index, d.BenchmarkReturn), append(active, d.NetReturn-d.BenchmarkReturn)
	}
	avg := func(v []float64) (m float64) {
		for _, x := range v {
			m += x / float64(len(v))
		}
		return m
	}
	cov := func(a, b []float64) (c float64) {
		for i := range a {
			c += (a[i] - avg(a)) * (b[i] - avg(b)) / float64(len(a)-1)
		}
		return c
	}
	beta, year := cov(account, index)/cov(index, index), signed.Metrics.AnnualizationDays
	for _, c := range []struct {
		name      string
		got, want float64
	}{
		{"year", year, 365},
		{"volatility", signed.Metrics.Volatility, math.Sqrt(cov(account, account) * year)},
		{"sharpe", signed.Metrics.SharpeRatio, avg(account) / math.Sqrt(cov(account, account)) * math.Sqrt(year)},
		{"alpha", signed.Metrics.BenchmarkMetrics.Alpha, (avg(account) - beta*avg(index)) * year},
		{"tracking error", signed.Metrics.BenchmarkMetrics.TrackingError, math.Sqrt(cov(active, active) * year)},
		{"information ratio", signed.Metrics.BenchmarkMetrics.InformationRatio, avg(active) / math.Sqrt(cov(active, active)) * math.Sqrt(year)},
	} {
		if c.want == 0 || !near(c.got, c.want) {
			t.Errorf("%s = %v, want %v from the signed days", c.name, c.got, c.want)
		}
	}
}
