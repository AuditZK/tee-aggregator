package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// maxBenchmarkResponseBytes caps the benchmark-service response read
	// (BENCH-02). The series feeds the SIGNED report, so an unbounded decode
	// is both a memory-DoS vector and a poisoning surface. 4 MiB sits far
	// above any legitimate daily series and bounds the enclave heap.
	maxBenchmarkResponseBytes = 4 << 20

	// maxBenchmarkPoints bounds the decoded series length independently of the
	// byte cap. 20 000 daily points is ~54 years — well beyond any real window.
	maxBenchmarkPoints = 20_000
)

// BenchmarkMetrics holds computed benchmark comparison metrics.
type BenchmarkMetrics struct {
	BenchmarkName    string  `json:"benchmark_name"`
	BenchmarkReturn  float64 `json:"benchmark_return"`
	Alpha            float64 `json:"alpha"`
	Beta             float64 `json:"beta"`
	InformationRatio float64 `json:"information_ratio"`
	TrackingError    float64 `json:"tracking_error"`
	Correlation      float64 `json:"correlation"`
}

// BenchmarkService fetches benchmark data and calculates relative metrics.
//
// Benchmark prices come exclusively from the central benchmark-service
// (BENCHMARK_SERVICE_URL): the enclave never talks to market-data providers
// (Yahoo, CoinGecko, Binance...) directly, so the whole platform consumes a
// single price series per benchmark.
type BenchmarkService struct {
	httpClient    *http.Client
	baseURL       string
	internalToken string

	// fxCache holds the final FX rates already read (fx.go).
	fxCache fxCache
}

// NewBenchmarkService creates a new benchmark service. baseURL is the
// benchmark-service root URL (BENCHMARK_SERVICE_URL); when empty, Calculate
// fails with a clear error and the report service falls back to reports without
// benchmark metrics. internalToken (BENCHMARK_INTERNAL_TOKEN), when non-empty,
// is sent as X-Internal-Token to authenticate the fetch (BENCH-01).
func NewBenchmarkService(baseURL, internalToken string) *BenchmarkService {
	return &BenchmarkService{
		httpClient:    &http.Client{Timeout: 15 * time.Second},
		baseURL:       strings.TrimRight(baseURL, "/"),
		internalToken: internalToken,
	}
}

// benchmarkStart is where the closes of a report starting on day are read from:
// the return of its first session needs the close of the one before, which a
// run of closed days can push back.
func benchmarkStart(day time.Time) time.Time {
	if day.IsZero() {
		return day
	}
	return day.Add(-measuredDayReach)
}

// DailyReturnsByDate fetches the benchmark's daily return series from the
// central benchmark-service, keyed by date ("YYYY-MM-DD", the day the return
// realizes on). Returns are decimals, the same unit as the report's daily
// netReturn, so callers can enrich per-day data directly.
func (s *BenchmarkService) DailyReturnsByDate(ctx context.Context, benchmark string, startDate, endDate time.Time) (map[string]float64, error) {
	return s.dailyReturnsIn(ctx, benchmark, startDate, endDate, nil, "USD")
}

// DailyReturnsByDateIn is DailyReturnsByDate with the closes valued in ccy, so
// a report computed in ccy compares its returns with the benchmark's in the
// same currency rather than mixing a currency move into alpha and beta.
func (s *BenchmarkService) DailyReturnsByDateIn(ctx context.Context, benchmark string, startDate, endDate time.Time, rates fxRates, ccy string) (map[string]float64, error) {
	return s.dailyReturnsIn(ctx, benchmark, startDate, endDate, rates, ccy)
}

func (s *BenchmarkService) dailyReturnsIn(ctx context.Context, benchmark string, startDate, endDate time.Time, rates fxRates, ccy string) (map[string]float64, error) {
	points, err := s.fetchBenchmarkSeries(ctx, benchmark, startDate, endDate)
	if err != nil {
		return nil, fmt.Errorf("fetch benchmark data: %w", err)
	}
	if ccy != "USD" {
		points = benchPointsIn(points, rates, ccy)
	}
	if len(points) < 2 {
		return nil, fmt.Errorf("insufficient benchmark data for %s", benchmark)
	}

	series := make(map[string]float64, len(points)-1)
	for i := 1; i < len(points); i++ {
		if points[i-1].close > 0 {
			series[points[i].date] = (points[i].close - points[i-1].close) / points[i-1].close
		}
	}
	return series, nil
}

// alignWithIndex pairs the days of a report with the index's own, over the span
// the index covers. A day without a close is a closed market: the index returned
// 0 while the account may have moved. Leaving those days out kept 251 sessions
// a year of a stock index and annualised them as 365 days.
func alignWithIndex(days []dailyReturn, index map[string]float64) (portfolio, benchmark []float64) {
	first, last := "", ""
	for day := range index {
		if first == "" || day < first {
			first = day
		}
		if day > last {
			last = day
		}
	}
	for _, d := range days {
		if first != "" && d.date >= first && d.date <= last {
			portfolio = append(portfolio, d.netReturn)
			benchmark = append(benchmark, index[d.date])
		}
	}
	return portfolio, benchmark
}

// CalculateFromSeries computes benchmark comparison metrics from two
// date-aligned daily return series (decimals). benchmark is only used to
// label the result.
func (s *BenchmarkService) CalculateFromSeries(portfolioReturns, benchReturns []float64, benchmark string) (*BenchmarkMetrics, error) {
	if len(portfolioReturns) < 5 || len(benchReturns) < 5 {
		return nil, fmt.Errorf("need at least 5 aligned data points for benchmark comparison")
	}

	// Align lengths (defensive — callers align by date already)
	n := len(portfolioReturns)
	if len(benchReturns) < n {
		n = len(benchReturns)
	}
	pReturns := portfolioReturns[:n]
	bReturns := benchReturns[:n]

	// Calculate means
	pMean := mean(pReturns)
	bMean := mean(bReturns)

	// Calculate Beta = Cov(P, B) / Var(B)
	var covPB, varB float64
	for i := 0; i < n; i++ {
		dp := pReturns[i] - pMean
		db := bReturns[i] - bMean
		covPB += dp * db
		varB += db * db
	}
	covPB /= float64(n)
	varB /= float64(n)

	beta := 0.0
	if varB > 0 {
		beta = covPB / varB
	}

	// Every annualisation below scales by daysPerYear (365), the basis the
	// rest of the enclave uses and the one the signed report declares as
	// annualization_days. Alpha, tracking error and the information ratio
	// used to run on a 252-day equity-market year while the volatility and
	// Sharpe printed beside them ran on 365, which made the two halves of a
	// Pro report incomparable.

	// Alpha (annualized) = annualized(P) - Beta * annualized(B)
	annP := pMean * daysPerYear
	annB := bMean * daysPerYear
	alpha := annP - beta*annB

	// Tracking Error = StdDev(P - B) annualized
	excessReturns := make([]float64, n)
	for i := 0; i < n; i++ {
		excessReturns[i] = pReturns[i] - bReturns[i]
	}
	te := stddev(excessReturns) * math.Sqrt(daysPerYear)

	// Information Ratio = Mean(excess) / StdDev(excess) * sqrt(365).
	// (Equivalent to Mean(excess)*sqrt(365) / StdDev(excess)*sqrt(365) with
	// the two sqrt(365) factors cancelled.)
	ir := 0.0
	if te > 0 {
		ir = mean(excessReturns) / stddev(excessReturns) * math.Sqrt(daysPerYear)
	}

	// Correlation = Cov(P, B) / (StdDev(P) * StdDev(B))
	sdP := stddev(pReturns)
	sdB := stddev(bReturns)
	corr := 0.0
	if sdP > 0 && sdB > 0 {
		corr = covPB / (sdP * sdB)
	}

	// Total benchmark return (compounded)
	benchTotal := 1.0
	for _, r := range bReturns {
		benchTotal *= (1 + r)
	}
	benchTotal -= 1

	return &BenchmarkMetrics{
		BenchmarkName:    benchmark,
		BenchmarkReturn:  benchTotal,
		Alpha:            alpha,
		Beta:             beta,
		InformationRatio: ir,
		TrackingError:    te,
		Correlation:      corr,
	}, nil
}

// benchPoint is one daily close from the benchmark-service series.
type benchPoint struct {
	date  string // YYYY-MM-DD
	close float64
}

// fetchBenchmarkSeries fetches the daily close series from the central
// benchmark-service. Symbol aliases (BTC-USD -> BTCUSDT...) are resolved by
// the benchmark-service itself.
func (s *BenchmarkService) fetchBenchmarkSeries(ctx context.Context, benchmark string, startDate, endDate time.Time) ([]benchPoint, error) {
	if s.baseURL == "" {
		return nil, fmt.Errorf("BENCHMARK_SERVICE_URL not configured")
	}

	reqURL := fmt.Sprintf(
		"%s/api/v1/benchmarks/%s/daily?startDate=%s&endDate=%s",
		s.baseURL,
		url.PathEscape(benchmark),
		startDate.Format("2006-01-02"),
		endDate.Format("2006-01-02"),
	)

	req, err := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "TrackRecord-Enclave/1.0")
	req.Header.Set("Accept", "application/json")
	// BENCH-01: authenticate the fetch so this signed-report input can't be
	// served by an unauthenticated / MITM source. Only sent when configured —
	// dev/test benchmark stacks run without a token.
	if s.internalToken != "" {
		req.Header.Set("X-Internal-Token", s.internalToken)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("benchmark-service request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("benchmark-service returned %d for %s", resp.StatusCode, benchmark)
	}

	var result struct {
		Success bool   `json:"success"`
		Error   string `json:"error"`
		Data    struct {
			Symbol string `json:"symbol"`
			Data   []struct {
				Date          string  `json:"date"`
				Close         float64 `json:"close"`
				AdjustedClose float64 `json:"adjustedClose"`
			} `json:"data"`
		} `json:"data"`
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBenchmarkResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("benchmark-service read: %w", err)
	}
	if int64(len(body)) > maxBenchmarkResponseBytes {
		return nil, fmt.Errorf("benchmark-service response exceeds %d bytes for %s", maxBenchmarkResponseBytes, benchmark)
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("benchmark-service decode: %w", err)
	}

	if !result.Success {
		return nil, fmt.Errorf("benchmark-service error for %s: %s", benchmark, result.Error)
	}

	if len(result.Data.Data) > maxBenchmarkPoints {
		return nil, fmt.Errorf("benchmark-service returned too many points (%d > %d) for %s",
			len(result.Data.Data), maxBenchmarkPoints, benchmark)
	}

	if len(result.Data.Data) < 2 {
		return nil, fmt.Errorf("insufficient benchmark data for %s", benchmark)
	}

	points := make([]benchPoint, 0, len(result.Data.Data))
	for _, p := range result.Data.Data {
		price := p.AdjustedClose
		if price <= 0 {
			price = p.Close
		}
		if price > 0 {
			points = append(points, benchPoint{date: p.Date, close: price})
		}
	}

	return points, nil
}

// mean and stddev helper functions are defined in metrics.go
