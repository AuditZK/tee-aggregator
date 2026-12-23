package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

// The rule is checked against the zone database, hour by hour over years.
func TestIGBritishSummerTimeFollowsTheLondonZone(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Skipf("no zone database: %v", err)
	}
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for at := start; at.Year() < 2031; at = at.Add(time.Hour) {
		_, offset := at.In(london).Zone()
		if got := igBritishSummerTime(at); got != (offset == 3600) {
			t.Fatalf("%s: summer time = %v, the zone says offset %d", at.Format(time.RFC3339), got, offset)
		}
	}
}

func TestIGLedgerBoundIsALondonWallClock(t *testing.T) {
	for utc, want := range map[string]string{
		"2026-12-02T23:30:00": "2026-12-02T23:30:00",
		"2026-07-15T23:30:00": "2026-07-16T00:30:00",
		"2027-03-28T00:59:59": "2027-03-28T00:59:59",
		"2027-03-28T01:00:00": "2027-03-28T02:00:00",
		"2026-10-25T00:59:59": "2026-10-25T01:59:59",
		"2026-10-25T01:00:00": "2026-10-25T01:00:00",
	} {
		at, _ := time.Parse(igTimeFormat, utc)
		if got := igLedgerBound(at); got != want {
			t.Errorf("bound of %s = %s, want %s", utc, got, want)
		}
	}
}

// igLondonLedger serves a ledger the way IG does: the bounds are London
// wall-clock times, the lines are dated in UTC.
func igLondonLedger(t *testing.T, lines []IGRawTransaction) *IG {
	t.Helper()
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Skipf("no zone database: %v", err)
	}
	return newIGTest(t, false, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/session":
			igWriteSession(w)
		case "/accounts":
			_, _ = w.Write([]byte(igTestAccountsJSON))
		case "/history/transactions":
			from, _ := time.ParseInLocation(igTimeFormat, r.URL.Query().Get("from"), london)
			to, _ := time.ParseInLocation(igTimeFormat, r.URL.Query().Get("to"), london)
			var out []IGRawTransaction
			for _, l := range lines {
				at, _ := time.Parse(igTimeFormat, l.DateUTC)
				if !at.Before(from) && !at.After(to) {
					out = append(out, l)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"transactions": out, "metaData": map[string]any{"pageData": map[string]any{"totalPages": 1}}})
		}
	})
}

// A summer read ending at midnight UTC: the deal closed at 23:30 belongs to
// it. With the bounds written in UTC, IG read the end as 23:00 UTC, and the
// next day's read, which starts at midnight, never saw the deal either.
func TestIGSummerReadHoldsItsLastHour(t *testing.T) {
	day := time.Date(2026, 7, 15, 0, 0, 0, 0, time.UTC)
	ig := igLondonLedger(t, []IGRawTransaction{
		igDealTx("Synthetic Index", "+1", "100", "150", "E50", day.Add(23*time.Hour), day.Add(23*time.Hour+30*time.Minute)),
		igDealTx("Synthetic Index", "+1", "100", "120", "E20", day.Add(-2*time.Hour), day.Add(-30*time.Minute)),
	})

	trades, err := ig.GetTrades(context.Background(), day, day.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 || !near(trades[0].RealizedPnL, 50) {
		t.Fatalf("got %d trades, want the one closed at 23:30 and not the one closed before the window", len(trades))
	}
}

func TestIGWinterReadKeepsItsWindow(t *testing.T) {
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ig := igLondonLedger(t, []IGRawTransaction{
		igDealTx("Synthetic Index", "+1", "100", "150", "E50", day.Add(23*time.Hour), day.Add(23*time.Hour+30*time.Minute)),
		igDealTx("Synthetic Index", "+1", "100", "120", "E20", day.Add(-2*time.Hour), day.Add(-30*time.Minute)),
	})

	trades, err := ig.GetTrades(context.Background(), day, day.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 || !near(trades[0].RealizedPnL, 50) {
		t.Fatalf("got %d trades, want the one closed at 23:30", len(trades))
	}
}

// The hour read ahead of the window is not handed to any reader: a deal closed
// in it would otherwise price the point value of the window's own deals.
func TestIGPaddedHourStaysOutOfTheRead(t *testing.T) {
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ig := igLondonLedger(t, []IGRawTransaction{
		igDealTx("Synthetic Index", "+1", "100", "150", "E50", day.Add(2*time.Hour), day.Add(3*time.Hour)),
		igDealTx("Synthetic Index", "+1", "100", "120", "E40", day.Add(-2*time.Hour), day.Add(-30*time.Minute)),
	})

	raw, err := ig.RawTransactions(context.Background(), day, day.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("RawTransactions: %v", err)
	}
	if len(raw) != 1 {
		t.Fatalf("got %d lines, want the one inside the window", len(raw))
	}

	trades, err := ig.GetTrades(context.Background(), day, day.Add(24*time.Hour))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	if len(trades) != 1 || !near(trades[0].Multiplier, 1) {
		t.Fatalf("got %d trades; want one priced by its own deal only", len(trades))
	}
}
