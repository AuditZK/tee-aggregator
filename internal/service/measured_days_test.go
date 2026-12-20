package service

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

type measuredDaysFixture struct {
	USHolidays []string `json:"usHolidays"`
	Cases      []struct {
		Name string `json:"name"`
		Rows []struct {
			Exchange    string    `json:"exchange"`
			Date        string    `json:"date"`
			WrittenAt   time.Time `json:"writtenAt"`
			Equity      float64   `json:"equity"`
			Deposits    float64   `json:"deposits"`
			Withdrawals float64   `json:"withdrawals"`
			Volume      float64   `json:"volume"`
		} `json:"rows"`
		Expect []measuredDay `json:"expect"`
	} `json:"cases"`
}

type measuredDay struct {
	Date        string  `json:"date"`
	Equity      float64 `json:"equity"`
	Deposits    float64 `json:"deposits"`
	Withdrawals float64 `json:"withdrawals"`
	Volume      float64 `json:"volume"`
}

func loadMeasuredDays(t *testing.T) measuredDaysFixture {
	t.Helper()
	raw, err := os.ReadFile("testdata/measured_days.json")
	if err != nil {
		t.Fatal(err)
	}
	var f measuredDaysFixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// The analytics run the same file, so a report and the dashboard agree.
func TestOnMeasuredDays(t *testing.T) {
	f := loadMeasuredDays(t)
	if len(f.Cases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			var rows []*repository.Snapshot
			for _, r := range c.Rows {
				rows = append(rows, &repository.Snapshot{Exchange: r.Exchange, Label: "main", Timestamp: ymd(r.Date), WrittenAt: r.WrittenAt,
					TotalEquity: r.Equity, RealizedBalance: r.Equity, Deposits: r.Deposits, Withdrawals: r.Withdrawals, TotalVolume: r.Volume})
			}
			var got []measuredDay
			for _, sn := range onMeasuredDays(rows) {
				got = append(got, measuredDay{dayKey(sn.Timestamp), sn.TotalEquity, sn.Deposits, sn.Withdrawals, sn.TotalVolume})
			}
			if !reflect.DeepEqual(got, c.Expect) {
				t.Fatalf("days\n got %+v\nwant %+v", got, c.Expect)
			}
			for i, r := range c.Rows {
				if !rows[i].Timestamp.Equal(ymd(r.Date)) || rows[i].TotalEquity != r.Equity || rows[i].Deposits != r.Deposits {
					t.Fatalf("stored row %d was modified: %+v", i, rows[i])
				}
			}
		})
	}
}

func TestUSMarketHolidaysMatchThePublishedCalendars(t *testing.T) {
	f := loadMeasuredDays(t)
	for _, year := range []string{"2022", "2025", "2026", "2027"} {
		var got, want []string
		for day := ymd(year + "-01-01"); day.Format("2006") == year; day = day.Add(dayLength) {
			if !isWeekend(day) && isUSMarketHoliday(day) {
				got = append(got, dayKey(day))
			}
		}
		for _, d := range f.USHolidays {
			if strings.HasPrefix(d, year) {
				want = append(want, d)
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %v, want %v", year, got, want)
		}
	}
}

func TestMeasuredDayTakesTheRateOfTheEquityItHolds(t *testing.T) {
	live := func(date string, equity, rate float64) *repository.Snapshot {
		return &repository.Snapshot{Exchange: "ibkr", Timestamp: ymd(date), WrittenAt: ymd(date).Add(5 * time.Minute), TotalEquity: equity,
			Breakdown: &repository.MarketBreakdown{Global: &repository.MarketMetrics{NativeCurrency: "EUR", FXRateToUSD: rate}}}
	}
	saturday, sunday := live("2026-12-05", 110, 1.1), live("2026-12-06", 120, 1.2)
	days := onMeasuredDays([]*repository.Snapshot{saturday, sunday})
	if days[0].TotalEquity != 120 || stampedRate(days[0]) != 1.2 {
		t.Fatalf("friday = %v at %v, want 120 at 1.2", days[0].TotalEquity, stampedRate(days[0]))
	}
	if stampedRate(saturday) != 1.1 {
		t.Fatal("the stored row was modified")
	}
}

// A period opens on what was held the day before it, a whole record on its
// own first day.
func TestReportDaysOpensAPeriodOnTheDayBefore(t *testing.T) {
	row := func(exchange, day string, equity float64) *repository.Snapshot {
		return &repository.Snapshot{Exchange: exchange, Timestamp: ymd(day), TotalEquity: equity, Deposits: 7, TotalVolume: 9}
	}
	days := []*repository.Snapshot{
		row("kraken", "2025-12-01", 1), // silent too long: gone before the period
		row("bybit", "2025-12-30", 50), // never back: gone before the period
		row("ibkr", "2025-12-30", 100), // last day known before the opening
		row("okx", "2025-12-30", 190), row("okx", "2025-12-31", 200),
		row("okx", "2026-01-01", 210), row("ibkr", "2026-01-02", 110), row("okx", "2026-01-02", 220), row("okx", "2026-01-06", 230), row("okx", "2026-01-07", 240),
	}
	kept := reportDays(days, ymd("2026-01-01"), ymd("2026-01-06"))
	var got []string
	for _, sn := range kept {
		got = append(got, dayKey(sn.Timestamp)+" "+sn.Exchange)
		if sn.Timestamp.Equal(ymd("2025-12-31")) && (booksFlow(sn) || sn.TotalVolume != 0) {
			t.Errorf("opening row carries the day's flows or activity: %+v", sn)
		}
	}
	want := map[string]bool{"2025-12-31 ibkr": true, "2025-12-31 okx": true, "2026-01-01 okx": true, "2026-01-02 ibkr": true, "2026-01-02 okx": true, "2026-01-06 okx": true}
	if len(got) != len(want) {
		t.Fatalf("days = %v", got)
	}
	for _, g := range got {
		if !want[g] {
			t.Fatalf("days = %v", got)
		}
	}
	if whole := reportDays(days[2:], ymd("2025-12-30"), ymd("2026-01-03")); !whole[0].Timestamp.Equal(ymd("2025-12-30")) {
		t.Fatal("a whole record has no day before it")
	}
}
