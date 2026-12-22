package service

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

// A stored row is stamped 00:00 UTC and holds the equity read at that instant,
// which is the close of the day before. Read with its stored date, Friday's
// move shows on Saturday, the last day of a month counts in the next one, and
// a benchmark is compared with the wrong session. Everything a report states
// goes through onMeasuredDays first: a snapshot dated D then holds day D.
//
// The dashboard applies the same rule (analytics-service
// src/lib/measured-days.ts), and both run the cases of
// testdata/measured_days.json. Change one, change the other.

const dayLength = 24 * time.Hour

// measuredDayReach is how far past a day the rows describing it can be
// stored: the longest run of closed days, and the row that ends it.
const measuredDayReach = 7 * dayLength

func isWeekend(day time.Time) bool {
	return day.Weekday() == time.Saturday || day.Weekday() == time.Sunday
}

// extraMarketClosures are the closures the yearly calendar does not give.
var extraMarketClosures = map[string]bool{"2025-01-09": true}

// nthWeekday is the nth given weekday of a month, n = -1 for the last.
func nthWeekday(year int, month time.Month, weekday time.Weekday, n int) time.Time {
	if n < 0 {
		last := time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC)
		return last.AddDate(0, 0, -((int(last.Weekday()) - int(weekday) + 7) % 7))
	}
	first := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
	return first.AddDate(0, 0, (int(weekday)-int(first.Weekday())+7)%7+7*(n-1))
}

// goodFriday is two days before Easter Sunday (Gregorian computus).
func goodFriday(year int) time.Time {
	a, b, c := year%19, year/100, year%100
	h := (19*a + b - b/4 - (b-(b+8)/25+1)/3 + 15) % 30
	l := (32 + 2*(b%4) + 2*(c/4) - h - c%4) % 7
	m := (a + 11*h + 22*l) / 451
	n := h + l - 7*m + 114
	return time.Date(year, time.Month(n/31), n%31+1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, -2)
}

// isUSMarketHoliday reports a US stock exchange holiday, observed on the
// Friday or Monday beside a weekend.
func isUSMarketHoliday(day time.Time) bool {
	if extraMarketClosures[dayKey(day)] {
		return true
	}
	year := day.Year()
	observed := func(month time.Month, d int) time.Time {
		at := time.Date(year, month, d, 0, 0, 0, 0, time.UTC)
		switch at.Weekday() {
		case time.Saturday:
			return at.AddDate(0, 0, -1)
		case time.Sunday:
			return at.AddDate(0, 0, 1)
		}
		return at
	}
	// A New Year's Day on a Saturday is not observed: the Friday trades. Its
	// observed day falls in the year before, which never matches here.
	for _, holiday := range []time.Time{
		observed(time.January, 1),
		nthWeekday(year, time.January, time.Monday, 3),
		nthWeekday(year, time.February, time.Monday, 3),
		goodFriday(year),
		nthWeekday(year, time.May, time.Monday, -1),
		observed(time.June, 19),
		observed(time.July, 4),
		nthWeekday(year, time.September, time.Monday, 1),
		nthWeekday(year, time.November, time.Thursday, 4),
		observed(time.December, 25),
	} {
		if holiday.Equal(day) {
			return true
		}
	}
	return false
}

func isUSMarketClosed(day time.Time) bool { return isWeekend(day) || isUSMarketHoliday(day) }

func previousDay(day time.Time, skip func(time.Time) bool) time.Time {
	day = day.Add(-dayLength)
	for skip(day) {
		day = day.Add(-dayLength)
	}
	return day
}

func onDay(day time.Time, sn *repository.Snapshot) *repository.Snapshot {
	c := *sn
	c.Timestamp = day
	return &c
}

// takeBalances gives sn the balances of the same account read later, with the
// rate they were converted at.
func takeBalances(sn, later *repository.Snapshot) {
	sn.TotalEquity = later.TotalEquity
	sn.RealizedBalance = later.RealizedBalance
	sn.UnrealizedPnL = later.UnrealizedPnL
	// A day is labelled after everything its equity comes from.
	sn.FromExternalRebuilder = sn.FromExternalRebuilder || later.FromExternalRebuilder
	if stampedRate(later) == 0 || sn.Breakdown == nil || sn.Breakdown.Global == nil {
		return
	}
	breakdown, global := *sn.Breakdown, *sn.Breakdown.Global
	global.NativeCurrency = later.Breakdown.Global.NativeCurrency
	global.FXRateToUSD = later.Breakdown.Global.FXRateToUSD
	breakdown.Global = &global
	sn.Breakdown = &breakdown
}

func addFlows(sn, other *repository.Snapshot) {
	sn.Deposits += other.Deposits
	sn.Withdrawals += other.Withdrawals
}

func dropFlows(sn *repository.Snapshot) { sn.Deposits, sn.Withdrawals = 0, 0 }

func dropActivity(sn *repository.Snapshot) {
	sn.TotalTrades, sn.TotalVolume, sn.TotalFees = 0, 0, 0
	sn.Breakdown = withEntries(sn.Breakdown, func(m repository.MarketMetrics) repository.MarketMetrics {
		return repository.MarketMetrics{Equity: m.Equity, AvailableMargin: m.AvailableMargin,
			NativeCurrency: m.NativeCurrency, FXRateToUSD: m.FXRateToUSD}
	})
}

// withEntries returns a copy of b whose entries, global included, went through f.
func withEntries(b *repository.MarketBreakdown, f func(repository.MarketMetrics) repository.MarketMetrics) *repository.MarketBreakdown {
	if b == nil {
		return nil
	}
	out := *b
	for _, entry := range []**repository.MarketMetrics{&out.Stocks, &out.Spot, &out.Swap, &out.Futures, &out.Options,
		&out.Margin, &out.Earn, &out.CFD, &out.Forex, &out.Commodities, &out.Global} {
		if *entry != nil {
			m := f(**entry)
			*entry = &m
		}
	}
	return &out
}

// isLiveStatementRow tells the row the live sync writes for IBKR at 00:00 from
// a statement. Its write stamp falls on its own date, when a statement is
// always written later. IBKR publishes no weekend statement.
func isLiveStatementRow(sn *repository.Snapshot) bool {
	if isWeekend(truncDay(sn.Timestamp)) {
		return true
	}
	return !sn.IsHistorical && truncDay(sn.WrittenAt).Equal(truncDay(sn.Timestamp))
}

// ibkrDays dates IBKR rows. A statement keeps its own day. A live row holds
// the last statement published, the one of the business day before: it yields
// to that statement, or stands in for it. A weekend row stays as a day where
// nothing moved.
func ibkrDays(rows []*repository.Snapshot) []*repository.Snapshot {
	statements := make(map[time.Time]bool)
	days := make(map[time.Time]*repository.Snapshot, len(rows))
	for _, sn := range rows {
		if !isLiveStatementRow(sn) {
			day := truncDay(sn.Timestamp)
			statements[day] = true
			days[day] = onDay(day, sn)
		}
	}

	var flat []*repository.Snapshot
	for i, sn := range rows {
		if !isLiveStatementRow(sn) {
			continue
		}
		stored := truncDay(sn.Timestamp)
		day := previousDay(stored, isWeekend)
		held, ok := days[day]
		if !ok {
			days[day] = onDay(day, sn)
			continue
		}
		repeatsFlows := sn.Deposits == held.Deposits && sn.Withdrawals == held.Withdrawals
		if booksFlow(sn) && !repeatsFlows {
			takeBalances(held, sn)
			addFlows(held, sn)
		} else if !statements[day] {
			takeBalances(held, sn)
		}
		// The last row's own day is not over.
		if isWeekend(stored) && i < len(rows)-1 {
			flat = append(flat, sn)
		}
	}
	for _, sn := range flat {
		day := truncDay(sn.Timestamp)
		still := onDay(day, days[previousDay(day, isWeekend)])
		still.IsHistorical, still.FromExternalRebuilder = sn.IsHistorical, sn.FromExternalRebuilder
		dropFlows(still)
		dropActivity(still)
		days[day] = still
	}

	out := make([]*repository.Snapshot, 0, len(days))
	for _, sn := range days {
		out = append(out, sn)
	}
	return out
}

// alpacaDays gives a session the moves of the closed days after it. Alpaca
// keeps revising the equity of a closed session over the weekend and on
// holidays: the session takes the last value read before the next one, and the
// closed days stay as days where nothing moved, so neither the total return nor
// the number of days changes. rows are already on the day before their date.
func alpacaDays(rows []*repository.Snapshot) []*repository.Snapshot {
	out := make([]*repository.Snapshot, 0, len(rows))
	session := -1
	var carried repository.Snapshot
	for _, sn := range rows {
		if !isUSMarketClosed(sn.Timestamp) {
			addFlows(sn, &carried)
			dropFlows(&carried)
			out = append(out, sn)
			session = len(out) - 1
			continue
		}
		before := previousDay(sn.Timestamp, isUSMarketClosed)
		switch {
		case session >= 0 && out[session].Timestamp.Equal(before):
			addFlows(out[session], sn)
			dropFlows(sn)
			out = append(out, sn)
			for _, day := range out[session : len(out)-1] {
				takeBalances(day, sn)
			}
		case len(out) > 0 && out[len(out)-1].Timestamp.Before(before):
			sn.Timestamp = before
			out = append(out, sn)
			session = len(out) - 1
		case len(out) > 0:
			// The account opened on a closed day: no session to give the move
			// to yet, the first one takes it.
			addFlows(&carried, sn)
			dropFlows(sn)
			takeBalances(sn, out[len(out)-1])
			out = append(out, sn)
		default:
			out = append(out, sn)
		}
	}
	return out
}

// onMeasuredDays returns stored rows dated by the day they describe, sorted.
// It takes whole histories, before any cut by date: a day can need the rows
// around it. The rows given are left as they are.
func onMeasuredDays(rows []*repository.Snapshot) []*repository.Snapshot {
	byConnection := make(map[string][]*repository.Snapshot)
	var order []string
	for _, sn := range rows {
		key := snapshotConnectionKey(sn.Exchange, sn.Label)
		if byConnection[key] == nil {
			order = append(order, key)
		}
		byConnection[key] = append(byConnection[key], sn)
	}

	out := make([]*repository.Snapshot, 0, len(rows))
	for _, key := range order {
		stored := byConnection[key]
		sortByDay(stored)
		exchange := strings.ToLower(strings.TrimSpace(stored[0].Exchange))
		if exchange == "ibkr" {
			out = append(out, withClosedDays(ibkrDays(stored))...)
			continue
		}
		days := make([]*repository.Snapshot, len(stored))
		for i, sn := range stored {
			days[i] = onDay(truncDay(sn.Timestamp).Add(-dayLength), sn)
		}
		if exchange == "alpaca" {
			days = withClosedDays(alpacaDays(days))
		}
		out = append(out, days...)
	}
	sortByDay(out)
	return out
}

// longestClosure is the widest distance between two sessions of a US exchange:
// a weekend with a holiday beside it.
const longestClosure = 4 * dayLength

// withClosedDays adds the days the exchange was closed and no row was stored
// for, as days where nothing moved. A history read back from statements has
// none, when the live sync writes one every day: on 260 days a year instead of
// 365, the volatility and the Sharpe ratio come out too high. A session without
// a row, or a longer silence, is missing data and stays missing.
func withClosedDays(days []*repository.Snapshot) []*repository.Snapshot {
	sortByDay(days)
	out := make([]*repository.Snapshot, 0, len(days))
	for i, sn := range days {
		if i > 0 && sn.Timestamp.Sub(days[i-1].Timestamp) <= longestClosure {
			for day := days[i-1].Timestamp.Add(dayLength); day.Before(sn.Timestamp); day = day.Add(dayLength) {
				if !isUSMarketClosed(day) {
					continue
				}
				still := onDay(day, days[i-1])
				dropFlows(still)
				dropActivity(still)
				out = append(out, still)
			}
		}
		out = append(out, sn)
	}
	return out
}

func sortByDay(rows []*repository.Snapshot) {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Timestamp.Before(rows[j].Timestamp) })
}

// storedDaysUntil reads every stored row that can describe a day up to end.
func storedDaysUntil(ctx context.Context, repo *repository.SnapshotRepo, userUID string, end time.Time) ([]*repository.Snapshot, error) {
	return repo.GetByUserAndDateRange(ctx, userUID, time.Unix(0, 0).UTC(), end.UTC().Add(measuredDayReach))
}

// MeasuredSnapshots reads the days a user's connections describe from start to
// end, both included.
func MeasuredSnapshots(ctx context.Context, repo *repository.SnapshotRepo, userUID string, start, end time.Time) ([]*repository.Snapshot, error) {
	start, end = start.UTC(), end.UTC()
	rows, err := storedDaysUntil(ctx, repo, userUID, end)
	if err != nil {
		return nil, err
	}
	days := onMeasuredDays(rows)
	kept := days[:0]
	for _, sn := range days {
		if !sn.Timestamp.Before(start) && !sn.Timestamp.After(end) {
			kept = append(kept, sn)
		}
	}
	return kept, nil
}

// reportDays keeps the days of a period, and opens it on what each connection
// held the day before, so the first day's move counts: a year starts from the
// close of 31 December. Nothing precedes the first day of a record, which stays
// its starting point. days are sorted.
func reportDays(days []*repository.Snapshot, start, end time.Time) []*repository.Snapshot {
	start = truncDay(start)
	opening := start.Add(-dayLength)
	held := make(map[string]*repository.Snapshot)
	back := make(map[string]time.Time)
	var kept []*repository.Snapshot
	for _, sn := range days {
		key := snapshotConnectionKey(sn.Exchange, sn.Label)
		switch {
		case sn.Timestamp.Before(start):
			held[key] = sn
		case !sn.Timestamp.After(end):
			kept = append(kept, sn)
			if _, seen := back[key]; !seen {
				back[key] = sn.Timestamp
			}
		}
	}
	if len(kept) == 0 {
		return nil
	}
	last := kept[len(kept)-1].Timestamp
	for key, sn := range held {
		// In a silence longer than this, a connection has left the series.
		until, returns := back[key]
		if !returns {
			until = last
		}
		if sn.Timestamp.Before(opening) && until.Sub(sn.Timestamp) > staleConnectionDays*dayLength {
			continue
		}
		at := onDay(opening, sn)
		dropFlows(at)
		dropActivity(at)
		kept = append(kept, at)
	}
	sortByDay(kept)
	return kept
}
