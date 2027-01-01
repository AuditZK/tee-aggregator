package connector

import (
	"math"
	"sort"
	"strconv"
	"time"
)

// MT5 DEAL_TYPE and deal entry values, as the terminal reads them.
const (
	mtDealBuy     = 0
	mtDealSell    = 1
	mtDealBalance = 2
	mtDealCredit  = 3
	mtDealBonus   = 6

	mtDealAgentDaily   = 10
	mtDealAgentMonthly = 11

	mtEntryIn    = 0
	mtEntryOut   = 1
	mtEntryInOut = 2
	mtEntryOutBy = 3
)

// mtLotUnit is the server's volume unit: a hundred-millionth of a lot.
const mtLotUnit = 1e8

// mtDeal is a history deal as the bridge serves it, Time on the server clock.
type mtDeal struct {
	Ticket       int64   `json:"ticket"`
	Time         int64   `json:"time"`
	TimeMs       int     `json:"time_ms"`
	Symbol       string  `json:"symbol"`
	Type         int     `json:"type"`
	Entry        int     `json:"entry"`
	Price        float64 `json:"price"`
	Volume       float64 `json:"volume"`
	Profit       float64 `json:"profit"`
	RateProfit   float64 `json:"rate_profit"`
	RateMargin   float64 `json:"rate_margin"`
	Commission   float64 `json:"commission"`
	Swap         float64 `json:"swap"`
	Fee          float64 `json:"fee"`
	PositionID   int64   `json:"position_id"`
	ContractSize float64 `json:"contract_size"`

	at time.Time
}

func (d *mtDeal) isTrade() bool { return d.Type == mtDealBuy || d.Type == mtDealSell }

// isCapital reports a deposit, a withdrawal, a credit movement or an agent
// commission, which other people's trading pays. Credit counts: it is in the
// equity, so a grant left out of the flows would read as a gain. A charge, a
// correction, interest or a dividend is neither capital nor a trade and stays
// in the return.
func (d *mtDeal) isCapital() bool {
	switch d.Type {
	case mtDealBalance, mtDealCredit, mtDealBonus, mtDealAgentDaily, mtDealAgentMonthly:
		return true
	}
	return false
}

// cash is what the deal moved on the balance, or on the credit for a credit
// deal.
func (d *mtDeal) cash() float64 { return d.Profit + d.Commission + d.Swap + d.Fee }

// financing is what the deal moved on the balance beside a trade's result and
// commission, and beside capital: swap, charges, interest, dividends, tax.
func (d *mtDeal) financing() float64 {
	switch {
	case d.isTrade():
		return d.Swap
	case d.isCapital():
		return 0
	}
	return d.cash()
}

// notional is the value traded in the account currency, or price times lots
// for a deal that does not state its contract or its rate.
func (d *mtDeal) notional() float64 {
	if v := d.Price * d.Volume * d.ContractSize * d.RateProfit; v != 0 {
		return v
	}
	return d.Price * d.Volume
}

func (d *mtDeal) positionKey() string {
	if d.PositionID != 0 {
		return strconv.FormatInt(d.PositionID, 10)
	}
	return "symbol:" + d.Symbol
}

// mtCreditTypes says which deal types feed the credit rather than the balance.
type mtCreditTypes struct {
	bonus bool
}

func (c mtCreditTypes) has(dealType int) bool {
	return dealType == mtDealCredit || (c.bonus && dealType == mtDealBonus)
}

func (c mtCreditTypes) String() string {
	if c.bonus {
		return "credit+bonus"
	}
	return "credit"
}

// mtIdentityTolerance is the cent the deals must add up to the account within.
const mtIdentityTolerance = 0.01

// mtResiduals is how far the deals are from the account under one reading of
// the credit types.
func mtResiduals(deals []*mtDeal, balance, credit float64, types mtCreditTypes) (balanceGap, creditGap float64) {
	var sumBalance, sumCredit float64
	for _, d := range deals {
		if types.has(d.Type) {
			sumCredit += d.cash()
		} else {
			sumBalance += d.cash()
		}
	}
	return balance - sumBalance, credit - sumCredit
}

// mtAcceptDeals finds the reading of the credit types under which the deals
// add up to the account's balance and credit. Brokers differ on whether a
// bonus feeds the credit, and nothing but the totals says which.
func mtAcceptDeals(deals []*mtDeal, balance, credit float64) (mtCreditTypes, bool) {
	for _, types := range []mtCreditTypes{{bonus: false}, {bonus: true}} {
		b, c := mtResiduals(deals, balance, credit, types)
		if math.Abs(b) <= mtIdentityTolerance && math.Abs(c) <= mtIdentityTolerance {
			return types, true
		}
	}
	return mtCreditTypes{}, false
}

// mtClock converts the server's wall clock, which deals and bars are dated
// on, to UTC. A server keeps a fixed offset or follows the US or the EU
// daylight saving dates.
type mtClock struct {
	model    string
	standard int64
}

const (
	mtClockFixed = "fixed"
	mtClockUS    = "us-dst"
	mtClockEU    = "eu-dst"
)

func nthSunday(year int, month time.Month, n int) time.Time {
	first := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
	return first.AddDate(0, 0, (7-int(first.Weekday()))%7+7*(n-1))
}

func lastSunday(year int, month time.Month) time.Time {
	last := time.Date(year, month+1, 0, 0, 0, 0, 0, time.UTC)
	return last.AddDate(0, 0, -int(last.Weekday()))
}

// usDST is New York's rule: from 07:00 UTC on the second Sunday of March to
// 06:00 UTC on the first Sunday of November.
func usDST(utc time.Time) bool {
	y := utc.Year()
	return !utc.Before(nthSunday(y, time.March, 2).Add(7*time.Hour)) && utc.Before(nthSunday(y, time.November, 1).Add(6*time.Hour))
}

// euDST is the EU rule: from 01:00 UTC on the last Sunday of March to 01:00
// UTC on the last Sunday of October.
func euDST(utc time.Time) bool {
	y := utc.Year()
	return !utc.Before(lastSunday(y, time.March).Add(time.Hour)) && utc.Before(lastSunday(y, time.October).Add(time.Hour))
}

func (c mtClock) dst(utc time.Time) bool {
	switch c.model {
	case mtClockUS:
		return usDST(utc)
	case mtClockEU:
		return euDST(utc)
	}
	return false
}

func (c mtClock) offsetAt(utc time.Time) int64 {
	if c.dst(utc) {
		return c.standard + 3600
	}
	return c.standard
}

func (c mtClock) toUTC(server int64) time.Time {
	utc := time.Unix(server-c.standard, 0).UTC()
	if c.dst(utc.Add(-time.Hour)) {
		return utc.Add(-time.Hour)
	}
	return utc
}

func (c mtClock) toServer(utc time.Time) int64 { return utc.Unix() + c.offsetAt(utc) }

// mtClockCandidates are the three models that give the offset the server
// states now.
func mtClockCandidates(offsetNow int64, now time.Time) []mtClock {
	us, eu := mtClock{model: mtClockUS, standard: offsetNow}, mtClock{model: mtClockEU, standard: offsetNow}
	if usDST(now) {
		us.standard -= 3600
	}
	if euDST(now) {
		eu.standard -= 3600
	}
	return []mtClock{us, eu, {model: mtClockFixed, standard: offsetNow}}
}

// mtNewYorkPlus7 is the offset, in New York's winter, of a server whose day
// ends at the New York close: the convention of most MT5 servers.
const mtNewYorkPlus7 = 2 * 3600

// mtWeekendGap separates the last bar of a week from the first of the next.
const mtWeekendGap = 40 * time.Hour

// mtClockEvidence scores a clock model on a currency pair's hourly bars. The
// pair reopens each week at the same New York hour, so under the right model
// every weekly open falls on one New York hour; a wrong model moves it by an
// hour for part of the year.
func mtClockEvidence(c mtClock, barTimes []int64) (weeks, deviations int) {
	hours := map[int]int{}
	for i := 1; i < len(barTimes); i++ {
		if time.Duration(barTimes[i]-barTimes[i-1])*time.Second < mtWeekendGap {
			continue
		}
		utc := c.toUTC(barTimes[i])
		ny := utc.Add(-5 * time.Hour)
		if usDST(utc) {
			ny = ny.Add(time.Hour)
		}
		hours[ny.Hour()]++
		weeks++
	}
	var mode int
	for _, n := range hours {
		if n > mode {
			mode = n
		}
	}
	return weeks, weeks - mode
}

// mtChooseClock picks the model the weekly opens fit best. Without bars, or
// when several fit equally (a history inside one season), a server on the New
// York close convention is taken to follow the US dates, any other to keep
// its offset. settled reports whether the bars alone decided.
func mtChooseClock(offsetNow int64, now time.Time, barTimes []int64) (clock mtClock, weeks, deviations int, settled bool) {
	candidates := mtClockCandidates(offsetNow, now)
	fallback := candidates[2]
	if candidates[0].standard == mtNewYorkPlus7 {
		fallback = candidates[0]
	}

	best, tied := -1, 0
	scores := make([]int, len(candidates))
	for i, c := range candidates {
		weeks, scores[i] = mtClockEvidence(c, barTimes)
		if best < 0 || scores[i] < best {
			best, tied = scores[i], 1
		} else if scores[i] == best {
			tied++
		}
	}
	if weeks == 0 {
		return fallback, 0, 0, false
	}
	if tied > 1 {
		for i, c := range candidates {
			if c == fallback && scores[i] == best {
				return fallback, weeks, best, false
			}
		}
	}
	for i, c := range candidates {
		if scores[i] == best {
			return c, weeks, best, tied == 1
		}
	}
	return fallback, weeks, best, false
}

// mtClocksChanged reports whether the US or the EU changed their clocks
// between from and now.
func mtClocksChanged(from, now time.Time) bool {
	for t := from; t.Before(now); t = t.Add(24 * time.Hour) {
		if usDST(t) != usDST(now) || euDST(t) != euDST(now) {
			return true
		}
	}
	return false
}

// mtOpenPosition is a position held at a midnight.
type mtOpenPosition struct {
	key       string
	symbol    string
	side      float64
	units     int64
	openPrice float64
	contract  float64
	rate      float64
	// rateMargin converts the symbol's margin currency to the account's, as
	// the deals that opened the position stated it.
	rateMargin float64
	// profit and swap are what it is worth at the midnight, once marked.
	profit, swap float64
}

func (p *mtOpenPosition) lots() float64 { return float64(p.units) / mtLotUnit }

// average weighs what the position holds and what is added to it by volume.
func (p *mtOpenPosition) average(held, added float64, units int64) float64 {
	return (held*float64(p.units) + added*float64(units)) / float64(p.units+units)
}

// mtAverageRate weighs two margin rates by volume. No rate is one the bridge
// has to find, not a rate of zero to average.
func mtAverageRate(held, heldVolume, added, addedVolume float64) float64 {
	if held == 0 || added == 0 {
		return 0
	}
	return (held*heldVolume + added*addedVolume) / (heldVolume + addedVolume)
}

// mtDayState is the account at the midnight opening day, with the activity of
// the day before.
type mtDayState struct {
	day                   time.Time
	balance, credit       float64
	deposits, withdrawals float64
	trades                int
	longTrades            int
	shortTrades           int
	volume                float64
	longVolume            float64
	shortVolume           float64
	// fees and funding are costs, negative when the account was paid.
	fees    float64
	funding float64
	open    []mtOpenPosition
	// free is the free margin, 0 when it is not known.
	free float64
}

func (st *mtDayState) settled() float64 { return st.balance + st.credit }

func (st *mtDayState) floating() float64 {
	var total float64
	for i := range st.open {
		total += st.open[i].profit + st.open[i].swap
	}
	return total
}

// mtApplyTrade moves a position by one trade deal.
func mtApplyTrade(positions map[string]*mtOpenPosition, d *mtDeal) {
	key := d.positionKey()
	units := int64(math.Round(d.Volume * mtLotUnit))
	side := 1.0
	if d.Type == mtDealSell {
		side = -1
	}
	p := positions[key]

	open := func(units int64) {
		positions[key] = &mtOpenPosition{
			key: key, symbol: d.Symbol, side: side, units: units,
			openPrice: d.Price, contract: d.ContractSize, rate: d.RateProfit, rateMargin: d.RateMargin,
		}
	}

	switch d.Entry {
	case mtEntryIn:
		if p == nil {
			open(units)
			return
		}
		p.openPrice = p.average(p.openPrice, d.Price, units)
		p.rateMargin = mtAverageRate(p.rateMargin, float64(p.units), d.RateMargin, float64(units))
		p.units += units
		p.rate = d.RateProfit
	case mtEntryOut, mtEntryOutBy:
		if p == nil {
			return
		}
		p.units -= units
		if p.units <= 0 {
			delete(positions, key)
		}
	case mtEntryInOut:
		if p == nil {
			open(units)
			return
		}
		if rest := units - p.units; rest > 0 {
			open(rest)
		} else if p.units -= units; p.units <= 0 {
			delete(positions, key)
		}
	}
}

// mtWalkDeals states the account at every UTC midnight from the day after the
// first deal through today. The balance and the credit are anchored on the
// account's current ones, so each midnight holds what the account holds now
// less the deals made since.
func mtWalkDeals(deals []*mtDeal, balanceNow, creditNow float64, types mtCreditTypes, today time.Time) []*mtDayState {
	if len(deals) == 0 {
		return nil
	}
	balance, credit := mtResiduals(deals, balanceNow, creditNow, types)

	positions := map[string]*mtOpenPosition{}
	var days []*mtDayState
	i := 0
	for day := truncUTCDay(deals[0].at).Add(24 * time.Hour); !day.After(today); day = day.Add(24 * time.Hour) {
		st := &mtDayState{day: day}
		for ; i < len(deals) && deals[i].at.Before(day); i++ {
			d := deals[i]
			switch {
			case types.has(d.Type):
				credit += d.cash()
				st.addFlow(d.cash())
			case d.isCapital():
				balance += d.cash()
				st.addFlow(d.cash())
			case d.isTrade():
				balance += d.cash()
				st.addTrade(d)
				mtApplyTrade(positions, d)
			default:
				balance += d.cash()
				st.funding -= d.financing()
			}
		}
		st.balance, st.credit = balance, credit
		for _, p := range positions {
			st.open = append(st.open, *p)
		}
		sort.Slice(st.open, func(a, b int) bool { return st.open[a].key < st.open[b].key })
		days = append(days, st)
	}
	return days
}

func (st *mtDayState) addFlow(amount float64) {
	if amount > 0 {
		st.deposits += amount
	} else {
		st.withdrawals -= amount
	}
}

func (st *mtDayState) addTrade(d *mtDeal) {
	notional := d.notional()
	st.trades++
	st.volume += notional
	st.fees -= d.Commission + d.Fee
	st.funding -= d.financing()
	if d.Type == mtDealBuy {
		st.longTrades++
		st.longVolume += notional
	} else {
		st.shortTrades++
		st.shortVolume += notional
	}
}

// mtPositionLife is what a position's swap accrual needs: when it was opened
// and closed on the server clock, the swap it was charged in all, and when
// each part of it reached the balance.
type mtPositionLife struct {
	symbol    string
	opened    int64
	closed    int64
	totalSwap float64
	booked    []mtBookedSwap
}

type mtBookedSwap struct {
	at     time.Time
	amount float64
}

// mtPositionLives reads each position's life off the deals. liveSwap is the
// swap the positions still open carry, by position key; nowServer closes
// their accrual window.
func mtPositionLives(deals []*mtDeal, liveSwap map[string]float64, nowServer int64) map[string]*mtPositionLife {
	lives := map[string]*mtPositionLife{}
	for _, d := range deals {
		if !d.isTrade() {
			continue
		}
		key := d.positionKey()
		l := lives[key]
		if l == nil {
			l = &mtPositionLife{symbol: d.Symbol, opened: d.Time}
			lives[key] = l
		}
		l.closed = d.Time
		if d.Swap != 0 {
			l.totalSwap += d.Swap
			l.booked = append(l.booked, mtBookedSwap{at: d.at, amount: d.Swap})
		}
	}
	for key, swap := range liveSwap {
		if l := lives[key]; l != nil {
			l.totalSwap += swap
			l.closed = nowServer
		}
	}
	return lives
}

// mtDefaultSwapWeekdays charges one night per weekday and three on Wednesday,
// Sunday first: the usual setting, for a symbol whose specification is gone.
var mtDefaultSwapWeekdays = [7]float64{0, 1, 1, 3, 1, 1, 0}

// mtRolloverWeight sums the swap multipliers of the server midnights in
// (from, to]. The night closing a weekday is charged at that weekday's rate.
func mtRolloverWeight(from, to int64, weekdays [7]float64) float64 {
	const day = 86400
	var w float64
	for m := (from/day + 1) * day; m <= to; m += day {
		w += weekdays[time.Unix(m-day, 0).UTC().Weekday()]
	}
	return w
}

// accruedAt is the swap the position had accrued at a midnight and not yet
// been charged: its lifetime swap spread over the nights it crossed, less
// what closing deals had already taken to the balance.
func (l *mtPositionLife) accruedAt(utc time.Time, server int64, weekdays [7]float64) float64 {
	total := mtRolloverWeight(l.opened, l.closed, weekdays)
	if total == 0 {
		return 0
	}
	accrued := l.totalSwap * mtRolloverWeight(l.opened, min(server, l.closed), weekdays) / total
	for _, b := range l.booked {
		if b.at.Before(utc) {
			accrued -= b.amount
		}
	}
	return accrued
}

// mtBar is an hourly bid bar, at its opening instant.
type mtBar struct {
	at          time.Time
	open, close float64
}

// mtMarkStale is how old the last bar may be and still price a midnight: long
// enough for a holiday weekend, short enough that a delisted symbol's last
// quote is not carried for months.
const mtMarkStale = 7 * 24 * time.Hour

// mtMarkAt prices a midnight off bars sorted by time: the open of the bar
// starting on it, or the close of the last bar before it when the market was
// shut.
func mtMarkAt(bars []mtBar, at time.Time) (float64, bool) {
	i := sort.Search(len(bars), func(i int) bool { return bars[i].at.After(at) }) - 1
	if i < 0 || at.Sub(bars[i].at) > mtMarkStale {
		return 0, false
	}
	if bars[i].at.Equal(at) {
		return bars[i].open, bars[i].open > 0
	}
	return bars[i].close, bars[i].close > 0
}

// mtCross is the pair that converts a profit currency to the account's.
type mtCross struct {
	symbol string
	invert bool
}

// mtSymbolSpec is the bridge's symbol specification.
type mtSymbolSpec struct {
	Name           string     `json:"name"`
	BaseCurrency   string     `json:"base_currency"`
	ProfitCurrency string     `json:"profit_currency"`
	ContractSize   float64    `json:"contract_size"`
	CalcMode       int        `json:"calc_mode"`
	SwapWeekdays   [7]float64 `json:"swap_weekdays"`
}

// Calculation modes whose profit is the price move times the contract size:
// forex, CFD, CFD index, CFD leverage, forex without leverage.
func mtContractCalcMode(mode int) bool {
	switch mode {
	case 0, 2, 3, 4, 5:
		return true
	}
	return false
}

func (s *mtSymbolSpec) isForex() bool { return s.CalcMode == 0 || s.CalcMode == 5 }

func (s *mtSymbolSpec) swapWeekdays() [7]float64 {
	if s == nil || s.SwapWeekdays == ([7]float64{}) {
		return mtDefaultSwapWeekdays
	}
	return s.SwapWeekdays
}

// mtValuer marks the positions held at a midnight to market.
type mtValuer struct {
	clock    mtClock
	currency string
	specs    map[string]*mtSymbolSpec
	bars     map[string][]mtBar
	crosses  map[string]mtCross
	lives    map[string]*mtPositionLife
	diag     *MTHistoryDiagnostics
}

// rate converts the symbol's profit currency to the account's at a midnight.
// Without a quoted pair it falls back on the rate of the position's last deal.
func (v *mtValuer) rate(p *mtOpenPosition, at time.Time) float64 {
	spec := v.specs[p.symbol]
	if spec != nil && spec.ProfitCurrency == v.currency {
		return 1
	}
	if spec != nil {
		if cross, ok := v.crosses[spec.ProfitCurrency]; ok {
			if price, ok := mtMarkAt(v.bars[cross.symbol], at); ok {
				if cross.invert {
					return 1 / price
				}
				return price
			}
		}
	}
	v.diag.RateFallbackPositionDays++
	return p.rate
}

// mark states the unrealized profit and the accrued swap of the positions held
// at the state's midnight, in the account currency.
func (v *mtValuer) mark(st *mtDayState) {
	server := v.clock.toServer(st.day)
	for i := range st.open {
		p := &st.open[i]
		v.diag.PositionDays++
		spec := v.specs[p.symbol]

		if life := v.lives[p.key]; life != nil {
			p.swap = life.accruedAt(st.day, server, spec.swapWeekdays())
		}

		price, ok := mtMarkAt(v.bars[p.symbol], st.day)
		if !ok {
			v.diag.UnpricedPositionDays++
			continue
		}
		if spec != nil && !mtContractCalcMode(spec.CalcMode) {
			v.diag.OtherCalcModePositionDays++
		}
		contract := p.contract
		if contract == 0 && spec != nil {
			contract = spec.ContractSize
		}
		p.profit = (price - p.openPrice) * contract * p.lots() * p.side * v.rate(p, st.day)
	}
}

// MTHistoryDiagnostics counts what an MT5 reconstruction read and how it
// decided. The two residuals are what the deals miss the account by, a cent
// at most on an accepted history.
type MTHistoryDiagnostics struct {
	Accepted        bool           `json:"accepted"`
	CreditTypes     string         `json:"credit_types,omitempty"`
	BalanceResidual float64        `json:"balance_residual"`
	CreditResidual  float64        `json:"credit_residual"`
	Deals           int            `json:"deals"`
	DealsByType     map[string]int `json:"deals_by_type,omitempty"`
	TradesByEntry   map[string]int `json:"trades_by_entry,omitempty"`
	Windows         int            `json:"windows"`
	FirstDeal       string         `json:"first_deal,omitempty"`
	Currency        string         `json:"currency,omitempty"`

	ServerOffsetSeconds int64  `json:"server_offset_seconds"`
	ClockModel          string `json:"clock_model,omitempty"`
	ClockSettled        bool   `json:"clock_settled"`
	ClockWeeks          int    `json:"clock_weeks"`
	ClockDeviations     int    `json:"clock_deviations"`

	OpenPositionsNow          int `json:"open_positions_now"`
	Symbols                   int `json:"symbols"`
	SymbolsWithoutSpec        int `json:"symbols_without_spec"`
	SymbolsWithoutBars        int `json:"symbols_without_bars"`
	Bars                      int `json:"bars"`
	PositionDays              int `json:"position_days"`
	UnpricedPositionDays      int `json:"unpriced_position_days"`
	RateFallbackPositionDays  int `json:"rate_fallback_position_days"`
	OtherCalcModePositionDays int `json:"other_calc_mode_position_days"`
	// MarginUnknownDays counts the days with an open position whose free margin
	// the bridge did not state.
	MarginUnknownDays int `json:"margin_unknown_days"`
	Days              int `json:"days"`
}

func (d *MTHistoryDiagnostics) countDeals(deals []*mtDeal) {
	d.Deals = len(deals)
	d.DealsByType = map[string]int{}
	d.TradesByEntry = map[string]int{}
	for _, deal := range deals {
		d.DealsByType[strconv.Itoa(deal.Type)]++
		if deal.isTrade() {
			d.TradesByEntry[strconv.Itoa(deal.Entry)]++
		}
	}
}
