package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ErrMTHistoryRefused is returned when the deals the broker serves do not add
// up to the account they are meant to explain. Nothing is rebuilt from them.
var ErrMTHistoryRefused = errors.New("mt5 history refused: the deals do not add up to the account's balance and credit")

const (
	// mtHistoryWindow is the span of deals asked of the bridge per call.
	mtHistoryWindow = 30 * 24 * time.Hour
	// A walk back stops two empty windows after the deals add up, a year of
	// empty windows in, or at this many windows.
	mtHistoryMaxWindows   = 180
	mtHistoryQuietWindows = 2
	mtHistoryEmptyWindows = 13

	// mtBarsWindow is the span of hourly bars asked per call.
	mtBarsWindow = 300 * 24 * time.Hour
	// mtBarsLead reaches back from a midnight to the last bar before it.
	mtBarsLead = mtMarkStale + 24*time.Hour

	mtSpecBatch = 60
)

// GetHistoricalSnapshots rebuilds the account's past from its deals: one row
// per UTC midnight holding the balance and credit at that instant, exact, and
// the positions then open marked on hourly bid bars, approximate. Everything
// is read through the bridge; nothing leaves the enclave that the live sync
// does not already send.
func (m *MetaTrader) GetHistoricalSnapshots(ctx context.Context, since time.Time) ([]*HistoricalSnapshot, error) {
	diag := &MTHistoryDiagnostics{}
	defer m.keepDiagnostics(diag)

	info, err := m.fetchAccountInfo(ctx)
	if err != nil {
		return nil, err
	}
	if info.ServerOffsetSeconds == nil {
		return nil, fmt.Errorf("mt5 history: the bridge does not state the server clock")
	}
	offsetNow := int64(*info.ServerOffsetSeconds)
	if offsetNow%900 != 0 || offsetNow < -12*3600 || offsetNow > 14*3600 {
		return nil, fmt.Errorf("mt5 history: implausible server clock offset")
	}
	diag.ServerOffsetSeconds = offsetNow
	currency := strings.ToUpper(strings.TrimSpace(info.Currency))
	if currency == "" {
		currency = "USD"
	}
	diag.Currency = currency
	unit, scale := mtAccountUnit(currency)

	live, err := m.fetchLivePositions(ctx)
	if err != nil {
		return nil, err
	}
	diag.OpenPositionsNow = len(live)

	now := time.Now().UTC()
	if m.clock != nil {
		now = m.clock().UTC()
	}
	deals, types, err := m.fetchWholeDealHistory(ctx, info.Balance, info.Credit, now.Unix()+offsetNow, diag)
	if err != nil {
		return nil, err
	}
	if len(deals) == 0 {
		return nil, nil
	}

	sort.SliceStable(deals, func(i, j int) bool {
		if deals[i].Time != deals[j].Time {
			return deals[i].Time < deals[j].Time
		}
		return deals[i].TimeMs < deals[j].TimeMs
	})

	symbols := mtTradedSymbols(deals)
	specs, err := m.fetchSymbolSpecs(ctx, symbols)
	if err != nil {
		return nil, err
	}
	diag.Symbols = len(symbols)
	diag.SymbolsWithoutSpec = len(symbols) - len(specs)

	firstServer, nowServer := deals[0].Time, now.Unix()+offsetNow
	clock, err := m.chooseClock(ctx, deals, specs, offsetNow, now, firstServer, nowServer, diag)
	if err != nil {
		return nil, err
	}
	for _, d := range deals {
		d.at = clock.toUTC(d.Time)
	}
	diag.FirstDeal = deals[0].at.Format(time.DateOnly)

	days := mtWalkDeals(deals, info.Balance, info.Credit, types, truncUTCDay(now))
	if !since.IsZero() {
		from := truncUTCDay(since)
		days = slices.DeleteFunc(days, func(st *mtDayState) bool { return st.day.Before(from) })
	}

	valuer := &mtValuer{
		clock:    clock,
		currency: currency,
		specs:    specs,
		bars:     map[string][]mtBar{},
		crosses:  map[string]mtCross{},
		lives:    mtPositionLives(deals, live, nowServer),
		diag:     diag,
	}
	if err := m.loadMarks(ctx, valuer, days); err != nil {
		return nil, err
	}
	for _, st := range days {
		valuer.mark(st)
	}
	m.loadFreeMargins(ctx, days, diag)

	out := make([]*HistoricalSnapshot, 0, len(days))
	for _, st := range days {
		out = append(out, &HistoricalSnapshot{
			Date:            st.day,
			TotalEquity:     (st.settled() + st.floating()) * scale,
			RealizedBalance: st.settled() * scale,
			AvailableMargin: st.free * scale,
			Deposits:        st.deposits * scale,
			Withdrawals:     st.withdrawals * scale,
			TotalTrades:     st.trades,
			TotalVolume:     st.volume * scale,
			TotalFees:       st.fees * scale,
			FundingFees:     st.funding * scale,
			LongTrades:      st.longTrades,
			ShortTrades:     st.shortTrades,
			LongVolume:      st.longVolume * scale,
			ShortVolume:     st.shortVolume * scale,
			Currency:        unit,
			MeasuredOn:      st.day.Add(-24 * time.Hour),
		})
	}
	diag.Days = len(out)
	return out, nil
}

func (m *MetaTrader) keepDiagnostics(d *MTHistoryDiagnostics) {
	m.mu.Lock()
	m.historyDiagnostics = d
	m.mu.Unlock()
}

// HistoryDiagnostics reports how the last reconstruction went, nil before
// the first.
func (m *MetaTrader) HistoryDiagnostics() any {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.historyDiagnostics == nil {
		return nil
	}
	return m.historyDiagnostics
}

// HistoryCoverage counts what the last reconstruction read.
func (m *MetaTrader) HistoryCoverage() HistoryCoverage {
	m.mu.Lock()
	defer m.mu.Unlock()
	d := m.historyDiagnostics
	if d == nil {
		return HistoryCoverage{}
	}
	oldest, _ := time.Parse(time.DateOnly, d.FirstDeal)
	return HistoryCoverage{
		LedgerLines:   d.Deals,
		OldestLine:    oldest,
		HeldPositions: d.PositionDays,
		Instruments:   d.Symbols,
		PricePoints:   d.Bars,
	}
}

func (m *MetaTrader) sessionGet(ctx context.Context, path string, out any) error {
	return m.sessionCall(ctx, http.MethodGet, path, nil, out)
}

// sessionCall reads a session path, opening a new session once when the one
// held is dead: the bridge expires a session after minutes idle, and the
// broker can close the socket under a session the bridge still lists.
func (m *MetaTrader) sessionCall(ctx context.Context, method, path string, body, out any) error {
	for attempt := 0; ; attempt++ {
		sessionID, err := m.ensureSession(ctx)
		if err != nil {
			return err
		}
		err = m.callBridge(ctx, method, metatraderPathSessions+sessionID+path, body, out)
		if err == nil || attempt > 0 || !mtSessionDead(err) {
			return err
		}
		m.mu.Lock()
		if m.sessionID == sessionID {
			m.sessionID = ""
		}
		m.mu.Unlock()
	}
}

// fetchLivePositions returns the swap each open position carries, by the
// position key its deals share.
func (m *MetaTrader) fetchLivePositions(ctx context.Context) (map[string]float64, error) {
	var rows []struct {
		Ticket int64   `json:"ticket"`
		Swap   float64 `json:"swap"`
	}
	if err := m.sessionGet(ctx, "/positions", &rows); err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(rows))
	for _, r := range rows {
		out[strconv.FormatInt(r.Ticket, 10)] = r.Swap
	}
	return out, nil
}

// fetchWholeDealHistory walks the deals back from now, a window at a time,
// until they explain the account: the walk has reached the opening when the
// deals read so far add up to the current balance and credit. It refuses a
// history that never does.
func (m *MetaTrader) fetchWholeDealHistory(ctx context.Context, balance, credit float64, nowServer int64, diag *MTHistoryDiagnostics) ([]*mtDeal, mtCreditTypes, error) {
	window := int64(mtHistoryWindow / time.Second)
	seen := map[int64]struct{}{}
	var deals []*mtDeal
	var types mtCreditTypes
	accepted := false
	empty := 0

	for hi := nowServer + 86400; hi > 0 && diag.Windows < mtHistoryMaxWindows; hi -= window {
		lo := max(hi-window+1, 0)
		var page struct {
			Deals []*mtDeal `json:"deals"`
		}
		path := "/deals?from=" + strconv.FormatInt(lo, 10) + "&to=" + strconv.FormatInt(hi, 10)
		if err := m.sessionGet(ctx, path, &page); err != nil {
			return nil, types, fmt.Errorf("read mt5 deals: %w", err)
		}
		diag.Windows++

		added := 0
		for _, d := range page.Deals {
			if d == nil {
				continue
			}
			if _, dup := seen[d.Ticket]; dup {
				continue
			}
			seen[d.Ticket] = struct{}{}
			deals = append(deals, d)
			added++
		}
		if added > 0 {
			empty = 0
			types, accepted = mtAcceptDeals(deals, balance, credit)
			continue
		}
		empty++
		if (accepted && empty >= mtHistoryQuietWindows) || empty >= mtHistoryEmptyWindows {
			break
		}
	}

	diag.countDeals(deals)
	diag.Accepted = accepted
	if !accepted {
		diag.BalanceResidual, diag.CreditResidual = mtResiduals(deals, balance, credit, mtCreditTypes{bonus: true})
		if len(deals) == 0 && balance == 0 && credit == 0 {
			diag.Accepted = true
			return nil, types, nil
		}
		return nil, types, ErrMTHistoryRefused
	}
	diag.CreditTypes = types.String()
	diag.BalanceResidual, diag.CreditResidual = mtResiduals(deals, balance, credit, types)
	return deals, types, nil
}

func mtTradedSymbols(deals []*mtDeal) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, d := range deals {
		if !d.isTrade() || d.Symbol == "" {
			continue
		}
		if _, ok := seen[d.Symbol]; !ok {
			seen[d.Symbol] = struct{}{}
			out = append(out, d.Symbol)
		}
	}
	sort.Strings(out)
	return out
}

// fetchSymbolSpecs reads the specifications the server still has for names.
func (m *MetaTrader) fetchSymbolSpecs(ctx context.Context, names []string) (map[string]*mtSymbolSpec, error) {
	out := make(map[string]*mtSymbolSpec, len(names))
	for start := 0; start < len(names); start += mtSpecBatch {
		q := url.Values{}
		for _, name := range names[start:min(start+mtSpecBatch, len(names))] {
			if name != "" && len(name) <= 31 {
				q.Add("name", name)
			}
		}
		if len(q) == 0 {
			continue
		}
		var specs []*mtSymbolSpec
		if err := m.sessionGet(ctx, "/symbols?"+q.Encode(), &specs); err != nil {
			return nil, fmt.Errorf("read mt5 symbol specifications: %w", err)
		}
		for _, s := range specs {
			if s != nil {
				out[s.Name] = s
			}
		}
	}
	return out, nil
}

// fetchBars reads a symbol's hourly bars from..to on the server clock. A
// symbol the server no longer quotes yields none.
func (m *MetaTrader) fetchBars(ctx context.Context, symbol string, from, to int64, clock mtClock) ([]mtBar, error) {
	window := int64(mtBarsWindow / time.Second)
	var out []mtBar
	for lo := max(from, 0); lo <= to; lo += window {
		hi := min(lo+window-1, to)
		q := url.Values{"symbol": {symbol}, "period": {"H1"}}
		q.Set("from", strconv.FormatInt(lo, 10))
		q.Set("to", strconv.FormatInt(hi, 10))
		var rows []struct {
			Time  int64   `json:"time"`
			Open  float64 `json:"open"`
			Close float64 `json:"close"`
		}
		if err := m.sessionGet(ctx, "/rates?"+q.Encode(), &rows); err != nil {
			return nil, fmt.Errorf("read mt5 bars: %w", err)
		}
		for _, r := range rows {
			out = append(out, mtBar{at: clock.toUTC(r.Time), open: r.Open, close: r.Close})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].at.Before(out[j].at) })
	return out, nil
}

// chooseClock settles how the server clock maps to UTC over the history, on
// the weekly opens of the currency pair the account traded most.
func (m *MetaTrader) chooseClock(ctx context.Context, deals []*mtDeal, specs map[string]*mtSymbolSpec, offsetNow int64, now time.Time, firstServer, nowServer int64, diag *MTHistoryDiagnostics) (mtClock, error) {
	counts := map[string]int{}
	for _, d := range deals {
		if s := specs[d.Symbol]; d.isTrade() && s != nil && s.isForex() {
			counts[d.Symbol]++
		}
	}
	var pair string
	for symbol, n := range counts {
		if n > counts[pair] || (n == counts[pair] && symbol < pair) {
			pair = symbol
		}
	}

	var barTimes []int64
	if pair != "" {
		raw, err := m.fetchBars(ctx, pair, firstServer, nowServer, mtClock{model: mtClockFixed})
		if err != nil {
			return mtClock{}, err
		}
		for _, b := range raw {
			barTimes = append(barTimes, b.at.Unix())
		}
	}
	clock, weeks, deviations, settled := mtChooseClock(offsetNow, now, barTimes)
	diag.ClockModel, diag.ClockWeeks, diag.ClockDeviations, diag.ClockSettled = clock.model, weeks, deviations, settled
	return clock, nil
}

// mtDaySpan is the first and last midnight a symbol has to be priced at.
type mtDaySpan struct{ from, to time.Time }

// loadMarks fetches the bars every held position is marked on, and the pairs
// that convert their profit to the account currency.
func (m *MetaTrader) loadMarks(ctx context.Context, v *mtValuer, days []*mtDayState) error {
	need := map[string]*mtDaySpan{}
	want := func(symbol string, day time.Time) {
		s := need[symbol]
		if s == nil {
			need[symbol] = &mtDaySpan{from: day, to: day}
			return
		}
		if day.Before(s.from) {
			s.from = day
		}
		if day.After(s.to) {
			s.to = day
		}
	}
	for _, st := range days {
		for i := range st.open {
			want(st.open[i].symbol, st.day)
		}
	}
	if len(need) == 0 {
		return nil
	}

	if err := m.resolveCrosses(ctx, v, need, want); err != nil {
		return err
	}

	symbols := make([]string, 0, len(need))
	for symbol := range need {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	for _, symbol := range symbols {
		s := need[symbol]
		bars, err := m.fetchBars(ctx, symbol, v.clock.toServer(s.from.Add(-mtBarsLead)), v.clock.toServer(s.to)+3600, v.clock)
		if err != nil {
			return err
		}
		if len(bars) == 0 {
			v.diag.SymbolsWithoutBars++
		}
		v.diag.Bars += len(bars)
		v.bars[symbol] = bars
	}
	return nil
}

// resolveCrosses finds, for each profit currency that is not the account's,
// the pair the server quotes between the two, and asks for its bars over the
// days that currency is held.
func (m *MetaTrader) resolveCrosses(ctx context.Context, v *mtValuer, need map[string]*mtDaySpan, want func(string, time.Time)) error {
	suffixes := map[string]struct{}{"": {}}
	held := map[string][]string{}
	for symbol := range need {
		spec := v.specs[symbol]
		if spec == nil {
			continue
		}
		if spec.isForex() {
			if rest, ok := strings.CutPrefix(symbol, spec.BaseCurrency+spec.ProfitCurrency); ok {
				suffixes[rest] = struct{}{}
			}
		}
		if p := spec.ProfitCurrency; p != "" && p != v.currency {
			held[p] = append(held[p], symbol)
		}
	}
	if len(held) == 0 {
		return nil
	}

	var candidates []string
	for p := range held {
		for sfx := range suffixes {
			candidates = append(candidates, p+v.currency+sfx, v.currency+p+sfx)
		}
	}
	sort.Strings(candidates)
	specs, err := m.fetchSymbolSpecs(ctx, candidates)
	if err != nil {
		return err
	}
	for _, name := range candidates {
		spec := specs[name]
		if spec == nil || !spec.isForex() {
			continue
		}
		var profit string
		var invert bool
		switch {
		case spec.BaseCurrency == v.currency:
			profit, invert = spec.ProfitCurrency, true
		case spec.ProfitCurrency == v.currency:
			profit = spec.BaseCurrency
		default:
			continue
		}
		if _, wanted := held[profit]; !wanted {
			continue
		}
		if _, done := v.crosses[profit]; done {
			continue
		}
		v.crosses[profit] = mtCross{symbol: name, invert: invert}
		for _, symbol := range held[profit] {
			want(name, need[symbol].from)
			want(name, need[symbol].to)
		}
	}
	return nil
}
