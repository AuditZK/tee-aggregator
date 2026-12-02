package connector

import "testing"

func TestIGDecimalMark(t *testing.T) {
	tx := func(pnl, open, closeLevel string) IGRawTransaction {
		return IGRawTransaction{ProfitAndLoss: pnl, OpenLevel: open, CloseLevel: closeLevel}
	}
	cases := []struct {
		name string
		txs  []IGRawTransaction
		want rune
	}{
		{"cents behind a point", []IGRawTransaction{tx("SD12.34", "-", "-")}, '.'},
		{"grouped and decimal", []IGRawTransaction{tx("E1.234,56", "-", "-")}, ','},
		{"only ambiguous separators", []IGRawTransaction{tx("SD1,234", "157.125", "157.250")}, 0},
		{"both ways is not settled", []IGRawTransaction{tx("SD12.34", "-", "-"), tx("E12,34", "-", "-")}, 0},
		{"a five-decimal forex level", []IGRawTransaction{tx("SD1,234", "1.10505", "1.10605")}, '.'},
		{"no separator at all", []IGRawTransaction{tx("SD5", "38525", "38600")}, 0},
	}
	for _, c := range cases {
		if got := igDecimalMark(c.txs); got != c.want {
			t.Errorf("%s: got %q want %q", c.name, got, c.want)
		}
	}
}

func TestParseIGLevel(t *testing.T) {
	cases := []struct {
		in   string
		mark rune
		want float64
	}{
		{"157.125", '.', 157.125},
		{"157,125", ',', 157.125},
		{"38,525.5", '.', 38525.5},
		{"38.525,5", ',', 38525.5},
		{"1.234", ',', 1234},
		{"-29.875", '.', -29.875},
		{"38525", '.', 38525},
		// Unknown mark: read as an amount, as before.
		{"157.125", 0, 157125},
		{"1.1050", 0, 1.1050},
	}
	for _, c := range cases {
		got, err := ParseIGLevel(c.in, c.mark)
		if err != nil || !near(got, c.want) {
			t.Errorf("ParseIGLevel(%q, %q) = %v, %v; want %v", c.in, c.mark, got, err, c.want)
		}
	}
	if _, err := ParseIGLevel("-", '.'); err == nil {
		t.Error(`ParseIGLevel("-") did not fail`)
	}
}

// A USD/JPY position, levels of three decimals, held over a midnight: its
// point value and its value at that midnight come out of the real levels.
// Read as amounts, the levels lost their point and the midnight value was
// off by about the whole position's notional.
func TestIGHistoryValuesAThreeDecimalPositionHeldOvernight(t *testing.T) {
	lines := mustLines(t,
		igTx("DEPO", "Bank deposit", "-", "-", "0", "SD10000.00", igDay(1, 9), igDay(1, 9)),
		igDealTx("USD/JPY", "+1", "157.125", "157.625", "SD50.00", igDay(2, 10), igDay(4, 10)),
	)
	held, points, err := igClosedSlices(lines)
	if err != nil {
		t.Fatal(err)
	}
	if !near(points["USD/JPY"], 100) || !near(held[0].openLevel, 157.125) {
		t.Fatalf("point %v, open level %v; want 100 and 157.125", points["USD/JPY"], held[0].openLevel)
	}
	held[0].epic = "CS.D.USDJPY"
	bars := map[string][]igBar{"CS.D.USDJPY": {{day: igDay(2, 0), bid: 157.325, ask: 157.335}}}
	got, err := buildIGHistoricalSnapshots(lines, held, bars, 10050, igDay(5, 12))
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range got {
		if g.Date.Day() == 3 {
			if want := 10000 + 100*(157.325-157.125); !near(g.TotalEquity, want) {
				t.Fatalf("day 3 equity = %v, want %v", g.TotalEquity, want)
			}
			return
		}
	}
	t.Fatal("no row for day 3")
}
