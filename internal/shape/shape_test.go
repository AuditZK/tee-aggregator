package shape

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

var day = time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC)

func trade(id, symbol, side string, price, qty float64, at time.Duration) *connector.Trade {
	return &connector.Trade{
		ID: id, Symbol: symbol, Side: side, Price: price, Quantity: qty,
		Fee: 0.173, FeeCurrency: "USDT", Timestamp: day.Add(at), MarketType: connector.MarketSwap,
	}
}

func sampleTrades() []*connector.Trade {
	var out []*connector.Trade
	for i := 0; i < 6; i++ {
		out = append(out, trade("buy-"+string(rune('a'+i)), "ZZZUSDT", "Buy", 4321.77, 1.618, time.Duration(i)*time.Hour))
	}
	for i := 0; i < 7; i++ {
		out = append(out, trade("sell-"+string(rune('a'+i)), "QQQUSDT", "SELL", 987.65, 2.718, time.Duration(i+8)*time.Hour))
	}
	return out
}

func TestTradesHoldNoRecord(t *testing.T) {
	trades := sampleTrades()
	trades = append(trades, &connector.Trade{
		ID: "fee-in-asset", Symbol: "ZZZUSDT", Side: "buy", Price: 4321.77, Quantity: 1.618,
		Fee: 0.0031, FeeCurrency: "ZZZ", Timestamp: day.Add(20 * time.Hour), MarketType: connector.MarketSpot,
	})
	raw, err := json.Marshal(Trades(day, trades))
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{"ZZZ", "QQQ", "buy-a", "sell-a", "fee-in-asset", "4321", "987.6", "1.618", "2.718", "0.173", "0.0031", "T0", "T1", ":00"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("answer holds %q: %s", secret, raw)
		}
	}
}

func TestAnswerTypesCarryNoAmount(t *testing.T) {
	share := reflect.TypeOf(Share(0))
	var walk func(reflect.Type)
	walk = func(ty reflect.Type) {
		switch ty.Kind() {
		case reflect.Pointer, reflect.Slice:
			walk(ty.Elem())
		case reflect.Struct:
			for i := 0; i < ty.NumField(); i++ {
				walk(ty.Field(i).Type)
			}
		case reflect.Int, reflect.String, reflect.Bool:
		default:
			if ty != share {
				t.Errorf("answer type holds a %s", ty)
			}
		}
	}
	walk(reflect.TypeOf(TradeDay{}))
	walk(reflect.TypeOf(Positions{}))
	walk(reflect.TypeOf(FlowDay{}))
	walk(reflect.TypeOf(FundingDay{}))
}

func TestTradesAreDeterministic(t *testing.T) {
	a, _ := json.Marshal(Trades(day, sampleTrades()))
	for i := 0; i < 20; i++ {
		b, _ := json.Marshal(Trades(day, sampleTrades()))
		if string(a) != string(b) {
			t.Fatalf("answers differ:\n%s\n%s", a, b)
		}
	}
}

func TestTradesCellsAndChecks(t *testing.T) {
	trades := sampleTrades()
	trades = append(trades,
		trade("buy-a", "ZZZUSDT", "buy", 4321.77, 1.618, time.Hour),
		trade("", "ZZZUSDT", "FUNDING", 0, 0, 2*time.Hour),
		trade("late", "ZZZUSDT", "buy", 1, 1, 24*time.Hour),
		trade("early", "ZZZUSDT", "buy", 1, 1, -time.Second),
	)
	got := Trades(day, trades)

	if got.Trades != 15 || got.Instruments != 2 {
		t.Fatalf("trades = %d instruments = %d, want 15 and 2", got.Trades, got.Instruments)
	}
	want := TradeChecks{UnknownSide: 1, ZeroPrice: 1, ZeroQuantity: 1, EmptyID: 1, DuplicateID: 1, OutsideDay: 2}
	if got.Checks != want {
		t.Fatalf("checks = %+v, want %+v", got.Checks, want)
	}
	sides := map[string]int{}
	for _, c := range got.Cells {
		sides[c.Side] += c.Trades
	}
	if sides["buy"] != 7 || sides["sell"] != 7 || sides["other"] != 1 {
		t.Fatalf("sides = %v", sides)
	}
}

func TestSmallCellShareWithheld(t *testing.T) {
	trades := sampleTrades()
	trades = append(trades, trade("lone", "ZZZUSDT", "buy", 50000, 3, time.Hour))
	trades[len(trades)-1].MarketType = connector.MarketSpot
	got := Trades(day, trades)

	shown := 0
	for _, c := range got.Cells {
		if c.Trades < MinCell && c.VolumeShare != nil {
			t.Fatalf("cell of %d trades shows a share", c.Trades)
		}
		if c.VolumeShare != nil {
			shown++
		}
	}
	if shown != len(got.Cells)-2 {
		t.Fatalf("%d of %d shares shown, want the lone cell and one more withheld", shown, len(got.Cells))
	}
}

func TestShareRounding(t *testing.T) {
	for in, want := range map[float64]string{0.123456: "0.12", 0.98765: "0.99", 0.0045678: "0.0046", 1: "1", 0: "0"} {
		got, _ := json.Marshal(roundShare(in))
		if string(got) != want {
			t.Errorf("share of %v = %s, want %s", in, got, want)
		}
	}
}

func TestOpenPositionsHoldNoRecord(t *testing.T) {
	positions := []*connector.Position{
		{Symbol: "ZZZUSDT", Side: "long", Size: 1.618, EntryPrice: 4321.77, MarkPrice: 4400.12, UnrealizedPnL: 126.73, MarketType: connector.MarketSwap},
		{Symbol: "QQQUSDT", Side: "Short", Size: 2.718, EntryPrice: 987.65, MarketType: connector.MarketSwap},
	}
	got := OpenPositions(day.Add(13*time.Hour), positions)
	raw, _ := json.Marshal(got)
	for _, secret := range []string{"ZZZ", "QQQ", "1.618", "2.718", "4321", "4400", "987.6", "126.7", "13:"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("answer holds %q: %s", secret, raw)
		}
	}
	if got.Positions != 2 || got.Instruments != 2 || len(got.Cells) != 2 {
		t.Fatalf("got %+v", got)
	}
	if got.Checks.ZeroMarkPrice != 1 || got.Checks.ZeroUnrealized != 1 {
		t.Fatalf("checks = %+v", got.Checks)
	}
}

func TestDailyReadsOncePerDay(t *testing.T) {
	var d Daily
	reads := 0
	read := func() (*Positions, error) {
		reads++
		return &Positions{Positions: reads}, nil
	}
	noon := day.Add(12 * time.Hour)

	first, _ := d.Get("a", noon, read)
	again, _ := d.Get("a", noon.Add(11*time.Hour), read)
	if reads != 1 || first != again {
		t.Fatalf("reads = %d, want the first reading served again", reads)
	}
	if _, _ = d.Get("b", noon, read); reads != 2 {
		t.Fatalf("another connection shares the reading")
	}
	if next, _ := d.Get("a", noon.Add(24*time.Hour), read); reads != 3 || next == first {
		t.Fatalf("the next day reuses the reading")
	}
}

func TestDailyKeepsNoFailedRead(t *testing.T) {
	var d Daily
	if _, err := d.Get("a", day, func() (*Positions, error) { return nil, errors.New("venue down") }); err == nil {
		t.Fatal("want the read error")
	}
	if p, err := d.Get("a", day, func() (*Positions, error) { return &Positions{}, nil }); err != nil || p == nil {
		t.Fatalf("a failed read blocks the day: %v", err)
	}
}

func TestDailyConcurrentCallersShareOneRead(t *testing.T) {
	var d Daily
	var reads atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = d.Get("a", day, func() (*Positions, error) {
				reads.Add(1)
				return &Positions{}, nil
			})
		}()
	}
	wg.Wait()
	if reads.Load() != 1 {
		t.Fatalf("reads = %d, want 1", reads.Load())
	}
}
