package connector

import (
	"reflect"
	"testing"
)

func reportWithTrades(trades string) []byte {
	return []byte(`<FlexQueryResponse>
  <FlexStatements>
    <FlexStatement accountId="U1234567">
      <EquitySummaryInBase>
        <EquitySummaryByReportDateInBase reportDate="20260915" currency="USD"
          total="10000" cash="10000" stock="0" options="0" commodities="0"
          unrealizedPnL="0" />
      </EquitySummaryInBase>` + trades + `
    </FlexStatement>
  </FlexStatements>
</FlexQueryResponse>`)
}

func tradesShapeOf(t *testing.T, report []byte) TradesShape {
	t.Helper()
	i := &IBKR{}
	if _, err := i.parseBalanceFromReport(report); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if i.TradesShape() == nil {
		t.Fatal("no trades shape after a balance read")
	}
	return *i.TradesShape()
}

func TestTradesShape_SectionMissing(t *testing.T) {
	if got := tradesShapeOf(t, reportWithTrades("")); got != (TradesShape{}) {
		t.Fatalf("got %+v, want no section", got)
	}
}

func TestTradesShape_EmptySection(t *testing.T) {
	got := tradesShapeOf(t, reportWithTrades("\n      <Trades />"))
	if got != (TradesShape{Section: true}) {
		t.Fatalf("got %+v, want an empty section", got)
	}
}

func TestTradesShape_DefaultTimeFormatIsRead(t *testing.T) {
	trades := `
      <Trades>
        <Trade tradeID="1" symbol="AAA" buySell="BUY" tradePrice="10" quantity="1" dateTime="20260915;143000" />
        <Trade tradeID="2" symbol="AAA" buySell="SELL" tradePrice="11" quantity="1" dateTime="20260915;150000" />
      </Trades>`
	if got := tradesShapeOf(t, reportWithTrades(trades)); got != (TradesShape{Section: true, Rows: 2}) {
		t.Fatalf("got %+v", got)
	}
}

// The format is given with every digit masked: what to change in the query,
// and nothing about the trade.
func TestTradesShape_OtherTimeFormatIsNamedWithoutItsDigits(t *testing.T) {
	trades := `
      <Trades>
        <Trade tradeID="1" symbol="AAA" buySell="BUY" tradePrice="10" quantity="1" dateTime="2026-09-15, 14:30:00" />
        <Trade tradeID="2" symbol="AAA" buySell="SELL" tradePrice="11" quantity="1" dateTime="2026-09-15, 15:00:00" />
      </Trades>`
	want := TradesShape{Section: true, Rows: 2, UnreadableTimes: 2, TimeFormat: "dddd-dd-dd, dd:dd:dd"}
	if got := tradesShapeOf(t, reportWithTrades(trades)); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestTradesShape_CarriesNoFloat(t *testing.T) {
	ty := reflect.TypeOf(TradesShape{})
	for n := 0; n < ty.NumField(); n++ {
		switch ty.Field(n).Type.Kind() {
		case reflect.Bool, reflect.Int, reflect.String:
		default:
			t.Fatalf("field %s is a %s: the shape holds counts and a format only", ty.Field(n).Name, ty.Field(n).Type)
		}
	}
}
