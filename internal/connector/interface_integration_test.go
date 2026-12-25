package connector

import (
	"testing"
)

// TestAllConnectorsImplementInterface verifies every connector type
// satisfies the Connector interface at compile time.
func TestAllConnectorsImplementInterface(t *testing.T) {
	var _ Connector = (*MEXC)(nil)
	var _ Connector = (*Binance)(nil)
	var _ Connector = (*Bybit)(nil)
	var _ Connector = (*OKX)(nil)
	var _ Connector = (*Kraken)(nil)
	var _ Connector = (*KrakenFutures)(nil)
	var _ Connector = (*Deribit)(nil)
	var _ Connector = (*IBKR)(nil)
	var _ Connector = (*Alpaca)(nil)
	var _ Connector = (*TradeStation)(nil)
	var _ Connector = (*Tastytrade)(nil)
	var _ Connector = (*Hyperliquid)(nil)
	var _ Connector = (*Lighter)(nil)
	var _ Connector = (*Polymarket)(nil)
	var _ FeeLedgerFetcher = (*Polymarket)(nil)
	var _ Connector = (*PredictFun)(nil)
	var _ CumulativePnLProvider = (*PredictFun)(nil)
	var _ CashflowFetcher = (*PredictFun)(nil)
	var _ HistoricalSnapshotProvider = (*PredictFun)(nil)
	var _ Connector = (*CTrader)(nil)
	var _ Connector = (*IG)(nil)
	var _ Connector = (*Saxo)(nil)
	var _ Connector = (*MetaTrader)(nil)
	var _ Connector = (*MockConnector)(nil)
	var _ Connector = (*Bitget)(nil)
	var _ Connector = (*KuCoin)(nil)
	var _ Connector = (*Coinbase)(nil)
	var _ Connector = (*Gate)(nil)
	var _ Connector = (*BingX)(nil)
	var _ Connector = (*Huobi)(nil)
	var _ Connector = (*Bitstamp)(nil)
}

// TestOptionalInterfaces verifies which connectors implement optional interfaces
func TestOptionalInterfaces(t *testing.T) {
	tests := []struct {
		name     string
		conn     Connector
		cashflow bool
		balMkt   bool
		funding  bool
		paper    bool
	}{
		{"Deribit", NewDeribit(&Credentials{APIKey: "k", APISecret: "s"}), true, true, true, true},
		// Kraken Futures reads transfers and realised funding off the account
		// log. One flex equity covers every market, so there is no per-market
		// split to offer.
		{"KrakenFutures", NewKrakenFutures(&Credentials{APIKey: "k", APISecret: "s"}), true, false, true, true},
		{"IBKR", NewIBKR(&Credentials{APIKey: "t", APISecret: "q"}), true, true, false, true},
		{"Alpaca", NewAlpaca(&Credentials{APIKey: "k", APISecret: "s"}), true, false, false, true},
		{"Tastytrade", NewTastytrade(&Credentials{APIKey: "a.b.c", APISecret: "s"}), true, false, false, true},
		{"Hyperliquid", NewHyperliquid(&Credentials{WalletAddress: "0x1"}), true, true, true, true},
		{"Lighter", NewLighter(&Credentials{WalletAddress: "0x1"}), true, true, false, true},
		{"Polymarket", NewPolymarket(&Credentials{WalletAddress: "0x1"}), true, false, false, true},
		{"PredictFun", NewPredictFun(&Credentials{WalletAddress: "0x1"}), true, false, false, true},
		{"MEXC", NewMEXC(&Credentials{APIKey: "k", APISecret: "s"}), true, true, true, false},
		// Bybit reads its capital flows from the unified transaction log, like
		// the other crypto venues; without the fetcher every snapshot carried
		// deposits=0 and a deposit read as performance. Its funding comes from
		// the execution list, kept out of the trades it would inflate.
		{"Bybit", NewBybit(&Credentials{APIKey: "k", APISecret: "s"}), true, false, true, false},
		// IG funds overnight on CFD positions and books it as its own ledger
		// row, so the funding fetcher is not swap-only.
		{"IG", NewIG(&Credentials{APIKey: "k", APISecret: "s", Passphrase: "u"}, false), true, false, true, true},
		// Saxo books capital from the transactions ledger and its interest,
		// financing and fees as funding; SIM is the paper gateway.
		{"Saxo", NewSaxo(&Credentials{APIKey: "a", APISecret: "r"}, true), true, false, true, true},
		{"Mock", NewMock(), false, false, false, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, hasCF := tt.conn.(CashflowFetcher)
			if hasCF != tt.cashflow {
				t.Errorf("CashflowFetcher: got %v, want %v", hasCF, tt.cashflow)
			}

			_, hasBM := tt.conn.(BalanceByMarketFetcher)
			if hasBM != tt.balMkt {
				t.Errorf("BalanceByMarketFetcher: got %v, want %v", hasBM, tt.balMkt)
			}

			_, hasFF := tt.conn.(FundingFeesFetcher)
			if hasFF != tt.funding {
				t.Errorf("FundingFeesFetcher: got %v, want %v", hasFF, tt.funding)
			}

			_, hasPD := tt.conn.(PaperAccountDetector)
			if hasPD != tt.paper {
				t.Errorf("PaperAccountDetector: got %v, want %v", hasPD, tt.paper)
			}
		})
	}
}

// TestMarketTypeConstants verifies all market type constants are defined
func TestAllMarketTypeConstants(t *testing.T) {
	types := []string{
		MarketSpot, MarketStocks, MarketSwap, MarketFutures, MarketOptions,
		MarketMargin, MarketEarn, MarketCFD, MarketForex, MarketCommodities,
	}

	seen := make(map[string]bool)
	for _, mt := range types {
		if mt == "" {
			t.Error("empty market type constant")
		}
		if seen[mt] {
			t.Errorf("duplicate market type: %s", mt)
		}
		seen[mt] = true
	}

	if len(types) != 10 {
		t.Fatalf("expected 10 market types, got %d", len(types))
	}
}
