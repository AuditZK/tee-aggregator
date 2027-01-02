package connector

import (
	"fmt"
	"strings"

	"github.com/trackrecord/enclave/internal/config"
	"github.com/trackrecord/enclave/internal/proxy"
)

// ErrUnsupportedExchange is returned when exchange is not supported
var ErrUnsupportedExchange = fmt.Errorf("unsupported exchange")

// Factory creates exchange connectors
type Factory struct {
	proxyCfg *proxy.Config
}

// NewFactory creates a new connector factory with no proxy.
func NewFactory() *Factory {
	return &Factory{}
}

// NewFactoryWithProxy creates a factory that routes geo-restricted exchanges
// through the given HTTP proxy (e.g. Binance from EU datacenters).
func NewFactoryWithProxy(cfg *proxy.Config) *Factory {
	return &Factory{proxyCfg: cfg}
}

// Create returns a connector for the given credentials
func (f *Factory) Create(creds *Credentials) (Connector, error) {
	exchange := strings.ToLower(strings.TrimSpace(creds.Exchange))

	switch exchange {
	case "binance", "binance_futures", "binanceusdm":
		// Route through proxy if configured (Binance geo-blocks EU regions).
		// proxyCfg.ShouldProxy is nil-safe and returns false when no proxy is set.
		if f.proxyCfg.ShouldProxy("binance") {
			client := f.proxyCfg.NewClient("binance")
			return NewBinanceWithClient(creds, client), nil
		}
		return NewBinance(creds), nil
	case "bybit":
		// Same geo-block family as Binance: CloudFront country-blocks the
		// enclave's region (403 before auth). Proxy when configured.
		if f.proxyCfg.ShouldProxy("bybit") {
			return NewBybitWithClient(creds, f.proxyCfg.NewClient("bybit")), nil
		}
		return NewBybit(creds), nil
	case "okx":
		return NewOKX(creds), nil
	case "kraken":
		return NewKraken(creds), nil
	case "kraken_futures":
		return NewKrakenFutures(creds), nil
	case "deribit":
		return NewDeribit(creds), nil
	case "mexc":
		return NewMEXC(creds), nil
	case "bitget":
		return NewBitget(creds), nil
	case "kucoin":
		return NewKuCoin(creds), nil
	case "coinbase":
		return NewCoinbase(creds), nil
	case "gate":
		return NewGate(creds), nil
	case "bingx":
		return NewBingX(creds), nil
	case "huobi":
		return NewHuobi(creds), nil
	case "bitstamp":
		return NewBitstamp(creds), nil

	// Traditional brokers
	case "ibkr":
		return NewIBKR(creds), nil
	case "alpaca":
		return NewAlpaca(creds), nil
	case "tradestation":
		return NewTradeStation(creds), nil
	case "tastytrade":
		return NewTastytrade(creds), nil
	case "saxo":
		return NewSaxo(creds, false), nil
	case "saxo_sim":
		return NewSaxo(creds, true), nil

	// DEX (read-only, wallet address)
	case "hyperliquid":
		return NewHyperliquid(creds), nil
	case "lighter":
		return NewLighter(creds), nil
	case "polymarket":
		return NewPolymarket(creds), nil
	case "predictfun":
		return NewPredictFun(creds), nil

	// CFD/Forex brokers
	case "ctrader":
		return NewCTrader(creds), nil
	// IG's demo and live environments are separate credential sets on separate
	// hosts, and all three credential slots are taken (key, password,
	// identifier), so the environment rides on the exchange id.
	case "ig":
		return NewIG(creds, false), nil
	case "ig_demo":
		return NewIG(creds, true), nil
	case "mt4", "mt5", "exness":
		return NewMetaTrader(creds)

	// Testing. The mock connector fabricates balances and trades; it must never
	// feed the signed-report pipeline, so it is unavailable in production.
	case "mock":
		if isProductionEnv() {
			return nil, fmt.Errorf("%w: mock is disabled in production", ErrUnsupportedExchange)
		}
		return NewMock(), nil

	default:
		return nil, fmt.Errorf(
			"%w: %s. Supported: %s",
			ErrUnsupportedExchange,
			exchange,
			strings.Join(f.SupportedExchanges(), ", "),
		)
	}
}

// SupportedExchanges returns list of supported exchanges
func (f *Factory) SupportedExchanges() []string {
	exchanges := []string{
		"binance",
		"binance_futures",
		"binanceusdm",
		"bybit",
		"okx",
		"kraken",
		"kraken_futures",
		"deribit",
		"bitget",
		"mexc",
		"kucoin",
		"coinbase",
		"gate",
		"bingx",
		"huobi",
		"bitstamp",
		"ibkr",
		"alpaca",
		"tradestation",
		"tastytrade",
		"saxo",
		"saxo_sim",
		"hyperliquid",
		"lighter",
		"polymarket",
		"predictfun",
		"ctrader",
		"ig",
		"ig_demo",
		"mt4",
		"mt5",
		"exness",
	}
	// mock is a test-only connector — not advertised (nor creatable) in
	// production; see Create.
	if !isProductionEnv() {
		exchanges = append(exchanges, "mock")
	}
	return exchanges
}

// isProductionEnv gates the mock connector, so fabricated balances and trades
// cannot enter the signed-report pipeline.
func isProductionEnv() bool {
	return config.IsProductionEnv()
}
