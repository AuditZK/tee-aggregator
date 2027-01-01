package connector

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"
)

// The live perimeter is the perp account plus every spot balance, valued. A
// vault, staked HYPE, a sub-account and any other address are outside it.
// Cases ported from the history rebuilder's perimeter_test.go, so a live day
// and a rebuilt day book the same movement the same way.
func TestHyperliquidCrossingsFromDelta_BookWhatCrossesThePerimeter(t *testing.T) {
	me, other := "0xAbC0000000000000000000000000000000000001", "0x0000000000000000000000000000000000000002"
	evm := "0x2222222222222222222222222222222222222222"
	ts := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		delta  string
		usd    float64
		token  string
		size   float64
		booked bool
	}{
		{"deposit", `{"type":"deposit","usdc":"500.0"}`, 500, "", 0, true},
		{"withdraw nets its fee", `{"type":"withdraw","usdc":"100.0","netWithdrawnUsd":"99.0"}`, -99, "", 0, true},
		{"usdSend to another address", `{"type":"internalTransfer","usdc":"300.0","user":"` + me + `","destination":"` + other + `"}`, -300, "", 0, true},
		{"usdSend from another address", `{"type":"internalTransfer","usdc":"40.0","user":"` + other + `","destination":"` + me + `"}`, 40, "", 0, true},
		{"to a sub-account", `{"type":"subAccountTransfer","usdc":"70.0","user":"` + me + `","destination":"` + other + `"}`, -70, "", 0, true},
		{"USDC spot send out", `{"type":"spotTransfer","token":"USDC","amount":"25.0","usdcValue":"25.0","user":"` + me + `","destination":"` + other + `"}`, -25, "", 0, true},
		{"HYPE bridged to HyperEVM", `{"type":"spotTransfer","token":"HYPE","amount":"19.0","usdcValue":"1822.0","user":"` + me + `","destination":"` + evm + `"}`, 0, "HYPE", -19, true},
		{"HYPE received via send", `{"type":"send","user":"` + other + `","destination":"` + me + `","sourceDex":"spot","destinationDex":"spot","token":"HYPE","amount":"4.0","usdcValue":"380.0"}`, 0, "HYPE", 4, true},
		{"send between own dexes", `{"type":"send","user":"` + me + `","destination":"` + me + `","sourceDex":"spot","destinationDex":"","token":"USDC","amount":"50.0"}`, 0, "", 0, false},
		{"vault deposit", `{"type":"vaultDeposit","vault":"` + other + `","usdc":"500.0"}`, -500, "", 0, true},
		{"vault withdraw", `{"type":"vaultWithdraw","vault":"` + other + `","user":"` + me + `","requestedUsd":"10.2","netWithdrawnUsd":"10.1"}`, 10.1, "", 0, true},
		{"airdrop", `{"type":"spotGenesis","token":"PURR","amount":"1000.0"}`, 0, "PURR", 1000, true},
		{"stake HYPE", `{"type":"cStakingTransfer","token":"HYPE","amount":"12.5","isDeposit":true}`, 0, "HYPE", -12.5, true},
		{"unstake HYPE", `{"type":"cStakingTransfer","token":"HYPE","amount":"2.5","isDeposit":false}`, 0, "HYPE", 2.5, true},
		{"token id suffix", `{"type":"spotTransfer","token":"HYPE:0x0d01dc56dcaaca66ad901c959b4011ec","amount":"1.0","user":"` + me + `","destination":"` + other + `"}`, 0, "HYPE", -1, true},
		{"perp to spot", `{"type":"accountClassTransfer","usdc":"100.0","toPerp":false}`, 0, "", 0, false},
		{"liquidation", `{"type":"liquidation","accountValue":"10"}`, 0, "", 0, false},
		{"rewards claimed", `{"type":"rewardsClaim","token":"USDC","amount":"5.0"}`, 5, "", 0, true},
		{"rewards claimed, no token stated", `{"type":"rewardsClaim","amount":"2.5"}`, 2.5, "", 0, true},
		{"rewards claimed in a token", `{"type":"rewardsClaim","token":"HYPE","amount":"0.4"}`, 0, "HYPE", 0.4, true},
		{"vault leader commission", `{"type":"vaultLeaderCommission","user":"` + me + `","usdc":"5.0"}`, 0, "", 0, false},
		{"activation gas", `{"type":"accountActivationGas","token":"USDC","amount":"1.0"}`, 0, "", 0, false},
		{"deploy gas", `{"type":"deployGasAuction","token":"HYPE","amount":"1.0"}`, 0, "", 0, false},
		{"priority gas", `{"type":"gossipPriorityGasAuction","token":"HYPE","amount":"1.0"}`, 0, "", 0, false},
		{"request weight", `{"type":"reserveRequestWeight","weight":10,"usdc":"1.0"}`, 0, "", 0, false},
	}
	for _, c := range cases {
		got := hlCrossingsFromDelta(ts, json.RawMessage(c.delta), me)
		var first hlCrossing
		if len(got) > 0 {
			first = got[0]
		}
		if (len(got) > 0) != c.booked || math.Abs(first.usd-c.usd) > 1e-9 || first.token != c.token || math.Abs(first.size-c.size) > 1e-9 {
			t.Errorf("%s: got %+v, want usd %.2f token %q size %.2f booked=%v", c.name, got, c.usd, c.token, c.size, c.booked)
		}
	}
}

// A fee the account pays leaves the account with the movement. The live
// connector booked |usdc| alone and ended each withdrawal a dollar high.
func TestHyperliquidCrossingsFromDelta_FeesLeaveWithTheMovement(t *testing.T) {
	me, other := "0xAbC0000000000000000000000000000000000001", "0x0000000000000000000000000000000000000002"
	ts := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	sum := func(delta string) (usd float64, tokens map[string]float64) {
		tokens = map[string]float64{}
		for _, c := range hlCrossingsFromDelta(ts, json.RawMessage(delta), me) {
			if c.token != "" {
				tokens[c.token] += c.size
			} else {
				usd += c.usd
			}
		}
		return
	}
	if c, _ := sum(`{"type":"withdraw","usdc":"99.0","nonce":1,"fee":"1.0"}`); math.Abs(c+100) > 1e-9 {
		t.Errorf("withdraw of 99 with a 1 fee books %.2f, want -100", c)
	}
	if c, _ := sum(`{"type":"send","user":"` + me + `","destination":"` + other + `","token":"USDC","amount":"25.0","fee":"1.0","feeToken":""}`); math.Abs(c+26) > 1e-9 {
		t.Errorf("USDC send of 25 with a 1 fee books %.2f, want -26", c)
	}
	c, tok := sum(`{"type":"spotTransfer","user":"` + me + `","destination":"` + other + `","token":"HYPE","amount":"2.0","fee":"1.0","feeToken":""}`)
	if math.Abs(c+1) > 1e-9 || math.Abs(tok["HYPE"]+2) > 1e-9 {
		t.Errorf("HYPE sent with a USDC fee books cash %.2f and %v, want -1 and 2 HYPE out", c, tok)
	}
	if c, _ := sum(`{"type":"internalTransfer","usdc":"40.0","user":"` + other + `","destination":"` + me + `","fee":"1.0"}`); math.Abs(c-40) > 1e-9 {
		t.Errorf("a transfer received books %.2f, want 40: the sender pays the fee", c)
	}
	if c, _ := sum(`{"type":"vaultCreate","vault":"` + other + `","usdc":"130.0","fee":"100.0"}`); math.Abs(c+230) > 1e-9 {
		t.Errorf("vault created with 130 and a 100 fee books %.2f, want -230", c)
	}
}

// hlLedgerServer answers the ledger with rows and the spot price map with
// hlSpotMetaFixture (HYPE mid 40, PURR mid 10, DUSTY unpriced).
func hlLedgerServer(t *testing.T, wallet string, rows []map[string]any, metaStatus int) *Hyperliquid {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Type {
		case "userNonFundingLedgerUpdates":
			_ = json.NewEncoder(w).Encode(rows)
		case "spotMetaAndAssetCtxs":
			if metaStatus != 0 {
				http.Error(w, "down", metaStatus)
				return
			}
			_, _ = io.WriteString(w, hlSpotMetaFixture)
		default:
			http.Error(w, "unexpected info type", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHyperliquid(&Credentials{WalletAddress: wallet})
	h.client = &http.Client{Transport: hostRewriter{base: http.DefaultTransport, target: srvURL}}
	return h
}

// End to end: every crossing is valued in USD at the spot mid GetBalance
// uses, a perp<->spot move books nothing, and a token with no USDC pair is
// left out and named.
func TestHyperliquidCashflowsValueTokenCrossings(t *testing.T) {
	me, other := "0xAbC0000000000000000000000000000000000001", "0x0000000000000000000000000000000000000002"
	start := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	row := func(min int, hash, delta string) map[string]any {
		return map[string]any{"time": start.Add(time.Duration(min) * time.Minute).UnixMilli(), "hash": hash, "delta": json.RawMessage(delta)}
	}
	rows := []map[string]any{
		row(1, "0x1", `{"type":"deposit","usdc":"1000"}`),
		row(2, "0x2", `{"type":"accountClassTransfer","usdc":"400","toPerp":true}`),
		row(3, "0x3", `{"type":"spotTransfer","token":"HYPE","amount":"3","user":"`+me+`","destination":"`+other+`","fee":"1","feeToken":"USDC"}`),
		row(4, "0x4", `{"type":"vaultDeposit","vault":"`+other+`","usdc":"200"}`),
		row(5, "0x5", `{"type":"cStakingTransfer","token":"HYPE","amount":"2","isDeposit":true}`),
		row(6, "0x6", `{"type":"spotGenesis","token":"PURR","amount":"10"}`),
		row(7, "0x7", `{"type":"send","token":"DUSTY","amount":"9","user":"`+other+`","destination":"`+me+`"}`),
		row(8, "0x8", `{"type":"withdraw","usdc":"99","fee":"1"}`),
	}
	h := hlLedgerServer(t, me, rows, 0)

	flows, err := h.GetCashflows(context.Background(), start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	// deposit +1000, HYPE out 3x40 and its fee, vault -200, staked 2x40,
	// airdrop 10x10, withdraw 99 + fee 1. DUSTY has no price.
	want := []float64{1000, -120, -1, -200, -80, 100, -100}
	if len(flows) != len(want) {
		t.Fatalf("flows = %+v, want %v", flows, want)
	}
	for i, f := range flows {
		if math.Abs(f.Amount-want[i]) > 1e-9 {
			t.Fatalf("flow %d = %.2f, want %.2f (all: %v)", i, f.Amount, want[i], want)
		}
	}
	if w := h.CapabilityWarnings(); len(w) != 1 || w[0] != "hyperliquid_cashflow_unpriced:DUSTY" {
		t.Fatalf("warnings = %v, want hyperliquid_cashflow_unpriced:DUSTY", w)
	}
}

// With no price map, token crossings are named and left out; the USDC ones
// of the same window still count.
func TestHyperliquidCashflowsWithoutPricesKeepTheUSDCFlows(t *testing.T) {
	me, other := "0xAbC0000000000000000000000000000000000001", "0x0000000000000000000000000000000000000002"
	start := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	rows := []map[string]any{
		{"time": start.Add(time.Minute).UnixMilli(), "hash": "0x1", "delta": json.RawMessage(`{"type":"deposit","usdc":"50"}`)},
		{"time": start.Add(2 * time.Minute).UnixMilli(), "hash": "0x2", "delta": json.RawMessage(`{"type":"spotTransfer","token":"HYPE","amount":"3","user":"` + me + `","destination":"` + other + `"}`)},
	}
	h := hlLedgerServer(t, me, rows, http.StatusInternalServerError)

	flows, err := h.GetCashflows(context.Background(), start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 50 {
		t.Fatalf("flows = %+v, want the USDC deposit alone", flows)
	}
	if w := h.CapabilityWarnings(); len(w) != 1 || w[0] != "hyperliquid_cashflow_unpriced:HYPE" {
		t.Fatalf("warnings = %v, want hyperliquid_cashflow_unpriced:HYPE", w)
	}
}

// A movement the connector cannot place books nothing, so it has to be named:
// left silent, money leaving the account reads as a trading loss.
func TestHyperliquidCrossingsFromDelta_NamesWhatItCannotPlace(t *testing.T) {
	me, a, b := "0xAbC0000000000000000000000000000000000001", "0x0000000000000000000000000000000000000002", "0x0000000000000000000000000000000000000003"
	ts := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct{ name, delta, want string }{
		{"new type", `{"type":"brandNewMove","usdc":"100.0","user":"` + me + `","destination":"` + a + `"}`, "brandnewmove"},
		{"no type", `{"usdc":"100.0"}`, "unknown"},
		{"vault distribution", `{"type":"vaultDistribution","vault":"` + a + `","usdc":"10.0"}`, "vaultdistribution"},
		{"lending", `{"type":"borrowLend","token":"USDC","operation":"supply","amount":"10.0","interestAmount":"0.0"}`, "borrowlend"},
		{"liquidator deposit", `{"type":"hip3LiquidatorDeposit","dex":"x","amount":"10.0","token":"USDC"}`, "hip3liquidatordeposit"},
		{"send between two other addresses", `{"type":"send","token":"USDC","amount":"10.0","user":"` + a + `","destination":"` + b + `"}`, "send"},
		{"transfer without a destination", `{"type":"internalTransfer","usdc":"10.0","user":"` + me + `"}`, "internaltransfer"},
		{"amount sent as a number", `{"type":"send","token":"USDC","amount":10,"user":"` + me + `","destination":"` + a + `"}`, "send"},
	}
	for _, c := range cases {
		got := hlCrossingsFromDelta(ts, json.RawMessage(c.delta), me)
		if len(got) != 1 || got[0].unclassified != c.want || got[0].usd != 0 || got[0].size != 0 {
			t.Errorf("%s: got %+v, want it named %q and nothing booked", c.name, got, c.want)
		}
	}
}

// The marker reaches the sync status through CapabilityWarnings, once per type,
// beside the flows of the same window, and goes away with the next clean read.
func TestHyperliquidCashflowsReportUnrecognisedMovements(t *testing.T) {
	me := "0xAbC0000000000000000000000000000000000001"
	start := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	row := func(min int, hash, delta string) map[string]any {
		return map[string]any{"time": start.Add(time.Duration(min) * time.Minute).UnixMilli(), "hash": hash, "delta": json.RawMessage(delta)}
	}
	deposit := row(1, "0x1", `{"type":"deposit","usdc":"50"}`)
	h := hlLedgerServer(t, me, []map[string]any{
		deposit,
		row(2, "0x2", `{"type":"brandNewMove","usdc":"10"}`),
		row(3, "0x3", `{"type":"brandNewMove","usdc":"20"}`),
		row(4, "0x4", `{"type":"spotGenesis","token":"DUSTY","amount":"9"}`),
	}, 0)

	flows, err := h.GetCashflows(context.Background(), start)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if len(flows) != 1 || flows[0].Amount != 50 {
		t.Fatalf("flows = %+v, want the deposit alone", flows)
	}
	want := []string{"hyperliquid_cashflow_unpriced:DUSTY", "hyperliquid_ledger_unclassified:brandnewmove"}
	if w := h.CapabilityWarnings(); !slices.Equal(w, want) {
		t.Fatalf("warnings = %v, want %v", w, want)
	}

	h.client = hlLedgerServer(t, me, []map[string]any{deposit}, 0).client
	if _, err := h.GetCashflows(context.Background(), start); err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if w := h.CapabilityWarnings(); len(w) != 0 {
		t.Fatalf("warnings = %v after a clean read, want none", w)
	}
}
