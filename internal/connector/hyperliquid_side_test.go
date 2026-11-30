package connector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"testing"
	"time"
)

// Hyperliquid states a fill's side as the book it hit: B for the bid (a buy),
// A for the ask (a sell).
func TestHyperliquidGetTrades_SideMapping(t *testing.T) {
	now := time.Now()
	fills := fmt.Sprintf(`[
		{"coin":"BTC","px":"100","sz":"1","side":"B","time":%d,"fee":"0","tid":1,"closedPnl":"0"},
		{"coin":"BTC","px":"101","sz":"1","side":"A","time":%d,"fee":"0","tid":2,"closedPnl":"0"}
	]`, now.UnixMilli(), now.UnixMilli())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, fills)
	}))
	defer srv.Close()
	target, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse test server URL: %v", err)
	}
	h := NewHyperliquid(&Credentials{WalletAddress: "0x000000000000000000000000000000000000dead"})
	h.client = &http.Client{Transport: hostRewriter{base: http.DefaultTransport, target: target}}

	trades, err := h.GetTrades(context.Background(), now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatalf("GetTrades: %v", err)
	}
	sort.Slice(trades, func(i, j int) bool { return trades[i].ID < trades[j].ID })
	if len(trades) != 2 || trades[0].Side != "buy" || trades[1].Side != "sell" {
		t.Fatalf("sides = %+v, want the B fill a buy and the A fill a sell", trades)
	}
}
