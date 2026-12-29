package service

import (
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
)

// A demo account held 1000 USDT and 1 BTC at 2000 yesterday. BTC is at 3000
// today, and its transaction log says only what each case gives it.
func TestDBBybitDemo_FlowsReadFromTheBalance(t *testing.T) {
	transfer := func(id, typ string, usdt float64) string {
		return fmt.Sprintf(`{"id":%q,"currency":"USDT","type":%q,"cashFlow":"%v","transactionTime":"%d"}`,
			id, typ, usdt, time.Now().Add(-time.Second).UnixMilli())
	}
	for _, tc := range []struct {
		name        string
		demo        bool
		usdt        float64
		log         map[string]string
		fail        string
		deposits    float64
		withdrawals float64
	}{
		{name: "BTC alone moved", demo: true, usdt: 1000},
		{name: "funds added, not in the log", demo: true, usdt: 1700, deposits: 700},
		{name: "funds taken out, not in the log", demo: true, usdt: 400, withdrawals: 600},
		{name: "funds added and in the log count once", demo: true, usdt: 1700,
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 700)}, deposits: 700},
		{name: "a listed deposit and an unlisted one", demo: true, usdt: 1700,
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 200)}, deposits: 700},
		{name: "a listed deposit and withdrawal stay apart", demo: true, usdt: 1700,
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 900), "TRANSFER_OUT": transfer("2", "TRANSFER_OUT", -200)}, deposits: 900, withdrawals: 200},
		{name: "listed both ways, plus an unlisted deposit", demo: true, usdt: 2200,
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 900), "TRANSFER_OUT": transfer("2", "TRANSFER_OUT", -200)}, deposits: 1400, withdrawals: 200},
		{name: "listed both ways, plus an unlisted withdrawal", demo: true, usdt: 1200,
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 900), "TRANSFER_OUT": transfer("2", "TRANSFER_OUT", -200)}, deposits: 900, withdrawals: 700},
		{name: "past price not readable, the log stands", demo: true, usdt: 1700, fail: "/v5/market/kline",
			log: map[string]string{"TRANSFER_IN": transfer("1", "TRANSFER_IN", 200)}, deposits: 200},
		{name: "a live account keeps its log alone", usdt: 1700},
	} {
		t.Run(tc.name, func(t *testing.T) {
			equity := tc.usdt + 3000
			onNet(t, func(r *http.Request) (int, string) {
				if (r.URL.Host == "api-demo.bybit.com") != tc.demo {
					t.Errorf("%s asked for %s", r.URL.Host, r.URL.Path)
				}
				if tc.fail == r.URL.Path {
					return 200, `{"retCode":10016,"retMsg":"Service error"}`
				}
				list := ""
				switch r.URL.Path {
				case "/v5/user/query-api":
					return 200, `{"retCode":0,"result":{"userID":42000002}}`
				case "/v5/account/wallet-balance":
					list = fmt.Sprintf(`{"totalEquity":"%v","totalPerpUPL":"0","totalAvailableBalance":"%v","coin":[`+
						`{"coin":"USDT","equity":"%v","usdValue":"%v","unrealisedPnl":"0"},{"coin":"BTC","equity":"1","usdValue":"3000","unrealisedPnl":""}]}`,
						equity, equity, tc.usdt, tc.usdt)
				case "/v5/account/transaction-log":
					list = tc.log[r.URL.Query().Get("type")]
				case "/v5/market/kline":
					if !tc.demo {
						t.Error("a live account was restated")
					}
					list = `["0","2000","2000","2000","2000","1","1"]`
				}
				return 200, `{"retCode":0,"result":{"nextPageCursor":"","list":[` + list + `]}}`
			})
			h := placesHarness(t)
			h.seedConnection(t, "bybit", "main", "k", "s")
			if err := h.conns.UpdateIsPaper(h.ctx, h.connection(t, "bybit", "main").ID, tc.demo); err != nil {
				t.Fatal(err)
			}
			if err := h.snaps.Upsert(h.ctx, &repository.Snapshot{
				UserUID: dbUser, Exchange: "bybit", Label: "main", Timestamp: startOfTodayUTC().Add(-24 * time.Hour),
				TotalEquity: 3050, RealizedBalance: 3000, UnrealizedPnL: 50,
			}); err != nil {
				t.Fatal(err)
			}

			if res := h.sync.SyncConnectionScheduledByLabel(h.ctx, dbUser, "bybit", "main"); !res.Success {
				t.Fatalf("sync: %+v", res)
			}
			snap := h.snapshotToday(t, "bybit", "main")
			if snap.TotalEquity != equity || math.Abs(snap.Deposits-tc.deposits) > 1e-6 || math.Abs(snap.Withdrawals-tc.withdrawals) > 1e-6 {
				t.Errorf("equity, deposits, withdrawals = %v, %v, %v, want %v, %v, %v",
					snap.TotalEquity, snap.Deposits, snap.Withdrawals, equity, tc.deposits, tc.withdrawals)
			}

			today := startOfTodayUTC()
			_, err := h.sync.ReflowCashflows(h.ctx, dbUser, "bybit", "main", today, today, false)
			if refused := err != nil && strings.Contains(err.Error(), "read from the balance"); refused != tc.demo {
				t.Errorf("reflow = %v, want refused %v", err, tc.demo)
			}
		})
	}
}
