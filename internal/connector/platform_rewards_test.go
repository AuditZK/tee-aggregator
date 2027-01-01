package connector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// binanceIncomeRows answers an income read with one row of the type asked.
func binanceIncomeRows(w http.ResponseWriter, r *http.Request, amounts map[string]string, asset string, at time.Time) {
	typ := r.URL.Query().Get("incomeType")
	if amount, ok := amounts[typ]; ok {
		_, _ = fmt.Fprintf(w, `[{"incomeType":"%s","asset":"%s","income":"%s","time":%d,"tranId":1}]`, typ, asset, amount, at.UnixMilli())
		return
	}
	_, _ = w.Write([]byte(`[]`))
}

func TestBinance_Cashflows_FuturesRewardsAreDeposits(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour)
	um := map[string]string{"WELCOME_BONUS": "50", "CONTEST_REWARD": "30", "REFERRAL_KICKBACK": "7", "COMMISSION_REBATE": "4", "API_REBATE": "3", "FUNDING_FEE": "2"}
	b := binanceFlowServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case strings.HasSuffix(r.URL.Path, "/fapi/v1/income"):
			binanceIncomeRows(w, r, um, "USDT", at)
		case strings.HasSuffix(r.URL.Path, "/dapi/v1/income"):
			binanceIncomeRows(w, r, map[string]string{"WELCOME_BONUS": "-0.01"}, "BTC", at)
		case strings.Contains(r.URL.Path, "/api/v3/ticker/price"):
			_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","price":"60000"}]`))
		default:
			return false
		}
		return true
	})
	flows, err := b.GetCashflows(context.Background(), at.Add(-time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got, want := cashflowAmounts(flows), []float64{-600, 7, 30, 50}; !slices.Equal(got, want) {
		t.Errorf("flows = %v, want %v", got, want)
	}
	if w := b.CapabilityWarnings(); len(w) != 0 {
		t.Errorf("warnings = %v, want none", w)
	}
}

// fapi refuses a Portfolio Margin key: its rewards are read from papi.
func TestBinance_Cashflows_PortfolioMarginRewardsAreDeposits(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour)
	b := binanceFlowServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		switch {
		case strings.HasPrefix(r.URL.Path, "/fapi/"), strings.HasPrefix(r.URL.Path, "/dapi/"):
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`))
		case r.URL.Path == "/papi/v1/account":
			_, _ = w.Write([]byte(`{"accountEquity":"1000","actualEquity":"1000"}`))
		case r.URL.Path == "/papi/v1/um/income":
			binanceIncomeRows(w, r, map[string]string{"WELCOME_BONUS": "50"}, "USDT", at)
		default:
			return false
		}
		return true
	})
	flows, err := b.GetCashflows(context.Background(), at.Add(-time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got := cashflowAmounts(flows); !slices.Equal(got, []float64{50}) {
		t.Errorf("flows = %v, want the bonus alone", got)
	}
}

// A key without futures has no reward to read; a failed read is named.
func TestBinance_Cashflows_UnreadRewardsAreNamed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   []string
	}{
		{"no futures scope", http.StatusUnauthorized, `{"code":-2014,"msg":"API-key format invalid."}`, nil},
		{"unreadable answer", http.StatusOK, `{"unexpected":true}`, []string{binanceRewardsUnread}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := binanceFlowServer(t, func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasSuffix(r.URL.Path, "/v1/income") {
					return false
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
				return true
			})
			if _, err := b.GetCashflows(context.Background(), time.Now().UTC().Add(-time.Hour)); err != nil {
				t.Fatalf("GetCashflows: %v", err)
			}
			if got := b.CapabilityWarnings(); !slices.Equal(got, tc.want) {
				t.Errorf("warnings = %v, want %v", got, tc.want)
			}
		})
	}
}

// A reward type the venue stops accepting must not cost the transfers.
func TestBybitGetCashflows_RefusedRewardTypeKeepsTheTransfers(t *testing.T) {
	at := time.Now().UTC().Add(-time.Hour)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("type") {
		case "TRANSFER_IN":
			io.WriteString(w, bybitPageJSON("", bybitRowJSON("t1", at, "USDT", "TRANSFER_IN", "500")))
		case "BONUS":
			io.WriteString(w, bybitPageJSON("", bybitRowJSON("t2", at, "USDT", "BONUS", "20")))
		case "AIRDROP":
			io.WriteString(w, `{"retCode":10001,"retMsg":"params error: type invalid"}`)
		default:
			io.WriteString(w, bybitPageJSON(""))
		}
	}))
	t.Cleanup(srv.Close)
	b := NewBybitWithClient(&Credentials{Exchange: "bybit", APIKey: "key", APISecret: "secret"}, &http.Client{Timeout: 5 * time.Second})
	b.baseURL = srv.URL

	flows, err := b.GetCashflows(context.Background(), at.Add(-time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if dep, wd := bySum(flows); len(flows) != 2 || !byApprox(dep, 520) || wd != 0 {
		t.Errorf("got %d flows dep=%v wd=%v, want the transfer and the bonus", len(flows), dep, wd)
	}
	if got := b.CapabilityWarnings(); !slices.Equal(got, []string{"bybit_reward_type_refused:AIRDROP"}) {
		t.Errorf("warnings = %v, want the refused type named", got)
	}
}

// Gifts cross the perimeter; interest and the account's own fees given back do not.
func TestOKXFundingBills_RewardsAreCapitalAndFeeRebatesAreNot(t *testing.T) {
	for typ, income := range map[string]bool{
		"28": false, "48": false, "49": false, "173": false, "181": false, "189": false, "229": false, "333": false,
		"68": true, "300": true, "400": true, "408": true, "523": true,
	} {
		if fundingIncomeTypes[typ] != income || fundingInternalTypes[typ] {
			t.Errorf("type %s: income %v internal %v, want income %v", typ, fundingIncomeTypes[typ], fundingInternalTypes[typ], income)
		}
	}
}
