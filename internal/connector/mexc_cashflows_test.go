package connector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type mexcWindow struct{ start, end int64 }

// mexcLedger serves the two wallet history routes the way MEXC does: a row is
// returned when it was filed inside [startTime, endTime], anything else is 404.
type mexcLedger struct {
	deposits, withdrawals []map[string]any
	refuse                bool

	mu      sync.Mutex
	windows map[string][]mexcWindow
}

func (l *mexcLedger) serve(t *testing.T) *MEXC {
	t.Helper()
	l.windows = map[string][]mexcWindow{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		var rows []map[string]any
		filed := ""
		switch r.URL.Path {
		case "/api/v3/capital/deposit/hisrec":
			rows, filed = l.deposits, "insertTime"
		case "/api/v3/capital/withdraw/history":
			rows, filed = l.withdrawals, "applyTime"
		case "/api/v3/ticker/price":
			_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","price":"60000"}]`))
			return
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":404,"msg":"Not Found"}`))
			return
		}
		if l.refuse {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":700007,"msg":"No permission to access the endpoint."}`))
			return
		}
		start, _ := strconv.ParseInt(r.URL.Query().Get("startTime"), 10, 64)
		end, _ := strconv.ParseInt(r.URL.Query().Get("endTime"), 10, 64)
		l.mu.Lock()
		l.windows[r.URL.Path] = append(l.windows[r.URL.Path], mexcWindow{start, end})
		l.mu.Unlock()
		out := []map[string]any{}
		for _, row := range rows {
			raw, _ := json.Marshal(row[filed])
			if at := int64(ParseLooseNumber(raw)); at >= start && at <= end {
				out = append(out, row)
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(srv.Close)
	m := NewMEXC(&Credentials{APIKey: "k", APISecret: "s"})
	m.base.BaseURL = srv.URL
	return m
}

func quotedMillis(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

func mexcDeposit(coin, amount string, status any, at time.Time) map[string]any {
	return map[string]any{"coin": coin, "amount": amount, "status": status, "insertTime": quotedMillis(at), "updateTime": quotedMillis(at.Add(time.Minute))}
}

func mexcWithdrawal(coin, amount string, status any, at time.Time) map[string]any {
	return map[string]any{"id": "w", "coin": coin, "amount": amount, "transactionFee": "1", "transferType": "0", "status": status, "applyTime": quotedMillis(at), "updateTime": quotedMillis(at.Add(time.Minute))}
}

func TestMEXC_Cashflows_BooksSettledFlowsOnly(t *testing.T) {
	now := time.Now().UTC()
	at := now.Add(-3 * time.Hour)
	bare := mexcWithdrawal("USDT-TRX", "40", 7, at)
	bare["applyTime"], bare["updateTime"] = at.UnixMilli(), at.Add(time.Minute).UnixMilli()

	l := &mexcLedger{
		deposits: []map[string]any{
			mexcDeposit("USDC-MATIC", "100", "5", at),
			mexcDeposit("BTC", "0.5", 12, at),
			mexcDeposit("USDT", "7", "1", at),
			mexcDeposit("USDT", "8", "4", at),
			mexcDeposit("USDT", "9", "7", at),
		},
		withdrawals: []map[string]any{
			mexcWithdrawal("USDT-TRX", "250", "7", at),
			bare,
			mexcWithdrawal("USDT", "11", "6", at),
			mexcWithdrawal("USDT", "12", "8", at),
			mexcWithdrawal("USDT", "13", "9", at),
		},
	}
	m := l.serve(t)

	flows, err := m.GetCashflows(context.Background(), now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got, want := cashflowAmounts(flows), []float64{-250, -40, 100, 30000}; !slices.Equal(got, want) {
		t.Errorf("flows = %v, want %v", got, want)
	}
	for _, f := range flows {
		if d := math.Abs(f.Timestamp.Sub(at.Add(time.Minute)).Seconds()); d > 1 {
			t.Errorf("flow %v dated %s, want its settlement", f.Amount, f.Timestamp)
		}
	}
	if w := m.CapabilityWarnings(); len(w) != 0 {
		t.Errorf("warnings = %v, want none", w)
	}
}

// A transfer filed before midnight and settled after moves the balance on the
// second day: the first read sees it pending, the second must still find it.
func TestMEXC_Cashflows_DatedBySettlement(t *testing.T) {
	since := time.Now().UTC().Add(-12 * time.Hour)
	crossing := mexcWithdrawal("USDT", "300", "7", since.Add(-10*time.Minute))
	crossing["updateTime"] = quotedMillis(since.Add(20 * time.Minute))
	settledBefore := mexcWithdrawal("USDT", "60", "7", since.Add(-2*time.Hour))
	noUpdate := mexcDeposit("USDT", "30", "5", since.Add(time.Hour))
	delete(noUpdate, "updateTime")

	l := &mexcLedger{deposits: []map[string]any{noUpdate}, withdrawals: []map[string]any{crossing, settledBefore}}
	flows, err := l.serve(t).GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got, want := cashflowAmounts(flows), []float64{-300, 30}; !slices.Equal(got, want) {
		t.Errorf("flows = %v, want %v", got, want)
	}
}

func TestMEXC_Cashflows_LongWindowIsReadInWeeks(t *testing.T) {
	now := time.Now().UTC()
	since := now.Add(-40 * 24 * time.Hour)
	l := &mexcLedger{withdrawals: []map[string]any{
		mexcWithdrawal("USDT", "1", "7", since.Add(time.Hour)),
		mexcWithdrawal("USDT", "2", "7", now.Add(-20*24*time.Hour)),
		mexcWithdrawal("USDT", "3", "7", now.Add(-time.Hour)),
	}}
	flows, err := l.serve(t).GetCashflows(context.Background(), since)
	if err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	if got, want := cashflowAmounts(flows), []float64{-3, -2, -1}; !slices.Equal(got, want) {
		t.Errorf("flows = %v, want %v", got, want)
	}
	for path, ws := range l.windows {
		for i, w := range ws {
			if span := time.Duration(w.end-w.start) * time.Millisecond; span > 7*24*time.Hour {
				t.Errorf("%s window %d spans %s, MEXC serves seven days at most", path, i, span)
			}
			if i > 0 && w.start != ws[i-1].end+1 {
				t.Errorf("%s window %d starts at %d after one ending at %d", path, i, w.start, ws[i-1].end)
			}
		}
	}
}

// MEXC keeps 90 days: an older start is moved up to what it serves.
func TestMEXC_Cashflows_StaysWithinTheKeptHistory(t *testing.T) {
	l := &mexcLedger{}
	if _, err := l.serve(t).GetCashflows(context.Background(), time.Now().UTC().Add(-200*24*time.Hour)); err != nil {
		t.Fatalf("GetCashflows: %v", err)
	}
	oldest := time.Now().Add(-90 * 24 * time.Hour).UnixMilli()
	for path, ws := range l.windows {
		if len(ws) == 0 || ws[0].start < oldest {
			t.Errorf("%s read from %v, older than the 90 days MEXC keeps", path, ws)
		}
	}
}

func TestMEXC_Cashflows_UnreadLedgerIsAnError(t *testing.T) {
	t.Run("key without the right", func(t *testing.T) {
		m := (&mexcLedger{refuse: true}).serve(t)
		if flows, err := m.GetCashflows(context.Background(), time.Now().Add(-24*time.Hour)); !errors.Is(err, ErrCashflowsRefused) {
			t.Fatalf("flows = %v, err = %v, want the refusal", flows, err)
		}
		if w := m.CapabilityWarnings(); !slices.Equal(w, []string{"cashflow_permission_missing"}) {
			t.Errorf("warnings = %v, want the missing right", w)
		}
	})
	t.Run("answer that is not a list", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"code":1,"msg":"x"}`))
		}))
		t.Cleanup(srv.Close)
		m := NewMEXC(&Credentials{APIKey: "k", APISecret: "s"})
		m.base.BaseURL = srv.URL
		if _, err := m.GetCashflows(context.Background(), time.Now().Add(-24*time.Hour)); err == nil {
			t.Error("no error, want the unreadable ledger reported")
		}
	})
	t.Run("full page", func(t *testing.T) {
		row := mexcWithdrawal("USDT", "1", "7", time.Now().Add(-time.Hour))
		m := (&mexcLedger{withdrawals: slices.Repeat([]map[string]any{row}, 1000)}).serve(t)
		_, err := m.GetCashflows(context.Background(), time.Now().Add(-24*time.Hour))
		if err == nil || !strings.Contains(err.Error(), "1000") {
			t.Errorf("err = %v, want a full page refused", err)
		}
	})
}
