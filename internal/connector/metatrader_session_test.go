package connector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// deadSessionBridge hands out sessions s1, s2, ... and answers a session path
// with the given failure while the session is listed in dead. The failure is
// what mt-bridge sends when the broker has closed the socket under a session.
type deadSessionBridge struct {
	mu       sync.Mutex
	connects int
	dead     map[string]bool
	calls    []string
	status   int
	body     string
}

func (b *deadSessionBridge) handler(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/api/v1/connect" {
		b.connects++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"data":    map[string]any{"session_id": "s" + string(rune('0'+b.connects))},
		})
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, metatraderPathSessions)
	session, endpoint, _ := strings.Cut(rest, "/")
	b.calls = append(b.calls, session+"/"+endpoint)
	if b.dead[session] {
		w.WriteHeader(b.status)
		_, _ = w.Write([]byte(b.body))
		return
	}
	var data any
	switch endpoint {
	case "account-info":
		data = map[string]any{"balance": 0.26, "equity": 0.26, "currency": "USC", "server_offset_seconds": 7200}
	case "positions":
		data = []any{}
	case "deals":
		data = map[string]any{"deals": []any{}}
	case "margin":
		data = []map[string]any{{"margin_free": 1, "margin_known": true}}
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "data": data})
}

const brokerClosedSocket = `{"success":false,"error":{"code":"INTERNAL_ERROR","message":"recv account info: response too short: 0"}}`

func newDeadSessionBridge(t *testing.T, status int, body string) (*deadSessionBridge, *MetaTrader) {
	t.Helper()
	b := &deadSessionBridge{dead: map[string]bool{}, status: status, body: body}
	srv := httptest.NewServer(http.HandlerFunc(b.handler))
	t.Cleanup(srv.Close)
	return b, newTestMetaTrader(t, srv.URL, "PUPrime-Live2")
}

// The SANITY-001 re-read: the first read works, the broker
// closes the socket while the guard waits, the second read must still land.
func TestMetaTraderReopensSessionTheBrokerClosed(t *testing.T) {
	b, mt := newDeadSessionBridge(t, http.StatusInternalServerError, brokerClosedSocket)
	ctx := context.Background()

	if _, err := mt.GetBalance(ctx); err != nil {
		t.Fatalf("first read: %v", err)
	}
	b.mu.Lock()
	b.dead["s1"] = true
	b.mu.Unlock()

	bal, err := mt.GetBalance(ctx)
	if err != nil {
		t.Fatalf("re-read after the broker closed the socket: %v", err)
	}
	if math.Abs(bal.Equity-0.0026) > 1e-12 || bal.Currency != "USD" {
		t.Errorf("re-read balance = %v %s, want 0.0026 USD", bal.Equity, bal.Currency)
	}
	if b.connects != 2 {
		t.Errorf("connects = %d, want 2 (the first session, then one new one)", b.connects)
	}
	want := []string{"s1/account-info", "s1/account-info", "s2/account-info"}
	if strings.Join(b.calls, ",") != strings.Join(want, ",") {
		t.Errorf("calls = %v, want %v", b.calls, want)
	}
}

// Every session read of the connector recovers the same way, not only the
// balance: a sync reads positions and deals on the session it holds.
func TestMetaTraderSessionReadsAllRecover(t *testing.T) {
	reads := map[string]func(*MetaTrader) error{
		"positions": func(mt *MetaTrader) error { _, err := mt.GetPositions(context.Background()); return err },
		"trades": func(mt *MetaTrader) error {
			_, err := mt.GetTrades(context.Background(), time.Now().Add(-24*time.Hour), time.Now())
			return err
		},
		"cashflows": func(mt *MetaTrader) error {
			_, err := mt.GetCashflows(context.Background(), time.Now().Add(-24*time.Hour))
			return err
		},
		"funding": func(mt *MetaTrader) error {
			_, err := mt.GetFundingFees(context.Background(), nil, time.Now().Add(-24*time.Hour))
			return err
		},
		"margin": func(mt *MetaTrader) error {
			_, err := mt.askFreeMargins(context.Background(), []*mtDayState{{balance: 1, open: []mtOpenPosition{{symbol: "EURUSD", side: 1, units: mtLotUnit}}}})
			return err
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			b, mt := newDeadSessionBridge(t, http.StatusInternalServerError, brokerClosedSocket)
			if _, err := mt.GetBalance(context.Background()); err != nil {
				t.Fatalf("open: %v", err)
			}
			b.mu.Lock()
			b.dead["s1"] = true
			b.mu.Unlock()
			if err := read(mt); err != nil {
				t.Fatalf("%s on a closed session: %v", name, err)
			}
			if b.connects != 2 {
				t.Errorf("connects = %d, want 2", b.connects)
			}
		})
	}
}

// A failure that is an answer, not a dead socket, is returned as it is: no
// new session, no second call. History reconstruction asks for many symbols
// and must not double its calls on each one the broker refuses.
func TestMetaTraderKeepsSessionOnOtherErrors(t *testing.T) {
	b, mt := newDeadSessionBridge(t, http.StatusInternalServerError,
		`{"success":false,"error":{"code":"INTERNAL_ERROR","message":"symbol XAUUSD.x not found"}}`)
	if _, err := mt.GetBalance(context.Background()); err != nil {
		t.Fatalf("open: %v", err)
	}
	b.mu.Lock()
	b.dead["s1"] = true
	b.mu.Unlock()

	if _, err := mt.GetBalance(context.Background()); err == nil {
		t.Fatal("want the bridge error back")
	}
	if b.connects != 1 {
		t.Errorf("connects = %d, want 1", b.connects)
	}
	if len(b.calls) != 2 {
		t.Errorf("calls = %v, want exactly 2", b.calls)
	}
}

// One new session, never a loop: when the new one is dead too, the error of
// that second call is what the sync records.
func TestMetaTraderReopensOnlyOnce(t *testing.T) {
	b, mt := newDeadSessionBridge(t, http.StatusInternalServerError, brokerClosedSocket)
	b.dead["s1"], b.dead["s2"], b.dead["s3"] = true, true, true

	_, err := mt.GetBalance(context.Background())
	if err == nil || !strings.Contains(err.Error(), "response too short") {
		t.Fatalf("err = %v, want the bridge error of the second session", err)
	}
	if b.connects != 2 {
		t.Errorf("connects = %d, want 2", b.connects)
	}
}

func TestMTSessionDead(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{nil, false},
		{errors.New(`mt-bridge status 404: {"error":{"code":"SESSION_NOT_FOUND"}}`), true},
		{errors.New(`mt-bridge status 500: ` + brokerClosedSocket), true},
		{errors.New(`mt-bridge [INTERNAL_ERROR]: not connected`), true},
		{errors.New(`mt-bridge status 500: {"error":{"message":"send account info: write: broken pipe"}}`), true},
		{errors.New(`mt-bridge status 500: {"error":{"message":"recv cmd 4: read tcp 10.0.0.1:4000->10.0.0.2:443: i/o timeout"}}`), true},
		{errors.New(`mt-bridge status 500: {"error":{"message":"no answer to cmd 5"}}`), true},
		{errors.New(`mt-bridge status 500: {"error":{"message":"cmd 18 refused: code=1"}}`), false},
		{errors.New("mt-bridge status 404: 404 page not found"), false},
		{errors.New(`mt-bridge status 500: {"error":{"message":"symbol not found"}}`), false},
		{errors.New(`mt-bridge status 502: {"error":{"code":"PROTOCOL_ERROR","message":"login failed: code=3"}}`), false},
		{errors.New(`mt-bridge status 401: {"error":{"code":"UNAUTHORIZED"}}`), false},
	}
	for _, tc := range cases {
		if got := mtSessionDead(tc.err); got != tc.want {
			t.Errorf("mtSessionDead(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
