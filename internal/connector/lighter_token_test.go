package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// lighterTokenServer serves the public account endpoint for accountIndex and
// answers /api/v1/export according to exportStatus/exportBody. It records the
// authorization header and account_index the export call carried.
type lighterTokenServer struct {
	*httptest.Server
	exportHits  atomic.Int32
	gotAuth     atomic.Value
	gotIndex    atomic.Value
	exportCalls func(w http.ResponseWriter)
}

func newLighterTokenServer(t *testing.T, accountJSON string, export func(w http.ResponseWriter)) *lighterTokenServer {
	t.Helper()
	s := &lighterTokenServer{exportCalls: export}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/account":
			if r.Header.Get("authorization") != "" {
				t.Errorf("account read carried an authorization header")
			}
			_, _ = w.Write([]byte(accountJSON))
		case "/api/v1/export":
			s.exportHits.Add(1)
			s.gotAuth.Store(r.Header.Get("authorization"))
			s.gotIndex.Store(r.URL.Query().Get("account_index"))
			s.exportCalls(w)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

const lighterTestAccount = `{"accounts":[{"index":713194,"l1_address":"0xAbC1234567890abcdef01234567890abcdef0123","total_asset_value":"100","collateral":"100","available_balance":"100","positions":[]}]}`

func refuseToken(w http.ResponseWriter) {
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"code":20013,"message":"invalid auth"}`))
}

func TestLighterTestConnectionRefusesATokenTheVenueRejects(t *testing.T) {
	srv := newLighterTokenServer(t, lighterTestAccount, refuseToken)
	err := lighterAt(srv.URL).TestConnection(context.Background())
	if err == nil {
		t.Fatal("connection accepted with a token the venue refused")
	}
	if errors.Is(err, ErrTransient) {
		t.Errorf("refused token classified transient: %v", err)
	}
	if ClassifyConnectFailure(err) != ConnectFailureCredentials {
		t.Errorf("refused token not classified as a credential failure: %v", err)
	}
	if srv.exportHits.Load() != 1 {
		t.Fatalf("token checked %d times, want 1", srv.exportHits.Load())
	}
	if got := srv.gotAuth.Load(); got != lighterTestToken {
		t.Errorf("authorization header = %v, want the token", got)
	}
	if got := srv.gotIndex.Load(); got != "713194" {
		t.Errorf("account_index = %v, want the token's index", got)
	}
}

func TestLighterTestConnectionAcceptsATokenTheVenueAccepts(t *testing.T) {
	for name, body := range map[string]string{
		"no data":  `{"code":22504,"message":"no data"}`,
		"ok":       `{"code":200}`,
		"data url": `{"code":200,"data_url":"https://example.com/x.csv"}`,
	} {
		t.Run(name, func(t *testing.T) {
			srv := newLighterTokenServer(t, lighterTestAccount, func(w http.ResponseWriter) { _, _ = w.Write([]byte(body)) })
			if err := lighterAt(srv.URL).TestConnection(context.Background()); err != nil {
				t.Fatalf("TestConnection: %v", err)
			}
			if srv.exportHits.Load() != 1 {
				t.Errorf("token checked %d times, want 1", srv.exportHits.Load())
			}
		})
	}
}

func TestLighterTestConnectionRefusesAnAuthCodeInA200(t *testing.T) {
	srv := newLighterTokenServer(t, lighterTestAccount, func(w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"code":20013,"message":"invalid auth"}`))
	})
	err := lighterAt(srv.URL).TestConnection(context.Background())
	if err == nil {
		t.Fatal("connection accepted")
	}
	if errors.Is(err, ErrTransient) {
		t.Errorf("classified transient: %v", err)
	}
}

// An answer that is neither a success nor an authentication refusal defers
// the check rather than blaming the user's token.
func TestLighterTestConnectionDefersAnUnrecognisedAnswer(t *testing.T) {
	for name, write := range map[string]func(http.ResponseWriter){
		"empty object":        func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{}`)) },
		"not json":            func(w http.ResponseWriter) { _, _ = w.Write([]byte(`<html></html>`)) },
		"other code in a 200": func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"code":22403,"message":"time range"}`)) },
		"400 parameter error": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":22403,"message":"time range exceeds maximum"}`))
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newLighterTokenServer(t, lighterTestAccount, write)
			err := lighterAt(srv.URL).TestConnection(context.Background())
			if err == nil || !errors.Is(err, ErrTransient) {
				t.Fatalf("unrecognised answer = %v, want ErrTransient", err)
			}
		})
	}
}

func TestLighterTestConnectionTokenCheckOutageIsTransient(t *testing.T) {
	srv := newLighterTokenServer(t, lighterTestAccount, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	err := lighterAt(srv.URL).TestConnection(context.Background())
	if err == nil || !errors.Is(err, ErrTransient) {
		t.Fatalf("outage during the token check = %v, want ErrTransient", err)
	}
}

func TestLighterTestConnectionRefusesAnAccountOtherThanTheTokens(t *testing.T) {
	other := strings.Replace(lighterTestAccount, `"index":713194`, `"index":5`, 1)
	srv := newLighterTokenServer(t, other, func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"code":200}`)) })
	err := lighterAt(srv.URL).TestConnection(context.Background())
	if err == nil {
		t.Fatal("connection accepted for an account the token does not name")
	}
	if errors.Is(err, ErrTransient) {
		t.Errorf("classified transient: %v", err)
	}
}

func TestLighterTestConnectionWalletFormMakesNoTokenCall(t *testing.T) {
	srv := newLighterTokenServer(t, lighterTestAccount, refuseToken)
	l := NewLighter(&Credentials{APIKey: "0xAbC1234567890abcdef01234567890abcdef0123"})
	l.baseURL = srv.URL
	if err := l.TestConnection(context.Background()); err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	if srv.exportHits.Load() != 0 {
		t.Errorf("wallet form made %d token calls", srv.exportHits.Load())
	}
}

func TestLighterAccountOwnerReadsTheL1Address(t *testing.T) {
	srv := newLighterTokenServer(t, lighterTestAccount, refuseToken)
	var reader AccountOwnerReader = lighterAt(srv.URL)
	owner, err := reader.AccountOwner(context.Background(), lighterTestToken)
	if err != nil {
		t.Fatalf("AccountOwner: %v", err)
	}
	if owner != "0xabc1234567890abcdef01234567890abcdef0123" {
		t.Errorf("owner = %q", owner)
	}
	if srv.exportHits.Load() != 0 {
		t.Errorf("owner read made %d token calls", srv.exportHits.Load())
	}
}
