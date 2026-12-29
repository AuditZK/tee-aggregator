package connector

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const (
	bybitTestWallet     = `{"retCode":0,"result":{"list":[{"totalEquity":"5000","totalWalletBalance":"5000","totalPerpUPL":"0","totalAvailableBalance":"5000"}]}}`
	bybitTestInvalidKey = `{"retCode":10003,"retMsg":"API key is invalid.","result":{}}`
)

type bybitTestHost struct {
	url   string
	calls atomic.Int32
}

// newBybitTestHost answers the wallet read with status and body, and any other
// path with an empty list.
func newBybitTestHost(t *testing.T, status int, body string) *bybitTestHost {
	t.Helper()
	h := &bybitTestHost{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.calls.Add(1)
		switch r.URL.Path {
		case "/v5/account/wallet-balance":
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		case "/v5/user/query-api":
			_, _ = io.WriteString(w, `{"retCode":0,"result":{"userID":`+strings.TrimPrefix(srvPort(r), ":")+`}}`)
		default:
			_, _ = io.WriteString(w, `{"retCode":0,"result":{"nextPageCursor":"","list":[]}}`)
		}
	}))
	t.Cleanup(srv.Close)
	h.url = srv.URL
	return h
}

func srvPort(r *http.Request) string { return r.Host[strings.LastIndex(r.Host, ":"):] }

func bybitOn(live, demo *bybitTestHost, creds Credentials) *Bybit {
	creds.APIKey, creds.APISecret = "k", "synthetic-secret"
	b := NewBybit(&creds)
	b.baseURL, b.demoURL = live.url, demo.url
	return b
}

func TestBybitTestConnection_SettlesTheHost(t *testing.T) {
	const unmatchedIP = `{"retCode":10010,"retMsg":"Unmatched IP, please check your API key's bound IP addresses."}`
	cases := []struct {
		name                   string
		liveStatus, demoStatus int
		live, demo             string
		wantDemo, wantErr      bool
		demoAsked              bool
	}{
		{"live key", 200, 401, bybitTestWallet, "", false, false, false},
		{"demo key, bare 401", 401, 200, "", bybitTestWallet, true, false, true},
		{"demo key, retCode 10003", 200, 200, bybitTestInvalidKey, bybitTestWallet, true, false, true},
		{"key unknown to both", 401, 401, "", "", false, true, true},
		{"unknown key, demo host closed to us", 401, 403, "", "blocked", false, true, true},
		{"live key bound to another address", 200, 200, unmatchedIP, bybitTestWallet, false, true, false},
		{"live account in error", 200, 200, `{"retCode":10016,"retMsg":"Service error"}`, bybitTestWallet, false, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			live := newBybitTestHost(t, tc.liveStatus, tc.live)
			demo := newBybitTestHost(t, tc.demoStatus, tc.demo)
			b := bybitOn(live, demo, Credentials{})

			err := b.TestConnection(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("TestConnection = %v, want error %v", err, tc.wantErr)
			}
			if asked := demo.calls.Load() > 0; asked != tc.demoAsked {
				t.Fatalf("demo host asked = %v, want %v", asked, tc.demoAsked)
			}
			if err != nil {
				if errors.Is(err, ErrTransient) || ClassifyConnectFailure(err) != ConnectFailureCredentials {
					t.Fatalf("a refused key must stay a credential failure: %v", err)
				}
				if got, want := IsIPRestriction(err), tc.live == unmatchedIP; got != want {
					t.Fatalf("IsIPRestriction = %v, want %v: %v", got, want, err)
				}
				if strings.Contains(err.Error(), "blocked") || strings.Contains(err.Error(), "synthetic-secret") {
					t.Fatalf("error carries more than the live refusal: %v", err)
				}
				return
			}

			paper, err := b.DetectIsPaper(context.Background())
			if err != nil || paper != tc.wantDemo {
				t.Fatalf("DetectIsPaper = %v, %v; want %v", paper, err, tc.wantDemo)
			}
		})
	}
}

// Everything read after a demo key is accepted comes from the demo account.
func TestBybitDemoKey_ReadsTheDemoAccountAlone(t *testing.T) {
	live := newBybitTestHost(t, 401, "")
	demo := newBybitTestHost(t, 200, bybitTestWallet)
	b := bybitOn(live, demo, Credentials{})
	ctx := context.Background()
	if err := b.TestConnection(ctx); err != nil {
		t.Fatal(err)
	}
	before := live.calls.Load()

	bal, err := b.GetBalance(ctx)
	if err != nil || bal.Equity != 5000 {
		t.Fatalf("GetBalance = %+v, %v", bal, err)
	}
	id, err := b.AccountID(ctx)
	if err != nil || !strings.HasSuffix(demo.url, ":"+id) {
		t.Fatalf("AccountID = %q, %v; want the demo host's", id, err)
	}
	if got := live.calls.Load(); got != before {
		t.Fatalf("%d reads went to the live host", got-before)
	}
}

func TestBybitStoredConnection_KeepsItsHost(t *testing.T) {
	ctx := context.Background()

	t.Run("demo", func(t *testing.T) {
		live := newBybitTestHost(t, 200, bybitTestWallet)
		demo := newBybitTestHost(t, 200, bybitTestWallet)
		b := bybitOn(live, demo, Credentials{Demo: true, DemoStored: true})
		if err := b.TestConnection(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := b.GetBalance(ctx); err != nil {
			t.Fatal(err)
		}
		if paper, err := b.DetectIsPaper(ctx); err != nil || !paper {
			t.Fatalf("DetectIsPaper = %v, %v; want true", paper, err)
		}
		if live.calls.Load() != 0 {
			t.Fatal("a stored demo connection asked the live host")
		}
	})

	// The flag was never written: the probe says so, the series does not move.
	t.Run("live holding a demo key", func(t *testing.T) {
		live := newBybitTestHost(t, 401, "")
		demo := newBybitTestHost(t, 200, bybitTestWallet)
		b := bybitOn(live, demo, Credentials{DemoStored: true})
		if err := b.TestConnection(ctx); !errors.Is(err, errBybitKeyRefused) {
			t.Fatalf("TestConnection = %v, want the refusal", err)
		}
		if paper, err := b.DetectIsPaper(ctx); err != nil || !paper {
			t.Fatalf("DetectIsPaper = %v, %v; want true", paper, err)
		}
		if _, err := b.GetBalance(ctx); !errors.Is(err, errBybitKeyRefused) {
			t.Fatalf("GetBalance = %v: the connection switched accounts", err)
		}
	})
}
