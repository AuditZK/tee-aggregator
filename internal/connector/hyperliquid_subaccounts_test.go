package connector

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func hlSubAccountsServer(t *testing.T, body string) (*Hyperliquid, *string) {
	t.Helper()
	var asked string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Type string `json:"type"`
			User string `json:"user"`
		}
		_ = json.Unmarshal(raw, &req)
		if req.Type != "subAccounts" {
			http.Error(w, "unexpected info type", http.StatusBadRequest)
			return
		}
		asked = req.User
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHyperliquid(&Credentials{WalletAddress: "0x000000000000000000000000000000000000dead"})
	h.client = &http.Client{Transport: hostRewriter{base: http.DefaultTransport, target: srvURL}}
	return h, &asked
}

func TestHyperliquidSubAccounts(t *testing.T) {
	const master = "0x00000000000000000000000000000000000000aa"
	h, asked := hlSubAccountsServer(t, `[
		{"name":"one","subAccountUser":"0x00000000000000000000000000000000000000BB","master":"0x00000000000000000000000000000000000000aa"},
		{"name":"two","subAccountUser":"0x00000000000000000000000000000000000000cc","master":"0x00000000000000000000000000000000000000aa"}
	]`)

	subs, err := h.SubAccounts(context.Background(), master)
	if err != nil {
		t.Fatal(err)
	}
	if *asked != master {
		t.Errorf("asked for %q, want the master", *asked)
	}
	want := []string{"0x00000000000000000000000000000000000000bb", "0x00000000000000000000000000000000000000cc"}
	if len(subs) != len(want) {
		t.Fatalf("subs = %v, want %v", subs, want)
	}
	for i := range want {
		if subs[i] != want[i] {
			t.Errorf("subs[%d] = %q, want %q", i, subs[i], want[i])
		}
	}
}

func TestHyperliquidSubAccountsNone(t *testing.T) {
	h, _ := hlSubAccountsServer(t, `null`)
	subs, err := h.SubAccounts(context.Background(), "0x00000000000000000000000000000000000000aa")
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 0 {
		t.Errorf("subs = %v, want none", subs)
	}
}

func TestHyperliquidIsSubAccountLister(t *testing.T) {
	var c Connector = NewHyperliquid(&Credentials{APIKey: "0x00000000000000000000000000000000000000aa"})
	if _, ok := c.(SubAccountLister); !ok {
		t.Fatal("Hyperliquid does not expose its sub-accounts")
	}
}
