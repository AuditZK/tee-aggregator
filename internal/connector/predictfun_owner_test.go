package connector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const (
	predictFunTestAccount = "0x00000000000000000000000000000000000ACC01"
	predictFunTestOwner   = "0x00000000000000000000000000000000000b0a01"
)

func predictFunOwnerWord(addr string) string {
	return "0x" + strings.Repeat("0", 24) + strings.TrimPrefix(addr, "0x")
}

type predictFunOwnerNode struct {
	t      *testing.T
	status int
	body   string
	calls  int
}

func (n *predictFunOwnerNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n.calls++
	raw, _ := io.ReadAll(r.Body)
	var call struct {
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(raw, &call); err != nil || call.Method != "eth_call" || len(call.Params) != 2 {
		n.t.Errorf("chain call = %s", raw)
	} else {
		var tx struct{ To, Data string }
		_ = json.Unmarshal(call.Params[0], &tx)
		wantData := "0x20709efc" + strings.Repeat("0", 24) + strings.ToLower(predictFunTestAccount[2:])
		if !strings.EqualFold(tx.To, predictFunECDSAValidator) || tx.Data != wantData || string(call.Params[1]) != `"latest"` {
			n.t.Errorf("chain call = %s", raw)
		}
	}
	if n.status != 0 {
		w.WriteHeader(n.status)
	}
	_, _ = io.WriteString(w, n.body)
}

func newPredictFunOwnerNode(t *testing.T, node *predictFunOwnerNode) *PredictFun {
	t.Helper()
	node.t = t
	srv := httptest.NewServer(node)
	t.Cleanup(srv.Close)
	p := NewPredictFun(&Credentials{APIKey: predictFunTestAccount})
	p.rpcURL = srv.URL
	return p
}

func predictFunResult(word string) string {
	return `{"jsonrpc":"2.0","id":1,"result":"` + word + `"}`
}

func TestPredictFunAccountOwner(t *testing.T) {
	node := &predictFunOwnerNode{body: predictFunResult(predictFunOwnerWord("0x00000000000000000000000000000000000B0A01"))}
	p := newPredictFunOwnerNode(t, node)

	owner, err := p.AccountOwner(context.Background(), predictFunTestAccount)
	if err != nil {
		t.Fatal(err)
	}
	if owner != predictFunTestOwner {
		t.Errorf("owner = %s, want %s", owner, predictFunTestOwner)
	}
	if node.calls != 1 {
		t.Errorf("%d chain calls, want 1", node.calls)
	}
}

func TestPredictFunAccountOwnerNone(t *testing.T) {
	p := newPredictFunOwnerNode(t, &predictFunOwnerNode{body: predictFunResult("0x" + strings.Repeat("0", 64))})
	owner, err := p.AccountOwner(context.Background(), predictFunTestAccount)
	if err != nil || owner != "" {
		t.Errorf("owner = %q, %v; want none", owner, err)
	}
}

func TestPredictFunAccountOwnerMalformed(t *testing.T) {
	for name, result := range map[string]string{
		"empty":          "0x",
		"short":          predictFunTestOwner,
		"long":           predictFunOwnerWord(predictFunTestOwner) + "00",
		"not an address": "0x01" + strings.Repeat("0", 22) + strings.TrimPrefix(predictFunTestOwner, "0x"),
		"not hex":        "0x" + strings.Repeat("0", 24) + strings.Repeat("z", 40),
	} {
		t.Run(name, func(t *testing.T) {
			p := newPredictFunOwnerNode(t, &predictFunOwnerNode{body: predictFunResult(result)})
			owner, err := p.AccountOwner(context.Background(), predictFunTestAccount)
			if err == nil || owner != "" {
				t.Fatalf("owner = %q, %v; want an error", owner, err)
			}
			if errors.Is(err, ErrTransient) {
				t.Errorf("a malformed answer reads as transient: %v", err)
			}
		})
	}
}

func TestPredictFunAccountOwnerNodeFailure(t *testing.T) {
	for name, node := range map[string]*predictFunOwnerNode{
		"status":    {status: http.StatusBadGateway, body: "bad gateway"},
		"rpc error": {body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`},
		"not json":  {body: "<html>"},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPredictFunOwnerNode(t, node)
			_, err := p.AccountOwner(context.Background(), predictFunTestAccount)
			if !errors.Is(err, ErrTransient) {
				t.Fatalf("err = %v, want transient", err)
			}
			if strings.Contains(strings.ToLower(err.Error()), strings.ToLower(predictFunTestAccount[2:])) {
				t.Errorf("error carries the account: %v", err)
			}
		})
	}
}

func TestPredictFunAccountOwnerUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	p := NewPredictFun(&Credentials{APIKey: predictFunTestAccount})
	p.rpcURL = srv.URL
	_, err := p.AccountOwner(context.Background(), predictFunTestAccount)
	if !errors.Is(err, ErrTransient) {
		t.Fatalf("err = %v, want transient", err)
	}
	if strings.Contains(strings.ToLower(err.Error()), strings.ToLower(predictFunTestAccount[2:])) {
		t.Errorf("error carries the account: %v", err)
	}
}

func TestPredictFunAccountOwnerRefusesABadAddress(t *testing.T) {
	node := &predictFunOwnerNode{body: predictFunResult(predictFunOwnerWord(predictFunTestOwner))}
	p := newPredictFunOwnerNode(t, node)
	if _, err := p.AccountOwner(context.Background(), "0x1234"); err == nil {
		t.Fatal("a malformed account address was read")
	}
	if node.calls != 0 {
		t.Errorf("%d chain calls for a malformed address", node.calls)
	}
}

func TestPredictFunIsAccountOwnerReader(t *testing.T) {
	var c Connector = NewPredictFun(&Credentials{APIKey: predictFunTestAccount})
	if _, ok := c.(AccountOwnerReader); !ok {
		t.Fatal("PredictFun does not expose its account owner")
	}
}
