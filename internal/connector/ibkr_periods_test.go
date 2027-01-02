package connector

import (
	"bytes"
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestPeriodStatementOfSeveralAccountsIsReadOnce(t *testing.T) {
	stub := &flexStubTransport{doc: `<FlexQueryResponse><FlexStatements count="2"><FlexStatement accountId="U1000001"/><FlexStatement accountId="U1000002"/></FlexStatements></FlexQueryResponse>`}
	from, to := time.Date(2023, 1, 2, 0, 0, 0, 0, time.UTC), time.Date(2023, 1, 31, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			i := &IBKR{token: "SYNTHETICPERIODTOKEN0009", queryID: "123456", client: &http.Client{Transport: stub}}
			if report, err := i.fetchPeriodStatement(context.Background(), from, to); err != nil || string(report) != stub.doc {
				t.Errorf("report %q, error %v", report, err)
			}
		}()
	}
	wg.Wait()
	if len(stub.urls) != 2 {
		t.Fatalf("%d requests, want one statement asked and fetched once", len(stub.urls))
	}
}

func TestFlexPeriodCacheStaysBounded(t *testing.T) {
	c := &flexPeriodCache{entries: map[string]flexPeriod{}}
	now := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	big := bytes.Repeat([]byte("x"), flexPeriodMaxBytes/2)
	for n, key := range []string{"a", "b", "c"} {
		c.put(key, big, now.Add(time.Duration(n)*time.Second))
	}
	if _, ok := c.get("a", now.Add(3*time.Second)); ok {
		t.Error("the oldest entry outlived the size limit")
	}
	if _, ok := c.get("c", now.Add(3*time.Second)); !ok || c.bytes != 2*len(big) {
		t.Errorf("newest kept %v, %d bytes counted", ok, c.bytes)
	}
	c.put("c", []byte("small"), now.Add(4*time.Second))
	if c.bytes != len(big)+5 {
		t.Errorf("%d bytes counted after a replacement", c.bytes)
	}
	c.put("huge", make([]byte, flexPeriodMaxBytes+1), now.Add(4*time.Second))
	if _, ok := c.get("huge", now.Add(4*time.Second)); ok {
		t.Error("an oversized report was kept")
	}
	if _, ok := c.get("c", now.Add(time.Hour)); ok || c.bytes != 0 || len(c.entries) != 0 {
		t.Errorf("after expiry: %d entries, %d bytes", len(c.entries), c.bytes)
	}
}
