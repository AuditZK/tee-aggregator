package service

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

// flexServer answers each token with the statement of its query, one equity
// per account.
type flexServer map[string]map[string]float64

func (f flexServer) RoundTrip(r *http.Request) (*http.Response, error) {
	token := r.URL.Query().Get("t")
	body := `<FlexStatementResponse><Status>Success</Status><ReferenceCode>1</ReferenceCode></FlexStatementResponse>`
	if strings.HasSuffix(r.URL.Path, "GetStatement") {
		day := connector.LastStatementDay(time.Now()).Format("20060102")
		body = `<FlexQueryResponse><FlexStatements>`
		for account, total := range f[token] {
			body += fmt.Sprintf(`<FlexStatement accountId=%q fromDate=%q toDate=%q><EquitySummaryInBase>`+
				`<EquitySummaryByReportDateInBase currency="USD" reportDate=%q total="%v" cash="%v" stock="0"/>`+
				`</EquitySummaryInBase></FlexStatement>`, account, day, day, day, total, total)
		}
		body += `</FlexStatements></FlexQueryResponse>`
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

// The holder ticks a second, larger account in the query of a connected one.
func TestDBIBKRQueryCoveringALargerAccountKeepsTheConnectedOne(t *testing.T) {
	transport := http.DefaultTransport
	http.DefaultTransport = flexServer{
		"flex-both":   {"U0000001": 1000, "U0000002": 5000},
		"flex-others": {"U0000002": 5000, "U0000003": 10},
	}
	t.Cleanup(func() { http.DefaultTransport = transport })
	h := pinnedIBKRConnection(t, "U0000001")
	pin := h.pinnedOf(t, "main")
	connect := func(token string) error {
		return h.connSvc.Create(h.ctx, &CreateConnectionRequest{
			UserUID: dbUser, Exchange: "ibkr", Label: "main", APIKey: token, APISecret: "synthetic-query",
		})
	}
	reads := func(when string) {
		t.Helper()
		conn, err := h.sync.getOrCreateConnector("ibkr", dbUser, "main", &Credentials{APIKey: "flex-both", APISecret: "synthetic-query"})
		if err != nil {
			t.Fatal(err)
		}
		balance, err := conn.GetBalance(h.ctx)
		if err != nil || balance.Equity != 1000 {
			t.Fatalf("%s: balance %+v, error %v, want the connected account's 1000", when, balance, err)
		}
		if got := h.pinnedOf(t, "main"); got != pin {
			t.Fatalf("%s: the connection moved to another account", when)
		}
	}

	reads("nightly read")
	if err := connect("flex-both"); err != nil {
		t.Fatalf("new token on the connection: %v", err)
	}
	if err := connect("flex-others"); !errors.Is(err, ErrBrokerAccountsChanged) {
		t.Fatalf("a query without the connected account: %v, want ErrBrokerAccountsChanged", err)
	}
	h.dropConnection(t, "main")
	if err := connect("flex-both"); err != nil {
		t.Fatalf("deleted, then connected again under its name: %v", err)
	}
	reads("after reconnecting")
	h.dropConnection(t, "main")
	if err := connect("flex-others"); !errors.Is(err, ErrLabelHoldsOtherAccount) {
		t.Fatalf("other accounts under a deleted connection's name: %v, want ErrLabelHoldsOtherAccount", err)
	}
}
