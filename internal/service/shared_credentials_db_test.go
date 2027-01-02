package service

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
)

type flexAccount struct {
	id, alias string
	equity    float64
}

// flexQueries answers each token with the statement of its query.
type flexQueries struct {
	mu      sync.Mutex
	queries map[string][]flexAccount
	reads   map[string]int
}

func (f *flexQueries) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	token := r.URL.Query().Get("t")
	accounts, ok := f.queries[token]
	body := `<FlexStatementResponse><Status>Success</Status><ReferenceCode>1</ReferenceCode></FlexStatementResponse>`
	switch {
	case !ok:
		body = `<FlexStatementResponse><Status>Fail</Status><ErrorCode>1015</ErrorCode><ErrorMessage>Token is invalid.</ErrorMessage></FlexStatementResponse>`
	case strings.HasSuffix(r.URL.Path, "GetStatement"):
		f.reads[token]++
		day := connector.LastStatementDay(time.Now()).Format("20060102")
		body = `<FlexQueryResponse><FlexStatements>`
		for _, a := range accounts {
			alias := ""
			if a.alias != "" {
				alias = ` acctAlias="` + html.EscapeString(a.alias) + `"`
			}
			body += fmt.Sprintf(`<FlexStatement accountId=%q fromDate=%q toDate=%q><EquitySummaryInBase>`+
				`<EquitySummaryByReportDateInBase accountId=%q%s currency="USD" reportDate=%q total="%v" cash="%v" stock="0"/>`+
				`</EquitySummaryInBase></FlexStatement>`, a.id, day, day, a.id, alias, day, a.equity, a.equity)
		}
		body += `</FlexStatements></FlexQueryResponse>`
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
}

// sharedFlex is a user whose tokens, named after the test, answer queries.
type sharedFlex struct {
	*dbHarness
	t    *testing.T
	flex *flexQueries
}

func newSharedFlex(t *testing.T) *sharedFlex {
	t.Helper()
	h := newDBHarness(t)
	if _, err := h.users.GetOrCreate(h.ctx, dbUser); err != nil {
		t.Fatal(err)
	}
	f := &flexQueries{queries: map[string][]flexAccount{}, reads: map[string]int{}}
	transport := http.DefaultTransport
	http.DefaultTransport = f
	t.Cleanup(func() { http.DefaultTransport = transport })
	return &sharedFlex{h, t, f}
}

func (s *sharedFlex) token(name string) string {
	return strings.ReplaceAll(s.t.Name(), "/", "-") + "-" + name
}

func (s *sharedFlex) query(name string, accounts ...flexAccount) {
	s.flex.queries[s.token(name)] = accounts
}

func (s *sharedFlex) request(token, label string, places int) *CreateConnectionRequest {
	return &CreateConnectionRequest{
		UserUID: dbUser, Exchange: "ibkr", Label: label, APIKey: s.token(token), APISecret: "synthetic-query",
		Places: &places, AllAccounts: true,
	}
}

func (s *sharedFlex) connect(token, label string, places int) ([]string, error) {
	req := s.request(token, label, places)
	err := s.connSvc.Create(s.ctx, req)
	return createdLabels(req.Created), err
}

func createdLabels(created []CreatedConnection) []string {
	var labels []string
	for _, c := range created {
		labels = append(labels, c.Label)
	}
	return labels
}

// reads is the equity each active connection reads, through the connectors
// the nightly pass uses.
func (s *sharedFlex) reads() map[string]float64 {
	s.t.Helper()
	conns, err := s.conns.GetActiveByUser(s.ctx, dbUser)
	if err != nil {
		s.t.Fatal(err)
	}
	out := map[string]float64{}
	for _, c := range conns {
		creds, err := s.connSvc.GetDecryptedCredentialsByLabel(s.ctx, dbUser, "ibkr", c.Label)
		if err != nil {
			s.t.Fatal(err)
		}
		conn, err := s.sync.getOrCreateConnector("ibkr", dbUser, c.Label, creds)
		if err != nil {
			s.t.Fatal(err)
		}
		balance, err := conn.GetBalance(s.ctx)
		if err != nil {
			s.t.Fatalf("read %s: %v", c.Label, err)
		}
		out[c.Label] = balance.Equity
	}
	return out
}

func (s *sharedFlex) wantReads(want map[string]float64) {
	s.t.Helper()
	if got := s.reads(); !maps.Equal(got, want) {
		s.t.Fatalf("connections read %v, want %v", got, want)
	}
}

func TestDBSharedCredentials_OneConnectionPerAccountWithinPlaces(t *testing.T) {
	three := []flexAccount{{"U1000001", "Growth", 1000}, {"U1000002", "Income", 5000}, {"U1000003", "Options", 3000}}
	for _, tc := range []struct {
		name     string
		places   int
		accounts []flexAccount
		labels   []string
		reads    map[string]float64
	}{
		{"one place", 1, three, []string{"main"}, map[string]float64{"main": 5000}},
		{"two places", 2, three, []string{"Income", "Options"}, map[string]float64{"Income": 5000, "Options": 3000}},
		{"five places", 5, three, []string{"Income", "Options", "Growth"}, map[string]float64{"Income": 5000, "Options": 3000, "Growth": 1000}},
		{"no alias", 5, []flexAccount{{"U1000001", "", 1000}, {"U1000002", "", 5000}}, []string{"main", "main 2"}, map[string]float64{"main": 5000, "main 2": 1000}},
		{"alias naming the account", 5, []flexAccount{{"U1000001", "U1000001", 1000}, {"U1000002", "Income", 5000}}, []string{"Income", "main"}, map[string]float64{"Income": 5000, "main": 1000}},
		{"same alias", 5, []flexAccount{{"U1000001", "Fund", 1000}, {"U1000002", "fund", 5000}}, []string{"fund", "Fund 2"}, map[string]float64{"fund": 5000, "Fund 2": 1000}},
		{"alias with a separator", 5, []flexAccount{{"U1000001", "A/B & C", 1000}, {"U1000002", "Income", 5000}}, []string{"Income", "A B & C"}, map[string]float64{"Income": 5000, "A B & C": 1000}},
		{"empty account", 5, []flexAccount{{"U1000001", "Old", 0}, {"U1000002", "Income", 5000}}, []string{"main"}, map[string]float64{"main": 5000}},
		{"all empty", 5, []flexAccount{{"U1000001", "Old", 0}, {"U1000002", "New", 0}}, []string{"main"}, map[string]float64{"main": 0}},
		{"one account", 5, three[:1], []string{"main"}, map[string]float64{"main": 1000}},
		{"segment of an account", 5, []flexAccount{{"U1000001", "Growth", 1000}, {"U1000001F", "Growth", 500}, {"U1000002", "Income", 5000}}, []string{"Income", "Growth"}, map[string]float64{"Income": 5000, "Growth": 1500}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSharedFlex(t)
			s.query("all", tc.accounts...)
			labels, err := s.connect("all", "main", tc.places)
			if err != nil || !slices.Equal(labels, tc.labels) {
				t.Fatalf("created %q, error %v, want %q", labels, err, tc.labels)
			}
			s.wantReads(tc.reads)
			if n := s.flex.reads[s.token("all")]; n != 1 {
				t.Errorf("the statement was requested %d times, want 1", n)
			}
		})
	}
}

func TestDBSharedCredentials_WithoutTheFlagOneAccountIsTaken(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	req := s.request("all", "main", 5)
	req.AllAccounts = false
	if err := s.connSvc.Create(s.ctx, req); err != nil || req.Created != nil {
		t.Fatalf("created %v, error %v", req.Created, err)
	}
	s.wantReads(map[string]float64{"main": 5000})
	other := s.request("all", "second", 5)
	other.AllAccounts = false
	if err := s.connSvc.Create(s.ctx, other); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("the same token again: %v, want ErrConnectionAlreadyExists", err)
	}
}

func TestDBSharedCredentials_OnlyUnmeasuredAccountsAreAdded(t *testing.T) {
	s := newSharedFlex(t)
	s.query("one", flexAccount{"U1000002", "Income", 5000})
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	if _, err := s.connect("one", "main", 5); err != nil {
		t.Fatal(err)
	}
	labels, err := s.connect("all", "second", 5)
	if err != nil || !slices.Equal(labels, []string{"second"}) {
		t.Fatalf("created %q, error %v", labels, err)
	}
	s.wantReads(map[string]float64{"main": 5000, "second": 1000})
	if _, err := s.connect("all", "third", 5); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("nothing left to connect: %v, want ErrConnectionAlreadyExists", err)
	}
}

func TestDBSharedCredentials_UnknownHolderBlocksSharing(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	s.seedConnection(t, "ibkr", "main", s.token("all"), "synthetic-query")
	if _, err := s.connect("all", "second", 5); !errors.Is(err, ErrConnectionAlreadyExists) {
		t.Fatalf("got %v, want ErrConnectionAlreadyExists", err)
	}
	places := 5
	if _, err := s.connSvc.ConnectRemainingAccounts(s.ctx, dbUser, "ibkr", "main", &places); !errors.Is(err, ErrAccountsUnverified) {
		t.Fatalf("got %v, want ErrAccountsUnverified", err)
	}
}

func TestDBSharedCredentials_RemainingAccounts(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000}, flexAccount{"U1000003", "", 3000})
	from := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	rebuilt := make(chan string, 4)
	s.connSvc.SetPostCreateRebuildHook(func(_ context.Context, _, _, label string) { rebuilt <- label })
	first := s.request("all", "main", 1)
	first.RebuildHistory, first.RebuildFrom, first.ExcludeFromReport = true, from, true
	if err := s.connSvc.Create(s.ctx, first); err != nil {
		t.Fatal(err)
	}
	add := func(places int) ([]string, error) {
		created, err := s.connSvc.ConnectRemainingAccounts(s.ctx, dbUser, "ibkr", "main", &places)
		return createdLabels(created), err
	}
	if _, err := add(1); !errors.Is(err, ErrPlanPlacesExceeded) {
		t.Fatalf("no place left: %v, want ErrPlanPlacesExceeded", err)
	}
	if labels, err := add(3); err != nil || !slices.Equal(labels, []string{"main 2", "Growth"}) {
		t.Fatalf("added %q, error %v", labels, err)
	}
	s.wantReads(map[string]float64{"main": 5000, "main 2": 3000, "Growth": 1000})
	if labels, err := add(5); err != nil || labels != nil {
		t.Fatalf("nothing left: added %q, error %v", labels, err)
	}
	for _, label := range []string{"main 2", "Growth"} {
		c, err := s.conns.GetByUserExchangeLabel(s.ctx, dbUser, "ibkr", label)
		if err != nil {
			t.Fatal(err)
		}
		requested, err := s.conns.RebuildRequested(s.ctx, c.ID)
		if err != nil || !requested || !c.ExcludeFromReport || c.RebuildFrom == nil || !c.RebuildFrom.Equal(from) {
			t.Errorf("%s: history asked %v from %v, excluded %v, error %v", label, requested, c.RebuildFrom, c.ExcludeFromReport, err)
		}
	}
	got := map[string]bool{}
	for range 3 {
		got[<-rebuilt] = true
	}
	if !got["main"] || !got["main 2"] || !got["Growth"] {
		t.Errorf("history rebuilt for %v", got)
	}
}

func TestDBSharedCredentials_DeletedAccountComesBackUnderItsLabel(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	if _, err := s.connect("all", "main", 2); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"Growth", "Income"} {
		s.query("all", flexAccount{"U1000001", "Renamed", 1000}, flexAccount{"U1000002", "Renamed too", 5000})
		if _, err := s.pool.Exec(s.ctx, `INSERT INTO snapshot_data (id, "userUid", exchange, label, timestamp, "totalEquity", "realizedBalance", "unrealizedPnL", deposits, withdrawals, "createdAt", "updatedAt")
			VALUES ($1, $2, 'ibkr', $1, now(), 1, 1, 0, 0, 0, now(), now())`, label, dbUser); err != nil {
			t.Fatal(err)
		}
	}
	s.dropConnection(t, "Growth")
	s.wantReads(map[string]float64{"Income": 5000})
	places := 2
	created, err := s.connSvc.ConnectRemainingAccounts(s.ctx, dbUser, "ibkr", "Income", &places)
	if err != nil || !slices.Equal(createdLabels(created), []string{"Growth"}) {
		t.Fatalf("created %v, error %v", created, err)
	}
	s.wantReads(map[string]float64{"Income": 5000, "Growth": 1000})
}

// deleteAll removes the connections and keeps their days, as the site does.
func (s *sharedFlex) deleteAll(labels ...string) {
	s.t.Helper()
	for _, label := range labels {
		s.snapshotUnder("ibkr", label)
		s.dropConnection(s.t, label)
	}
}

func (s *sharedFlex) snapshotUnder(exchange, label string) {
	s.t.Helper()
	if _, err := s.pool.Exec(s.ctx, `INSERT INTO snapshot_data (id, "userUid", exchange, label, timestamp, "totalEquity", "realizedBalance", "unrealizedPnL", deposits, withdrawals, "createdAt", "updatedAt")
		VALUES ($1 || $3, $2, $1, $3, now(), 1, 1, 0, 0, 0, now(), now())`, exchange, dbUser, label); err != nil {
		s.t.Fatal(err)
	}
}

func TestDBSharedCredentials_DeletedAccountsComeBackOnAFullPlan(t *testing.T) {
	three := []flexAccount{{"U1000001", "Growth", 1000}, {"U1000002", "Income", 5000}, {"U1000003", "Options", 3000}}
	all := []string{"Income", "Options", "Growth"}
	for _, tc := range []struct {
		name   string
		places int
		other  bool
		now    []flexAccount
		labels []string
		err    error
	}{
		{"every account", 3, false, three, all, nil},
		{"renamed at the broker", 3, false, []flexAccount{{"U1000001", "A", 1000}, {"U1000002", "B", 5000}, {"U1000003", "C", 3000}}, all, nil},
		{"a place held elsewhere", 4, true, three, all, nil},
		{"one account of the three", 3, false, three[:1], []string{"Growth"}, nil},
		{"a larger new account takes no place", 3, false, append([]flexAccount{{"U1000009", "New", 9000}}, three...), all, nil},
		{"only a new account", 3, false, []flexAccount{{"U1000009", "New", 9000}}, nil, ErrPlanPlacesExceeded},
		{"below the places taken", 2, false, three, []string{"Income", "Options"}, nil},
		{"one place left of three", 1, false, three, []string{"Income"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSharedFlex(t)
			s.query("all", three...)
			if labels, err := s.connect("all", "", 5); err != nil || !slices.Equal(labels, all) {
				t.Fatalf("created %q, error %v", labels, err)
			}
			s.deleteAll(all...)
			if tc.other {
				s.seedConnection(t, "okx", "main", "synthetic-key", "synthetic-secret")
			}
			s.query("again", tc.now...)
			labels, err := s.connect("again", "", tc.places)
			if !errors.Is(err, tc.err) || !slices.Equal(labels, tc.labels) {
				t.Fatalf("created %q, error %v, want %q, %v", labels, err, tc.labels, tc.err)
			}
		})
	}
}

func TestDBSharedCredentials_SingleAccountComesBackOnAFullPlan(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000})
	if _, err := s.connect("all", "Retirement", 1); err != nil {
		t.Fatal(err)
	}
	s.deleteAll("Retirement")
	if labels, err := s.connect("all", "", 1); err != nil || !slices.Equal(labels, []string{"Retirement"}) {
		t.Fatalf("created %q, error %v", labels, err)
	}
	s.wantReads(map[string]float64{"Retirement": 1000})
}

func TestDBSharedCredentials_FullPlanRefusals(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	s.query("new", flexAccount{"U1000009", "New", 9000})
	if _, err := s.connect("all", "", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.connect("new", "", 2); !errors.Is(err, ErrPlanPlacesExceeded) {
		t.Fatalf("nothing deleted: %v, want ErrPlanPlacesExceeded", err)
	}
	if n := s.flex.reads[s.token("new")]; n != 0 {
		t.Errorf("the broker was asked %d times for an account with no place", n)
	}
	s.deleteAll("Growth")
	if _, err := s.connect("refused", "", 2); err == nil || errors.Is(err, ErrPlanPlacesExceeded) || !strings.Contains(err.Error(), "invalid credentials") {
		t.Fatalf("refused token: %v, want a credential error", err)
	}
	s.wantReads(map[string]float64{"Income": 5000})
}

func TestDBSharedCredentials_RenewedTokenReachesEverySibling(t *testing.T) {
	s := newSharedFlex(t)
	all := []flexAccount{{"U1000001", "Growth", 1000}, {"U1000002", "Income", 5000}, {"U1000003", "Options", 3000}}
	s.query("old", all...)
	s.query("new", all[:2]...)
	if _, err := s.connect("old", "main", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := s.connect("new", "Income", 5); err != nil {
		t.Fatalf("renew the token: %v", err)
	}
	for label, token := range map[string]string{"Income": "new", "Growth": "new", "Options": "old"} {
		creds, err := s.connSvc.GetDecryptedCredentialsByLabel(s.ctx, dbUser, "ibkr", label)
		if err != nil || creds.APIKey != s.token(token) {
			t.Errorf("%s does not hold the %s token (error %v)", label, token, err)
		}
	}
	s.wantReads(map[string]float64{"Income": 5000, "Growth": 1000, "Options": 3000})
	s.query("newer", all...)
	for _, label := range []string{"Income", "Options"} {
		if _, err := s.connect("newer", label, 5); err != nil {
			t.Fatalf("a token a sibling already holds, on %s: %v", label, err)
		}
	}
}

func TestDBSharedCredentials_EmptiedAccountKeepsItsConnection(t *testing.T) {
	s := newSharedFlex(t)
	s.query("old", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000})
	s.query("new", flexAccount{"U1000001", "Growth", 0}, flexAccount{"U1000002", "Income", 6000})
	if _, err := s.connect("old", "main", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := s.connect("new", "Growth", 5); err != nil {
		t.Fatal(err)
	}
	s.wantReads(map[string]float64{"Growth": 0, "Income": 6000})
}

func TestDBSharedCredentials_WarnsOnlyOfAnUnconnectedFundedAccount(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000}, flexAccount{"U1000003", "Old", 0})
	if _, err := s.connect("all", "main", 1); err != nil {
		t.Fatal(err)
	}
	warning := func() string {
		t.Helper()
		creds := &Credentials{APIKey: s.token("all"), APISecret: "synthetic-query"}
		conn, err := s.sync.getOrCreateConnector("ibkr", dbUser, "main", creds)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.GetBalance(s.ctx); err != nil {
			t.Fatal(err)
		}
		warner, ok := conn.(connector.CapabilityWarner)
		if !ok {
			t.Fatal("no statement warning on this connector")
		}
		return strings.Join(warner.CapabilityWarnings(), ",")
	}
	if got := warning(); !strings.Contains(got, "ibkr_multi_account_statement") {
		t.Fatalf("an account is measured by nothing, warning %q", got)
	}
	places := 5
	if _, err := s.connSvc.ConnectRemainingAccounts(s.ctx, dbUser, "ibkr", "main", &places); err != nil {
		t.Fatal(err)
	}
	if got := warning(); got != "" {
		t.Fatalf("every funded account is measured, warning %q", got)
	}
}

func TestDBSharedCredentials_TwoRequestsAtOnce(t *testing.T) {
	s := newSharedFlex(t)
	s.query("all", flexAccount{"U1000001", "Growth", 1000}, flexAccount{"U1000002", "Income", 5000}, flexAccount{"U1000003", "Options", 3000})
	var wg sync.WaitGroup
	for _, label := range []string{"main", "other"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.connSvc.Create(s.ctx, s.request("all", label, 2))
		}()
	}
	wg.Wait()
	total := 0.0
	reads := s.reads()
	for _, equity := range reads {
		total += equity
	}
	if len(reads) != 2 || total != 8000 {
		t.Fatalf("connections read %v, want the two largest once each", reads)
	}
}

func TestDBSharedCredentials_RefusedTokenIsACredentialError(t *testing.T) {
	s := newSharedFlex(t)
	_, err := s.connect("unknown", "main", 5)
	if err == nil || !strings.Contains(err.Error(), "invalid credentials") {
		t.Fatalf("got %v, want invalid credentials", err)
	}
	if n := len(s.reads()); n != 0 {
		t.Fatalf("%d connections stored", n)
	}
}
