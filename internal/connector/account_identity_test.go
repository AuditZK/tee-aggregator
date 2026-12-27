package connector

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"testing"
)

// venueStub answers every request whose path contains a key of answers, the
// longest one first, and refuses the others.
func venueStub(t *testing.T, answers map[string]string) *http.Client {
	t.Helper()
	return &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		best := ""
		for path := range answers {
			if strings.Contains(r.URL.Path, path) && len(path) > len(best) {
				best = path
			}
		}
		status, body := http.StatusOK, answers[best]
		if best == "" {
			status, body = http.StatusForbidden, `{"error":"no such path"}`
		}
		return &http.Response{
			StatusCode: status, Request: r,
			Header: http.Header{"Content-Type": {"application/json"}},
			Body:   io.NopCloser(strings.NewReader(body)),
		}, nil
	})}
}

type identityCase struct {
	venue string
	path  string
	build func(*http.Client) AccountIdentifier
	// answer is the venue's reply with %ID% where the id goes, as the docs type it.
	answer string
	id     string
	also   map[string]string
}

func identityCases() []identityCase {
	creds := func() *Credentials {
		return &Credentials{APIKey: "synthetic-key", APISecret: base64.StdEncoding.EncodeToString([]byte("synthetic-secret")), Passphrase: "synthetic"}
	}
	return []identityCase{
		{venue: "binance", path: "/api/v3/account", answer: `{"uid":%ID%,"balances":[]}`, id: "354937868",
			build: func(c *http.Client) AccountIdentifier { return NewBinanceWithClient(creds(), c) }},
		{venue: "bybit", path: "/v5/user/query-api", answer: `{"retCode":0,"result":{"userID":%ID%,"parentUid":"1","isMaster":false}}`, id: "1448939",
			build: func(c *http.Client) AccountIdentifier { return NewBybitWithClient(creds(), c) }},
		{venue: "okx", path: "/api/v5/account/config", answer: `{"code":"0","data":[{"uid":"%ID%","mainUid":"44705892343619584"}]}`, id: "44705892343619585",
			build: func(c *http.Client) AccountIdentifier { v := NewOKX(creds()); v.client = c; return v }},
		{venue: "bitget", path: "/api/v2/spot/account/info", answer: `{"code":"00000","data":{"userId":"%ID%","parentId":1}}`, id: "7004523001",
			build: func(c *http.Client) AccountIdentifier { v := NewBitget(creds()); v.base.Client = c; return v }},
		{venue: "kucoin", path: "/api/v1/user/api-key", answer: `{"code":"200000","data":{"uid":%ID%,"isMaster":true}}`, id: "165111215",
			build: func(c *http.Client) AccountIdentifier { v := NewKuCoin(creds()); v.base.Client = c; return v }},
		{venue: "gate", path: "/api/v4/account/detail", answer: `{"user_id":%ID%,"tier":0}`, id: "1667201533",
			build: func(c *http.Client) AccountIdentifier { v := NewGate(creds()); v.base.Client = c; return v }},
		{venue: "huobi", path: "/v2/user/uid", answer: `{"code":200,"data":%ID%}`, id: "63628520",
			build: func(c *http.Client) AccountIdentifier { v := NewHuobi(creds()); v.base.Client = c; return v }},
		{venue: "mexc", path: "/api/v3/uid", answer: `{"uid":"%ID%"}`, id: "209302839",
			build: func(c *http.Client) AccountIdentifier { v := NewMEXC(creds()); v.base.Client = c; return v }},
		{venue: "bingx", path: "/openApi/account/v1/uid", answer: `{"code":0,"data":{"uid":%ID%}}`, id: "16789012",
			also:  map[string]string{"/openApi/account/v1/allAccountBalance": `{"code":0,"data":[{"usdtBalance":"700"}]}`},
			build: func(c *http.Client) AccountIdentifier { v := NewBingX(creds()); v.base.Client = c; return v }},
		{venue: "deribit", path: "/private/get_account_summary", answer: `{"result":{"id":%ID%,"type":"subaccount"}}`, id: "12354",
			also:  map[string]string{"/public/auth": `{"result":{"access_token":"synthetic","expires_in":900}}`},
			build: func(c *http.Client) AccountIdentifier { v := NewDeribit(creds()); v.client = c; return v }},
		{venue: "kraken", path: "/0/private/GetApiKeyInfo", answer: `{"error":[],"result":{"iban":"%ID%"}}`, id: "AA88N84GWOAKNMOI",
			build: func(c *http.Client) AccountIdentifier { v := NewKraken(creds()); v.client = c; return v }},
		{venue: "kraken_futures", path: "/api/history/v3/account-log", answer: `{"accountUid":"%ID%","logs":[]}`, id: "f7d5571c-6d10-4cf1-944a-048d25682ed0",
			build: func(c *http.Client) AccountIdentifier { v := NewKrakenFutures(creds()); v.client = c; return v }},
		{venue: "coinbase", path: "/api/v3/brokerage/key_permissions", answer: `{"can_view":true,"portfolio_uuid":"%ID%"}`, id: "8bfc20d7-f7c6-4422-bf07-8243ca4169fe",
			build: func(c *http.Client) AccountIdentifier { v := NewCoinbase(creds()); v.base.Client = c; return v }},
		{venue: "bitstamp", path: "/api/v2/websockets_token/", answer: `{"token":"synthetic","valid_sec":60,"user_id":%ID%}`, id: "4920183",
			build: func(c *http.Client) AccountIdentifier { v := NewBitstamp(creds()); v.client = c; return v }},
		{venue: "alpaca", path: "/v2/account", answer: `{"id":"%ID%","account_number":"PA0000001"}`, id: "904837e3-3b76-47ec-b432-046db621571b",
			build: func(c *http.Client) AccountIdentifier { v := NewAlpaca(creds()); v.client = c; return v }},
		{venue: "tradestation", path: "/brokerage/accounts", answer: `{"Accounts":[{"AccountID":"%ID%"},{"AccountID":"999"}]}`, id: "123456782",
			also: map[string]string{"/oauth/token": `{"access_token":"synthetic","expires_in":1200}`},
			build: func(c *http.Client) AccountIdentifier {
				v := NewTradeStation(creds())
				v.client = c
				return v
			}},
	}
}

func (tc identityCase) ask(t *testing.T, answer string) (string, error) {
	t.Helper()
	answers := map[string]string{tc.path: answer}
	for path, body := range tc.also {
		answers[path] = body
	}
	return tc.build(venueStub(t, answers)).AccountID(context.Background())
}

func TestAccountID_ReadsTheVenueID(t *testing.T) {
	for _, tc := range identityCases() {
		t.Run(tc.venue, func(t *testing.T) {
			got, err := tc.ask(t, strings.ReplaceAll(tc.answer, "%ID%", tc.id))
			if err != nil || got != tc.id {
				t.Fatalf("AccountID = %q, %v; want %q", got, err, tc.id)
			}
		})
	}
}

// Ids that stand for "no id" would pin strangers' accounts to the same value.
func TestAccountID_RefusesWhatTellsNothingApart(t *testing.T) {
	for _, tc := range identityCases() {
		quoted := strings.Contains(tc.answer, `"%ID%"`)
		for name, id := range map[string]string{"zero": "0", "masked": "165***215", "empty": "", "null": "null"} {
			t.Run(tc.venue+"/"+name, func(t *testing.T) {
				answer := strings.ReplaceAll(tc.answer, "%ID%", id)
				if !quoted && (name == "masked" || name == "empty") {
					answer = strings.ReplaceAll(tc.answer, "%ID%", `"`+id+`"`)
				}
				if got, err := tc.ask(t, answer); err != nil || got != "" {
					t.Fatalf("AccountID = %q, %v; want none", got, err)
				}
			})
		}
		t.Run(tc.venue+"/field missing", func(t *testing.T) {
			empty := map[string]string{"okx": `{"code":"0","data":[]}`, "bitget": `{"code":"00000","data":{}}`, "kucoin": `{"code":"200000","data":{}}`}[tc.venue]
			if empty == "" {
				empty = `{}`
			}
			if got, err := tc.ask(t, empty); err != nil || got != "" {
				t.Fatalf("AccountID = %q, %v; want none", got, err)
			}
		})
	}
}

func TestAccountID_RefusalIsAnErrorWithoutTheBody(t *testing.T) {
	for _, tc := range identityCases() {
		t.Run(tc.venue, func(t *testing.T) {
			got, err := tc.ask(t, `not json 5550001`)
			if err == nil || got != "" {
				t.Fatalf("AccountID = %q, %v; want an error", got, err)
			}
			if strings.HasPrefix(err.Error(), "parse") && strings.Contains(err.Error(), "5550001") {
				t.Errorf("the error repeats the answer: %v", err)
			}
		})
	}
}

// Two accounts past 2^53 share a float64.
func TestAccountID_KeepsEveryDigit(t *testing.T) {
	for _, tc := range identityCases() {
		if strings.Contains(tc.answer, `"%ID%"`) {
			continue
		}
		a, errA := tc.ask(t, strings.ReplaceAll(tc.answer, "%ID%", "9007199254740993"))
		b, errB := tc.ask(t, strings.ReplaceAll(tc.answer, "%ID%", "9007199254740992"))
		if errA != nil || errB != nil || a == b {
			t.Errorf("%s: %q and %q (%v, %v)", tc.venue, a, b, errA, errB)
		}
	}
}

func TestAccountID_BingXDemoIsAnotherAccount(t *testing.T) {
	const funded, empty = `{"code":0,"data":[{"usdtBalance":"700"}]}`, `{"code":0,"data":[]}`
	of := func(creds *Credentials, live string) string {
		creds.APIKey, creds.APISecret = "k", "s"
		b := NewBingX(creds)
		b.base.Client = venueStub(t, map[string]string{
			"/openApi/account/v1/uid":               `{"code":0,"data":{"uid":42}}`,
			"/openApi/account/v1/allAccountBalance": live,
			"/openApi/fund/v1/account/balance":      `{"code":0,"data":{"assets":[]}}`,
			"/openApi/swap/v2/user/income":          `{"code":0,"data":[{"incomeType":"REALIZED_PNL"}]}`,
		})
		id, err := b.AccountID(context.Background())
		if err != nil || id == "" {
			t.Fatalf("AccountID = %q, %v", id, err)
		}
		return id
	}
	testedLive, testedDemo := of(&Credentials{}, funded), of(&Credentials{}, empty)
	if testedLive == testedDemo {
		t.Error("a key tested on its demo account is given the live one's id")
	}
	// A stored connection reads what it was made for, whatever is funded now.
	if got := of(&Credentials{DemoStored: true}, empty); got != testedLive {
		t.Errorf("stored live connection: %q, want %q", got, testedLive)
	}
	if got := of(&Credentials{Demo: true, DemoStored: true}, funded); got != testedDemo {
		t.Errorf("stored demo connection: %q, want %q", got, testedDemo)
	}
}

func TestAccountID_Wallets(t *testing.T) {
	const wallet = "0xAbCdEf0000000000000000000000000000000001"
	lower := strings.ToLower(wallet)
	for name, conn := range map[string]AccountIdentifier{
		"hyperliquid api key": NewHyperliquid(&Credentials{APIKey: wallet}),
		"hyperliquid wallet":  NewHyperliquid(&Credentials{WalletAddress: " " + lower + " "}),
		"polymarket":          NewPolymarket(&Credentials{APIKey: wallet}),
		"predict.fun":         NewPredictFun(&Credentials{APIKey: wallet}),
	} {
		if got, err := conn.AccountID(context.Background()); err != nil || got != lower {
			t.Errorf("%s: %q, %v; want the address whatever its case", name, got, err)
		}
	}
	if got, _ := NewHyperliquid(&Credentials{}).AccountID(context.Background()); got != "" {
		t.Errorf("no address gave %q", got)
	}
}

func TestAccountID_LighterAddressAndTokenAreOneAccount(t *testing.T) {
	account := map[string]string{"/api/v1/account": `{"code":200,"accounts":[{"index":77,"collateral":"0"}]}`}
	byAddress := NewLighter(&Credentials{APIKey: "0xAbCdEf0000000000000000000000000000000001"})
	byToken := NewLighter(&Credentials{APIKey: "ro:77:single:1:synthetic"})
	byAddress.client, byToken.client = venueStub(t, account), venueStub(t, nil)
	a, errA := byAddress.AccountID(context.Background())
	b, errB := byToken.AccountID(context.Background())
	if errA != nil || errB != nil || a != b || a == "" {
		t.Fatalf("address %q, token %q (%v, %v)", a, b, errA, errB)
	}
	if first, _ := NewLighter(&Credentials{APIKey: "ro:0:single:1:synthetic"}).AccountID(context.Background()); first == "" {
		t.Error("index 0 is an account like another")
	}
}

func TestAccountID_MetaTrader(t *testing.T) {
	of := func(login, server, reported string) string {
		m := &MetaTrader{server: server, reportedServer: reported}
		for _, c := range login {
			m.login = m.login*10 + int(c-'0')
		}
		id, err := m.AccountID(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	base := of("1000001", "Example-MT5Real8", "")
	for name, tc := range map[string]struct {
		login, server, reported string
		same                    bool
	}{
		"another server of the broker": {"1000001", "Example-MT5Real23", "", true},
		"typed in another case":        {"1000001", " example-mt5real8 ", "", true},
		"an address the broker names":  {"1000001", "mt5.example.test", "Example-MT5Real8", true},
		"the broker's demo server":     {"1000001", "Example-MT5Trial8", "", false},
		"another login":                {"1000002", "Example-MT5Real8", "", false},
		"another broker":               {"1000001", "Sample-MT5Real8", "", false},
	} {
		if got := of(tc.login, tc.server, tc.reported); got == "" || (got == base) != tc.same {
			t.Errorf("%s: %q against %q, want same=%v", name, got, base, tc.same)
		}
	}
	for name, id := range map[string]string{
		"no login":  of("", "Example-MT5Real8", ""),
		"no server": of("1000001", "", ""),
	} {
		if id != "" {
			t.Errorf("%s gave %q", name, id)
		}
	}
}

func TestAccountPicker_OnlyWhereTheVenueChooses(t *testing.T) {
	for name, tc := range map[string]struct {
		conn  AccountPicker
		picks bool
	}{
		"tastytrade, account given":     {NewTastytrade(&Credentials{Passphrase: "5AA00001"}), false},
		"tastytrade, only open account": {NewTastytrade(&Credentials{}), true},
		"tradestation":                  {NewTradeStation(&Credentials{}), true},
		"lighter token":                 {NewLighter(&Credentials{APIKey: "ro:7:single:1:synthetic"}), false},
		"lighter address":               {NewLighter(&Credentials{APIKey: "0xAbCdEf0000000000000000000000000000000001"}), true},
	} {
		if got := tc.conn.PicksAccount(); got != tc.picks {
			t.Errorf("%s: PicksAccount = %v, want %v", name, got, tc.picks)
		}
	}
}

// A connector is one or the other: both would vet an account by two rules.
func TestAccountIdentifier_EveryVenueSaysWhichAccountItReads(t *testing.T) {
	t.Setenv("MT_BRIDGE_URL", "https://bridge.test")
	t.Setenv("MT_BRIDGE_HMAC_SECRET", strings.Repeat("s", 32))
	holderOnly := map[string]bool{"bitstamp": true}
	f := NewFactory()
	for _, venue := range []string{
		"binance", "binance_futures", "bybit", "okx", "kraken", "kraken_futures", "deribit", "mexc", "bitget", "kucoin",
		"coinbase", "gate", "bingx", "huobi", "bitstamp", "ibkr", "alpaca", "tradestation", "tastytrade",
		"hyperliquid", "lighter", "polymarket", "predictfun", "ctrader", "ig", "ig_demo", "mt4", "mt5", "exness",
	} {
		conn, err := f.Create(&Credentials{Exchange: venue, APIKey: "1000001", APISecret: "synthetic", Passphrase: "Example-Real"})
		if err != nil {
			t.Fatalf("%s: %v", venue, err)
		}
		_, scoped := conn.(AccountScoped)
		_, identifier := conn.(AccountIdentifier)
		if holder, ok := conn.(HolderIdentifier); (ok && holder.NamesHolderOnly()) != holderOnly[venue] {
			t.Errorf("%s: names its holder only = %v, want %v", venue, !holderOnly[venue], holderOnly[venue])
		}
		if scoped == identifier {
			t.Errorf("%s: scoped=%v identifier=%v, want exactly one", venue, scoped, identifier)
		}
	}
}
