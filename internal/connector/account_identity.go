package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// venueID decodes an id sent as a JSON number or string. A number keeps its
// digits: past 2^53 a float64 would give two accounts the same id.
type venueID string

func (v *venueID) UnmarshalJSON(raw []byte) error {
	*v = ""
	var s string
	if json.Unmarshal(raw, &s) == nil {
		*v = venueID(s)
		return nil
	}
	if digits := string(raw); strings.Trim(digits, "0123456789") == "" {
		*v = venueID(digits)
	}
	return nil
}

// statedAccountID is id once it can tell two accounts apart, "" otherwise: a
// venue also answers 0, a placeholder, or an id with its middle masked, and
// any of those would make strangers' accounts look like the same one.
func statedAccountID(id venueID) string {
	s := strings.TrimSpace(string(id))
	switch strings.ToLower(s) {
	case "null", "none", "undefined", "unknown", "n/a":
		return ""
	}
	if strings.Trim(s, "0-") == "" || strings.Contains(s, "*") {
		return ""
	}
	return s
}

// parseAccountID decodes body into out and never repeats it in the error.
func parseAccountID(venue string, body []byte, out any) error {
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("parse %s account id: malformed answer", venue)
	}
	return nil
}

func (b *Binance) AccountID(ctx context.Context) (string, error) {
	body, err := b.doRequest(ctx, http.MethodGet, binanceSpotAPI, binancePathAccount, url.Values{}, true)
	if err != nil {
		return "", err
	}
	var resp struct {
		UID venueID `json:"uid"`
	}
	if err := parseAccountID("binance", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.UID), nil
}

func (b *Bybit) AccountID(ctx context.Context) (string, error) {
	body, err := b.doRequest(ctx, http.MethodGet, "/v5/user/query-api", "")
	if err != nil {
		return "", err
	}
	var resp struct {
		Result struct {
			UserID      venueID `json:"userID"`
			UserIDInt64 venueID `json:"userIDInt64"`
		} `json:"result"`
	}
	if err := parseAccountID("bybit", body, &resp); err != nil {
		return "", err
	}
	if id := statedAccountID(resp.Result.UserID); id != "" {
		return id, nil
	}
	return statedAccountID(resp.Result.UserIDInt64), nil
}

func (o *OKX) AccountID(ctx context.Context) (string, error) {
	body, err := o.doRequest(ctx, http.MethodGet, "/api/v5/account/config")
	if err != nil {
		return "", err
	}
	var resp struct {
		Data []struct {
			UID venueID `json:"uid"`
		} `json:"data"`
	}
	if err := parseAccountID("okx", body, &resp); err != nil {
		return "", err
	}
	if len(resp.Data) == 0 {
		return "", nil
	}
	return statedAccountID(resp.Data[0].UID), nil
}

func (b *Bitget) AccountID(ctx context.Context) (string, error) {
	body, err := b.doRequest(ctx, http.MethodGet, "/api/v2/spot/account/info")
	if err != nil {
		return "", err
	}
	var resp struct {
		Data struct {
			UserID venueID `json:"userId"`
		} `json:"data"`
	}
	if err := parseAccountID("bitget", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.Data.UserID), nil
}

func (k *KuCoin) AccountID(ctx context.Context) (string, error) {
	body, err := k.doRequest(ctx, http.MethodGet, "/api/v1/user/api-key")
	if err != nil {
		return "", err
	}
	var resp struct {
		Data struct {
			UID venueID `json:"uid"`
		} `json:"data"`
	}
	if err := parseAccountID("kucoin", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.Data.UID), nil
}

// AccountID reads the holder's id. The answer also carries a token opening
// private streams for a minute, which is never decoded.
func (b *Bitstamp) AccountID(ctx context.Context) (string, error) {
	var body json.RawMessage
	if err := b.private(ctx, http.MethodPost, "/api/v2/websockets_token/", nil, &body); err != nil {
		return "", err
	}
	var resp struct {
		UserID venueID `json:"user_id"`
	}
	if err := parseAccountID("bitstamp", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.UserID), nil
}

// NamesHolderOnly: the venue states a sub-account's own id only on its orders.
func (b *Bitstamp) NamesHolderOnly() bool { return true }

func (g *Gate) AccountID(ctx context.Context) (string, error) {
	body, err := g.doRequest(ctx, http.MethodGet, "/api/v4/account/detail", "")
	if err != nil {
		return "", err
	}
	var resp struct {
		UserID venueID `json:"user_id"`
	}
	if err := parseAccountID("gate", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.UserID), nil
}

func (h *Huobi) AccountID(ctx context.Context) (string, error) {
	body, err := h.signedGET(ctx, "/v2/user/uid", nil)
	if err != nil {
		return "", err
	}
	var resp struct {
		Data venueID `json:"data"`
	}
	if err := parseAccountID("huobi", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.Data), nil
}

func (m *MEXC) AccountID(ctx context.Context) (string, error) {
	body, err := m.signedGET(ctx, "/api/v3/uid", "")
	if err != nil {
		return "", err
	}
	var resp struct {
		UID venueID `json:"uid"`
	}
	if err := parseAccountID("mexc", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.UID), nil
}

// AccountID tells the demo account from the live one: one key opens both under
// the same uid, and a connection reads a single one of them. A key being
// tested has not chosen yet: it will read the one DetectIsPaper settles on.
func (b *BingX) AccountID(ctx context.Context) (string, error) {
	demo := b.demo
	if !b.demoDecided {
		var err error
		if demo, err = b.DetectIsPaper(ctx); err != nil {
			return "", err
		}
	}
	body, err := b.signedGET(ctx, "/openApi/account/v1/uid", "")
	if err != nil {
		return "", err
	}
	var resp struct {
		Code int `json:"code"`
		Data struct {
			UID venueID `json:"uid"`
		} `json:"data"`
	}
	if err := parseAccountID("bingx", body, &resp); err != nil {
		return "", err
	}
	if resp.Code != 0 {
		return "", fmt.Errorf("read bingx account id: bingx code %d", resp.Code)
	}
	id := statedAccountID(resp.Data.UID)
	if id != "" && demo {
		id += "/demo"
	}
	return id, nil
}

func (d *Deribit) AccountID(ctx context.Context) (string, error) {
	body, err := d.privateGET(ctx, deribitPathAccountSummary, url.Values{
		"currency": {"BTC"},
		"extended": {"true"},
	})
	if err != nil {
		return "", err
	}
	var resp struct {
		Result struct {
			ID venueID `json:"id"`
		} `json:"result"`
	}
	if err := parseAccountID("deribit", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.Result.ID), nil
}

// AccountID is the IIBAN Kraken gives the account, stated to any key.
func (k *Kraken) AccountID(ctx context.Context) (string, error) {
	body, err := k.doPrivate(ctx, "/0/private/GetApiKeyInfo", nil)
	if err != nil {
		return "", err
	}
	var resp struct {
		Result struct {
			IBAN venueID `json:"iban"`
		} `json:"result"`
	}
	if err := parseAccountID("kraken", body, &resp); err != nil {
		return "", err
	}
	return strings.ReplaceAll(statedAccountID(resp.Result.IBAN), " ", ""), nil
}

func (k *KrakenFutures) AccountID(ctx context.Context) (string, error) {
	res, err := k.get(ctx, krakenFuturesPathAccountLog, url.Values{"count": {"1"}}, true)
	if err != nil {
		return "", err
	}
	var resp struct {
		AccountUID venueID `json:"accountUid"`
	}
	if err := parseAccountID("kraken futures", res.Body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.AccountUID), nil
}

// AccountID is the portfolio the key is limited to: a Coinbase key reads that
// one alone, and the API names no user.
func (c *Coinbase) AccountID(ctx context.Context) (string, error) {
	body, err := c.doRequest(ctx, http.MethodGet, "/api/v3/brokerage/key_permissions")
	if err != nil {
		return "", err
	}
	var resp struct {
		PortfolioUUID venueID `json:"portfolio_uuid"`
	}
	if err := parseAccountID("coinbase", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.PortfolioUUID), nil
}

func (a *Alpaca) AccountID(ctx context.Context) (string, error) {
	body, err := a.doRequest(ctx, a.baseURL, "/v2/account")
	if err != nil {
		return "", err
	}
	var resp struct {
		ID venueID `json:"id"`
	}
	if err := parseAccountID("alpaca", body, &resp); err != nil {
		return "", err
	}
	return statedAccountID(resp.ID), nil
}

func (t *Tastytrade) AccountID(ctx context.Context) (string, error) {
	account, err := t.accountNumber(ctx)
	if err != nil {
		return "", err
	}
	return statedAccountID(venueID(account)), nil
}

// PicksAccount: without an account number, the login's only open account is
// the one read, and closing it hands the connection to the next.
func (t *Tastytrade) PicksAccount() bool { return t.wantAccount == "" }

// PicksAccount: nothing but the venue's order says which account comes first.
func (t *TradeStation) PicksAccount() bool { return true }

// AccountID is the first account of the login, the one GetBalance reads.
func (t *TradeStation) AccountID(ctx context.Context) (string, error) {
	body, err := t.doRequest(ctx, tradestationPathAccounts)
	if err != nil {
		return "", err
	}
	var resp struct {
		Accounts []struct {
			AccountID venueID `json:"AccountID"`
		} `json:"Accounts"`
	}
	if err := parseAccountID("tradestation", body, &resp); err != nil {
		return "", err
	}
	if len(resp.Accounts) == 0 {
		return "", nil
	}
	return statedAccountID(resp.Accounts[0].AccountID), nil
}

// AccountID names the login at its broker. The server's own name stays out of
// it: a broker moves a login from one of its servers to another. Whether the
// server is a demo one stays in, since demo servers reuse the logins of live
// ones.
func (m *MetaTrader) AccountID(ctx context.Context) (string, error) {
	server := strings.ToLower(strings.TrimSpace(m.server))
	if strings.Contains(server, ".") {
		// An address was typed: only the broker's answer carries the name.
		m.mu.Lock()
		server = m.reportedServer
		m.mu.Unlock()
		if server == "" {
			info, err := m.fetchAccountInfo(ctx)
			if err != nil {
				return "", err
			}
			server = strings.TrimSpace(info.Server)
		}
		server = strings.ToLower(server)
	}
	broker, _, _ := strings.Cut(server, "-")
	if broker = strings.TrimSpace(broker); m.login <= 0 || broker == "" {
		return "", nil
	}
	kind := "live"
	if mtServerNameLooksPaper(server) {
		kind = "demo"
	}
	return broker + "/" + kind + "/" + strconv.Itoa(m.login), nil
}

func (h *Hyperliquid) AccountID(context.Context) (string, error) {
	return walletAccountID(h.walletAddress), nil
}

func (p *Polymarket) AccountID(context.Context) (string, error) {
	return walletAccountID(p.wallet), nil
}

func (p *PredictFun) AccountID(context.Context) (string, error) {
	return walletAccountID(p.wallet), nil
}

func walletAccountID(address string) string {
	return statedAccountID(venueID(strings.ToLower(strings.TrimSpace(address))))
}

// PicksAccount: an address leads to the first of the accounts it owns.
func (l *Lighter) PicksAccount() bool { return l.authToken == "" }

// AccountID is the account index: an address and a read token of the same
// account both lead to it, and one address can own several.
func (l *Lighter) AccountID(ctx context.Context) (string, error) {
	index := l.accountIndex
	if index == nil {
		account, err := l.fetchAccount(ctx)
		if err != nil {
			return "", err
		}
		index = &account.Index
	}
	return "index/" + strconv.Itoa(*index), nil
}
