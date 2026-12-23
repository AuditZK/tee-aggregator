package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	predictFunTransferIndex = "https://bsc-mainnet.nodereal.io/v1/"
	predictFunTransferPage  = 1000
	// A transfer comes with its transaction's calldata: a page of settlement
	// batches weighs above ten megabytes.
	predictFunTransferPageBytes = 32 << 20
	// A wallet that outgrows the cap gets no history instead of one built on
	// a truncated ledger.
	predictFunMaxTransferPages = 1000
)

// PredictFunTransferIndexKeyEnv names the key of the indexed BNB Chain node
// that lists an account's USDT transfers. It is AuditZK's, and the node only
// ever sees the account's public address.
const PredictFunTransferIndexKeyEnv = "NODEREAL_API_KEY"

// ErrPredictFunNoTransferIndex marks an enclave that cannot list transfers,
// which leaves predict.fun without a history: the venue states no deposit.
var ErrPredictFunNoTransferIndex = errors.New("predict.fun history is not configured on the enclave: " + strings.ToLower(PredictFunTransferIndexKeyEnv) + " is missing")

// ErrPredictFunUnreconciled marks an account whose capital transfers and
// published PnL do not add up to its equity: value reached it by a route the
// USDT ledger does not show, or through a venue contract not listed here yet.
var ErrPredictFunUnreconciled = errors.New("predict.fun: transfers and pnl do not reconcile to the equity")

// predictFunContracts is the venue's own deployment, current and retired:
// exchanges, adapters, conditional tokens, collateral wrappers, the vault and
// the fee and reward modules. USDT moved to or from one of them is trading,
// redemption, fee or rebate, all of which the published PnL already counts.
// Any other counterparty is capital entering or leaving the account.
var predictFunContracts = map[string]bool{
	"0x8bc070bedab741406f4b1eb65a72bee27894b689": true,
	"0x6beb5a40c032afc305961162d8204cda16decfa5": true,
	"0x365fb81bd4a24d6303cd2f19c349de6894d8d58a": true,
	"0x8a289d458f5a134ba40015085a8f50ffb681b41d": true,
	"0xc3cf7c252f65e0d8d88537df96569ae94a7f1a6e": true,
	"0x41dce1a4b8fb5e6327701750af6231b7cd0b2a40": true,
	"0x22da1810b194ca018378464a58f6ac2b10c9d244": true,
	"0x9400f8ad57e9e0f352345935d6d3175975eb1d9f": true,
	"0xf64b0b318aaf83bd9071110af24d24445719a07f": true,
	"0x09f683d8a144c4ac296d770f839098c3377410c5": true,
	"0x14e3cb02f48818a8fef6bc257059767ca9d436ae": true,
	"0x54870aa3697b5756f5f1102b68e2b71968f77a3c": true,
	"0xfca64d34859b120c36426d41f941e708ea47cbec": true,
	"0xcfb9bef5f7b748ac72311f057f3a888bc73334d9": true,
	"0x66239b70133773a72a0d589e5564e88a50cd39e7": true,
	"0xbb7250101e0e3611d7e136ffe73bc24b98e3e175": true,
	"0x56020f5024641d577cb54032af70a23a986ecffd": true,
	"0xf291a67165d751a2e7b4da4f0a012449eef0a279": true,
	"0x0989942f8e5b778e804858a0cc791b4469a5fd63": true,
	"0x13ba3d9f7da3f8ae955df4f01f01d7218f81d8fa": true,
	"0xdcffeb0c30263888a48485a664ec9563a54891a1": true,
	"0xc6346768b256b1c3f4a6c521b5f466f9a849a7b6": true,
	"0x7bd1a130c2206071121c0f1ef9666d4584252b84": true,
	"0xfbc2259abb3f01c019ece1d0200ee673bb7ba34f": true,
	"0xd172f3fbabe763ee8e52d8b32421574236da6057": true,
	"0xb4d9f13738a50e88e0ade2eccc89254ef1645f6e": true,
	"0x57f12f4b39a16e13994f9bd95246a32c85883ab2": true,
	"0xf1f8f5c641f20c48526269ef7dff19172efa9783": true,
	"0xf2311c668aaa8dec48d5da577d3018eb94b3132f": true,
	"0xd63206243192f1af3d6fc4442db4e3cf25e64030": true,
	"0x2d4370431b5cd3d2ee4ab11f66369b8ed424093e": true,
}

// predictFunFeeModules pay a maker back the fee withheld from its sale, in the
// sale's own transaction, which the published PnL counts as proceeds. Paid in
// a transaction that sells nothing, the same modules hand a maker a rebate
// that the PnL leaves out.
var predictFunFeeModules = map[string]bool{
	"0xdcffeb0c30263888a48485a664ec9563a54891a1": true,
	"0xf291a67165d751a2e7b4da4f0a012449eef0a279": true,
	"0x0989942f8e5b778e804858a0cc791b4469a5fd63": true,
	"0xf2311c668aaa8dec48d5da577d3018eb94b3132f": true,
}

// predictFunTransferIndexURL is the keyed endpoint, empty without a key. The
// key is part of the path, so no error may carry this URL.
func predictFunTransferIndexURL() string {
	key := strings.TrimSpace(os.Getenv(PredictFunTransferIndexKeyEnv))
	if key == "" {
		return ""
	}
	return predictFunTransferIndex + key
}

// predictFunMove is one USDT transfer of the account, signed for its cash.
// capital is false for a move against one of the venue's contracts. rebate
// marks income from one of them that the published PnL leaves out.
type predictFunMove struct {
	at      time.Time
	amount  float64
	capital bool
	rebate  bool
}

type predictFunTransfer struct {
	From  string          `json:"from"`
	To    string          `json:"to"`
	Value string          `json:"value"`
	Hash  string          `json:"hash"`
	Time  predictFunEpoch `json:"blockTimeStamp"`
}

// predictFunEpoch reads a block time the node states as a number or as a
// decimal or hex string.
type predictFunEpoch int64

func (e *predictFunEpoch) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	v, err := strconv.ParseInt(s, 0, 64)
	if err != nil {
		return errors.New("predict.fun transfer time is not a number")
	}
	*e = predictFunEpoch(v)
	return nil
}

// fetchMoves reads the account's USDT ledger up to a moment from the index,
// oldest move first. The two directions are read minutes apart on a busy
// account: without the cut the later one would hold moves the first never saw.
func (p *PredictFun) fetchMoves(ctx context.Context, asOf time.Time) ([]predictFunMove, error) {
	wallet := strings.ToLower(p.wallet)
	var moves []predictFunMove
	// Transactions that paid the account for a sale or a redemption, and the
	// fee-module payments still to be told apart, by transaction.
	paid := map[string]bool{}
	fromModule := map[int]string{}
	for _, dir := range []struct {
		param string
		sign  float64
	}{{"toAddress", 1}, {"fromAddress", -1}} {
		pageKey := ""
		for page := 0; ; page++ {
			if page == predictFunMaxTransferPages {
				return nil, fmt.Errorf("predict.fun: more than %d pages of transfers", predictFunMaxTransferPages)
			}
			rows, next, err := p.transferPage(ctx, dir.param, "asc", pageKey)
			if err != nil {
				return nil, err
			}
			for _, r := range rows {
				amount, ok := predictFunHexAmount(r.Value)
				if !ok || r.Time <= 0 {
					return nil, fmt.Errorf("%w: predict.fun transfers: unreadable transfer", ErrTransient)
				}
				at := time.Unix(int64(r.Time), 0).UTC()
				if at.After(asOf) {
					continue
				}
				other := strings.ToLower(r.From)
				if dir.sign < 0 {
					other = strings.ToLower(r.To)
				}
				switch {
				case dir.sign < 0:
				case predictFunFeeModules[other]:
					fromModule[len(moves)] = r.Hash
				case predictFunContracts[other]:
					paid[r.Hash] = true
				}
				moves = append(moves, predictFunMove{
					at:      at,
					amount:  dir.sign * amount,
					capital: !predictFunContracts[other] && other != wallet,
				})
			}
			if next == "" || len(rows) == 0 {
				break
			}
			pageKey = next
		}
	}
	for i, tx := range fromModule {
		moves[i].rebate = !paid[tx]
	}
	sort.SliceStable(moves, func(i, j int) bool { return moves[i].at.Before(moves[j].at) })
	return moves, nil
}

// GetCashflows returns the capital that entered or left the account since a
// moment, read from its USDT ledger newest first. Without the index there is
// no ledger, and the sync derives the flows from the published PnL instead.
func (p *PredictFun) GetCashflows(ctx context.Context, since time.Time) ([]*Cashflow, error) {
	if err := p.ready(); err != nil {
		return nil, err
	}
	if p.transfersURL == "" {
		return nil, ErrNoCashflowLedger
	}
	wallet := strings.ToLower(p.wallet)
	var flows []*Cashflow
	for _, dir := range []struct {
		param string
		sign  float64
	}{{"toAddress", 1}, {"fromAddress", -1}} {
		pageKey := ""
		for page, reached := 0, false; !reached; page++ {
			if page == predictFunMaxTransferPages {
				return nil, fmt.Errorf("predict.fun: more than %d pages of transfers", predictFunMaxTransferPages)
			}
			rows, next, err := p.transferPage(ctx, dir.param, "desc", pageKey)
			if err != nil {
				return nil, err
			}
			for _, r := range rows {
				amount, ok := predictFunHexAmount(r.Value)
				if !ok || r.Time <= 0 {
					return nil, fmt.Errorf("%w: predict.fun transfers: unreadable transfer", ErrTransient)
				}
				at := time.Unix(int64(r.Time), 0).UTC()
				if at.Before(since) {
					reached = true
					continue
				}
				other := strings.ToLower(r.From)
				if dir.sign < 0 {
					other = strings.ToLower(r.To)
				}
				if predictFunContracts[other] || other == wallet {
					continue
				}
				flows = append(flows, &Cashflow{Amount: dir.sign * amount, Currency: "USDT", Timestamp: at})
			}
			if next == "" || len(rows) == 0 {
				break
			}
			pageKey = next
		}
	}
	sort.SliceStable(flows, func(i, j int) bool { return flows[i].Timestamp.Before(flows[j].Timestamp) })
	return flows, nil
}

func (p *PredictFun) transferPage(ctx context.Context, direction, order, pageKey string) ([]predictFunTransfer, string, error) {
	filter := map[string]any{
		"category":          []string{"20"},
		direction:           strings.ToLower(p.wallet),
		"contractAddresses": []string{strings.ToLower(predictFunUSDT)},
		"order":             order,
		"maxCount":          "0x" + strconv.FormatInt(predictFunTransferPage, 16),
	}
	if pageKey != "" {
		filter["pageKey"] = pageKey
	}
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "nr_getAssetTransfers", "params": []any{filter},
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.transfersURL, bytes.NewReader(body))
	if err != nil {
		return nil, "", errors.New("predict.fun: build transfers request")
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("%w: predict.fun transfers read: %w", ErrTransient, unwrapURLError(err))
	}
	data, err := ReadCappedBody(resp.Body, predictFunTransferPageBytes)
	if err != nil {
		return nil, "", fmt.Errorf("read predict.fun transfers: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("%w: predict.fun transfers read: index answered %d", ErrTransient, resp.StatusCode)
	}
	var out struct {
		Result *struct {
			Transfers []predictFunTransfer `json:"transfers"`
			PageKey   string               `json:"pageKey"`
		} `json:"result"`
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(data, &out); err != nil || len(out.Error) > 0 || out.Result == nil {
		return nil, "", fmt.Errorf("%w: predict.fun transfers read: unreadable index answer", ErrTransient)
	}
	return out.Result.Transfers, out.Result.PageKey, nil
}

// predictFunHexAmount reads a 0x-prefixed wei value as USDT.
func predictFunHexAmount(hex string) (float64, bool) {
	raw, ok := new(big.Int).SetString(strings.TrimPrefix(hex, "0x"), 16)
	if !ok || !strings.HasPrefix(hex, "0x") {
		return 0, false
	}
	v, _ := new(big.Float).Quo(new(big.Float).SetInt(raw), big.NewFloat(1e18)).Float64()
	return v, true
}

// predictFunAnchorSlack is how far transfers plus PnL may sit from the equity
// read now. The venue marks its PnL once an hour, and its positions leave out
// winning shares too small to list, which the PnL still counts.
func predictFunAnchorSlack(equity float64) float64 {
	return max(2, equity*0.01)
}

// predictFunAnchorMarks is how many of the venue's latest marks the equity is
// held against. The newest one is computed on the fly and drops by whatever
// the account has won but not been paid yet, then is restated once its hour
// closes: a wallet redeeming every few minutes misses it by far more than the
// slack, and meets the mark before it.
const predictFunAnchorMarks = 3

// predictFunReconciles reports whether capital, rebates and one of the latest
// PnL marks add up to the equity.
func predictFunReconciles(base, equity float64, marks []predictFunPoint) bool {
	if len(marks) == 0 {
		marks = []predictFunPoint{{}}
	}
	slack := predictFunAnchorSlack(equity)
	for _, m := range marks[max(0, len(marks)-predictFunAnchorMarks):] {
		if diff := base + m.Y - equity; diff <= slack && diff >= -slack {
			return true
		}
	}
	return false
}

// GetHistoricalSnapshots states each past midnight from the account's USDT
// ledger and the venue's daily PnL series, inside the enclave: the address is
// all it takes. A row dated D holds the equity at 00:00 UTC of D and the
// activity of the day before. Nothing is stated for an account whose ledger
// and PnL miss its present equity.
func (p *PredictFun) GetHistoricalSnapshots(ctx context.Context, since time.Time) ([]*HistoricalSnapshot, error) {
	if err := p.ready(); err != nil {
		return nil, err
	}
	if p.transfersURL == "" {
		return nil, ErrPredictFunNoTransferIndex
	}
	now := time.Now().UTC()
	moves, err := p.fetchMoves(ctx, now)
	if err != nil {
		return nil, err
	}
	points, err := p.pnlSeries(ctx, "all")
	if err != nil {
		return nil, err
	}
	bal, err := p.GetBalance(ctx)
	if err != nil {
		return nil, err
	}
	base := 0.0
	for _, m := range moves {
		if m.capital || m.rebate {
			base += m.amount
		}
	}
	marks, err := p.pnlSeries(ctx, "1d")
	if err != nil || len(marks) == 0 {
		marks = points
	}
	if !predictFunReconciles(base, bal.Equity, marks) {
		return nil, ErrPredictFunUnreconciled
	}

	rows, err := predictFunDailyRows(moves, points, since, now)
	if err != nil {
		return nil, err
	}
	// The activity is a decoration of the rows: a feed that fails leaves them
	// without it.
	if fills, complete, err := p.fetchMatches(ctx, nil); err == nil {
		predictFunStampActivity(rows, fills, complete)
	}
	return rows, nil
}

// predictFunDailyRows builds one row per UTC midnight from the first one after
// the account's first transfer to today's. The venue dates a daily point at
// the midnight that opens the day it closes: the PnL at 00:00 of D is the
// point dated the day before. Maker rebates, which that PnL leaves out, add to
// the equity and come off the day's fees.
func predictFunDailyRows(moves []predictFunMove, points []predictFunPoint, since, now time.Time) ([]*HistoricalSnapshot, error) {
	if len(moves) == 0 {
		return nil, nil
	}
	from := truncUTCDay(since)
	cash := &polymarketLedger{}
	for _, m := range moves {
		cash.moves = append(cash.moves, polymarketFlow{at: m.at, amount: m.amount})
	}

	var out []*HistoricalSnapshot
	var net, pnl, rebates float64
	mi, pi := 0, 0
	for day := truncUTCDay(moves[0].at.Add(24*time.Hour - time.Second)); !day.After(truncUTCDay(now)); day = day.Add(24 * time.Hour) {
		var deposits, withdrawals, rebated float64
		for ; mi < len(moves) && !moves[mi].at.After(day); mi++ {
			m := moves[mi]
			if m.rebate {
				rebated += m.amount
			}
			if !m.capital {
				continue
			}
			net += m.amount
			if m.amount > 0 {
				deposits += m.amount
			} else {
				withdrawals -= m.amount
			}
		}
		for ; pi < len(points) && points[pi].X <= day.Add(-24*time.Hour).Unix(); pi++ {
			pnl = points[pi].Y
		}
		rebates += rebated
		if day.Before(from) {
			continue
		}
		equity := net + pnl + rebates
		if equity < -polymarketEquityDust {
			return nil, ErrPredictFunUnreconciled
		}
		equity = max(equity, 0)
		out = append(out, &HistoricalSnapshot{
			Date:            day,
			TotalEquity:     equity,
			RealizedBalance: equity,
			Deposits:        deposits,
			Withdrawals:     withdrawals,
			TotalFees:       -rebated,
		})
	}
	cash.stampFree(out)
	return out, nil
}

// predictFunStampActivity states each row's fills and fees, those of the UTC
// day before it. The feed comes newest first and is capped: when it was cut,
// only the rows whose whole day lies after its oldest fill are stated.
func predictFunStampActivity(rows []*HistoricalSnapshot, fills []*Trade, complete bool) {
	var covered time.Time
	if !complete {
		if len(fills) == 0 {
			return
		}
		oldest := fills[0].Timestamp
		for _, f := range fills {
			if f.Timestamp.Before(oldest) {
				oldest = f.Timestamp
			}
		}
		covered = truncUTCDay(oldest).Add(48 * time.Hour)
	}
	days := polymarketFillDays(fills)
	fees := map[int64]float64{}
	for _, f := range fills {
		fees[truncUTCDay(f.Timestamp).Add(24*time.Hour).Unix()] += f.Fee
	}
	for _, row := range rows {
		if row.Date.Before(covered) {
			continue
		}
		days[row.Date.Unix()].stamp(row)
		row.TotalFees += fees[row.Date.Unix()]
	}
}
