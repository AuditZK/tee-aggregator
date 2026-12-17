package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/shape"
)

// BalanceReading is what one balance read returned for a connection. It holds
// amounts: the balance of an account is what a daily snapshot already states.
type BalanceReading struct {
	Balance  *connector.Balance         `json:"balance"`
	ByMarket []*connector.MarketBalance `json:"by_market,omitempty"`
	Coverage []connector.WalletCoverage `json:"coverage,omitempty"`
	Warnings []string                   `json:"warnings,omitempty"`
	Trades   *connector.TradesShape     `json:"trades,omitempty"`
}

// ErrShapeUnsupported is returned when the connector cannot read what a shape
// needs, so "not read" is never answered as "nothing there".
var ErrShapeUnsupported = errors.New("connector does not read this")

// ErrShapeNoRow is returned when the connection stores no row for the day.
var ErrShapeNoRow = errors.New("no stored row for this day")

func (s *SyncService) shapeConnector(ctx context.Context, userUID, exchange, label string) (*repository.ExchangeConnection, connector.Connector, string, error) {
	if s.connSvc == nil {
		return nil, nil, "", fmt.Errorf("connection service not configured")
	}
	connMeta, err := s.connSvc.GetActiveConnectionByLabel(ctx, userUID, exchange, label)
	if err != nil {
		return nil, nil, "", fmt.Errorf("look up connection: %w", err)
	}
	creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, userUID, connMeta.Exchange, connMeta.Label)
	if err != nil {
		return nil, nil, "", fmt.Errorf("decrypt credentials: %w", err)
	}
	conn, err := s.getOrCreateConnector(connMeta.Exchange, userUID, connMeta.Label, creds)
	if err != nil {
		return nil, nil, "", fmt.Errorf("build connector: %w", err)
	}
	return connMeta, conn, userUID + "\x00" + connMeta.Exchange + "\x00" + connMeta.Label, nil
}

// shapeRow returns the connection's row dated day, its window as the sync read
// it, and why a rewrite would keep it as stored.
func (s *SyncService) shapeRow(ctx context.Context, connMeta *repository.ExchangeConnection, day time.Time) (*repository.Snapshot, shape.Window, string, error) {
	rows, earliest, err := s.reflowRows(ctx, connMeta, day, day)
	if err != nil {
		return nil, shape.Window{}, "", err
	}
	for i, r := range rows {
		if !r.Timestamp.UTC().Equal(day) {
			continue
		}
		kept := ""
		switch {
		case r.FromExternalRebuilder || r.IsHistorical:
			kept = "reconstructed day"
		case day.Equal(earliest):
			kept = "first snapshot"
		}
		return r, shape.Window{Start: reflowWindowStart(rows, i), End: day}, kept, nil
	}
	return nil, shape.Window{}, "", ErrShapeNoRow
}

// TradeShape shapes the trades the connector reads for one closed UTC day.
func (s *SyncService) TradeShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.TradeDay, error) {
	_, conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
	if err != nil {
		return nil, err
	}
	day = day.UTC().Truncate(24 * time.Hour)
	trades, err := conn.GetTrades(ctx, day, day.Add(24*time.Hour))
	if err != nil {
		return nil, fmt.Errorf("read trades: %w", err)
	}
	return shape.Trades(day, trades), nil
}

// PositionShape shapes the connection's open positions, read once per UTC day.
func (s *SyncService) PositionShape(ctx context.Context, userUID, exchange, label string) (*shape.Positions, error) {
	_, conn, key, err := s.shapeConnector(ctx, userUID, exchange, label)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	return s.positionShapes.Get(key, now, func() (*shape.Positions, error) {
		positions, err := conn.GetPositions(ctx)
		if err != nil {
			return nil, fmt.Errorf("read positions: %w", err)
		}
		return shape.OpenPositions(now, positions), nil
	})
}

// ReadBalance reads the connection's balance once and returns it as measured.
func (s *SyncService) ReadBalance(ctx context.Context, userUID, exchange, label string) (*BalanceReading, error) {
	_, conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
	if err != nil {
		return nil, err
	}
	balance, err := conn.GetBalance(ctx)
	if err != nil {
		return nil, fmt.Errorf("read balance: %w", err)
	}
	out := &BalanceReading{Balance: balance}
	if bm, ok := conn.(connector.BalanceByMarketFetcher); ok {
		if out.ByMarket, err = bm.GetBalanceByMarket(ctx); err != nil {
			return nil, fmt.Errorf("read balance by market: %w", err)
		}
	}
	if cr, ok := conn.(connector.CoverageReporter); ok {
		out.Coverage = cr.Coverage()
	}
	if cw, ok := conn.(connector.CapabilityWarner); ok {
		out.Warnings = cw.CapabilityWarnings()
	}
	if ts, ok := conn.(connector.TradesShaper); ok {
		out.Trades = ts.TradesShape()
	}
	return out, nil
}

// FlowShape compares the flows the venue lists for the window of the row dated
// day with the deposits and withdrawals the row stores, in USD as the row is.
func (s *SyncService) FlowShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.FlowDay, error) {
	connMeta, conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
	if err != nil {
		return nil, err
	}
	fetcher, ok := conn.(connector.CashflowFetcher)
	if !ok {
		return nil, fmt.Errorf("%s cashflows: %w", connMeta.Exchange, ErrShapeUnsupported)
	}
	day = day.UTC().Truncate(24 * time.Hour)
	row, w, kept, err := s.shapeRow(ctx, connMeta, day)
	if err != nil {
		return nil, err
	}
	// The classification and the currency follow the wallets the balance read
	// reaches, as in a sync.
	balance, err := conn.GetBalance(ctx)
	if err != nil {
		return nil, fmt.Errorf("read balance: %w", err)
	}
	flows, err := fetcher.GetCashflows(ctx, w.Start.Add(-24*time.Hour))
	if err != nil {
		return nil, fmt.Errorf("read cashflows: %w", err)
	}
	if flows, err = s.flowsInUSD(ctx, connMeta, balance.Currency, flows); err != nil {
		return nil, err
	}
	out := shape.Flows(day, w, flows, row.Deposits, row.Withdrawals)
	out.Kept = kept
	return out, nil
}

// FundingShape compares the funding the venue lists for the window of the row
// dated day with the funding the row stores.
func (s *SyncService) FundingShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.FundingDay, error) {
	connMeta, conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
	if err != nil {
		return nil, err
	}
	if _, ok := conn.(connector.FundingFeesFetcher); !ok {
		return nil, fmt.Errorf("%s funding: %w", connMeta.Exchange, ErrShapeUnsupported)
	}
	day = day.UTC().Truncate(24 * time.Hour)
	row, w, kept, err := s.shapeRow(ctx, connMeta, day)
	if err != nil {
		return nil, err
	}
	// Funding is stored converted at the day's rate, which a comparison in the
	// account currency would read as a gap.
	balance, err := conn.GetBalance(ctx)
	if err != nil {
		return nil, fmt.Errorf("read balance: %w", err)
	}
	if currency, convert := fiatToConvert(balance.Currency); convert {
		return nil, fmt.Errorf("%s funding held in %s: %w", connMeta.Exchange, currency, ErrShapeUnsupported)
	}
	fees, reads, err := recountFunding(ctx, conn, w.Start.Add(-24*time.Hour))
	if err != nil {
		return nil, err
	}
	if !reads {
		return nil, fmt.Errorf("%s funding on this account: %w", connMeta.Exchange, ErrShapeUnsupported)
	}
	stored := 0.0
	if row.Breakdown != nil && row.Breakdown.Global != nil {
		stored = row.Breakdown.Global.FundingFees
	}
	out := shape.Funding(day, w, fees, stored)
	out.Kept = kept
	return out, nil
}
