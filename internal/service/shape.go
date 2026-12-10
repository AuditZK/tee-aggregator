package service

import (
	"context"
	"fmt"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/shape"
)

// BalanceReading is what one balance read returned for a connection. It holds
// amounts: the balance of an account is what a daily snapshot already states.
type BalanceReading struct {
	Balance  *connector.Balance         `json:"balance"`
	ByMarket []*connector.MarketBalance `json:"by_market,omitempty"`
	Coverage []connector.WalletCoverage `json:"coverage,omitempty"`
	Warnings []string                   `json:"warnings,omitempty"`
}

func (s *SyncService) shapeConnector(ctx context.Context, userUID, exchange, label string) (connector.Connector, string, error) {
	if s.connSvc == nil {
		return nil, "", fmt.Errorf("connection service not configured")
	}
	connMeta, err := s.connSvc.GetActiveConnectionByLabel(ctx, userUID, exchange, label)
	if err != nil {
		return nil, "", fmt.Errorf("look up connection: %w", err)
	}
	creds, err := s.connSvc.GetDecryptedCredentialsByLabel(ctx, userUID, connMeta.Exchange, connMeta.Label)
	if err != nil {
		return nil, "", fmt.Errorf("decrypt credentials: %w", err)
	}
	conn, err := s.getOrCreateConnector(connMeta.Exchange, userUID, connMeta.Label, creds)
	if err != nil {
		return nil, "", fmt.Errorf("build connector: %w", err)
	}
	return conn, userUID + "\x00" + connMeta.Exchange + "\x00" + connMeta.Label, nil
}

// TradeShape shapes the trades the connector reads for one closed UTC day.
func (s *SyncService) TradeShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.TradeDay, error) {
	conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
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
	conn, key, err := s.shapeConnector(ctx, userUID, exchange, label)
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
	conn, _, err := s.shapeConnector(ctx, userUID, exchange, label)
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
	return out, nil
}
