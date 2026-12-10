package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"go.uber.org/zap"

	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/shape"
	"github.com/trackrecord/enclave/internal/validation"
)

// shapeReader is the slice of the sync service the shape endpoints need.
type shapeReader interface {
	TradeShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.TradeDay, error)
	PositionShape(ctx context.Context, userUID, exchange, label string) (*shape.Positions, error)
	ReadBalance(ctx context.Context, userUID, exchange, label string) (*service.BalanceReading, error)
	FlowShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.FlowDay, error)
	FundingShape(ctx context.Context, userUID, exchange, label string, day time.Time) (*shape.FundingDay, error)
}

func (s *Server) shapes() shapeReader {
	if s.shapeSvc != nil {
		return s.shapeSvc
	}
	if s.handler == nil || s.handler.syncSvc == nil {
		return nil
	}
	return s.handler.syncSvc
}

const shapeTimeout = 5 * time.Minute

// shapeRequest validates a GET for one connection and takes no other
// parameter than the ones named in allowed: an unknown one would be a filter.
func (s *Server) shapeRequest(w http.ResponseWriter, r *http.Request, allowed ...string) (userUID, exchange, label string, reader shapeReader, ok bool) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "GET only"})
		return
	}
	q := r.URL.Query()
	for name := range q {
		known := name == "user_uid" || name == "exchange" || name == "label"
		for _, a := range allowed {
			known = known || name == a
		}
		if !known {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "unknown parameter"})
			return
		}
	}
	userUID, exchange, label = q.Get("user_uid"), q.Get("exchange"), q.Get("label")
	if err := validation.ValidateUserUID(userUID); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if err := validation.ValidateExchange(exchange); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if err := validation.ValidateLabel(label); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	if reader = s.shapes(); reader == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "sync service not available"})
		return
	}
	return userUID, exchange, label, reader, true
}

// serveDayShape answers a shape of one closed UTC day for one connection.
func (s *Server) serveDayShape(w http.ResponseWriter, r *http.Request, name string, read func(ctx context.Context, reader shapeReader, userUID, exchange, label string, day time.Time) (any, error)) {
	userUID, exchange, label, reader, ok := s.shapeRequest(w, r, "day")
	if !ok {
		return
	}
	day, err := validation.ParseClosedDay(r.URL.Query().Get("day"), time.Now())
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	extendWriteDeadline(w, shapeTimeout)
	ctx, cancel := context.WithTimeout(r.Context(), shapeTimeout)
	defer cancel()
	out, err := read(ctx, reader, userUID, exchange, label, day)
	switch {
	case errors.Is(err, service.ErrShapeUnsupported):
		writeJSON(w, http.StatusNotImplemented, map[string]any{"error": "connector does not read this for this account", "exchange": exchange})
		return
	case errors.Is(err, service.ErrShapeNoRow):
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "no stored row for this day"})
		return
	case err != nil:
		s.log().Error("admin "+name+" failed", zap.String("exchange", exchange), zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": s.sanitizeErr(err)})
		return
	}
	s.log().Info("admin "+name+" served", zap.String("exchange", exchange))
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "shape": out})
}

// handleAdminTradeShape counts the trades of one closed UTC day by market,
// side and fee, with no trade in the answer (internal/shape).
//
// Usage: GET /api/v1/admin/trade-shape?user_uid=X&exchange=bybit&label=Y&day=2026-03-09
func (s *Server) handleAdminTradeShape(w http.ResponseWriter, r *http.Request) {
	s.serveDayShape(w, r, "trade-shape", func(ctx context.Context, reader shapeReader, userUID, exchange, label string, day time.Time) (any, error) {
		return reader.TradeShape(ctx, userUID, exchange, label, day)
	})
}

// handleAdminFlowShape compares the flows the venue lists for the window of
// the stored row dated day with that row's deposits and withdrawals, in
// counts and ratios.
//
// Usage: GET /api/v1/admin/flow-shape?user_uid=X&exchange=okx&label=Y&day=2026-03-09
func (s *Server) handleAdminFlowShape(w http.ResponseWriter, r *http.Request) {
	s.serveDayShape(w, r, "flow-shape", func(ctx context.Context, reader shapeReader, userUID, exchange, label string, day time.Time) (any, error) {
		return reader.FlowShape(ctx, userUID, exchange, label, day)
	})
}

// handleAdminFundingShape compares the funding the venue lists for the window
// of the stored row dated day with that row's funding, in counts and a ratio.
//
// Usage: GET /api/v1/admin/funding-shape?user_uid=X&exchange=bybit&label=Y&day=2026-03-09
func (s *Server) handleAdminFundingShape(w http.ResponseWriter, r *http.Request) {
	s.serveDayShape(w, r, "funding-shape", func(ctx context.Context, reader shapeReader, userUID, exchange, label string, day time.Time) (any, error) {
		return reader.FundingShape(ctx, userUID, exchange, label, day)
	})
}

// handleAdminPositionShape counts the open positions by market and side, from
// one reading per connection and UTC day.
//
// Usage: GET /api/v1/admin/position-shape?user_uid=X&exchange=bybit&label=Y
func (s *Server) handleAdminPositionShape(w http.ResponseWriter, r *http.Request) {
	userUID, exchange, label, reader, ok := s.shapeRequest(w, r)
	if !ok {
		return
	}
	extendWriteDeadline(w, shapeTimeout)
	ctx, cancel := context.WithTimeout(r.Context(), shapeTimeout)
	defer cancel()
	out, err := reader.PositionShape(ctx, userUID, exchange, label)
	if err != nil {
		s.log().Error("admin position-shape failed", zap.String("exchange", exchange), zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": s.sanitizeErr(err)})
		return
	}
	s.log().Info("admin position-shape served", zap.String("exchange", exchange))
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "shape": out})
}

// handleAdminBalance reads the balance of one connection as a sync would,
// amounts included. Nothing is stored and no amount is logged.
//
// Usage: GET /api/v1/admin/balance?user_uid=X&exchange=bybit&label=Y
func (s *Server) handleAdminBalance(w http.ResponseWriter, r *http.Request) {
	userUID, exchange, label, reader, ok := s.shapeRequest(w, r)
	if !ok {
		return
	}
	extendWriteDeadline(w, shapeTimeout)
	ctx, cancel := context.WithTimeout(r.Context(), shapeTimeout)
	defer cancel()
	out, err := reader.ReadBalance(ctx, userUID, exchange, label)
	if err != nil {
		s.log().Error("admin balance failed", zap.String("exchange", exchange), zap.Error(err))
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": s.sanitizeErr(err)})
		return
	}
	s.log().Info("admin balance served", zap.String("exchange", exchange))
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "reading": out})
}
