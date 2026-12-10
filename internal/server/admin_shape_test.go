package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/shape"
)

type fakeShapes struct {
	calls int
	day   time.Time
	err   error
}

func (f *fakeShapes) TradeShape(_ context.Context, _, _, _ string, day time.Time) (*shape.TradeDay, error) {
	f.calls++
	f.day = day
	return &shape.TradeDay{}, nil
}

func (f *fakeShapes) PositionShape(context.Context, string, string, string) (*shape.Positions, error) {
	f.calls++
	return &shape.Positions{}, nil
}

func (f *fakeShapes) FlowShape(_ context.Context, _, _, _ string, day time.Time) (*shape.FlowDay, error) {
	f.calls++
	f.day = day
	return &shape.FlowDay{}, f.err
}

func (f *fakeShapes) FundingShape(_ context.Context, _, _, _ string, day time.Time) (*shape.FundingDay, error) {
	f.calls++
	f.day = day
	return &shape.FundingDay{}, f.err
}

func (f *fakeShapes) ReadBalance(context.Context, string, string, string) (*service.BalanceReading, error) {
	f.calls++
	return &service.BalanceReading{Balance: &connector.Balance{}}, nil
}

func TestAdminShapeEndpoints(t *testing.T) {
	const conn = "user_uid=0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0&exchange=bybit&label=main"
	today := time.Now().UTC().Format("2006-01-02")
	yesterday := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")

	s := &Server{logger: zap.NewNop()}
	cases := []struct {
		name    string
		handler http.HandlerFunc
		method  string
		query   string
		status  int
	}{
		{"closed day served", s.handleAdminTradeShape, http.MethodGet, conn + "&day=" + yesterday, http.StatusOK},
		{"POST refused", s.handleAdminTradeShape, http.MethodPost, conn + "&day=" + yesterday, http.StatusMethodNotAllowed},
		{"day required", s.handleAdminTradeShape, http.MethodGet, conn, http.StatusBadRequest},
		{"running day refused", s.handleAdminTradeShape, http.MethodGet, conn + "&day=" + today, http.StatusBadRequest},
		{"instant refused", s.handleAdminTradeShape, http.MethodGet, conn + "&day=" + yesterday + "T12:00:00Z", http.StatusBadRequest},
		{"range refused", s.handleAdminTradeShape, http.MethodGet, conn + "&day=" + yesterday + "&to=" + yesterday, http.StatusBadRequest},
		{"filter refused", s.handleAdminTradeShape, http.MethodGet, conn + "&day=" + yesterday + "&symbol=ZZZUSDT", http.StatusBadRequest},
		{"bad uid", s.handleAdminTradeShape, http.MethodGet, "user_uid=nope&exchange=bybit&label=main&day=" + yesterday, http.StatusBadRequest},
		{"bad label", s.handleAdminTradeShape, http.MethodGet, "user_uid=0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0&exchange=bybit&label=a/b&day=" + yesterday, http.StatusBadRequest},
		{"positions served", s.handleAdminPositionShape, http.MethodGet, conn, http.StatusOK},
		{"positions take no day", s.handleAdminPositionShape, http.MethodGet, conn + "&day=" + yesterday, http.StatusBadRequest},
		{"flows served", s.handleAdminFlowShape, http.MethodGet, conn + "&day=" + yesterday, http.StatusOK},
		{"flows refuse a running day", s.handleAdminFlowShape, http.MethodGet, conn + "&day=" + today, http.StatusBadRequest},
		{"flows refuse a range", s.handleAdminFlowShape, http.MethodGet, conn + "&day=" + yesterday + "&from=" + yesterday, http.StatusBadRequest},
		{"funding served", s.handleAdminFundingShape, http.MethodGet, conn + "&day=" + yesterday, http.StatusOK},
		{"funding takes no filter", s.handleAdminFundingShape, http.MethodGet, conn + "&day=" + yesterday + "&symbol=ZZZUSDT", http.StatusBadRequest},
		{"balance served", s.handleAdminBalance, http.MethodGet, conn, http.StatusOK},
		{"balance takes no filter", s.handleAdminBalance, http.MethodGet, conn + "&market=swap", http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeShapes{}
			s.shapeSvc = fake
			w := httptest.NewRecorder()
			tc.handler(w, httptest.NewRequest(tc.method, "/api/v1/admin/x?"+tc.query, nil))

			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d (%s)", w.Code, tc.status, w.Body.String())
			}
			if (fake.calls == 1) != (tc.status == http.StatusOK) {
				t.Fatalf("calls = %d for status %d", fake.calls, tc.status)
			}
		})
	}
}

func TestAdminShapeWithoutService(t *testing.T) {
	s := &Server{logger: zap.NewNop()}
	w := httptest.NewRecorder()
	s.handleAdminPositionShape(w, httptest.NewRequest(http.MethodGet, "/api/v1/admin/x?user_uid=0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0&exchange=bybit&label=main", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", w.Code)
	}
}

func TestAdminDayShapeErrors(t *testing.T) {
	const query = "user_uid=0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0&exchange=bybit&label=main&day="
	yesterday := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	cases := []struct {
		err    error
		status int
	}{
		{fmt.Errorf("bybit funding: %w", service.ErrShapeUnsupported), http.StatusNotImplemented},
		{service.ErrShapeNoRow, http.StatusNotFound},
		{errors.New("venue down"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		s := &Server{logger: zap.NewNop(), shapeSvc: &fakeShapes{err: tc.err}}
		w := httptest.NewRecorder()
		s.handleAdminFundingShape(w, httptest.NewRequest(http.MethodGet, "/api/v1/admin/funding-shape?"+query+yesterday, nil))
		if w.Code != tc.status {
			t.Fatalf("%v: status = %d, want %d", tc.err, w.Code, tc.status)
		}
		if strings.Contains(w.Body.String(), "venue down") {
			t.Fatalf("raw error reached the caller: %s", w.Body.String())
		}
	}
}
