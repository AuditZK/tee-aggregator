package service

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/connector"
	"github.com/trackrecord/enclave/internal/repository"
)

func TestConnectionLabel(t *testing.T) {
	for _, tc := range []struct{ exchange, label, want string }{
		{"binance", "main", "main"},
		{"binance", "  Main ", "Main"},
		{"binance", "", "binance account"},
		{" Exness ", "  ", "mt5 account"},
	} {
		if got := ConnectionLabel(tc.exchange, tc.label); got != tc.want {
			t.Errorf("ConnectionLabel(%q, %q) = %q, want %q", tc.exchange, tc.label, got, tc.want)
		}
	}
}

func TestCheckPlace(t *testing.T) {
	allow := func(n int) *int { return &n }
	key := placeKey{"binance", "Main"}
	active := repository.PlaceRow{Exchange: "binance", Label: "Main", Active: true}
	paused := repository.PlaceRow{Exchange: "binance", Label: "Main", Paused: true}
	orphan := repository.PlaceRow{Exchange: "binance", Label: "Main", HasSnapshots: true}
	other := repository.PlaceRow{Exchange: "okx", Label: "Main", Active: true}

	for _, tc := range []struct {
		name    string
		rows    []repository.PlaceRow
		allowed *int
		want    error
	}{
		{"nothing yet", nil, allow(1), nil},
		{"free place", []repository.PlaceRow{other}, allow(2), nil},
		{"no place left", []repository.PlaceRow{other}, allow(1), ErrPlanPlacesExceeded},
		{"places not stated", []repository.PlaceRow{other}, nil, nil},
		{"own label at the cap", []repository.PlaceRow{other, orphan}, allow(1), nil},
		{"a connection and its snapshots are one place", []repository.PlaceRow{other, {Exchange: "okx", Label: "Main", HasSnapshots: true}}, allow(2), nil},
		{"aliases are one place", []repository.PlaceRow{{Exchange: "exness", Label: "a"}, {Exchange: "MT5", Label: " a "}}, allow(2), nil},
		{"an empty stored label takes a place", []repository.PlaceRow{{Exchange: "binance", HasSnapshots: true}}, allow(1), ErrPlanPlacesExceeded},
		{"paused", []repository.PlaceRow{paused, orphan}, nil, ErrConnectionPaused},
		{"paused beside an active one", []repository.PlaceRow{paused, active}, allow(1), nil},
		{"paused wins over the count", []repository.PlaceRow{paused, other}, allow(1), ErrConnectionPaused},
		{"case variant", []repository.PlaceRow{{Exchange: "binance", Label: "MAIN", HasSnapshots: true}}, nil, ErrLabelCaseVariant},
		{"case variant wins over the count", []repository.PlaceRow{{Exchange: "binance", Label: "MAIN"}, other}, allow(1), ErrLabelCaseVariant},
		{"case variant on another exchange", []repository.PlaceRow{{Exchange: "okx", Label: "MAIN"}}, allow(2), nil},
		{"existing label beside its variant", []repository.PlaceRow{{Exchange: "binance", Label: "MAIN"}, orphan}, allow(1), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkPlace(tc.rows, key, tc.allowed, false); !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCheckPlace_Excluded(t *testing.T) {
	key := placeKey{"mt5", "Main"}
	days := repository.PlaceRow{Exchange: "mt5", Label: "Main", HasSnapshots: true}
	for _, tc := range []struct {
		name string
		rows []repository.PlaceRow
		want error
	}{
		{"nothing yet", nil, nil},
		{"days of a deleted connection", []repository.PlaceRow{days}, ErrLabelHoldsReportDays},
		{"stored under an alias, padded", []repository.PlaceRow{{Exchange: "Exness", Label: " Main ", HasSnapshots: true}}, ErrLabelHoldsReportDays},
		{"case variant", []repository.PlaceRow{{Exchange: "mt5", Label: "MAIN", HasSnapshots: true}}, ErrLabelCaseVariant},
		{"dotted capital, beside an active one", []repository.PlaceRow{{Exchange: "mt5", Label: "Ma\u0130n", Active: true}}, ErrLabelCaseVariant},
		{"days of another label", []repository.PlaceRow{{Exchange: "mt5", Label: "Other", HasSnapshots: true}}, nil},
		{"days of another exchange", []repository.PlaceRow{{Exchange: "okx", Label: "Main", HasSnapshots: true}}, nil},
		{"paused", []repository.PlaceRow{{Exchange: "mt5", Label: "Main", Paused: true}, days}, ErrConnectionPaused},
		{"active, left to the unique index", []repository.PlaceRow{{Exchange: "mt5", Label: "Main", Active: true}, days}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkPlace(tc.rows, key, nil, true); !errors.Is(err, tc.want) {
				t.Fatalf("error %v, want %v", err, tc.want)
			}
		})
	}
}

func TestPlaceRefusalCode(t *testing.T) {
	for want, err := range map[string]error{
		"plan_places_exceeded": ErrPlanPlacesExceeded,
		"label_case_variant":   ErrLabelCaseVariant,
		"connection_paused":    ErrConnectionPaused,
		"start_month_settled":  ErrStartMonthSettled,
		"":                     ErrBrokerAccountsChanged,
	} {
		if got := PlaceRefusalCode(fmt.Errorf("create: %w", err)); got != want {
			t.Errorf("code of %v = %q, want %q", err, got, want)
		}
	}
	if got := PlaceRefusalCode(nil); got != "" {
		t.Errorf("code of nil = %q", got)
	}
}

func TestDaysFrom(t *testing.T) {
	floor := utcDay(2026, 6, 10)
	series := []*connector.HistoricalSnapshot{
		{Date: floor.AddDate(0, 0, -2)},
		{Date: floor.Add(-time.Second)},
		{Date: floor},
		{Date: floor.Add(16 * time.Hour)},
		{Date: floor.AddDate(0, 0, 1)},
	}
	if got := daysFrom(series, floor); len(got) != 3 || !got[0].Date.Equal(floor) {
		t.Fatalf("%d days kept, want the floor's day and later", len(got))
	}
	if got := daysFrom(series[:2], floor); len(got) != 0 {
		t.Fatalf("%d days kept of a series entirely before the floor", len(got))
	}
	if got := daysFrom(series, time.Time{}); len(got) != len(series) {
		t.Fatalf("%d days kept without a floor, want all", len(got))
	}
	if series[0] == nil || !series[0].Date.Equal(floor.AddDate(0, 0, -2)) {
		t.Fatal("the caller's series was modified")
	}
}
