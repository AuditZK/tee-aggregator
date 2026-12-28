package server

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
)

func TestDryRunRows_CarriesPerMarketFreeMargin(t *testing.T) {
	days := []*repository.Snapshot{{
		Timestamp:   time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		TotalEquity: 1000,
		Breakdown: &repository.MarketBreakdown{
			Spot: &repository.MarketMetrics{Equity: 100, AvailableMargin: 100},
			Swap: &repository.MarketMetrics{Equity: 900, AvailableMargin: 600},
		},
	}}

	raw, err := json.Marshal(dryRunRows(days))
	if err != nil {
		t.Fatalf("marshal rows: %v", err)
	}
	var got []struct {
		Day       string `json:"day"`
		Breakdown struct {
			Swap struct {
				Equity          float64 `json:"equity"`
				AvailableMargin float64 `json:"available_margin"`
			} `json:"swap"`
		} `json:"breakdown_by_market"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal rows: %v", err)
	}
	if len(got) != 1 || got[0].Day != "2026-01-02" {
		t.Fatalf("rows: got %+v", got)
	}
	if sw := got[0].Breakdown.Swap; sw.Equity != 900 || sw.AvailableMargin != 600 {
		t.Fatalf("swap bucket: got %+v, want equity 900 available 600", sw)
	}
}

func TestLiveDayCutJSON_StatesBothFreeMargins(t *testing.T) {
	rebuilt, live := 600.0, 610.0
	raw, err := json.Marshal(liveDayCutJSON(&service.LiveDayCut{Overlap: []service.LiveDayOverlap{
		{RebuiltFreeMargin: &rebuilt, LiveFreeMargin: &live},
		{},
	}}))
	if err != nil {
		t.Fatalf("marshal cut: %v", err)
	}
	var got struct {
		Overlap []map[string]any `json:"overlap"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal cut: %v", err)
	}
	if o := got.Overlap[0]; o["rebuilt_free_margin"] != 600.0 || o["live_free_margin"] != 610.0 {
		t.Errorf("first pair: %v, want 600 rebuilt and 610 live", o)
	}
	for _, key := range []string{"rebuilt_free_margin", "live_free_margin"} {
		if v, stated := got.Overlap[1][key]; !stated || v != nil {
			t.Errorf("unknown %s = %v (present %v), want null", key, v, stated)
		}
	}
}
