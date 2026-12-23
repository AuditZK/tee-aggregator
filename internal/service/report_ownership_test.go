package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/signing"
)

type fakeReportConnections struct {
	rows    []ownershipRow
	err     error
	meta    []*ExchangeMetadata
	metaErr error
}

func (f *fakeReportConnections) GetExchangeMetadata(context.Context, string) ([]*ExchangeMetadata, error) {
	return f.meta, f.metaErr
}

func (f *fakeReportConnections) ConnectionDays(context.Context, string) (map[string]time.Time, error) {
	return nil, nil
}

func (f *fakeReportConnections) WalletVenueOwnership(_ context.Context, _ string, scope map[string]struct{}) (map[string]string, time.Time, error) {
	if f.err != nil {
		return nil, time.Time{}, f.err
	}
	venues, latest := walletVenueOwnership(f.rows, scope)
	return venues, latest, nil
}

func twoHyperliquidAccounts() ([]*repository.Snapshot, []ownershipRow) {
	proved := ownershipNow
	snaps := []*repository.Snapshot{
		{Exchange: "hyperliquid", Label: "Main"},
		{Exchange: "hyperliquid", Label: "Spare"},
		{Exchange: "binance", Label: "main"},
	}
	rows := []ownershipRow{
		{key: "hyperliquid/main", status: signing.OwnershipProven, provedAt: &proved},
		{key: "hyperliquid/spare", status: signing.OwnershipUnproven},
		{key: "binance/main", status: signing.OwnershipCredentialed},
	}
	return snaps, rows
}

func ownershipOfVenue(details []signing.ExchangeInfo, venue string) string {
	for _, d := range details {
		if d.Name == venue {
			return d.Ownership
		}
	}
	return ""
}

func TestReportScopeOwnership(t *testing.T) {
	snaps, rows := twoHyperliquidAccounts()
	s := &ReportService{connSvc: &fakeReportConnections{rows: rows}}
	exchanges := []string{"binance", "hyperliquid"}

	cases := []struct {
		name     string
		excluded map[string]struct{}
		want     string
	}{
		{"one of two accounts unproven", nil, signing.OwnershipUnproven},
		{"unproven account excluded", map[string]struct{}{"hyperliquid/spare": {}}, signing.OwnershipProven},
		{"proven account excluded", map[string]struct{}{"hyperliquid/main": {}}, signing.OwnershipUnproven},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope := connectionScope(filterSnapshotsByExcludedExchanges(snaps, tc.excluded))
			details, _ := s.buildExchangeDetails(context.Background(), testOwner, exchanges, scope)
			if got := ownershipOfVenue(details, "hyperliquid"); got != tc.want {
				t.Errorf("hyperliquid = %q, want %q", got, tc.want)
			}
			if got := ownershipOfVenue(details, "binance"); got != signing.OwnershipCredentialed {
				t.Errorf("binance = %q, want credentialed", got)
			}
		})
	}
}

func TestReportScopeCountsEveryRowOfAKey(t *testing.T) {
	proved := ownershipNow
	rows := []ownershipRow{
		{key: "lighter/main", status: signing.OwnershipProven, provedAt: &proved},
		{key: "lighter/main", status: signing.OwnershipUnproven},
	}
	got, _ := walletVenueOwnership(rows, map[string]struct{}{"lighter/main": {}})
	if got["lighter"] != signing.OwnershipUnproven {
		t.Errorf("lighter = %q, want unproven", got["lighter"])
	}

	got, _ = walletVenueOwnership(nil, map[string]struct{}{"lighter/gone": {}})
	if got["lighter"] != signing.OwnershipUnproven {
		t.Errorf("a key with no connection read as %q", got["lighter"])
	}
}

func TestReportOwnershipFallsBackToUnproven(t *testing.T) {
	snaps, _ := twoHyperliquidAccounts()
	s := &ReportService{connSvc: &fakeReportConnections{err: errors.New("connection lookup failed")}}
	details, _ := s.buildExchangeDetails(context.Background(), testOwner, []string{"binance", "hyperliquid"}, connectionScope(snaps))
	if got := ownershipOfVenue(details, "hyperliquid"); got != signing.OwnershipUnproven {
		t.Errorf("hyperliquid = %q, want unproven", got)
	}
	if got := ownershipOfVenue(details, "binance"); got != signing.OwnershipCredentialed {
		t.Errorf("binance = %q, want credentialed", got)
	}

	bare := &ReportService{}
	details, _ = bare.buildExchangeDetails(context.Background(), testOwner, []string{"lighter"}, nil)
	if got := ownershipOfVenue(details, "lighter"); got != signing.OwnershipUnproven {
		t.Errorf("without connections, lighter = %q", got)
	}
}

func TestReportExchangeDetailsPaperFlag(t *testing.T) {
	s := &ReportService{connSvc: &fakeReportConnections{meta: []*ExchangeMetadata{{Exchange: "Bybit", IsPaper: true}}}}
	details, err := s.buildExchangeDetails(context.Background(), testOwner, []string{"bybit"}, nil)
	if err != nil || len(details) != 1 || !details[0].IsPaper {
		t.Fatalf("details = %+v, err = %v, want bybit signed as paper", details, err)
	}

	failing := &ReportService{connSvc: &fakeReportConnections{metaErr: errors.New("metadata lookup failed")}}
	if details, err := failing.buildExchangeDetails(context.Background(), testOwner, []string{"bybit"}, nil); err == nil {
		t.Fatalf("details = %+v, want an error rather than a live default", details)
	}
}

func TestCachedReportOwnership(t *testing.T) {
	cachedAt := ownershipNow
	report := func(version string, details ...signing.ExchangeInfo) *signing.SignedReport {
		r := &signing.SignedReport{PayloadVersion: version, ExchangeDetails: details}
		for _, d := range details {
			r.Exchanges = append(r.Exchanges, d.Name)
		}
		return r
	}
	hlProven := signing.ExchangeInfo{Name: "hyperliquid", Ownership: signing.OwnershipProven}
	binance := signing.ExchangeInfo{Name: "binance", Ownership: signing.OwnershipCredentialed}

	cases := []struct {
		name        string
		report      *signing.SignedReport
		current     map[string]string
		latestProof time.Time
		want        bool
	}{
		{"legacy report without a wallet venue", report("1.10", signing.ExchangeInfo{Name: "binance"}), nil, time.Time{}, true},
		{"legacy report holding a wallet venue", report("1.10", signing.ExchangeInfo{Name: "hyperliquid"}, binance), map[string]string{"hyperliquid": signing.OwnershipUnproven}, time.Time{}, false},
		{"unchanged", report(signing.PayloadVersion, hlProven, binance), map[string]string{"hyperliquid": signing.OwnershipProven}, cachedAt.Add(-time.Hour), true},
		{"proof stamped after caching", report(signing.PayloadVersion, hlProven), map[string]string{"hyperliquid": signing.OwnershipProven}, cachedAt.Add(time.Minute), false},
		{"proof cleared since", report(signing.PayloadVersion, hlProven), map[string]string{"hyperliquid": signing.OwnershipUnproven}, time.Time{}, false},
		{"venue no longer in scope", report(signing.PayloadVersion, hlProven), map[string]string{}, time.Time{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ownershipMatchesCache(tc.report, cachedAt, tc.current, tc.latestProof); got != tc.want {
				t.Errorf("ownershipMatchesCache = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLegacyWalletReportNeverServedFromCache(t *testing.T) {
	s := &ReportService{}
	legacy := &signing.SignedReport{PayloadVersion: "1.10", Exchanges: []string{"lighter"}}
	if s.cachedOwnershipCurrent(context.Background(), &GenerateReportRequest{UserUID: testOwner}, legacy, ownershipNow) {
		t.Error("a pre-ownership report holding a wallet venue was served")
	}
	plain := &signing.SignedReport{PayloadVersion: "1.10", Exchanges: []string{"binance"}}
	if !s.cachedOwnershipCurrent(context.Background(), &GenerateReportRequest{UserUID: testOwner}, plain, ownershipNow) {
		t.Error("a report without a wallet venue was refused")
	}
}
