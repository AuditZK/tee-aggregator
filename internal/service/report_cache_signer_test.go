package service

import (
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/signing"
)

func signedFor(t *testing.T, signer *signing.ReportSigner, userUID string) *signing.SignedReport {
	t.Helper()
	report, err := signer.Sign(&signing.ReportInput{
		UserUID:      userUID,
		ReportName:   "r",
		PeriodStart:  time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC),
		PeriodEnd:    time.Date(2031, 1, 3, 0, 0, 0, 0, time.UTC),
		DataPoints:   2,
		BaseCurrency: "USD",
		DailyReturns: []signing.DailyReturn{
			{Date: "2031-01-01", NetReturn: 0.01, NAV: 100, VerifiabilityClass: signing.VerifiabilityClassLive},
			{Date: "2031-01-02", NetReturn: 0.02, NAV: 101, VerifiabilityClass: signing.VerifiabilityClassLive},
		},
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return report
}

// The signing key is regenerated at every boot, and the cached row comes back
// from a database the host controls: only a report the running signer made,
// for the user who asks, and intact, is served from the cache.
func TestServesCachedReport(t *testing.T) {
	running, err := signing.NewReportSignerGenerate()
	if err != nil {
		t.Fatal(err)
	}
	previousBoot, err := signing.NewReportSignerGenerate()
	if err != nil {
		t.Fatal(err)
	}
	s := &ReportService{signer: running}

	if !s.servesCachedReport(signedFor(t, running, "u1"), "u1") {
		t.Fatal("a report the running signer made was not served")
	}
	if s.servesCachedReport(signedFor(t, previousBoot, "u1"), "u1") {
		t.Error("a report signed before the last restart was served")
	}
	if s.servesCachedReport(signedFor(t, running, "u2"), "u1") {
		t.Error("another user's report was served")
	}
	tampered := signedFor(t, running, "u1")
	tampered.DailyReturns[1].NetReturn = 0.5
	if s.servesCachedReport(tampered, "u1") {
		t.Error("a report edited after signing was served")
	}
	if (&ReportService{}).servesCachedReport(signedFor(t, running, "u1"), "u1") {
		t.Error("a report was served without a signer to check it against")
	}
}
