package signing

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func signWithVenues(t *testing.T, signer *ReportSigner, exchanges []string, details []ExchangeInfo) *SignedReport {
	t.Helper()
	report, err := signer.Sign(&ReportInput{
		UserUID:         "user_abc1234567890",
		ReportName:      "Synthetic report",
		PeriodStart:     time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		PeriodEnd:       time.Date(2025, 1, 31, 0, 0, 0, 0, time.UTC),
		TotalReturn:     0.01,
		DataPoints:      30,
		Exchanges:       exchanges,
		ExchangeDetails: details,
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return report
}

func roundTrip(t *testing.T, report *SignedReport) *SignedReport {
	t.Helper()
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out SignedReport
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &out
}

func mustVerify(t *testing.T, report *SignedReport, want bool) {
	t.Helper()
	ok, err := VerifyReport(report)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if ok != want {
		t.Fatalf("VerifyReport = %v, want %v", ok, want)
	}
	ok, err = VerifyPercentReport(report)
	if err != nil {
		t.Fatalf("verify percent: %v", err)
	}
	if ok != want {
		t.Fatalf("VerifyPercentReport = %v, want %v", ok, want)
	}
}

func TestIsWalletVenue(t *testing.T) {
	for _, name := range []string{"hyperliquid", "lighter", "polymarket", "predictfun", " Hyperliquid ", "POLYMARKET"} {
		if !IsWalletVenue(name) {
			t.Errorf("IsWalletVenue(%q) = false", name)
		}
	}
	for _, name := range []string{"binance", "ibkr", "", "hyper liquid"} {
		if IsWalletVenue(name) {
			t.Errorf("IsWalletVenue(%q) = true", name)
		}
	}
}

func TestNormalizeOwnership(t *testing.T) {
	cases := []struct{ venue, in, want string }{
		{"binance", "", OwnershipCredentialed},
		{"binance", OwnershipCredentialed, OwnershipCredentialed},
		{"hyperliquid", "", OwnershipUnproven},
		{"hyperliquid", OwnershipProven, OwnershipProven},
		{"Lighter", OwnershipCredentialed, OwnershipUnproven},
		{"predictfun", OwnershipUnproven, OwnershipUnproven},
	}
	for _, tc := range cases {
		if got := NormalizeOwnership(tc.venue, tc.in); got != tc.want {
			t.Errorf("NormalizeOwnership(%q, %q) = %q, want %q", tc.venue, tc.in, got, tc.want)
		}
	}
}

func TestReportSignedAt111CarriesOwnership(t *testing.T) {
	input := []ExchangeInfo{
		{Name: "binance", KYCLevel: "basic"},
		{Name: "hyperliquid", Ownership: OwnershipProven},
		{Name: "polymarket"},
	}
	report := signWithVenues(t, MustNewReportSignerGenerate(), []string{"binance", "hyperliquid", "polymarket"}, input)

	if report.PayloadVersion != "1.11" {
		t.Fatalf("payload version %q, want 1.11", report.PayloadVersion)
	}
	if input[2].Ownership != "" {
		t.Fatal("Sign rewrote the caller's exchange details")
	}
	want := []string{OwnershipCredentialed, OwnershipProven, OwnershipUnproven}
	for i, ex := range report.ExchangeDetails {
		if ex.Ownership != want[i] {
			t.Fatalf("%s ownership = %q, want %q", ex.Name, ex.Ownership, want[i])
		}
	}
	if report.OwnershipVerified || report.OwnershipEstablished() {
		t.Fatal("a report with an unproven wallet venue reads as ownership verified")
	}

	payload, err := CanonicalPayload(report)
	if err != nil {
		t.Fatalf("canonical payload: %v", err)
	}
	var decoded struct {
		OwnershipVerified *bool            `json:"ownershipVerified"`
		ExchangeDetails   []map[string]any `json:"exchangeDetails"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	if decoded.OwnershipVerified == nil || *decoded.OwnershipVerified {
		t.Fatalf("payload ownershipVerified = %v, want an explicit false", decoded.OwnershipVerified)
	}
	for i, ex := range decoded.ExchangeDetails {
		if ex["ownership"] != want[i] {
			t.Fatalf("payload exchangeDetails[%d].ownership = %v, want %s", i, ex["ownership"], want[i])
		}
	}

	stored := roundTrip(t, report)
	mustVerify(t, stored, true)
	if stored.OwnershipEstablished() {
		t.Fatal("a stored report lost its unproven venue")
	}
}

func TestReportWithEveryVenueProvenIsOwnershipVerified(t *testing.T) {
	report := signWithVenues(t, MustNewReportSignerGenerate(), []string{"ibkr", "lighter"}, []ExchangeInfo{
		{Name: "ibkr"},
		{Name: "lighter", Ownership: OwnershipProven},
	})
	if !report.OwnershipVerified || !report.OwnershipEstablished() {
		t.Fatal("a report whose wallet venue is proven reads as unverified")
	}
	stored := roundTrip(t, report)
	mustVerify(t, stored, true)
	if !stored.OwnershipEstablished() {
		t.Fatal("a stored report lost its verdict")
	}
}

func TestWalletVenueNamedOnlyInExchangesIsUnproven(t *testing.T) {
	report := signWithVenues(t, MustNewReportSignerGenerate(), []string{"binance", "predictfun"}, []ExchangeInfo{
		{Name: "binance"},
	})
	if report.OwnershipVerified {
		t.Fatal("a wallet venue missing from the exchange details was signed as verified")
	}
	venues := report.VenueOwnership()
	if len(venues) != 2 || venues[1].Venue != "predictfun" || venues[1].Ownership != OwnershipUnproven {
		t.Fatalf("venues = %+v", venues)
	}
	mustVerify(t, report, true)
}

func TestTamperedOwnershipBreaksVerification(t *testing.T) {
	signer := MustNewReportSignerGenerate()
	sign := func() *SignedReport {
		return signWithVenues(t, signer, []string{"binance", "hyperliquid"}, []ExchangeInfo{
			{Name: "binance"},
			{Name: "hyperliquid"},
		})
	}

	report := sign()
	report.ExchangeDetails[1].Ownership = OwnershipProven
	report.OwnershipVerified = true
	mustVerify(t, report, false)

	report = sign()
	report.OwnershipVerified = true
	mustVerify(t, report, false)

	report = sign()
	report.ExchangeDetails[0].Ownership = OwnershipUnproven
	mustVerify(t, report, false)
}

// A 1.10 report as it sits in storage: no ownership under its signature.
func legacy110Report(t *testing.T, exchanges ...string) *SignedReport {
	t.Helper()
	signer := MustNewReportSignerGenerate()
	details := make([]ExchangeInfo, 0, len(exchanges))
	for _, ex := range exchanges {
		details = append(details, ExchangeInfo{Name: ex, KYCLevel: "basic"})
	}
	report := &SignedReport{
		ReportID:           "00000000-0000-4000-8000-000000000110",
		UserUID:            "user_legacy_110",
		ReportName:         "Legacy 1.10 report",
		GeneratedAt:        "2025-02-01T00:00:00.000Z",
		PeriodStart:        "2025-01-01T00:00:00.000Z",
		PeriodEnd:          "2025-01-31T00:00:00.000Z",
		AnnualizationDays:  AnnualizationDays,
		TotalReturn:        0.02,
		DataPoints:         30,
		BaseCurrency:       "USD",
		Exchanges:          exchanges,
		ExchangeDetails:    details,
		PublicKey:          signer.PublicKey(),
		SignatureAlgorithm: SignatureAlgorithm,
		EnclaveVersion:     EnclaveVersion,
		PayloadVersion:     "1.10",
	}
	payload, err := CanonicalPayload(report)
	if err != nil {
		t.Fatalf("canonical payload: %v", err)
	}
	if strings.Contains(string(payload), "ownership") {
		t.Fatalf("a 1.10 payload carries ownership: %s", payload)
	}
	if report.ReportHash, report.Signature, err = signer.signPayload(payload); err != nil {
		t.Fatalf("sign: %v", err)
	}
	percent, err := PercentPayload(report)
	if err != nil {
		t.Fatalf("percent payload: %v", err)
	}
	if report.PercentReportHash, report.PercentSignature, err = signer.signPayload(percent); err != nil {
		t.Fatalf("sign percent: %v", err)
	}
	return roundTrip(t, report)
}

func TestLegacy110ReportWithWalletVenueIsNotOwnershipVerified(t *testing.T) {
	report := legacy110Report(t, "binance", "hyperliquid")
	mustVerify(t, report, true)
	if report.OwnershipEstablished() {
		t.Fatal("a 1.10 report holding a wallet venue reads as ownership verified")
	}

	// Unsigned claims on a 1.10 report neither break its hash nor count.
	report.ExchangeDetails[1].Ownership = OwnershipProven
	report.OwnershipVerified = true
	mustVerify(t, report, true)
	if report.OwnershipEstablished() {
		t.Fatal("unsigned ownership claims made a 1.10 report verified")
	}
	if got := report.VenueOwnership()[1].Ownership; got != OwnershipUnproven {
		t.Fatalf("1.10 hyperliquid ownership = %q, want unproven", got)
	}
}

func TestLegacy110ReportWithCredentialedVenuesIsOwnershipVerified(t *testing.T) {
	report := legacy110Report(t, "binance")
	mustVerify(t, report, true)
	if !report.OwnershipEstablished() {
		t.Fatal("a 1.10 report holding only credentialed venues reads as unverified")
	}
}

func TestLegacy110ReportWithoutDetailsReadsTheExchangesList(t *testing.T) {
	report := legacy110Report(t)
	report.Exchanges = []string{"lighter"}
	if report.OwnershipEstablished() {
		t.Fatal("a wallet venue in the exchanges list was not seen")
	}
}

func TestLegacy16FixtureIsOwnershipVerified(t *testing.T) {
	var report SignedReport
	if err := json.Unmarshal([]byte(legacyReport16JSON), &report); err != nil {
		t.Fatalf("unmarshal legacy fixture: %v", err)
	}
	mustVerifyHashOnly(t, &report)
	if !report.OwnershipEstablished() {
		t.Fatal("a 1.6 report holding binance and ibkr reads as unverified")
	}
}

func mustVerifyHashOnly(t *testing.T, report *SignedReport) {
	t.Helper()
	ok, err := VerifyReport(report)
	if err != nil || !ok {
		t.Fatalf("verify: ok=%v err=%v", ok, err)
	}
}
