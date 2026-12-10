package reportverify

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/signing"
)

func signedWithVenues(t *testing.T, signer *signing.ReportSigner) *SignedReport {
	t.Helper()
	report, err := signer.Sign(&signing.ReportInput{
		UserUID:     "user_abc1234567890",
		ReportName:  "Synthetic report",
		PeriodStart: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		PeriodEnd:   time.Date(2025, 1, 31, 0, 0, 0, 0, time.UTC),
		TotalReturn: 0.01,
		DataPoints:  30,
		Exchanges:   []string{"kraken", "hyperliquid", "polymarket"},
		ExchangeDetails: []signing.ExchangeInfo{
			{Name: "kraken"},
			{Name: "hyperliquid", Ownership: signing.OwnershipProven},
			{Name: "polymarket"},
		},
	})
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var stored SignedReport
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &stored
}

func TestVerifierReadsOwnershipOf111Report(t *testing.T) {
	signer := signing.MustNewReportSignerGenerate()
	report := signedWithVenues(t, signer)
	v := &Verifier{ExpectedSigningPublicKey: signer.PublicKey()}
	if err := v.Verify(report); err != nil {
		t.Fatalf("verify: %v", err)
	}

	want := []VenueOwnership{
		{Venue: "kraken", Ownership: OwnershipCredentialed},
		{Venue: "hyperliquid", Ownership: OwnershipProven},
		{Venue: "polymarket", Ownership: OwnershipUnproven},
	}
	got := VenuesOwnership(report)
	if len(got) != len(want) {
		t.Fatalf("venues = %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("venue %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if OwnershipVerified(report) {
		t.Fatal("a report with an unproven wallet venue reads as ownership verified")
	}
}

func TestVerifierRejectsTamperedOwnership(t *testing.T) {
	signer := signing.MustNewReportSignerGenerate()
	v := &Verifier{ExpectedSigningPublicKey: signer.PublicKey()}

	report := signedWithVenues(t, signer)
	report.ExchangeDetails[2].Ownership = OwnershipProven
	if err := v.Verify(report); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("tampered venue ownership: err = %v, want ErrSignatureInvalid", err)
	}

	report = signedWithVenues(t, signer)
	report.OwnershipVerified = true
	if err := v.Verify(report); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("tampered ownershipVerified: err = %v, want ErrSignatureInvalid", err)
	}
}

func TestOwnershipOfReportsBefore111(t *testing.T) {
	cases := []struct {
		name      string
		exchanges []string
		details   []signing.ExchangeInfo
		want      bool
	}{
		{"credentialed details", nil, []signing.ExchangeInfo{{Name: "binance"}}, true},
		{"wallet detail", nil, []signing.ExchangeInfo{{Name: "binance"}, {Name: "Hyperliquid", Ownership: OwnershipProven}}, false},
		{"wallet in exchanges list", []string{"okx", "predictfun"}, nil, false},
		{"credentialed exchanges list", []string{"okx"}, nil, true},
	}
	for _, tc := range cases {
		report := &SignedReport{
			PayloadVersion:    "1.10",
			Exchanges:         tc.exchanges,
			ExchangeDetails:   tc.details,
			OwnershipVerified: true,
		}
		if got := OwnershipVerified(report); got != tc.want {
			t.Errorf("%s: OwnershipVerified = %v, want %v", tc.name, got, tc.want)
		}
	}
	if OwnershipVerified(nil) || VenuesOwnership(nil) != nil {
		t.Fatal("a nil report reads as something")
	}
}
