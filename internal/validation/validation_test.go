package validation

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestValidateUserUID(t *testing.T) {
	tests := []struct {
		name    string
		uid     string
		wantErr bool
	}{
		{"empty", "", true},
		{"clerk id", "user_abc1234567890", false},
		{"uuid", "550e8400-e29b-41d4-a716-446655440000", false},
		{"cuid", "clabcdefghij1234567890", false},
		{"too long", strings.Repeat("a", 101), true},
		{"invalid format", "not-valid", true},
		{"clerk too short", "user_abc", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateUserUID(tt.uid)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateUserUID(%q) error = %v, wantErr %v", tt.uid, err, tt.wantErr)
			}
		})
	}
}

func TestValidateExchange(t *testing.T) {
	tests := []struct {
		name     string
		exchange string
		wantErr  bool
	}{
		{"empty", "", true},
		{"binance", "binance", false},
		{"binance_futures", "binance_futures", false},
		{"binanceusdm", "binanceusdm", false},
		{"bybit", "bybit", false},
		{"kraken", "kraken", false},
		{"kraken_futures", "kraken_futures", false},
		{"deribit", "deribit", false},
		{"mt4", "mt4", false},
		{"mt5", "mt5", false},
		{"mock", "mock", false},
		{"valid unknown", "bitstamp", false},
		{"invalid chars", "bin@nce!", true},
		{"too long", strings.Repeat("x", 51), true},
		{"uppercase rejected", "Binance", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateExchange(tt.exchange)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateExchange(%q) error = %v, wantErr %v", tt.exchange, err, tt.wantErr)
			}
		})
	}
}

func TestValidateLabel(t *testing.T) {
	if err := ValidateLabel(""); err == nil {
		t.Error("empty label should be invalid")
	}
	if err := ValidateLabel("my-account"); err != nil {
		t.Error("normal label should be valid")
	}
	if err := ValidateLabel(strings.Repeat("x", 101)); err == nil {
		t.Error("label > 100 chars should be invalid")
	}
	// SEC-05: the composite-key delimiter and control characters are rejected
	// so connection keys ("exchange/label") stay unambiguous.
	for _, bad := range []string{"acc/ount", "a\\b", "tab\there", "null\x00byte", "del\x7f"} {
		if err := ValidateLabel(bad); err == nil {
			t.Errorf("label %q should be rejected (delimiter/control char)", bad)
		}
	}
	// Common punctuation that is NOT the delimiter stays allowed.
	for _, ok := range []string{"My Account #1", "fund (live)", "a.b_c-d"} {
		if err := ValidateLabel(ok); err != nil {
			t.Errorf("label %q should be valid: %v", ok, err)
		}
	}
}

func TestValidateAPIKey(t *testing.T) {
	if err := ValidateAPIKey("normal-key"); err != nil {
		t.Error("normal key should be valid")
	}
	if err := ValidateAPIKey(strings.Repeat("x", 900)); err != nil {
		t.Errorf("a JWT-sized key should be valid: %v", err)
	}
	if err := ValidateAPIKey(strings.Repeat("x", 4097)); err == nil {
		t.Error("key > 4096 chars should be invalid")
	}
}

// syntheticJWT builds a token shaped like an OAuth access token, with
// synthetic claims, about n characters long.
func syntheticJWT(n int) string {
	enc := base64.RawURLEncoding
	header := enc.EncodeToString([]byte(`{"alg":"ES256","typ":"JWT","x5t":"synthetic-thumbprint"}`))
	signature := enc.EncodeToString(bytes.Repeat([]byte{0x5a}, 64))
	pad := n - len(header) - len(signature) - 2
	claims := fmt.Sprintf(`{"sub":"synthetic-subject","exp":1900000000,"pad":%q}`, strings.Repeat("s", pad))
	payload := enc.EncodeToString([]byte(claims))[:pad]
	return header + "." + payload + "." + signature
}

// The OAuth connect path carries the access token as api_key and the refresh
// token as api_secret; a 500-character cap refused every Saxo connect.
func TestValidateCreateConnectionAcceptsAnOAuthJWT(t *testing.T) {
	token := syntheticJWT(1500)
	if len(token) < 1400 {
		t.Fatalf("synthetic token is %d chars, want about 1500", len(token))
	}
	err := ValidateCreateConnection(&CreateConnectionRequest{
		UserUID:   "user_abc1234567890",
		Exchange:  "saxo",
		Label:     "Saxo Account",
		APIKey:    token,
		APISecret: syntheticJWT(1200),
	})
	if err != nil {
		t.Fatalf("a %d-char JWT was refused: %v", len(token), err)
	}
}

func TestValidateAPISecret(t *testing.T) {
	if err := ValidateAPISecret(""); err != nil {
		t.Error("empty secret should be valid")
	}
	if err := ValidateAPISecret("normal-secret"); err != nil {
		t.Error("normal secret should be valid")
	}
	if err := ValidateAPISecret(strings.Repeat("x", 4097)); err == nil {
		t.Error("secret > 4096 chars should be invalid")
	}
}

func TestValidatePassphrase(t *testing.T) {
	if err := ValidatePassphrase(""); err != nil {
		t.Error("empty passphrase should be valid")
	}
	if err := ValidatePassphrase("normal-passphrase"); err != nil {
		t.Error("normal passphrase should be valid")
	}
	if err := ValidatePassphrase(strings.Repeat("x", 501)); err == nil {
		t.Error("passphrase > 500 chars should be invalid")
	}
}

func TestValidateSyncIntervalMinutes(t *testing.T) {
	tests := []struct {
		name    string
		minutes int
		wantErr bool
	}{
		{"not provided", 0, false},
		{"valid low", 5, false},
		{"valid common", 60, false},
		{"valid high", 10080, false},
		{"too low", 4, true},
		{"too high", 10081, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateSyncIntervalMinutes(tt.minutes)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateSyncIntervalMinutes(%d) error = %v, wantErr %v", tt.minutes, err, tt.wantErr)
			}
		})
	}
}

func TestValidateCreateConnection(t *testing.T) {
	tests := []struct {
		name    string
		req     *CreateConnectionRequest
		wantErr bool
	}{
		{
			"valid CEX",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label:  "main",
				APIKey: "key123", APISecret: "secret456", SyncIntervalMinutes: 60,
			},
			false,
		},
		{
			"valid DEX",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "hyperliquid",
				Label:  "wallet-1",
				APIKey: "0xWalletAddress",
			},
			false,
		},
		{
			"valid mock",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "mock",
				Label:  "stress",
				APIKey: "test",
			},
			false,
		},
		{
			"missing label",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				APIKey: "key123", APISecret: "secret456",
			},
			true,
		},
		{
			"missing api_secret allowed (TS parity)",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label:  "main",
				APIKey: "key123",
			},
			false,
		},
		{
			"missing api_key",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label: "main",
			},
			true,
		},
		{
			"api_secret too long",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label:     "main",
				APIKey:    "key",
				APISecret: strings.Repeat("x", 4097),
			},
			true,
		},
		{
			"passphrase too long",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label:      "main",
				APIKey:     "key",
				APISecret:  "secret",
				Passphrase: strings.Repeat("x", 501),
			},
			true,
		},
		{
			"invalid user",
			&CreateConnectionRequest{
				UserUID: "bad", Exchange: "binance",
				Label:  "main",
				APIKey: "key", APISecret: "secret",
			},
			true,
		},
		{
			"invalid sync interval",
			&CreateConnectionRequest{
				UserUID: "user_abc1234567890", Exchange: "binance",
				Label:  "main",
				APIKey: "key", APISecret: "secret", SyncIntervalMinutes: 1,
			},
			true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateCreateConnection(tt.req)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateCreateConnection() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateReportRequest(t *testing.T) {
	tests := []struct {
		name    string
		req     *ReportRequest
		wantErr bool
	}{
		{
			"valid",
			&ReportRequest{
				UserUID: "user_abc1234567890", StartDate: "2025-01-01", EndDate: "2025-12-31",
			},
			false,
		},
		{
			"index with dividends reinvested",
			&ReportRequest{UserUID: "user_abc1234567890", Benchmark: "SPY-TR"},
			false,
		},
		{
			"benchmark that would leave its path segment",
			&ReportRequest{UserUID: "user_abc1234567890", Benchmark: "SPY/../fx"},
			true,
		},
		{
			"missing start (optional)",
			&ReportRequest{
				UserUID: "user_abc1234567890", EndDate: "2025-12-31",
			},
			false,
		},
		{
			"missing end (optional)",
			&ReportRequest{
				UserUID: "user_abc1234567890", StartDate: "2025-01-01",
			},
			false,
		},
		{
			"both missing (optional)",
			&ReportRequest{
				UserUID: "user_abc1234567890",
			},
			false,
		},
		{
			"end before start",
			&ReportRequest{
				UserUID: "user_abc1234567890", StartDate: "2025-12-31", EndDate: "2025-01-01",
			},
			true,
		},
		{
			"currency code",
			&ReportRequest{UserUID: "user_abc1234567890", BaseCurrency: "EUR"},
			false,
		},
		{
			"currency not an ISO code",
			&ReportRequest{UserUID: "user_abc1234567890", BaseCurrency: "eur'; --"},
			true,
		},
		{
			"range too large",
			&ReportRequest{
				UserUID: "user_abc1234567890", StartDate: "2020-01-01", EndDate: "2026-01-01",
			},
			true,
		},
		{
			"invalid date format",
			&ReportRequest{
				UserUID: "user_abc1234567890", StartDate: "01-01-2025", EndDate: "12-31-2025",
			},
			true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateReportRequest(tt.req)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateReportRequest() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateTimestampRange(t *testing.T) {
	tests := []struct {
		name      string
		startYear int
		endYear   int
		wantErr   bool
	}{
		{"1 year", 2025, 2026, false},
		{"5 years exact", 2020, 2025, false},
		{"6 years", 2019, 2025, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Date(tt.startYear, 1, 1, 0, 0, 0, 0, time.UTC)
			end := time.Date(tt.endYear, 1, 1, 0, 0, 0, 0, time.UTC)
			err := ValidateTimestampRange(start, end)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateTimestampRange() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateOptionalTimestampMillis(t *testing.T) {
	now := time.Now().UnixMilli()
	tests := []struct {
		name    string
		ts      int64
		field   string
		wantErr bool
	}{
		{name: "optional zero", ts: 0, field: "start_date", wantErr: false},
		{name: "valid now", ts: now, field: "start_date", wantErr: false},
		{name: "negative invalid", ts: -1, field: "start_date", wantErr: true},
		{name: "too future invalid", ts: now + (25 * 60 * 60 * 1000), field: "end_date", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateOptionalTimestampMillis(tt.ts, tt.field)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateOptionalTimestampMillis(%d, %q) error = %v, wantErr %v", tt.ts, tt.field, err, tt.wantErr)
			}
		})
	}
}

func TestParseHistoryStart(t *testing.T) {
	now := time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name, from string
		wantErr    bool
	}{
		{"three years back", "2022-10-11", false},
		{"missing", "", true},
		{"bad format", "11/10/2022", true},
		{"future", "2026-12-01", true},
		{"over ten years", "2016-10-10", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := ParseHistoryStart(tt.from, now); (err != nil) != tt.wantErr {
				t.Fatalf("ParseHistoryStart(%q) err = %v, wantErr %v", tt.from, err, tt.wantErr)
			}
		})
	}
}

func TestParseRebuildFrom(t *testing.T) {
	now := time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name, in string
		want     time.Time
		wantErr  bool
	}{
		{"absent", "", time.Time{}, false},
		{"past month", "2025-03", time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC), false},
		{"current month", "2026-10", time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), false},
		{"ten years to the month", "2016-10", time.Date(2016, 10, 1, 0, 0, 0, 0, time.UTC), false},
		{"next month", "2026-11", time.Time{}, true},
		{"over ten years", "2016-09", time.Time{}, true},
		{"day given", "2025-03-01", time.Time{}, true},
		{"single digit month", "2025-3", time.Time{}, true},
		{"month out of range", "2025-13", time.Time{}, true},
		{"reversed", "03-2025", time.Time{}, true},
		{"padded", " 2025-03", time.Time{}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseRebuildFrom(tt.in, now)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ParseRebuildFrom(%q) err = %v, wantErr %v", tt.in, err, tt.wantErr)
			}
			if !got.Equal(tt.want) || got.Location() != time.UTC {
				t.Fatalf("ParseRebuildFrom(%q) = %v, want %v UTC", tt.in, got, tt.want)
			}
		})
	}
}

// The current month is read in UTC: just after midnight on the first, east of
// UTC, the UTC month has not turned yet.
func TestParseRebuildFromReadsTheMonthInUTC(t *testing.T) {
	east := time.FixedZone("UTC+3", 3*3600)
	now := time.Date(2026, 11, 1, 1, 0, 0, 0, east)
	if _, err := ParseRebuildFrom("2026-11", now); err == nil {
		t.Fatal("next UTC month accepted")
	}
	if _, err := ParseRebuildFrom("2026-10", now); err != nil {
		t.Fatalf("current UTC month refused: %v", err)
	}
}

func TestParseClosedDay(t *testing.T) {
	now := time.Date(2026, 3, 10, 0, 30, 0, 0, time.UTC)
	for in, ok := range map[string]bool{
		"2026-03-09":            true,
		"2016-03-10":            true,
		"2026-03-10":            false,
		"2026-03-11":            false,
		"2016-03-09":            false,
		"":                      false,
		"2026-03-09T12:00:00Z":  false,
		"2026-03-01/2026-03-09": false,
		"2026-03":               false,
	} {
		day, err := ParseClosedDay(in, now)
		if (err == nil) != ok {
			t.Errorf("ParseClosedDay(%q) err = %v, want ok %v", in, err, ok)
		}
		if ok && day.Format("2006-01-02") != in {
			t.Errorf("ParseClosedDay(%q) = %s", in, day)
		}
	}
}

func TestValidateOwnershipChallenge(t *testing.T) {
	valid := OwnershipChallengeRequest{
		UserUID: "user_abc1234567890", Exchange: "hyperliquid", Label: "main",
		Address: "0x" + strings.Repeat("ab", 20),
	}
	if err := ValidateOwnershipChallenge(&valid); err != nil {
		t.Fatalf("valid request refused: %v", err)
	}
	for name, mutate := range map[string]func(*OwnershipChallengeRequest){
		"missing user":       func(r *OwnershipChallengeRequest) { r.UserUID = "" },
		"exchange casing":    func(r *OwnershipChallengeRequest) { r.Exchange = "Hyper Liquid" },
		"empty label":        func(r *OwnershipChallengeRequest) { r.Label = " " },
		"label with slash":   func(r *OwnershipChallengeRequest) { r.Label = "main/other" },
		"address no prefix":  func(r *OwnershipChallengeRequest) { r.Address = strings.Repeat("ab", 20) },
		"address short":      func(r *OwnershipChallengeRequest) { r.Address = "0x" + strings.Repeat("ab", 19) },
		"address not hex":    func(r *OwnershipChallengeRequest) { r.Address = "0x" + strings.Repeat("zz", 20) },
		"address with space": func(r *OwnershipChallengeRequest) { r.Address = " 0x" + strings.Repeat("ab", 20) },
	} {
		req := valid
		mutate(&req)
		if err := ValidateOwnershipChallenge(&req); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestValidateOwnershipProof(t *testing.T) {
	valid := OwnershipProofRequest{
		UserUID: "user_abc1234567890", Exchange: "lighter", Label: "main",
		Message:   "app.example.com wants you to prove control of\n0x" + strings.Repeat("ab", 20),
		Signature: "0x" + strings.Repeat("cd", 65),
	}
	if err := ValidateOwnershipProof(&valid); err != nil {
		t.Fatalf("valid request refused: %v", err)
	}
	noPrefix := valid
	noPrefix.Signature = strings.Repeat("cd", 65)
	if err := ValidateOwnershipProof(&noPrefix); err != nil {
		t.Errorf("unprefixed signature refused: %v", err)
	}
	for name, mutate := range map[string]func(*OwnershipProofRequest){
		"missing user":      func(r *OwnershipProofRequest) { r.UserUID = "" },
		"missing message":   func(r *OwnershipProofRequest) { r.Message = "" },
		"oversized message": func(r *OwnershipProofRequest) { r.Message = strings.Repeat("a", 1025) },
		"control character": func(r *OwnershipProofRequest) { r.Message = "line\x00break" },
		"carriage return":   func(r *OwnershipProofRequest) { r.Message = "line\r\nbreak" },
		"non ascii":         func(r *OwnershipProofRequest) { r.Message = "café" },
		"short signature":   func(r *OwnershipProofRequest) { r.Signature = "0x" + strings.Repeat("cd", 64) },
		"long signature":    func(r *OwnershipProofRequest) { r.Signature = "0x" + strings.Repeat("cd", 66) },
		"signature not hex": func(r *OwnershipProofRequest) { r.Signature = "0x" + strings.Repeat("gg", 65) },
		"missing label":     func(r *OwnershipProofRequest) { r.Label = "" },
	} {
		req := valid
		mutate(&req)
		if err := ValidateOwnershipProof(&req); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
