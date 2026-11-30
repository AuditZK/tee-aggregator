package reportverify

import (
	"strings"
	"testing"
)

// A report_data read off a production attestation, with the keys it binds.
// SEV-SNP's report_data field is 64 bytes: the enclave writes the 32-byte
// digest and leaves the rest zero, so the attested value is twice the length
// of the digest the verifier computes. Comparing the two whole rejected every
// real report in strict mode.
const (
	prodTLSFingerprint = "A7:26:0A:90:C6:D5:C6:5F:8C:9C:77:0E:6A:11:69:80:C3:C4:0F:E8:AB:2E:EB:14:3C:EA:0B:B4:BC:F4:F4:B9"
	prodE2EPublicKey   = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEn5xSE61IA86i4zFG+77aoTUx1wqp\nx64G2Jvxh+bQz9d8yA+QcM3497cbw02QuGMQAe2HCkrpFH9D1eoakVZnXw==\n-----END PUBLIC KEY-----\n"
	prodSigningKey     = "MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEzpck4RG8lN+LNS5K3MJZKz5ylXNcSeUS+8FivGlygc7vxTTspAwFs48Go3ZoVtymbCU2c6jlMTgS2V1cF4Wn+g=="
	prodReportData     = "E18787B22BB3384B2A2C4F94B7A245136608CC717D75022718C3A0BC8C55DB560000000000000000000000000000000000000000000000000000000000000000"
)

func TestReportDataMatchesAsTheEnclaveWritesIt(t *testing.T) {
	want := expectedReportData(prodTLSFingerprint, prodE2EPublicKey, prodSigningKey, nil)
	if !reportDataMatches(prodReportData, want) {
		t.Fatal("a production report_data does not match the digest of the keys it binds")
	}
	if !reportDataMatches(prodReportData[:64], want) {
		t.Error("the bare digest no longer matches")
	}
	tampered := prodReportData[:127] + "1"
	if reportDataMatches(tampered, want) {
		t.Error("a non-zero byte after the digest was accepted")
	}
	other := expectedReportData(prodTLSFingerprint, prodE2EPublicKey, prodSigningKey+"x", nil)
	if reportDataMatches(prodReportData, other) {
		t.Error("a report_data was accepted for another signing key")
	}
	if reportDataMatches(strings.Repeat("0", 96), want) {
		t.Error("a value of another length was accepted")
	}
}
