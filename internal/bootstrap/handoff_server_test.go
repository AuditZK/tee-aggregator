package bootstrap

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/attestation"
	"github.com/trackrecord/enclave/pkg/reportverify"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// fakeExporter is a stub MasterKeyExporter for tests.
type fakeExporter struct {
	key []byte
	err error
}

func (f *fakeExporter) ExportMasterKey() ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := make([]byte, len(f.key))
	copy(out, f.key)
	return out, nil
}

// makeAttestationFor builds a synthetic AttestationReport whose
// reportData binds (tlsFP, e2ePEM, signingPK, nonce). Used by tests to
// produce a successor's "attestation" that the server can validate.
func makeAttestationFor(t *testing.T, measurement, tlsFP, e2ePEM, signingPK string, nonce []byte) *attestation.AttestationReport {
	t.Helper()
	rd := computeExpectedReportData(&attestation.AttestationReport{
		TLSBinding:    &attestation.TLSBinding{Fingerprint: tlsFP},
		E2EEncryption: &attestation.E2EInfo{PublicKey: e2ePEM},
		ReportSigning: &attestation.SigningInfo{PublicKey: signingPK},
	}, nonce)
	return &attestation.AttestationReport{
		Platform: attestation.PlatformSevSnp,
		Attestation: &attestation.SevSnpReport{
			Measurement:              measurement,
			ReportData:               rd,
			Verified:                 true,
			VcekVerified:             true,
			ReportDataBoundToRequest: true,
		},
		TLSBinding:    &attestation.TLSBinding{Fingerprint: tlsFP},
		E2EEncryption: &attestation.E2EInfo{PublicKey: e2ePEM},
		ReportSigning: &attestation.SigningInfo{PublicKey: signingPK},
	}
}

// makeECIESPubkeyPEM generates a fresh ECDH P-256 keypair and returns
// (pem_string_for_pubkey, raw_priv_key_bytes_for_decrypting_response).
func makeECIESKeypair(t *testing.T) (string, *ecdh.PrivateKey) {
	t.Helper()
	priv, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ecdh keygen: %v", err)
	}
	pub := priv.PublicKey().Bytes()
	pem := "-----BEGIN PUBLIC KEY-----\n" + base64.StdEncoding.EncodeToString(pub) + "\n-----END PUBLIC KEY-----\n"
	return pem, priv
}

// buildSignedAllowlist generates a fresh signed allowlist using the
// supplied signing key.
func buildSignedAllowlist(t *testing.T, priv ed25519.PrivateKey, measurements []string, issuedAt time.Time) []byte {
	t.Helper()
	entries := make([]AllowlistEntry, 0, len(measurements))
	for _, m := range measurements {
		entries = append(entries, AllowlistEntry{Measurement: m, Label: "test", AddedAt: issuedAt})
	}
	payload := SignedAllowlistPayload{Version: 1, IssuedAt: issuedAt, Entries: entries}
	canonical, err := canonicalPayloadJSON(&payload)
	if err != nil {
		t.Fatalf("canonical: %v", err)
	}
	sig := ed25519.Sign(priv, canonical)
	sa := SignedAllowlist{Payload: payload, Signature: base64.StdEncoding.EncodeToString(sig)}
	raw, err := json.Marshal(sa)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}

// countingExporter records whether the master key was ever read.
type countingExporter struct {
	key   []byte
	calls int
}

func (c *countingExporter) ExportMasterKey() ([]byte, error) {
	c.calls++
	return append([]byte(nil), c.key...), nil
}

// A request whose allowlist, measurement, nonce and report_data binding are
// all valid, and whose JSON claims every attestation flag, is still refused at
// the attestation chain step: flags set by the caller are not evidence, and
// the master key is never read.
func TestHandoffServer_RefusesFlagOnlyAttestation(t *testing.T) {
	_, opPriv, opPubSSH := makeTestKeypair(t)
	restore := SetOperatorPubkeyForTest(opPubSSH)
	defer restore()

	exporter := &countingExporter{key: bytes.Repeat([]byte{0xAA}, 32)}
	successorE2EPEM, _ := makeECIESKeypair(t)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	measurement := "1206abcdef1234567890"

	core, logs := observer.New(zap.DebugLevel)
	server, err := NewHandoffServer(HandoffServerOptions{
		KeyExporter: exporter,
		Logger:      zap.New(core),
		NowFn:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}

	allowlist := buildSignedAllowlist(t, opPriv, []string{measurement}, now.Add(-1*time.Hour))
	nonce := bytes.Repeat([]byte{0x42}, 32)
	att := makeAttestationFor(t, measurement, "TLSFP", successorE2EPEM, "SIGNINGPK", nonce)

	body, _ := json.Marshal(HandoffRequest{
		Attestation:       att,
		SignedAllowlist:   allowlist,
		ChallengeNonceHex: hex.EncodeToString(nonce),
		ClientVersion:     "go-enclave-v2-test",
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/handoff", bytes.NewReader(body))
	server.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	var resp HandoffErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode resp: %v", err)
	}
	if resp.Error != "attestation rejected" {
		t.Errorf("error = %q, want the attestation step to refuse", resp.Error)
	}
	if exporter.calls != 0 {
		t.Errorf("master key read %d times", exporter.calls)
	}
	steps := logs.FilterMessage("handoff rejected").All()
	if len(steps) != 1 || steps[0].ContextMap()["step"] != "verify attestation chain" {
		t.Fatalf("rejection steps = %v, want one at verify attestation chain", steps)
	}
	if got := steps[0].ContextMap()["error"]; got != ErrRawReportVerificationRequired.Error() {
		t.Errorf("rejection error = %v", got)
	}
}

func TestVerifyAttestationChain_IgnoresCallerFlags(t *testing.T) {
	server, _ := NewHandoffServer(HandoffServerOptions{KeyExporter: &fakeExporter{key: bytes.Repeat([]byte{0x01}, 32)}})
	att := makeAttestationFor(t, "1206abcdef1234567890", "FP", "PEM", "SPK", []byte{0x01})
	err := server.verifyAttestationChain(context.Background(), att)
	if !errors.Is(err, ErrRawReportVerificationRequired) {
		t.Fatalf("verifyAttestationChain = %v, want ErrRawReportVerificationRequired", err)
	}
}

// computeExpectedReportData must reproduce what the enclave writes into its
// own report: the SEC-102 layout with 8-byte big-endian length prefixes and
// the nonce field always present, then 32 zero bytes. Checked against an
// independent rendering of the layout and against pkg/reportverify.
func TestComputeExpectedReportData_MatchesEnclaveLayout(t *testing.T) {
	cases := []struct {
		name                string
		tlsFP, e2e, signing string
		nonce               []byte
	}{
		{"with nonce", "AB:CD", "-----BEGIN PUBLIC KEY-----\nX\n-----END PUBLIC KEY-----\n", "SPK", bytes.Repeat([]byte{0x42}, 32)},
		{"empty nonce", "AB:CD", "PEM", "SPK", nil},
		{"empty fields", "", "", "", []byte{0x01}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := sha256.New()
			for _, field := range [][]byte{[]byte(tc.tlsFP), []byte(tc.e2e), []byte(tc.signing), tc.nonce} {
				var l [8]byte
				binary.BigEndian.PutUint64(l[:], uint64(len(field)))
				h.Write(l[:])
				h.Write(field)
			}
			want := hex.EncodeToString(h.Sum(nil)) + strings.Repeat("00", 32)

			got := computeExpectedReportData(&attestation.AttestationReport{
				TLSBinding:    &attestation.TLSBinding{Fingerprint: tc.tlsFP},
				E2EEncryption: &attestation.E2EInfo{PublicKey: tc.e2e},
				ReportSigning: &attestation.SigningInfo{PublicKey: tc.signing},
			}, tc.nonce)
			if got != want {
				t.Fatalf("computeExpectedReportData = %s\nwant                       %s", got, want)
			}
			if rv := reportverify.ExpectedReportData(tc.tlsFP, tc.e2e, tc.signing, tc.nonce) + strings.Repeat("00", 32); got != rv {
				t.Errorf("differs from reportverify: %s vs %s", got, rv)
			}
			if ad := attestation.ReportDataDigest(tc.tlsFP, tc.e2e, tc.signing, tc.nonce) + strings.Repeat("00", 32); got != ad {
				t.Errorf("differs from attestation.ReportDataDigest: %s vs %s", got, ad)
			}
		})
	}
}

func TestHandoffServer_RejectsWrongMethod(t *testing.T) {
	server, _ := NewHandoffServer(HandoffServerOptions{
		KeyExporter: &fakeExporter{key: bytes.Repeat([]byte{0x01}, 32)},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/handoff", nil)
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", rec.Code)
	}
}

func TestHandoffServer_RejectsBogusJSON(t *testing.T) {
	server, _ := NewHandoffServer(HandoffServerOptions{
		KeyExporter: &fakeExporter{key: bytes.Repeat([]byte{0x01}, 32)},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/handoff",
		bytes.NewReader([]byte("not-json")))
	server.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestHandoffServer_RejectsMissingNonce(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	server, _ := NewHandoffServer(HandoffServerOptions{
		KeyExporter: &fakeExporter{key: bytes.Repeat([]byte{0x01}, 32)},
		NowFn:       func() time.Time { return now },
	})
	body, _ := json.Marshal(HandoffRequest{
		Attestation:       &attestation.AttestationReport{},
		SignedAllowlist:   []byte(`{"payload":{"version":1,"issued_at":"2026-04-30T11:00:00Z","entries":[{"measurement":"abcd","label":"x","added_at":"2026-04-30T11:00:00Z"}]},"signature":"AAAA"}`),
		ChallengeNonceHex: "tooshort",
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/handoff", bytes.NewReader(body))
	server.ServeHTTP(rec, req)
	if rec.Code == http.StatusOK {
		t.Errorf("expected non-200, got 200")
	}
}

func TestAcceptNonce_RefusesReplay(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	s := &HandoffServer{
		nonces: make(map[string]time.Time),
		now:    func() time.Time { return now },
	}
	if !s.acceptNonce("aabbccdd") {
		t.Error("first call should accept")
	}
	if s.acceptNonce("aabbccdd") {
		t.Error("second call (replay) should reject")
	}
	// Nonce expires after NonceTTL.
	s.now = func() time.Time { return now.Add(NonceTTL + time.Second) }
	if !s.acceptNonce("aabbccdd") {
		t.Error("after TTL, the nonce slot should be free again")
	}
}
