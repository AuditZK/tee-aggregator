package bootstrap

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/trackrecord/enclave/internal/attestation"
	"github.com/trackrecord/enclave/internal/encryption"
	"go.uber.org/zap"
)

// MasterKeyExporter is what the handoff server needs from the
// KeyManagementService to fulfil a handoff request. The interface lets
// us mock it in tests.
type MasterKeyExporter interface {
	ExportMasterKey() ([]byte, error)
}

// HandoffServerOptions configures NewHandoffServer.
type HandoffServerOptions struct {
	// KeyExporter is the source of the master key (typically the
	// running KeyManagementService).
	KeyExporter MasterKeyExporter

	// Logger receives lifecycle events. Optional.
	Logger *zap.Logger

	// NowFn is the time source. Defaults to time.Now. Tests inject a
	// frozen clock here.
	NowFn func() time.Time
}

// HandoffServer answers requests from a successor enclave (vN+1) that
// wants to pick up the master key from this running enclave (vN). Every
// request is gated on:
//
//  1. The successor's SignedAllowlist is signed by OperatorPubkey.
//  2. The successor's measurement is on that allowlist.
//  3. The successor's SEV-SNP attestation chain validates (real silicon,
//     real measurement, no mock).
//  4. The successor's report_data binds the attestation to the ECIES
//     public key it asks the master key to be encrypted to. This is what
//     stops an MITM (or the host) from harvesting the master key —
//     without the matching private key, the response is gibberish.
//  5. The challenge_nonce is fresh and not seen recently (anti-replay).
//
// On success the server encrypts the master key to the successor's
// ECIES pubkey and returns it. The handler never logs the master key
// nor writes it to disk.
type HandoffServer struct {
	keyExporter MasterKeyExporter
	logger      *zap.Logger
	now         func() time.Time

	noncesMu sync.Mutex
	nonces   map[string]time.Time // hex(nonce) -> seen_at
}

// NonceTTL bounds how long a server remembers nonces it has answered.
// Long enough to defeat trivial replay, short enough to not bloat
// memory if the server stays up for weeks.
const NonceTTL = 5 * time.Minute

// MaxRequestBytes caps the size of a /handoff request body. The
// expected payload (attestation JSON + nonce + signed allowlist) is
// well under 64 KiB; cap at 256 KiB for safety.
const MaxRequestBytes = 256 << 10

// NewHandoffServer constructs a server. The caller is responsible for
// mounting the resulting HTTP handler at the right path AND gating it
// behind localhost-only / mTLS in production — the handler itself does
// the cryptographic checks but doesn't enforce transport-layer scoping.
func NewHandoffServer(opts HandoffServerOptions) (*HandoffServer, error) {
	if opts.KeyExporter == nil {
		return nil, fmt.Errorf("KeyExporter is required")
	}
	now := opts.NowFn
	if now == nil {
		now = time.Now
	}

	return &HandoffServer{
		keyExporter: opts.KeyExporter,
		logger:      opts.Logger,
		now:         now,
		nonces:      make(map[string]time.Time),
	}, nil
}

// HandoffRequest is the JSON body the successor enclave POSTs.
type HandoffRequest struct {
	// Attestation is the full attestation report from the successor
	// (the same JSON shape as /api/v1/attestation returns), so this
	// server can verify the chain via reportverify.
	Attestation *attestation.AttestationReport `json:"attestation"`

	// SignedAllowlist is the operator-signed list of trusted
	// measurements. This server verifies it with OperatorPubkey before
	// trusting any measurement claim.
	SignedAllowlist json.RawMessage `json:"signed_allowlist"`

	// ChallengeNonceHex must be embedded inside the attestation's
	// reportData via the standard tlsFp || e2ePk || signingPk || nonce
	// chain (see attestation.buildReportData). 32 bytes hex.
	ChallengeNonceHex string `json:"challenge_nonce_hex"`

	// ClientVersion is informational ("go-enclave-1.2.0"); logged but
	// not used for any security check.
	ClientVersion string `json:"client_version,omitempty"`
}

// HandoffResponse is what the predecessor returns on success.
type HandoffResponse struct {
	// EphemeralPubkey is the ephemeral P-256 pubkey the predecessor
	// generated to encrypt MasterKeyCiphertext. Raw bytes, base64.
	EphemeralPubkeyBase64 string `json:"ephemeral_pubkey_b64"`

	// IV is the 12-byte AES-GCM nonce, base64.
	IVBase64 string `json:"iv_b64"`

	// MasterKeyCiphertext is the AES-GCM-sealed master key (32 bytes
	// plaintext + 16 bytes auth tag = 48 bytes), base64.
	MasterKeyCiphertextBase64 string `json:"master_key_ciphertext_b64"`

	// Algorithm identifies the ECIES construction so the client knows
	// how to decrypt. Currently the only valid value.
	Algorithm string `json:"algorithm"` // "ECIES-P256-HKDF-SHA256-AES256GCM"

	// ServedAt is the predecessor's wall-clock at response time. Helps
	// the operator audit handoff timing in logs; not used cryptographically.
	ServedAt time.Time `json:"served_at"`
}

// HandoffErrorResponse is the deliberately-vague body returned on
// rejection. The detailed reason is logged server-side keyed by
// RequestID, never returned to the caller, so an attacker probing for
// vulnerabilities can't learn which check failed.
type HandoffErrorResponse struct {
	Error     string `json:"error"`
	RequestID string `json:"request_id"`
}

// ServeHTTP handles POST /api/v1/admin/handoff.
func (s *HandoffServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, HandoffErrorResponse{Error: "POST only"})
		return
	}

	requestID := makeRequestID()
	logger := s.logger
	if logger != nil {
		logger = logger.With(zap.String("request_id", requestID))
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequestBytes))
	if err != nil {
		s.logRejection(logger, "read body", err)
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}

	var req HandoffRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.logRejection(logger, "decode body", err)
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}

	// 1. Verify the SignedAllowlist signature with OperatorPubkey.
	allowlist, err := VerifyAllowlist(req.SignedAllowlist, s.now())
	if err != nil {
		s.logRejection(logger, "verify allowlist", err)
		writeJSON(w, http.StatusForbidden, HandoffErrorResponse{Error: "allowlist rejected", RequestID: requestID})
		return
	}

	// 2. Successor's measurement must be on the allowlist.
	if req.Attestation == nil || req.Attestation.Attestation == nil {
		s.logRejection(logger, "attestation missing", nil)
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}
	measurement := strings.ToLower(strings.TrimSpace(req.Attestation.Attestation.Measurement))
	if !IsAllowed(allowlist, measurement) {
		s.logRejection(logger, "measurement not allowed", fmt.Errorf("measurement=%s", measurement))
		writeJSON(w, http.StatusForbidden, HandoffErrorResponse{Error: "measurement rejected", RequestID: requestID})
		return
	}

	// 3. Validate challenge_nonce shape (32 bytes hex == 64 chars).
	if len(req.ChallengeNonceHex) != 64 {
		s.logRejection(logger, "challenge_nonce wrong length", fmt.Errorf("len=%d", len(req.ChallengeNonceHex)))
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}
	nonceBytes, err := hex.DecodeString(req.ChallengeNonceHex)
	if err != nil || len(nonceBytes) != 32 {
		s.logRejection(logger, "challenge_nonce not hex", err)
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}

	// 4. Anti-replay: refuse if we've already served this nonce recently.
	if !s.acceptNonce(req.ChallengeNonceHex) {
		s.logRejection(logger, "nonce replay", nil)
		writeJSON(w, http.StatusForbidden, HandoffErrorResponse{Error: "replay rejected", RequestID: requestID})
		return
	}

	// 5. Verify report_data binds the nonce + ECIES pubkey + signing pk
	//    + TLS fingerprint, with the construction the production attestation
	//    flow uses. The binding counts only once the report carrying it has
	//    been verified against the silicon signature (step 6).
	expectedReportData := computeExpectedReportData(req.Attestation, nonceBytes)
	if !constantTimeStringsEqualLowerHex(req.Attestation.Attestation.ReportData, expectedReportData) {
		s.logRejection(logger, "report_data mismatch", fmt.Errorf("got=%s want=%s",
			req.Attestation.Attestation.ReportData, expectedReportData))
		writeJSON(w, http.StatusForbidden, HandoffErrorResponse{Error: "binding rejected", RequestID: requestID})
		return
	}

	// 6. Verify the SEV-SNP attestation chain itself (silicon signature,
	//    VCEK). Refuses every request until a raw report is verified here;
	//    see verifyAttestationChain.
	if err := s.verifyAttestationChain(r.Context(), req.Attestation); err != nil {
		s.logRejection(logger, "verify attestation chain", err)
		writeJSON(w, http.StatusForbidden, HandoffErrorResponse{Error: "attestation rejected", RequestID: requestID})
		return
	}

	// 7. All checks passed — export master key and encrypt to successor's pubkey.
	masterKey, err := s.keyExporter.ExportMasterKey()
	if err != nil {
		s.logRejection(logger, "export master key", err)
		writeJSON(w, http.StatusInternalServerError, HandoffErrorResponse{Error: "internal error", RequestID: requestID})
		return
	}
	defer wipe(masterKey)

	if req.Attestation.E2EEncryption == nil || req.Attestation.E2EEncryption.PublicKey == "" {
		s.logRejection(logger, "successor has no e2e pubkey", nil)
		writeJSON(w, http.StatusBadRequest, HandoffErrorResponse{Error: "request rejected", RequestID: requestID})
		return
	}
	ephPub, iv, ct, err := encryption.EncryptToPubkey(
		[]byte(req.Attestation.E2EEncryption.PublicKey),
		masterKey,
	)
	if err != nil {
		s.logRejection(logger, "encrypt to successor pubkey", err)
		writeJSON(w, http.StatusInternalServerError, HandoffErrorResponse{Error: "internal error", RequestID: requestID})
		return
	}

	if logger != nil {
		logger.Info("handoff served",
			zap.String("successor_measurement", measurement),
			zap.String("successor_version", req.ClientVersion),
		)
	}

	writeJSON(w, http.StatusOK, HandoffResponse{
		EphemeralPubkeyBase64:     base64.StdEncoding.EncodeToString(ephPub),
		IVBase64:                  base64.StdEncoding.EncodeToString(iv),
		MasterKeyCiphertextBase64: base64.StdEncoding.EncodeToString(ct),
		Algorithm:                 "ECIES-P256-HKDF-SHA256-AES256GCM",
		ServedAt:                  s.now().UTC(),
	})
}

// acceptNonce returns true if the nonce has not been seen in the last
// NonceTTL. The mutex protects nonces from concurrent requests.
func (s *HandoffServer) acceptNonce(nonceHex string) bool {
	s.noncesMu.Lock()
	defer s.noncesMu.Unlock()

	now := s.now()
	// Sweep expired entries opportunistically. Cheap because the map is
	// small in practice (handoffs are rare events).
	for k, t := range s.nonces {
		if now.Sub(t) > NonceTTL {
			delete(s.nonces, k)
		}
	}

	if _, seen := s.nonces[nonceHex]; seen {
		return false
	}
	s.nonces[nonceHex] = now
	return true
}

// computeExpectedReportData returns the REPORT_DATA a successor's attestation
// must carry: attestation.ReportDataDigest over (tls fingerprint, e2e pubkey,
// signing pubkey, nonce), the same function the enclave uses when it builds
// its own report, followed by 32 zero bytes to fill SEV-SNP's 64-byte field.
// Lower-case hex.
func computeExpectedReportData(report *attestation.AttestationReport, nonce []byte) string {
	var tlsFP, e2ePub, signingPub string
	if report.TLSBinding != nil {
		tlsFP = report.TLSBinding.Fingerprint
	}
	if report.E2EEncryption != nil {
		e2ePub = report.E2EEncryption.PublicKey
	}
	if report.ReportSigning != nil {
		signingPub = report.ReportSigning.PublicKey
	}
	digest := attestation.ReportDataDigest(tlsFP, e2ePub, signingPub, nonce)
	return digest + strings.Repeat("0", len(digest))
}

func constantTimeStringsEqualLowerHex(a, b string) bool {
	la := strings.ToLower(strings.TrimSpace(a))
	lb := strings.ToLower(strings.TrimSpace(b))
	if len(la) != len(lb) {
		return false
	}
	var diff byte
	for i := 0; i < len(la); i++ {
		diff |= la[i] ^ lb[i]
	}
	return diff == 0
}

// ErrRawReportVerificationRequired is returned for every handoff request until
// the server verifies a raw SEV-SNP report and its VCEK certificate chain
// itself. The JSON attestation a successor sends carries its verification
// outcome as booleans the successor sets, which proves nothing to this side.
var ErrRawReportVerificationRequired = errors.New("handoff disabled: raw SEV-SNP report and VCEK chain verification is required before the master key can be released")

// verifyAttestationChain must establish that the successor's report was
// signed by AMD silicon (VCEK chained to ARK/ASK) and take measurement and
// report_data from that signed report. The request carries no raw report, and
// the repository has no in-process verifier for one, so it refuses every
// request. Caller-supplied flags (verified, vcek_verified,
// report_data_bound_to_request) are deliberately not consulted.
func (s *HandoffServer) verifyAttestationChain(_ context.Context, report *attestation.AttestationReport) error {
	if report == nil || report.Attestation == nil {
		return errors.New("attestation block missing")
	}
	return ErrRawReportVerificationRequired
}

func (s *HandoffServer) logRejection(logger *zap.Logger, step string, err error) {
	if logger == nil {
		return
	}
	if err != nil {
		logger.Warn("handoff rejected", zap.String("step", step), zap.Error(err))
	} else {
		logger.Warn("handoff rejected", zap.String("step", step))
	}
}

func writeJSON(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func wipe(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

func makeRequestID() string {
	const alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
	const idLen = 12
	out := make([]byte, idLen)
	now := uint64(time.Now().UnixNano())
	for i := 0; i < idLen; i++ {
		out[i] = alphabet[now%uint64(len(alphabet))]
		now /= 33
		if now == 0 {
			// Re-seed when the counter is exhausted. Bit-shift i into the
			// high half so consecutive iterations don't collide on the
			// same low byte.
			now = uint64(time.Now().UnixNano()) ^ (uint64(i) << 16)
		}
	}
	return "req_" + string(out)
}
