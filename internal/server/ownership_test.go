package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/repository"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/signing"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const ownershipUser = "user_owner1234567890"

var (
	ownershipAddr = "0x" + strings.Repeat("ab", 20)
	ownershipSig  = "0x" + strings.Repeat("cd", 65)
)

type fakeOwnershipService struct {
	err     error
	userUID string
	calls   int
}

func (f *fakeOwnershipService) List(_ context.Context, userUID string) ([]service.ConnectionOwnership, error) {
	f.calls++
	f.userUID = userUID
	if f.err != nil {
		return nil, f.err
	}
	return []service.ConnectionOwnership{
		{Exchange: "binance", Label: "main", Ownership: signing.OwnershipCredentialed},
		{Exchange: "hyperliquid", Label: "main", Ownership: signing.OwnershipUnproven, ProofSupported: true},
	}, nil
}

func (f *fakeOwnershipService) Challenge(_ context.Context, userUID, _, _, _ string) (ownership.Challenge, error) {
	f.calls++
	f.userUID = userUID
	if f.err != nil {
		return ownership.Challenge{}, f.err
	}
	return ownership.Challenge{Message: "synthetic challenge", ExpiresAt: time.Date(2030, 1, 1, 0, 5, 0, 0, time.UTC)}, nil
}

func (f *fakeOwnershipService) Prove(_ context.Context, userUID, exchange, label, _, _ string) (service.ConnectionOwnership, error) {
	f.calls++
	f.userUID = userUID
	if f.err != nil {
		return service.ConnectionOwnership{}, f.err
	}
	at := time.Date(2030, 1, 1, 0, 1, 0, 0, time.UTC)
	return service.ConnectionOwnership{Exchange: exchange, Label: label, Ownership: signing.OwnershipProven,
		Method: service.OwnershipMethodWalletSignature, ProvedAt: &at, ProofSupported: true}, nil
}

func serveOwnership(t *testing.T, h *Handler, method, path, body, userUID string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if userUID != "" {
		req = req.WithContext(auth.WithUserUID(req.Context(), userUID))
	}
	rr := httptest.NewRecorder()
	h.ConnectionOwnership(rr, req)
	var out map[string]any
	_ = json.Unmarshal(rr.Body.Bytes(), &out)
	return rr, out
}

func TestOwnershipRoutesRequireTheJWTUser(t *testing.T) {
	fake := &fakeOwnershipService{}
	h := &Handler{logger: zap.NewNop(), ownershipSvc: fake}
	rr, _ := serveOwnership(t, h, http.MethodGet, ownershipPath, "", "")
	if rr.Code != http.StatusUnauthorized || fake.calls != 0 {
		t.Fatalf("status %d, calls %d", rr.Code, fake.calls)
	}
}

func TestOwnershipRoutesHappyPath(t *testing.T) {
	fake := &fakeOwnershipService{}
	h := &Handler{logger: zap.NewNop(), ownershipSvc: fake}

	rr, out := serveOwnership(t, h, http.MethodGet, ownershipPath, "", ownershipUser)
	if rr.Code != http.StatusOK || out["success"] != true || len(out["connections"].([]any)) != 2 {
		t.Fatalf("list: %d %s", rr.Code, rr.Body)
	}
	first := out["connections"].([]any)[1].(map[string]any)
	if first["ownership"] != signing.OwnershipUnproven || first["proof_supported"] != true {
		t.Errorf("list entry = %v", first)
	}

	body := fmt.Sprintf(`{"exchange":"hyperliquid","label":"main","address":%q}`, ownershipAddr)
	rr, out = serveOwnership(t, h, http.MethodPost, ownershipChallengePath, body, ownershipUser)
	if rr.Code != http.StatusOK || out["message"] != "synthetic challenge" || out["expires_at"] != "2030-01-01T00:05:00Z" {
		t.Fatalf("challenge: %d %s", rr.Code, rr.Body)
	}

	body = fmt.Sprintf(`{"exchange":"hyperliquid","label":"main","message":"synthetic challenge","signature":%q}`, ownershipSig)
	rr, out = serveOwnership(t, h, http.MethodPost, ownershipProofPath, body, ownershipUser)
	if rr.Code != http.StatusOK {
		t.Fatalf("proof: %d %s", rr.Code, rr.Body)
	}
	conn := out["connection"].(map[string]any)
	if conn["ownership"] != signing.OwnershipProven || conn["method"] != service.OwnershipMethodWalletSignature || conn["proved_at"] == nil {
		t.Errorf("proof connection = %v", conn)
	}
	if fake.userUID != ownershipUser {
		t.Errorf("service saw user %q", fake.userUID)
	}
}

func TestOwnershipRoutesIgnoreABodyUser(t *testing.T) {
	fake := &fakeOwnershipService{}
	h := &Handler{logger: zap.NewNop(), ownershipSvc: fake}
	body := fmt.Sprintf(`{"user_uid":"user_victim1234567890","exchange":"hyperliquid","label":"main","address":%q}`, ownershipAddr)
	rr, out := serveOwnership(t, h, http.MethodPost, ownershipChallengePath, body, ownershipUser)
	if rr.Code != http.StatusBadRequest || out["code"] != service.OwnershipCodeInvalidRequest || fake.calls != 0 {
		t.Fatalf("smuggled user_uid: %d %s, calls %d", rr.Code, rr.Body, fake.calls)
	}
}

func TestOwnershipRoutesRejectInvalidInput(t *testing.T) {
	fake := &fakeOwnershipService{}
	h := &Handler{logger: zap.NewNop(), ownershipSvc: fake}
	for name, tc := range map[string]struct{ path, body string }{
		"malformed json":  {ownershipChallengePath, `{"exchange":`},
		"bad address":     {ownershipChallengePath, `{"exchange":"hyperliquid","label":"main","address":"0x12"}`},
		"missing label":   {ownershipChallengePath, fmt.Sprintf(`{"exchange":"hyperliquid","address":%q}`, ownershipAddr)},
		"bad signature":   {ownershipProofPath, `{"exchange":"lighter","label":"main","message":"m","signature":"0x00"}`},
		"oversized proof": {ownershipProofPath, fmt.Sprintf(`{"exchange":"lighter","label":"main","message":%q,"signature":%q}`, strings.Repeat("a", 2000), ownershipSig)},
	} {
		rr, out := serveOwnership(t, h, http.MethodPost, tc.path, tc.body, ownershipUser)
		if rr.Code != http.StatusBadRequest || out["code"] != service.OwnershipCodeInvalidRequest {
			t.Errorf("%s: %d %s", name, rr.Code, rr.Body)
		}
	}
	if fake.calls != 0 {
		t.Errorf("service reached %d times with invalid input", fake.calls)
	}
	rr, _ := serveOwnership(t, h, http.MethodGet, ownershipChallengePath, "", ownershipUser)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET challenge = %d", rr.Code)
	}
}

func TestOwnershipRoutesMapCodes(t *testing.T) {
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{repository.ErrNotFound, http.StatusNotFound, service.OwnershipCodeConnectionNotFound},
		{service.ErrOwnershipNotApplicable, http.StatusUnprocessableEntity, service.OwnershipCodeNotApplicable},
		{ownership.ErrChallengeExpired, http.StatusBadRequest, service.OwnershipCodeChallengeExpired},
		{ownership.ErrSignerMismatch, http.StatusBadRequest, service.OwnershipCodeBadSignature},
		{service.ErrOwnershipNotControlled, http.StatusForbidden, service.OwnershipCodeSignerNotOwner},
		{service.ErrOwnershipVenueUnreachable, http.StatusBadGateway, service.OwnershipCodeVenueUnreachable},
		{service.ErrOwnershipConnectionChanged, http.StatusConflict, service.OwnershipCodeConnectionChanged},
		{service.ErrOwnershipRateLimited, http.StatusTooManyRequests, service.OwnershipCodeRateLimited},
		{service.ErrOwnershipUnavailable, http.StatusServiceUnavailable, service.OwnershipCodeUnavailable},
	}
	body := fmt.Sprintf(`{"exchange":"hyperliquid","label":"main","message":"m","signature":%q}`, ownershipSig)
	for _, tc := range cases {
		h := &Handler{logger: zap.NewNop(), ownershipSvc: &fakeOwnershipService{err: fmt.Errorf("prove: %w", tc.err)}}
		rr, out := serveOwnership(t, h, http.MethodPost, ownershipProofPath, body, ownershipUser)
		if rr.Code != tc.status || out["code"] != tc.code || out["success"] != false {
			t.Errorf("%v: %d %s, want %d %s", tc.err, rr.Code, rr.Body, tc.status, tc.code)
		}
	}
}

func TestOwnershipRoutesNeverLeakTheError(t *testing.T) {
	raw := errors.New("pq: connection to 10.0.0.7:5432 refused for exchange_connections")
	core, logs := observer.New(zap.ErrorLevel)
	h := &Handler{logger: zap.New(core), ownershipSvc: &fakeOwnershipService{err: raw}}

	rr, out := serveOwnership(t, h, http.MethodGet, ownershipPath, "", ownershipUser)
	if rr.Code != http.StatusInternalServerError || out["code"] != service.OwnershipCodeInternal {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
	for _, leak := range []string{"10.0.0.7", "exchange_connections", "pq:"} {
		if strings.Contains(rr.Body.String(), leak) {
			t.Errorf("response carries %q: %s", leak, rr.Body)
		}
	}
	if logs.Len() != 1 {
		t.Errorf("internal failure logged %d times", logs.Len())
	}
}

func TestOwnershipRoutesWithoutService(t *testing.T) {
	h := &Handler{logger: zap.NewNop()}
	rr, out := serveOwnership(t, h, http.MethodGet, ownershipPath, "", ownershipUser)
	if rr.Code != http.StatusServiceUnavailable || out["code"] != service.OwnershipCodeUnavailable {
		t.Fatalf("%d %s", rr.Code, rr.Body)
	}
}
