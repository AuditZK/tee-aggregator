package server

import (
	"context"
	"net/http"
	"time"

	"github.com/trackrecord/enclave/internal/auth"
	"github.com/trackrecord/enclave/internal/ownership"
	"github.com/trackrecord/enclave/internal/service"
	"github.com/trackrecord/enclave/internal/validation"
	"go.uber.org/zap"
)

const (
	ownershipPath          = "/api/v1/connections/ownership"
	ownershipChallengePath = ownershipPath + "/challenge"
	ownershipProofPath     = ownershipPath + "/proof"
)

type ownershipService interface {
	List(ctx context.Context, userUID string) ([]service.ConnectionOwnership, error)
	Challenge(ctx context.Context, userUID, exchange, label, signerAddress string) (ownership.Challenge, error)
	Prove(ctx context.Context, userUID, exchange, label, message, signature string) (service.ConnectionOwnership, error)
}

var ownershipStatus = map[string]int{
	service.OwnershipCodeInvalidRequest:     http.StatusBadRequest,
	service.OwnershipCodeConnectionNotFound: http.StatusNotFound,
	service.OwnershipCodeNotApplicable:      http.StatusUnprocessableEntity,
	service.OwnershipCodeChallengeExpired:   http.StatusBadRequest,
	service.OwnershipCodeChallengeMismatch:  http.StatusBadRequest,
	service.OwnershipCodeBadSignature:       http.StatusBadRequest,
	service.OwnershipCodeSignerNotOwner:     http.StatusForbidden,
	service.OwnershipCodeVenueUnreachable:   http.StatusBadGateway,
	service.OwnershipCodeConnectionChanged:  http.StatusConflict,
	service.OwnershipCodeRateLimited:        http.StatusTooManyRequests,
	service.OwnershipCodeUnavailable:        http.StatusServiceUnavailable,
}

// ConnectionOwnership serves the wallet ownership proof:
//
//	GET  /api/v1/connections/ownership            how each connection stands
//	POST /api/v1/connections/ownership/challenge  {exchange, label, address}
//	POST /api/v1/connections/ownership/proof      {exchange, label, message, signature}
//
// As on the portfolio routes, the user is the JWT's and nothing else.
func (h *Handler) ConnectionOwnership(w http.ResponseWriter, r *http.Request) {
	userUID, ok := auth.UserUIDFromContext(r.Context())
	if !ok || userUID == "" {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "authentication required"})
		return
	}
	switch r.URL.Path {
	case ownershipPath:
		h.listOwnership(w, r, userUID)
	case ownershipChallengePath:
		h.ownershipChallenge(w, r, userUID)
	case ownershipProofPath:
		h.ownershipProof(w, r, userUID)
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "not found"})
	}
}

func (h *Handler) listOwnership(w http.ResponseWriter, r *http.Request, userUID string) {
	if r.Method != http.MethodGet {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}
	if h.ownershipSvc == nil {
		h.writeOwnershipFailure(w, service.ErrOwnershipUnavailable)
		return
	}
	list, err := h.ownershipSvc.List(r.Context(), userUID)
	if err != nil {
		h.writeOwnershipFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "connections": list})
}

func (h *Handler) ownershipChallenge(w http.ResponseWriter, r *http.Request, userUID string) {
	if r.Method != http.MethodPost {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Exchange string `json:"exchange"`
		Label    string `json:"label"`
		Address  string `json:"address"`
	}
	if err := readJSON(w, r, &body); err != nil {
		writeOwnershipInvalid(w, msgInvalidRequestBody)
		return
	}
	if err := validation.ValidateOwnershipChallenge(&validation.OwnershipChallengeRequest{
		UserUID: userUID, Exchange: body.Exchange, Label: body.Label, Address: body.Address,
	}); err != nil {
		writeOwnershipInvalid(w, err.Error())
		return
	}
	if h.ownershipSvc == nil {
		h.writeOwnershipFailure(w, service.ErrOwnershipUnavailable)
		return
	}
	ch, err := h.ownershipSvc.Challenge(r.Context(), userUID, body.Exchange, body.Label, body.Address)
	if err != nil {
		h.writeOwnershipFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success":    true,
		"message":    ch.Message,
		"expires_at": ch.ExpiresAt.UTC().Format(time.RFC3339),
	})
}

func (h *Handler) ownershipProof(w http.ResponseWriter, r *http.Request, userUID string) {
	if r.Method != http.MethodPost {
		http.Error(w, msgMethodNotAllowed, http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Exchange  string `json:"exchange"`
		Label     string `json:"label"`
		Message   string `json:"message"`
		Signature string `json:"signature"`
	}
	if err := readJSON(w, r, &body); err != nil {
		writeOwnershipInvalid(w, msgInvalidRequestBody)
		return
	}
	if err := validation.ValidateOwnershipProof(&validation.OwnershipProofRequest{
		UserUID: userUID, Exchange: body.Exchange, Label: body.Label, Message: body.Message, Signature: body.Signature,
	}); err != nil {
		writeOwnershipInvalid(w, err.Error())
		return
	}
	if h.ownershipSvc == nil {
		h.writeOwnershipFailure(w, service.ErrOwnershipUnavailable)
		return
	}
	proven, err := h.ownershipSvc.Prove(r.Context(), userUID, body.Exchange, body.Label, body.Message, body.Signature)
	if err != nil {
		h.writeOwnershipFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "connection": proven})
}

func writeOwnershipInvalid(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, map[string]any{
		"success": false,
		"error":   msg,
		"code":    service.OwnershipCodeInvalidRequest,
	})
}

// writeOwnershipFailure answers with a stable code and a fixed message; the
// error itself is logged, never sent.
func (h *Handler) writeOwnershipFailure(w http.ResponseWriter, err error) {
	f := service.OwnershipFailureOf(err)
	statusCode, known := ownershipStatus[f.Code]
	if !known {
		statusCode = http.StatusInternalServerError
		h.logger.Error("ownership request failed", zap.Error(err))
	}
	writeJSON(w, statusCode, map[string]any{"success": false, "error": f.Message, "code": f.Code})
}
