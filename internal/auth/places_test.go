package auth_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/trackrecord/enclave/internal/auth"
)

func signClaims(extra map[string]any) string {
	claims := map[string]any{"sub": "user_abc123", "aud": auth.RequiredAudience, "exp": time.Now().Add(time.Minute).Unix()}
	for k, v := range extra {
		claims[k] = v
	}
	signed := base64.RawURLEncoding.EncodeToString(mustJSON(map[string]string{"alg": "HS256", "typ": "JWT"})) +
		"." + base64.RawURLEncoding.EncodeToString(mustJSON(claims))
	mac := hmac.New(sha256.New, testSecret)
	mac.Write([]byte(signed))
	return signed + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestVerifyHS256_ConnectAudienceIsOptIn(t *testing.T) {
	also := auth.VerifyOptions{AlsoAudience: auth.ConnectAudience}
	for _, tc := range []struct {
		name, aud string
		opts      auth.VerifyOptions
		ok        bool
	}{
		{"usual audience, usual route", auth.RequiredAudience, auth.VerifyOptions{}, true},
		{"usual audience, connect route", auth.RequiredAudience, also, true},
		{"connect audience, usual route", auth.ConnectAudience, auth.VerifyOptions{}, false},
		{"connect audience, connect route", auth.ConnectAudience, also, true},
		{"unknown audience, connect route", "other-service", also, false},
		{"empty audience, usual route", "", auth.VerifyOptions{}, false},
		{"empty audience, connect route", "", also, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := auth.VerifyHS256WithOptions(signClaims(map[string]any{"aud": tc.aud}), testSecret, tc.opts)
			if tc.ok && err != nil {
				t.Fatalf("refused: %v", err)
			}
			if !tc.ok && !errors.Is(err, auth.ErrInvalidAudience) {
				t.Fatalf("error %v, want ErrInvalidAudience", err)
			}
		})
	}
}

func TestPlacesClaimReachesTheContext(t *testing.T) {
	claims, err := auth.VerifyHS256(signClaims(map[string]any{"places": 5}), testSecret)
	if err != nil {
		t.Fatal(err)
	}
	if got := auth.PlacesFromContext(auth.WithPlaces(context.Background(), claims.Places)); got == nil || *got != 5 {
		t.Fatalf("places = %v, want 5", got)
	}

	claims, err = auth.VerifyHS256(signClaims(nil), testSecret)
	if err != nil {
		t.Fatal(err)
	}
	if got := auth.PlacesFromContext(auth.WithPlaces(context.Background(), claims.Places)); got != nil {
		t.Fatalf("places = %d without the claim, want none", *got)
	}
}
