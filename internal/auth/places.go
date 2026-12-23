package auth

import "context"

// ConnectAudience is the aud claim of the terminal's token, which opens the
// credential-connect route and no other.
const ConnectAudience = "go-enclave-connect"

const ctxKeyPlaces contextKey = "auth_places"

// WithPlaces stores the token's connection allowance in ctx.
func WithPlaces(ctx context.Context, places *int) context.Context {
	if places == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyPlaces, *places)
}

// PlacesFromContext returns the connection allowance of the verified token,
// nil when it states none.
func PlacesFromContext(ctx context.Context) *int {
	places, ok := ctx.Value(ctxKeyPlaces).(int)
	if !ok {
		return nil
	}
	return &places
}
