module github.com/trackrecord/enclave

// SUPPLY-001: pin to 1.26.11 to pick up the stdlib CVEs fixed across the
// 1.26.x series. 1.26.10 carried GO-2026-6859 (net/http). 1.26.9 carried GO-2026-6809 (crypto/x509 trusting
// compromised intermediate certificates). 1.26.6 carried GO-2026-6617, GO-2026-6613, GO-2026-6612 and
// GO-2026-6611 (net/http, HTTP/2 framing reached from the gRPC server and
// every exchange call). Earlier, reachable at 1.26.5 (govulncheck): GO-2026-6090
// (crypto/tls), GO-2026-6089 and GO-2026-5026 (net/http, the second reached
// from every signed exchange call), GO-2026-6218 (net/url), GO-2026-6088
// (encoding/xml), GO-2026-6091 (html/template) and GO-2026-5972
// (encoding/asn1, reached from ParseEphemeralPublicKey). 1.26.5 carried
// GO-2026-5856 (crypto/tls Encrypted Client Hello privacy leak); 1.26.4
// carried GO-2026-5037 (crypto/x509 VerifyHostname), GO-2026-5039
// (net/textproto error injection) and GO-2026-5038 (mime CPU exhaustion).
// Earlier pins covered the TLS 1.3 KeyUpdate DoS, x509 chain-building /
// name-constraint bypasses, net/url IPv6 host parse, os FileInfo root escape
// (≤1.26.2), html/template escaper-bypass XSS (GO-2026-4982/4980), net
// NUL-byte panic (GO-2026-4971) and the net/http HTTP/2 SETTINGS infinite
// loop (GO-2026-4918) (≤1.26.3). The Docker images pin golang:1.26.12-alpine;
// this makes local developer builds match.
go 1.26.12

require (
	github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1
	github.com/google/uuid v1.6.0
	github.com/gorilla/websocket v1.5.4-0.20240701034025-d67f41855da4
	github.com/jackc/pgx/v5 v5.9.2
	go.uber.org/zap v1.26.0
	golang.org/x/crypto v0.60.0
	golang.org/x/sync v0.25.0
	golang.org/x/term v0.48.0
	google.golang.org/grpc v1.83.2
	google.golang.org/protobuf v1.36.11
	pgregory.net/rapid v1.3.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	go.uber.org/goleak v1.3.0 // indirect
	go.uber.org/multierr v1.10.0 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
)
