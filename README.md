# Track Record Enclave Worker (Go)

**Trusted Computing Base for Confidential Trading Data Aggregation**

[![License: ASAL](https://img.shields.io/badge/License-ASAL%20v1.0-blue.svg)](LICENSE)
[![TCB](https://img.shields.io/badge/TCB-~27k%20LOC-green.svg)]()
[![Go](https://img.shields.io/badge/Go-1.26-00ADD8.svg)]()
[![AMD SEV-SNP](https://img.shields.io/badge/AMD-SEV--SNP-red.svg)]()

## Overview

This repository contains the **Go implementation** of the Track Record platform's Enclave Worker — the **Trusted Computing Base (TCB)** responsible for confidential trading data aggregation within an AMD SEV-SNP hardware-isolated enclave.

This is a full rewrite of the [TypeScript enclave](https://github.com/AuditZK/zero-knowledge-aggregator) in Go, with native exchange connectors replacing CCXT, lower memory footprint, and improved performance.

**This repository serves two purposes:**

1. **Primary Development Repository**: Active development of the Go Enclave Worker.
2. **Public Audit & Verification**: Published for independent security audits and reproducible build verification.

## Table of Contents

- [Security Model](#security-model)
- [Architecture](#architecture)
- [Trusted Computing Base](#trusted-computing-base)
- [Threat Model](#threat-model)
- [Audit Process](#audit-process)
- [Reproducible Builds](#reproducible-builds)
- [API Specification](#api-specification)

## Security Model

### Trust Assumptions

1. **Hardware Root of Trust**: AMD SEV-SNP provides memory encryption and attestation
2. **Database Isolation**: PostgreSQL user `enclave_user` has exclusive access to sensitive tables
3. **Network Isolation**: Enclave not exposed to public internet — gRPC over mTLS only
4. **Cryptographic Primitives**: AES-256-GCM for credential encryption (FIPS 140-2 compliant)

### Security Guarantees

| Property | Guarantee | Mechanism |
|----------|-----------|-----------|
| **Credential Confidentiality** | API keys never leave enclave memory | Hardware memory encryption (SEV-SNP) |
| **Trade Privacy** | Individual trades never transmitted | Data aggregation within enclave boundary |
| **Code Integrity** | Binary matches audited source | Reproducible builds + attestation |
| **Isolation** | Hypervisor cannot access memory | AMD SEV-SNP VMPL protection |

### Non-Goals

- Protection against timing side-channels (out of scope)
- Protection against physical access to hardware
- Protection against compromised AMD firmware

## Architecture

### System Context

```
┌─────────────────────────────────────────────────────────────┐
│  API Gateway (Untrusted Zone)                               │
│  - HTTP REST API (public-facing)                            │
│  - Authentication, rate limiting                            │
│  - Access: aggregated data only                             │
│  - Database: snapshot_data (READ)                           │
│  - Code: NOT in this repository (proprietary)               │
└────────────────────────┬────────────────────────────────────┘
                         │ gRPC over mTLS
                         │ Port: 50051 (internal network)
                         ▼
╔═════════════════════════════════════════════════════════════╗
║  Enclave Worker — Go (Trusted Zone — THIS REPOSITORY)       ║
╟─────────────────────────────────────────────────────────────╢
║  AMD SEV-SNP VM (Hardware Isolation)                        ║
║                                                             ║
║  ┌───────────────────────────────────────────────────────┐ ║
║  │  Autonomous Daily Sync Scheduler (00:00 UTC)         │ ║
║  │  - SyncScheduler (internal/scheduler)                │ ║
║  │  - Triggers daily snapshots for ALL active users     │ ║
║  │  - One snapshot per day per user/exchange/label      │ ║
║  │  - Audit trail: sync_statuses table                  │ ║
║  └───────────────────────────────────────────────────────┘ ║
║                                                             ║
║  ┌───────────────────────────────────────────────────────┐ ║
║  │  gRPC Server (Port 50051)                             │ ║
║  │  - ProcessSyncJob (manual sync)                      │ ║
║  │  - GetAggregatedMetrics                              │ ║
║  │  - HealthCheck                                       │ ║
║  └───────────────────────────────────────────────────────┘ ║
║                                                             ║
║  ┌───────────────────────────────────────────────────────┐ ║
║  │  Core Services (internal/service)                     │ ║
║  │  ┌─────────────────────────────────────────────────┐ │ ║
║  │  │  EncryptionService                              │ │ ║
║  │  │  - AES-256-GCM credential decryption            │ │ ║
║  │  │  - DEK unwrap from data_encryption_keys table   │ │ ║
║  │  │  - SEV-SNP master key derivation                │ │ ║
║  │  └─────────────────────────────────────────────────┘ │ ║
║  │  ┌─────────────────────────────────────────────────┐ │ ║
║  │  │  SyncService                                    │ │ ║
║  │  │  - Exchange polling orchestration               │ │ ║
║  │  │  - Atomic snapshot batch save (all-or-nothing)  │ │ ║
║  │  └─────────────────────────────────────────────────┘ │ ║
║  │  ┌─────────────────────────────────────────────────┐ │ ║
║  │  │  Anti-Cherry-Pick Guard                         │ │ ║
║  │  │  - One snapshot per day per user/exchange/label │ │ ║
║  │  │  - Manual re-sync refused once today's exists   │ │ ║
║  │  └─────────────────────────────────────────────────┘ │ ║
║  └───────────────────────────────────────────────────────┘ ║
║                                                             ║
║  ┌───────────────────────────────────────────────────────┐ ║
║  │  Exchange Connectors (internal/connector)             │ ║
║  │  - Native HTTP connectors (no CCXT)                  │ ║
║  │  - Binance, Bybit, OKX, Kraken, Deribit, MEXC       │ ║
║  │  - Bitget, KuCoin, Coinbase, Gate, BingX, Huobi,     │ ║
║  │    Bitstamp                                          │ ║
║  │  - IBKR (Flex Report), Alpaca, TradeStation          │ ║
║  │  - Hyperliquid, Lighter, Polymarket, predict.fun     │ ║
║  │  - cTrader, MetaTrader 4/5                           │ ║
║  │  - tastytrade (OAuth)                                │ ║
║  └───────────────────────────────────────────────────────┘ ║
║                                                             ║
║  ┌───────────────────────────────────────────────────────┐ ║
║  │  Database Layer (internal/repository)                 │ ║
║  │  - Driver: pgx/v5 (parameterized queries only)       │ ║
║  │  - Tables: snapshot_data (W), sync_statuses (R/W)    │ ║
║  │  - Dual-schema: TS camelCase / Go snake_case compat  │ ║
║  └───────────────────────────────────────────────────────┘ ║
╚═════════════════════════════════════════════════════════════╝

Output: Aggregated daily snapshots only (no individual trades)
Autonomous: Daily sync at 00:00 UTC for all active users
```

### Data Flow

```
AUTONOMOUS SCHEDULER (00:00 UTC daily)
         │
         ▼
External Exchange APIs (Binance, IBKR, Alpaca, …)
         │
         ▼
  ┌──────────────┐
  │ Credentials  │ ◄── Encrypted in PostgreSQL (AES-256-GCM)
  │ (decrypted   │     DEK unwrapped via SEV-SNP measurement
  │  in RAM)     │     or ENCRYPTION_KEY env var (dev only)
  └──────────────┘
         │
         ▼
  ┌──────────────┐
  │ Current      │ ◄── Fetched via HTTPS (TLS 1.2+)
  │ Account      │     totalEquity, realizedBalance, unrealizedPnL
  │ State        │     Deposits/withdrawals
  └──────────────┘
         │
         ▼
  ┌──────────────┐
  │ Create Daily │ ◄── SyncService.SyncUserScheduledDueAtomic
  │ Snapshot     │     Timestamp: 00:00 UTC (startOfDay)
  └──────────────┘     Fields: totalEquity, realizedBalance,
         │               unrealizedPnL, deposits, withdrawals,
         │               breakdown_by_market (per market type)
         ▼
  ┌──────────────┐
  │ Atomic Save  │ ◄── PostgreSQL snapshot_data table
  │ (all-or-     │     All-or-nothing transaction per user
  │  nothing)    │     One snapshot per day per user/exchange/label
  └──────────────┘
         │
         ▼
  ┌──────────────┐
  │ Anti-Cherry- │ ◄── sync_statuses table (audit trail)
  │ Pick + Audit │     One snapshot/day; manual re-sync refused if it exists
  └──────────────┘
         │
         ▼
  API Gateway (untrusted) → Frontend (public)
```

## Trusted Computing Base

### Size Metrics

| Component | Package | LOC | Purpose |
|-----------|---------|-----|---------|
| **Exchange Connectors** | `internal/connector` | ~8,000 | 19 native connectors + mock (no CCXT) |
| **Core Services** | `internal/service` | ~3,550 | Sync orchestration, snapshot creation, reporting |
| **Repositories** | `internal/repository` | ~2,500 | Database access (pgx, dual-schema) |
| **REST Server** | `internal/server` | ~1,750 | REST handlers, CORS, rate limiting |
| **Encryption** | `internal/encryption` | ~1,550 | AES-256-GCM, DEK management, SEV-SNP key derivation |
| **gRPC Server** | `internal/grpc` | ~1,150 | Server, request handling, mTLS |
| **Entry Point** | `cmd/enclave` | ~1,050 | `main.go`, boot orchestration |
| **Attestation** | `internal/attestation` | ~630 | SEV-SNP attestation + VCEK verification |
| **Other packages** | `internal/{bootstrap,errtrack,signing,logstream,logredact,validation,…}`, `pkg/reportverify` | ~6,500 | Key handoff, error tracking, report signing, logging |
| **Total** | | **~26,700** | Hand-written Go (excludes tests and generated `api/proto`) |

**Rationale**: Native Go connectors replace CCXT, enabling a larger connector matrix with a smaller memory footprint. The TCB is larger than the TypeScript implementation in LOC, but eliminates an entire npm dependency tree from the audit scope.

### Dependencies

Critical dependencies (included in TCB audit scope):

| Module | Version | Purpose |
|--------|---------|---------|
| `github.com/jackc/pgx/v5` | 5.9.x | PostgreSQL driver (parameterized queries) |
| `google.golang.org/grpc` | 1.83.x | gRPC implementation |
| `google.golang.org/protobuf` | 1.36.x | Protobuf runtime |
| `go.uber.org/zap` | 1.26.x | Structured logging (redaction core) |
| `golang.org/x/crypto` | 0.57.x | HKDF / ECIES primitives |

JWT (HS256) and ECDSA-P256 report signing use the Go standard library only — no third-party JWT or crypto dependency. Total direct dependencies: 9 modules (`go.sum` pins exact hashes for all transitive deps).

## Threat Model

### In-Scope Threats

#### 1. Compromised API Gateway
**Threat**: Attacker gains control of the API Gateway.

**Mitigation**:
- Gateway runs outside enclave with READ-only access to `snapshot_data`
- gRPC responses contain only aggregated daily snapshots
- sync_statuses audit trail proves systematic snapshot creation

#### 2. Compromised Hypervisor
**Threat**: Cloud provider or attacker reads VM memory.

**Mitigation**:
- AMD SEV-SNP encrypts VM memory with hardware-managed keys
- Attestation verifies binary hash before DEK unwrap

#### 3. Supply Chain Attack
**Threat**: Malicious code in Go module.

**Mitigation**:
- `go.sum` pins cryptographic hashes for all modules
- Minimal dependency surface (9 direct deps vs ~49 for TS)
- Reproducible builds allow hash verification

#### 4. Malicious Insider
**Threat**: Infrastructure access to deploy modified binary.

**Mitigation**:
- SEV-SNP measurement covers the full binary
- Gateway verifies attestation report before connecting

### Out-of-Scope Threats

- Compromised AMD SEV-SNP firmware
- Physical server access
- Timing side-channel attacks
- Denial of Service

### Attack Surface

| Interface | Exposure | Mitigation |
|-----------|----------|------------|
| **gRPC API** | Internal mTLS only | Protobuf schema, mTLS client cert |
| **REST API** | Internal, API key | Admin endpoints only, HTTPS |
| **PostgreSQL** | Local network | pgx parameterized queries, `enclave_user` role |
| **Exchange APIs** | HTTPS outbound | TLS validation, response sanitization |
| **Go modules** | Build time only | `go.sum` hash pinning |

## Audit Process

### Scope

Auditors should focus on:

1. **Credential Handling**: Verify decryption only in-memory, no logging
2. **Trade Privacy**: Confirm individual trades never leave enclave boundary
3. **Cryptographic Correctness**: Review AES-256-GCM in `internal/encryption`
4. **Input Validation**: Check all external inputs (gRPC, exchange APIs)
5. **Output Sanitization**: Verify gRPC responses contain no trade details
6. **Reproducible Builds**: Verify deployed binary matches source

### Audit Checklist

**Credential Security:**
- [ ] Review `internal/encryption/` — key derivation, AES-GCM usage, DEK management
- [ ] Verify no credentials logged in `internal/logredact/` redaction rules
- [ ] Confirm decrypted credentials not written to disk or global variables
- [ ] Check `internal/security/` (`memory_linux.go`) — core-dump / ptrace hardening, memory locking

**Snapshot Privacy:**
- [ ] Review `internal/service/sync.go` — snapshot creation, field selection
- [ ] Verify gRPC responses in `internal/grpc/server.go` contain only aggregated data
- [ ] Confirm no individual trades in `snapshot_data` writes
- [ ] Review `internal/scheduler/daily.go` — 00:00 UTC systematic execution
- [ ] Verify the anti-cherry-pick guard in `internal/service/sync.go` (`isManualSyncAllowed`)

**Input Validation:**
- [ ] Review gRPC message validation in `internal/grpc/server.go`
- [ ] Check exchange API response parsing in `internal/connector/*.go`
- [ ] Verify all SQL queries use pgx parameterized statements (`$1`, `$2`, …)

**Dependencies:**
- [ ] Run `go mod verify` and `govulncheck ./...`
- [ ] Review `go.sum` hash entries for critical modules
- [ ] Check for suspicious indirect dependencies

**Build Verification:**
- [ ] Reproduce build on clean Ubuntu 22.04 VM (see [Reproducible Builds](#reproducible-builds))
- [ ] Verify binary SHA-256 matches published hash
- [ ] Review `Dockerfile` for unexpected layers

### Previous Audits

| Date | Auditor | Version | Status | Report |
|------|---------|---------|--------|--------|
| TBD | TBD | v1.0.0 | Pending | - |

### Responsible Disclosure

Security vulnerabilities should be reported privately to:
- **Email**: contact@auditzk.com
- **Response SLA**: 48 hours for acknowledgment, 7 days for initial assessment

Please **do not** open public GitHub issues for security vulnerabilities.

## Reproducible Builds

### Purpose

Anyone can check that the enclave in production runs the source on `main`
without taking the operator's word for it: build the commit, hash the result,
ask the running enclave for its own hash.

### Build

```bash
git clone https://github.com/AuditZK/tee-aggregator.git
cd tee-aggregator
git rev-parse HEAD            # the commit you are verifying

CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
  -trimpath -buildvcs=false -ldflags="-w -s -buildid=" \
  -o enclave ./cmd/enclave

sha256sum enclave
```

`scripts/build-enclave.sh` runs exactly this and is what production is built
with. It refuses a tree with uncommitted or untracked files: a binary built
from them matches no commit anyone can check out, and its hash proves nothing.

The toolchain is pinned by `go.mod` (`go 1.26.10`); the `go` command fetches
that exact version if the machine has another. The production image builds
inside `golang:1.26.10-alpine`, pinned by digest, with the same command
(`Dockerfile.production`). The host OS does not matter, but three things
could still make identical source produce different bytes, and the build
removes each. `-trimpath` drops build-host paths. `-buildvcs=false` drops git
stamps, which the image (built from a context without `.git`) would lack and
which one stray untracked file flips on a checkout. `-buildid=` drops the
linker's build ID, a hash of the build's inputs rather than of its output,
which a CRLF checkout on Windows changed while the compiled code stayed
byte-identical; `.gitattributes` pins every text file to LF for the same
reason, so a checkout has the same bytes on every platform.

### Compare with production

```bash
curl -s https://enclave.auditzk.com/api/v1/attestation | jq -r .binarySha256
```

must print the hash from the build above.

### What the hardware attests, and what it does not

- `attestation.measurement` is the SEV-SNP launch measurement of the VM image
  (firmware, kernel, initrd), signed by the AMD PSP; `vcekVerified` says the
  certificate chain checked out. Replacing `/app/enclave` does not change it:
  the application binary lives on the VM's disk, outside the measured image.
- `binarySha256` is SHA-256 of the running executable, computed by the
  enclave process at boot and served over a TLS certificate that is itself
  bound into the attestation report (`tlsBinding`). It is self-reported, not
  covered by the PSP signature.

The measurement tells you which VM you are talking to; the binary hash tells
you which build of this repository it runs, and that second claim is only as
strong as the first plus the deployment chain in this repository.

## API Specification

### gRPC Service Definition

```protobuf
service EnclaveService {
  rpc ProcessSyncJob(SyncJobRequest) returns (SyncJobResponse);
  rpc GetAggregatedMetrics(AggregatedMetricsRequest) returns (AggregatedMetricsResponse);
  rpc GenerateSignedReport(ReportRequest) returns (SignedReportResponse);
  rpc HealthCheck(HealthCheckRequest) returns (HealthCheckResponse);
  rpc ListConnectionOwnership(ConnectionOwnershipRequest) returns (ConnectionOwnershipResponse);
  rpc RequestOwnershipChallenge(OwnershipChallengeRequest) returns (OwnershipChallengeResponse);
  rpc SubmitOwnershipProof(OwnershipProofRequest) returns (OwnershipProofResponse);
  // … see the full service (11 RPCs) in api/proto/enclave.proto
}
```

Full specification: [api/proto/enclave.proto](api/proto/enclave.proto)

### Wallet ownership (payload 1.11)

A signed report states how each venue was shown to belong to its holder:
`exchange_details[].ownership` is `credentialed` (API key, token, password or
OAuth grant), `proven` (a wallet venue whose owner signed an enclave challenge)
or `unproven`. `ownership_verified` is true only when no venue is `unproven`.
Verifiers read both through `reportverify.VenuesOwnership` and
`reportverify.OwnershipVerified`; a report signed before 1.11 reads every
wallet venue as `unproven`.

The proof is requested at report time, behind the JWT:

| Route | Body | Answer |
|---|---|---|
| `GET /api/v1/connections/ownership` | none | `{success, connections: [{exchange, label, ownership, method?, proved_at?, proof_supported}]}` |
| `POST /api/v1/connections/ownership/challenge` | `{exchange, label, address}` | `{success, message, expires_at}` |
| `POST /api/v1/connections/ownership/proof` | `{exchange, label, message, signature}` | `{success, connection}` |

A refusal answers `{success: false, error, code}` with a stable `code`:
`invalid_request`, `connection_not_found`, `not_applicable`,
`challenge_expired`, `challenge_mismatch`, `bad_signature`,
`signer_not_owner`, `venue_unreachable`, `connection_changed`,
`rate_limited`, `unavailable`, `internal_error`.

Which wallet signs depends on the venue. On Hyperliquid it is the tracked
address or its master, on Lighter the L1 address. On Polymarket it is the
account's signer: an email or Google account exports its key from Polymarket's
settings first. On predict.fun it is the Privy wallet that owns the Predict
account, which may not be the wallet used to sign in.

A proof shows that the key behind the account was controlled at proof time,
nothing about later control or the person holding it. SECURITY.md, "Wallet
ownership proof", gives the full rules. `OWNERSHIP_PROOF_DOMAIN` (the domain
the message names, e.g. `app.example.com`) is required in production.

### Security Properties

All gRPC responses contain **only aggregated data**. Individual trade prices, timestamps, or sizes are **never** transmitted outside the enclave.

## Compliance

- **GDPR Article 32**: Technical measures to protect personal data
- **FIPS 140-2 Level 1**: AES-256-GCM via Go `crypto/aes` + `crypto/cipher`
- **SOC 2 Type II**: Audit controls for data processing (in progress)

## References

- [AMD SEV-SNP Whitepaper](https://www.amd.com/content/dam/amd/en/documents/epyc-business-docs/white-papers/SEV-SNP-strengthening-vm-isolation-with-integrity-protection-and-more.pdf)
- [gRPC Security Guide](https://grpc.io/docs/guides/auth/)
- [Reproducible Builds Project](https://reproducible-builds.org/)
- [Go Module Authentication](https://go.dev/ref/mod#authenticating)
- [TypeScript Enclave (predecessor)](https://github.com/AuditZK/zero-knowledge-aggregator)

## License

AuditZK Source-Available License (ASAL) v1.0 — See [LICENSE](LICENSE)

This code is published for transparency and audit purposes. Third-party deployment is not supported.

## Contact

- **Security**: security@auditzk.com
- **Support**: support@auditzk.com
- **GitHub Issues**: https://github.com/AuditZK/zero-knowledge-aggregator-go/issues
