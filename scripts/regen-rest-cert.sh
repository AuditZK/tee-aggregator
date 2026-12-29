#!/bin/bash
#############################################################################
# Generate the self-signed certificate of the REST and log-stream listeners.
#
# Why self-signed: public TLS ends at the Caddy sidecar, which renews its own
# Let's Encrypt certificate and does not verify this one. A Let's Encrypt
# certificate here cannot renew either, since Caddy holds port 80.
#
# The certificate's fingerprint is part of the attested report_data and is
# read once at boot: a new certificate means a restart and a new published
# fingerprint. Hence the long validity.
#
# This script only writes rest.crt and rest.key. It never restarts anything
# and never edits .env.production. An existing pair is kept as a backup.
#
# Usage, on the TEE host:
#   cd ~/tee-aggregator && bash scripts/regen-rest-cert.sh
#############################################################################

set -euo pipefail

CERTS_DIR="${CERTS_DIR:-./certs}"
ENCLAVE_DOMAIN="${ENCLAVE_DOMAIN:-enclave.auditzk.com}"
DAYS="${DAYS:-3650}"

crt="$CERTS_DIR/rest.crt"
key="$CERTS_DIR/rest.key"

if [[ ! -d "$CERTS_DIR" ]]; then
  echo "ERROR: $CERTS_DIR is not a directory." >&2
  exit 1
fi

# Built aside and installed together at the end: a step failing halfway must
# not leave a key that no longer matches the certificate.
work=$(mktemp -d "$CERTS_DIR/.rest-cert.XXXXXX")
trap 'rm -rf "$work"' EXIT
umask 077

cat > "$work/openssl.cnf" <<CNF
[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = $ENCLAVE_DOMAIN
O = Track Record
C = FR
[ext]
subjectAltName = DNS:$ENCLAVE_DOMAIN,DNS:enclave_go_prod,DNS:localhost,IP:127.0.0.1
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = serverAuth
CNF

openssl ecparam -name prime256v1 -genkey -noout -out "$work/rest.key"
openssl req -new -x509 -sha256 -days "$DAYS" \
  -config "$work/openssl.cnf" -key "$work/rest.key" -out "$work/rest.crt"

if [[ "$(openssl x509 -in "$work/rest.crt" -noout -pubkey)" != "$(openssl pkey -in "$work/rest.key" -pubout)" ]]; then
  echo "ERROR: the generated key does not match the certificate." >&2
  exit 1
fi

ts=$(date -u +%Y%m%d-%H%M%S)
for f in "$crt" "$key"; do
  if [[ -f "$f" ]]; then
    cp -p "$f" "$f.backup-$ts"
  fi
done

chmod 600 "$work/rest.key"
chmod 644 "$work/rest.crt"
mv "$work/rest.key" "$key"
mv "$work/rest.crt" "$crt"

echo "=== New REST certificate ==="
openssl x509 -in "$crt" -noout -subject -dates -fingerprint -sha256 -ext subjectAltName
cat <<'STEPS'

=== Next steps ===
1. Back up .env.production, then point it at the new pair:
     TLS_CERT_PATH=/etc/enclave/rest.crt
     TLS_KEY_PATH=/etc/enclave/rest.key
2. Recreate the enclave (a plain restart does not reread .env.production):
     docker compose -f docker-compose.production.yml up -d --no-build --no-deps --force-recreate enclave
3. /api/v1/tls/fingerprint must return the fingerprint printed above, and
   /api/v1/attestation must report "vcekVerified": true.
4. Once confirmed, stop the renewal that can no longer succeed:
     sudo systemctl disable --now certbot.timer

Rollback: restore .env.production and repeat step 2.
STEPS
