#!/usr/bin/env bash
# Generate a local test PKI for Kafka TLS / mTLS and for the gateway.
#
# Everything here is disposable test material for a local sandbox. Production
# certificates come from your own CA or your cloud provider.
#
# Usage:
#   ./gen-certs.sh OUTDIR [BROKER_HOST]
#
# Produces:
#   OUTDIR/ca.crt, OUTDIR/ca.key                 local CA
#   OUTDIR/broker.crt, OUTDIR/broker.key         broker certificate (server auth)
#   OUTDIR/client.crt, OUTDIR/client.key         client certificate (mTLS)
#   OUTDIR/client.p12                            keystore for the broker
#   OUTDIR/truststore.p12                        truststore for the broker
#
# Then point the broker at broker.crt/broker.key and the gateway at
# --kafka-ca OUTDIR/ca.crt --kafka-tls-cert OUTDIR/client.crt --kafka-tls-key
# OUTDIR/client.key. All passwords are the placeholder "changeit".

set -euo pipefail

outdir="${1:?usage: $0 OUTDIR [BROKER_HOST]}"
broker_host="${2:-localhost}"
password="${KEYSTORE_PASSWORD:-changeit}"

mkdir -p "${outdir}"
cd "${outdir}"

command -v openssl >/dev/null 2>&1 || { echo "openssl is required" >&2; exit 1; }

echo "==> CA"
openssl req -x509 -newkey rsa:4096 -sha256 -days 3650 -nodes \
  -keyout ca.key -out ca.crt \
  -subj "/CN=ai-bus sandbox CA/O=ai-bus" >/dev/null 2>&1

echo "==> broker certificate for ${broker_host}"
cat > broker.ext <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:${broker_host},DNS:localhost,IP:127.0.0.1
EOF
openssl req -newkey rsa:2048 -sha256 -nodes -keyout broker.key -out broker.csr \
  -subj "/CN=${broker_host}/O=ai-bus" >/dev/null 2>&1
openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days 825 -sha256 -extfile broker.ext -out broker.crt >/dev/null 2>&1

echo "==> client certificate for mTLS"
cat > client.ext <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
subjectAltName=DNS:ai-bus-gateway
EOF
openssl req -newkey rsa:2048 -sha256 -nodes -keyout client.key -out client.csr \
  -subj "/CN=ai-bus-gateway/O=ai-bus" >/dev/null 2>&1
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days 825 -sha256 -extfile client.ext -out client.crt >/dev/null 2>&1

echo "==> keystores for the broker"
openssl pkcs12 -export -in broker.crt -inkey broker.key -certfile ca.crt \
  -name broker -out broker.p12 -passout "pass:${password}" >/dev/null 2>&1
openssl pkcs12 -export -in ca.crt -nokeys \
  -out truststore.p12 -passout "pass:${password}" >/dev/null 2>&1

rm -f broker.csr client.csr broker.ext client.ext .srl
chmod 600 ./*.key

echo
echo "done. Files in ${outdir}:"
ls -1 "${outdir}"
echo
echo "Gateway flags:"
echo "  --kafka-ca ${outdir}/ca.crt \\"
echo "  --kafka-tls-cert ${outdir}/client.crt \\"
echo "  --kafka-tls-key ${outdir}/client.key"
