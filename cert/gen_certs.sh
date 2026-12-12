#!/bin/bash
# Test certificates for TLS e2e tests (not for production).
#
#   cert/gen_certs.sh            # writes into cert/
#   cert/gen_certs.sh /some/dir  # writes into /some/dir
#
# CA: 10 years. Server and client certificates: 1 year (rerun to renew).
# The server certificate is valid for localhost, 127.0.0.1 and 0.0.0.0.
set -euo pipefail

OUT="${1:-$(cd "$(dirname "$0")" && pwd)}"
mkdir -p "$OUT"
cd "$OUT"

CA_DAYS=3650
LEAF_DAYS=365

# CA (explicit CA flag and key usage: rustls/webpki check them)
openssl req -x509 -newkey rsa:4096 -nodes -sha256 -days "$CA_DAYS" \
  -keyout ca-key.pem -out ca-cert.pem -subj "/CN=Danube CA" \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -addext "subjectKeyIdentifier=hash"

# Server certificate
openssl req -newkey rsa:4096 -nodes -keyout server-key.pem -out server-req.pem \
  -subj "/CN=localhost"
cat > server-ext.cnf <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1,IP:0.0.0.0
authorityKeyIdentifier=keyid
EOF
openssl x509 -req -sha256 -in server-req.pem -days "$LEAF_DAYS" \
  -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
  -out server-cert.pem -extfile server-ext.cnf

# Client certificate
openssl req -newkey rsa:4096 -nodes -keyout client-key.pem -out client-req.pem \
  -subj "/CN=danube-client"
cat > client-ext.cnf <<'EOF'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
authorityKeyIdentifier=keyid
EOF
openssl x509 -req -sha256 -in client-req.pem -days "$LEAF_DAYS" \
  -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
  -out client-cert.pem -extfile client-ext.cnf

rm -f ./*.srl ./*.cnf server-req.pem client-req.pem

openssl verify -CAfile ca-cert.pem server-cert.pem client-cert.pem
echo "CA valid until:     $(openssl x509 -in ca-cert.pem -noout -enddate | cut -d= -f2)"
echo "Server valid until: $(openssl x509 -in server-cert.pem -noout -enddate | cut -d= -f2)"
