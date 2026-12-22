#!/bin/bash
#
# Makes the TLS certificates for the test broker (tests/broker/mosquitto.conf)
# and the TLS examples, so that none need be kept in the repository.
#
# Usage: tests/broker/make_certs.sh [--force] [dir]
#
#   --force   Replace certificates that already exist
#   dir       Where to put them (default: tests/broker/certs, which git ignores)
#
# It makes a CA, a server certificate signed by it for localhost, 127.0.0.1,
# and ::1, and a client certificate for mutual TLS:
#
#   ca.crt, ca.key           The CA; clients trust ca.crt
#   server.crt, server.key   The broker's certificate and key
#   client.crt, client.key   A client certificate and key
#   client.pem               client.crt and client.key in one file, for
#                            TlsOptionsBuilder::key_store()
#
# The keys are ECDSA P-256 and the signatures SHA-256, which every TLS
# backend accepts, including the FIPS module (the `fips` feature). They are
# for testing only: the private keys are written unencrypted.
#
# Needs the openssl command-line tool.

set -eu

FORCE=0
DIR=""
for arg in "$@"; do
    case "$arg" in
        --force)    FORCE=1 ;;
        -h|--help)  sed -n '2,23p' "$0"; exit 0 ;;
        -*)         echo "unknown option: $arg" >&2; exit 2 ;;
        *)          DIR="$arg" ;;
    esac
done

if [ -z "$DIR" ]; then
    DIR="$(cd "$(dirname "$0")" && pwd)/certs"
fi

if ! command -v openssl >/dev/null; then
    echo "The openssl command-line tool is needed" >&2
    exit 1
fi

if [ -f "$DIR/ca.crt" ] && [ "$FORCE" -eq 0 ]; then
    echo "Certificates already exist in $DIR (use --force to replace them)"
    exit 0
fi

DAYS=3650
mkdir -p "$DIR"
cd "$DIR"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

newkey() {
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1"
    chmod 600 "$1"
}

serial() {
    echo "0x$(openssl rand -hex 16)"
}

# Signs a certificate for subject $2 with key $1, the extensions in $3, and
# writes it to $4.
sign() {
    openssl req -new -key "$1" -subj "$2" -out "$TMP/req.csr"
    openssl x509 -req -in "$TMP/req.csr" -CA ca.crt -CAkey ca.key \
        -set_serial "$(serial)" -days "$DAYS" -sha256 \
        -extfile "$3" -out "$4"
}

# The CA
newkey ca.key
openssl req -x509 -new -key ca.key -sha256 -days "$DAYS" \
    -set_serial "$(serial)" \
    -subj "/O=Eclipse Paho/CN=Paho Test CA" \
    -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" \
    -addext "subjectKeyIdentifier=hash" \
    -out ca.crt

# The server
cat > "$TMP/server.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1
authorityKeyIdentifier=keyid
EOF
newkey server.key
sign server.key "/O=Eclipse Paho/CN=localhost" "$TMP/server.ext" server.crt

# The client
cat > "$TMP/client.ext" <<EOF
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
authorityKeyIdentifier=keyid
EOF
newkey client.key
sign client.key "/O=Eclipse Paho/CN=paho-test-client" "$TMP/client.ext" client.crt

cat client.crt client.key > client.pem
chmod 600 client.pem

# Mosquitto may run as another user, so it must be able to read the server
# key; these are throw-away test keys.
chmod 644 server.key

openssl verify -CAfile ca.crt server.crt client.crt >/dev/null
echo "Made the test certificates in $DIR"
