#!/bin/bash
set -e

DIR="certs"
mkdir -p "$DIR"

echo "Generating certificates in $DIR..."

# 1. CA
echo "Generating CA..."
openssl req -x509 -newkey rsa:4096 -days 365 -nodes -keyout "$DIR/ca.key" -out "$DIR/ca.pem" -subj "/C=US/ST=State/L=City/O=Organization/CN=Test CA"

# 2. Server
echo "Generating Server Certs..."
openssl req -newkey rsa:4096 -nodes -keyout "$DIR/server.key" -out "$DIR/server.csr" -subj "/C=US/ST=State/L=City/O=Organization/CN=localhost"
# Sign server cert
openssl x509 -req -in "$DIR/server.csr" -CA "$DIR/ca.pem" -CAkey "$DIR/ca.key" -CAcreateserial -out "$DIR/server.pem" -days 365 -extfile <(printf "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1")

# 3. Client
echo "Generating Client Certs..."
openssl req -newkey rsa:4096 -nodes -keyout "$DIR/client.key" -out "$DIR/client.csr" -subj "/C=US/ST=State/L=City/O=Organization/CN=Test Client"
# Sign client cert
openssl x509 -req -in "$DIR/client.csr" -CA "$DIR/ca.pem" -CAkey "$DIR/ca.key" -CAcreateserial -out "$DIR/client.pem" -days 365

# Cleanup
rm "$DIR/server.csr" "$DIR/client.csr" "$DIR/ca.srl" 2>/dev/null || true

echo "Done. Certificates are in $DIR/"
