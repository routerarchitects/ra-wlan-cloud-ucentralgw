#!/bin/bash
set -euo pipefail

if [[ $# -ne 1 || -z "$1" ]]; then
    echo "Usage: $0 <key-name-or-path-prefix>" >&2
    exit 1
fi

umask 077
private_key_name="$1-private-key.pem"
public_key_name="$1-public-key.pem"

echo "Generating private key..."
openssl genrsa -out "$private_key_name" 2048
echo "Extracting public key"
openssl rsa -in "$private_key_name" -outform PEM -pubout -out "$public_key_name"
