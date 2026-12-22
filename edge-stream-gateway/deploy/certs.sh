#!/bin/sh
# Generate dedicated test issuers. Never reuse the kube-apiserver client key.
set -eu
umask 077
mkdir "$1"
cd "$1"
for purpose in serving client; do
  openssl req -new -x509 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -days 100 \
    -addext 'basicConstraints=critical,CA:TRUE,pathlen:0' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -subj "/CN=edge-stream-pre-$purpose-ca" -keyout "$purpose-ca.key" -out "$purpose-ca.crt"
  if [ "$purpose" = serving ]; then
    name=edge-stream-gateway.edge-stream-pre.svc
    printf 'extendedKeyUsage=serverAuth\nsubjectAltName=DNS:%s\n' "$name" > ext
  else
    name=edge-stream-pre-gateway
    printf 'extendedKeyUsage=clientAuth\n' > ext
  fi
  printf 'basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n' >> ext
  openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -subj "/CN=$name" \
    -keyout "$purpose.key" -out "$purpose.csr"
  openssl x509 -req -in "$purpose.csr" -CA "$purpose-ca.crt" -CAkey "$purpose-ca.key" \
    -CAcreateserial -days 90 -extfile ext -out "$purpose.crt"
  openssl verify -CAfile "$purpose-ca.crt" "$purpose.crt"
  rm "$purpose.csr" ext
done
