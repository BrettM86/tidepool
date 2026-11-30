#!/bin/sh
# Entrypoint wrapper for the mbin lane's mbin and mbin-messenger services
# (docker-compose.e2e.yml). It runs as root, before upstream's
# docker-entrypoint drops to MBIN_USER with gosu, and adds handle-tls's local
# CA root (the handle-tls-ca volume) to the system trust store. Mbin's HTTP
# client is symfony's CurlHttpClient, and libcurl reads the system bundle
# /etc/ssl/certs/ca-certificates.crt, so this is what lets Mbin fetch and
# deliver to https://tidepool, https://coves-users.test and the fixtures.
# It also creates Mbin's media directory owned by MBIN_USER: upstream mounts
# a volume there (mbin compose.yaml), the lane does not, and /app/public is
# root's, so the first request that touches storage would fail. Then it execs
# upstream's entrypoint with the service's command unchanged.
set -eu

cp /handle-tls-ca/root.crt /usr/local/share/ca-certificates/handle-tls-root.crt
update-ca-certificates

mkdir -p /app/public/media
chown "$MBIN_USER" /app/public/media

exec docker-entrypoint "$@"
