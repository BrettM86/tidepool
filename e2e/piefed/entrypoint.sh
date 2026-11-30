#!/bin/sh
# Entrypoint of the piefed and pylova e2e images (e2e/piefed/Dockerfile,
# e2e/pylova/Dockerfile, which copies this file unchanged).
#
# PieFed fetches https URLs inside the stack (https://fixtures.test for link
# previews, https://coves-appview.test and the bridge's media) whose
# certificates come from handle-tls's local CA. Python's ssl module, and so
# PieFed's module-level HTTPX client (piefed app/__init__.py:63, built at
# import), read SSL_CERT_FILE when they build their context; requests reads
# REQUESTS_CA_BUNDLE. Compose points both at $PIEFED_CA_BUNDLE, which this
# script writes before anything imports the app: the system roots plus the
# handle-tls root from the shared handle-tls-ca volume. It is rewritten on
# every container start, so a restarted handle-tls (new CA) is picked up by
# restarting the peer.
set -eu

: "${PIEFED_CA_BUNDLE:?PIEFED_CA_BUNDLE must name the CA bundle to write}"
root=/handle-tls-ca/root.crt
if [ ! -s "$root" ]; then
	echo "e2e-entrypoint: $root is missing; handle-tls must be healthy before this peer starts" >&2
	exit 1
fi
cat /etc/ssl/certs/ca-certificates.crt "$root" > "$PIEFED_CA_BUNDLE.tmp"
mv "$PIEFED_CA_BUNDLE.tmp" "$PIEFED_CA_BUNDLE"

exec "$@"
