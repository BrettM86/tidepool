#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
revision=$(git rev-parse --verify HEAD)
changes=$(git status --porcelain --untracked-files=no)
if [[ -n $changes ]]; then
    echo 'Commit tracked changes before building the production image.' >&2
    exit 1
fi

# Compose uses the prod alias for both the migration job and the bridge.
git archive "$revision" | docker build --label "org.opencontainers.image.revision=$revision" \
    -t "tidepool:$revision" -t tidepool:prod -
