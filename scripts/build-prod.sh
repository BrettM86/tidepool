#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export GIT_NO_REPLACE_OBJECTS=1
revision=$(git rev-parse --verify HEAD)
changes=$(git status --porcelain --untracked-files=no)
if [[ -n $changes ]]; then
    echo 'Commit tracked changes before building the production image.' >&2
    exit 1
fi

# Compose uses the prod alias for both the migration job and the bridge.
git archive "$revision" | docker build --load --label "org.opencontainers.image.revision=$revision" \
    -t "tidepool:$revision" -t tidepool:prod -

format='{{.Id}} {{index .Config.Labels "org.opencontainers.image.revision"}}'
candidate=$(docker image inspect -f "$format" "tidepool:$revision")
prod=$(docker image inspect -f "$format" tidepool:prod)
if [[ $prod != "$candidate" || $prod != "sha256:"*" $revision" ]]; then
    echo "Production image tags do not identify the same build of $revision; do not deploy." >&2
    exit 1
fi
echo "Built tidepool:prod (image ID and revision): $prod"
