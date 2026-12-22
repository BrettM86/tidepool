#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Render only: no daemon, real .env, builds or tag writes.
export DOCKER_HOST=unix:///nonexistent/tidepool-test.sock
unset DOCKER_CONTEXT
AP_USER_ORIGIN=https://example.invalid POSTGRES_PASSWORD=test BRIDGE_KEK=test ADMIN_TOKEN=test RELAY_ADMIN_PASSWORD=test \
    docker compose --env-file /dev/null -f docker-compose.prod.yml config --format json |
    jq -e '.services | ([.tidepool, .["tidepool-migrate"]] | all(
        .image == "tidepool:prod" and .pull_policy == "never" and (has("build") | not))) and
        .tidepool.depends_on["tidepool-migrate"].condition == "service_completed_successfully"'

local_vars=$(git rev-parse --local-env-vars)
while read -r name; do unset "$name"; done <<< "$local_vars"
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git clone -q --no-tags --single-branch . "$tmp/repo"
cp scripts/build-prod.sh "$tmp/repo/scripts/under-test.sh"
cd "$tmp/repo"
touch .env
export revision_for_test
revision_for_test=$(git rev-parse HEAD)
docker() {
    case "$1" in
        build)
            printf '%s\n' "$@" > ../args
            cat > ../context.tar ;;
        image)
            [[ $2 == inspect ]] || return 1
            printf '%s\n' "${!#}" >> ../inspected
            printf 'sha256:%s %s\n' "${mismatch:+${!#}}id" "${label:-$revision_for_test}" ;;
        *) return 1 ;;
    esac
}
export -f docker
bash scripts/under-test.sh
git archive HEAD | cmp - ../context.tar
grep -Fxq -- '--load' ../args
grep -Fxq "org.opencontainers.image.revision=$revision_for_test" ../args
for tag in tidepool:prod "tidepool:$revision_for_test"; do
    grep -Fxq "$tag" ../args
    grep -Fxq "$tag" ../inspected
done
if mismatch=1 bash scripts/under-test.sh; then
    echo 'Accepted mismatched image IDs' >&2
    exit 1
fi
if label=stale bash scripts/under-test.sh; then
    echo 'Accepted stale revision labels' >&2
    exit 1
fi
rm ../args
echo dirty >> Dockerfile
if bash scripts/under-test.sh || test -e ../args; then
    echo 'Built with tracked changes' >&2
    exit 1
fi
