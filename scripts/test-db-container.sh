#!/usr/bin/env bash
# All worktrees share port 5443. Reuse legacy Compose projects by service
# label and exact name; never recreate a database under another test run.
set -euo pipefail

container() {
    docker ps -aq --filter 'name=^/tidepool-test-postgres$' --filter label=com.docker.compose.service=postgres-test
}

id=$(container)
case ${1:-} in
    stop) if [[ -n $id ]]; then docker stop "$id"; fi; exit 0 ;;
    up) ;;
    *) echo "usage: $0 up|stop" >&2; exit 2 ;;
esac

if [[ -n $id ]]; then
    docker start "$id" >/dev/null
elif ! output=$(docker compose -p tidepool-test-db -f docker-compose.dev.yml --profile test up -d --no-recreate postgres-test 2>&1); then
    # Another checkout may have reserved the name just before Docker lists it.
    for _ in {1..10}; do
        id=$(container)
        [[ -n $id ]] && break
        sleep 0.5
    done
    if [[ -z $id ]]; then echo "$output" >&2; exit 1; fi
fi

id=${id:-$(container)}
for _ in {1..35}; do
    health=$(docker inspect -f '{{.State.Health.Status}}' "$id")
    if [[ $health == healthy ]]; then exit 0; fi
    sleep 1
done
echo "tidepool-test-postgres did not become healthy (last state: $health)" >&2
exit 1
