#!/usr/bin/env bash
set -euo pipefail

# A hook may have exported the caller's repository and index paths.
local_vars=$(git rev-parse --local-env-vars)
while read -r name; do unset "$name"; done <<< "$local_vars"
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
repo=$(mktemp -d)
trap 'rm -rf "$repo"' EXIT
mkdir "$repo/scripts"
cp scripts/release.sh "$repo/scripts/"
cp Makefile "$repo/"
# The AppView Makefile includes this even for non-server targets.
touch "$repo/.env.dev"
cd "$repo"
git init -q -b main
test "$(git rev-parse --show-toplevel)" = "$(pwd -P)"
git config user.name Test
git config user.email test@example.invalid
git config commit.gpgSign false
git config tag.gpgSign false
mkdir -p internal/ap
printf 'SoftwareVersion = "0.9.0"\n' > internal/ap/service_actor.go
printf '## Unreleased\n' > CHANGELOG.md
git add .
git commit -qm initial
git tag unrelated-v1
git tag v9.0.0
git tag -a v8.0.0-rc1 -m prerelease
git tag -a v7x0x0 -m unrelated

reject() {
    local output
    if output=$(make -s release VERSION="$1" 2>&1) || [[ $output != *"$2"* ]]; then
        echo "Expected '$2' for $1, got: $output" >&2
        exit 1
    fi
    test -z "$(git tag -l "v$1")"
}

reject 0.9.0 'commit notes'
test "$(bash scripts/release.sh describe HEAD)" = "$(git rev-parse --short HEAD)"
printf '## v0.9.0\n\nOne.\n\n## v0.9.0\n\nTwo.\n' > CHANGELOG.md
git commit -qam duplicate
reject 0.9.0 'Duplicate heading'
printf '## v0.9.0\n\nFirst milestone.\n' > CHANGELOG.md
git add CHANGELOG.md
git commit -qm notes
reject 0.09.0 'supply VERSION'
reject '0.9.0; touch injected' 'supply VERSION'
test ! -e injected
touch stray
reject 0.9.0 'clean checkout'
rm stray
make -s release VERSION=0.9.0
test "$(git cat-file -t v0.9.0)" = tag
test "$(git rev-parse 'v0.9.0^{}')" = "$(git rev-parse HEAD)"
if make -s release VERSION=0.9.0 2>/dev/null; then exit 1; fi
printf '## v0.10.0\n\n### Changes\n\nSecond milestone.\n\n## v0.9.0\n\nFirst milestone.\n' > CHANGELOG.md
# Exceed the pipe buffer so an early reader exit breaks git show.
awk 'BEGIN { for (i=0; i<60000; i++) print "Older release notes." }' >> CHANGELOG.md
git commit -qam 'new feature'
git tag -a v0.10.0-rc1 -m candidate
[[ $(bash scripts/release.sh describe HEAD) == v0.9.0-1-g* ]]
draft=$(make -s release-notes VERSION=0.10.0)
[[ $draft == *'new feature'* && $draft != *'initial'* ]]
test -z "$(git tag -l v0.10.0)"
reject 0.10.0 'NodeInfo'
printf 'SoftwareVersion = "0.10.0"\n' > internal/ap/service_actor.go
git commit -qam 'update NodeInfo'
make -s release VERSION=0.10.0
test "$(git tag -l v0.10.0 --format='%(contents)')" = $'### Changes\n\nSecond milestone.'
test "$(bash scripts/release.sh describe HEAD)" = v0.10.0
printf '## v0.9.1\n\nOlder.\n' > CHANGELOG.md
git commit -qam older
reject 0.9.1 'newer than v0.10.0'
git switch -qc divergent v0.9.0
printf '## v0.11.0\n\nDivergent.\n' > CHANGELOG.md
git commit -qam divergent
reject 0.11.0 'HEAD does not contain v0.10.0'
