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
touch "$repo/.env.dev"
cd "$repo"
git init -q -b main
test "$(git rev-parse --show-toplevel)" = "$(pwd -P)"
git config user.name Test
git config user.email test@example.invalid
git config commit.gpgSign false
git config tag.gpgSign false
git add .
git commit -qm initial
git tag unrelated-v1

reject() {
    if make -s release VERSION="$1" >/dev/null 2>&1; then
        echo "Unexpected release: $1" >&2
        exit 1
    fi
}

reject 0.9.0
printf '## v0.9.0\n\nFirst milestone.\n' > CHANGELOG.md
git add CHANGELOG.md
git commit -qm notes
reject 0.09.0
reject '0.9.0; false'
touch stray
reject 0.9.0
rm stray
make -s release VERSION=0.9.0
test "$(git cat-file -t v0.9.0)" = tag
test "$(git rev-parse 'v0.9.0^{}')" = "$(git rev-parse HEAD)"
reject 0.9.0
printf '## v0.10.0\n\nSecond milestone.\n\n## v0.9.0\n\nFirst milestone.\n' > CHANGELOG.md
git commit -qam 'new feature'
draft=$(make -s release-notes VERSION=0.10.0)
[[ $draft == *'new feature'* && $draft != *'initial'* ]]
test "$(git tag -l 'v*')" = v0.9.0
make -s release VERSION=0.10.0
test "$(git tag -l v0.10.0 --format='%(contents:subject)')" = 'Second milestone.'
printf '## v0.9.1\n\nOlder.\n' > CHANGELOG.md
git commit -qam older
reject 0.9.1
