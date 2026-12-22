#!/usr/bin/env bash
set -euo pipefail

die() { echo "release: $*" >&2; exit 1; }

tag="v${VERSION:-}"
number='(0|[1-9][0-9]*)'
pattern="^v${number}\\.${number}\\.${number}$"
[[ $tag =~ $pattern ]] || die 'supply VERSION=x.y.z without a v prefix'
commit=$(git rev-parse --verify HEAD)
[[ $(git rev-parse --is-shallow-repository) == false ]] || die 'fetch full history and tags first'
tags=$(git tag --list 'v*' --sort=-version:refname)
range=$commit
while read -r previous; do
    [[ $previous =~ $pattern ]] || continue
    newest=$(printf '%s\n' "$previous" "$tag" | sort -V | tail -1)
    [[ $newest == "$tag" && $previous != "$tag" ]] || die "choose a version newer than $previous"
    git merge-base --is-ancestor "refs/tags/$previous" "$commit" || die "HEAD does not contain $previous"
    range="refs/tags/$previous..$commit"
    break
done <<< "$tags"

case ${1:-} in
    release-notes)
        printf '## %s\n\n' "$tag"
        git log --no-merges --format='- %s (%h)' "$range"
        ;;
    release)
        changes=$(git status --porcelain --untracked-files=normal)
        [[ -z $changes ]] || die 'use a clean checkout of the verified commit'
        notes=$(git show "$commit:CHANGELOG.md" | awk -v heading="## $tag" '
            /^## / { if (found) exit; found = ($0 == heading); next }
            found { print }
        ')
        [[ $notes =~ [^[:space:]] ]] || die "commit notes under '## $tag' in CHANGELOG.md first"
        git tag -a "$tag" "$commit" --cleanup=whitespace -m "$notes"
        echo "Tagged $commit locally as $tag. Review with git show --no-patch $tag."
        ;;
    *) die 'use make release-notes or make release' ;;
esac
