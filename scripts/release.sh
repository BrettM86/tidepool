#!/usr/bin/env bash
set -euo pipefail

die() { echo "release: $*" >&2; exit 1; }

number='(0|[1-9][0-9]*)'
pattern="^v${number}[.]${number}[.]${number}$"
[[ $(git rev-parse --is-shallow-repository) == false ]] || die 'fetch full history and tags first'

# Only annotated, stable tags count, including when identifying an older build.
milestone() {
    git for-each-ref "$@" --sort=-version:refname --format='%(objecttype) %(refname:strip=2)' 'refs/tags/v*' |
        awk -v pattern="$pattern" '!seen && $1 == "tag" && $2 ~ pattern { print $2; seen=1 }'
}

if [[ ${1:-} == describe ]]; then
    commit=$(git rev-parse --verify --end-of-options "${2:?supply a revision}^{commit}")
    previous=$(milestone --merged="$commit")
    if [[ -n $previous ]]; then
        git describe --match "$previous" "$commit"
    else
        git rev-parse --short "$commit"
    fi
    exit 0
fi

tag="v${VERSION:-}"
[[ $tag =~ $pattern ]] || die 'supply VERSION=x.y.z without a v prefix'
commit=$(git rev-parse --verify HEAD)
previous=$(milestone)
range=$commit
if [[ -n $previous ]]; then
    newest=$(printf '%s\n' "$previous" "$tag" | sort -V | tail -1)
    [[ $newest == "$tag" && $previous != "$tag" ]] || die "choose a version newer than $previous"
    git merge-base --is-ancestor "refs/tags/$previous" "$commit" || {
        [[ $? == 1 ]] || die "cannot check ancestry of $previous"
        die "HEAD does not contain $previous"
    }
    range="refs/tags/$previous..$commit"
fi

case ${1:-} in
    release-notes)
        printf '## %s\n\n' "$tag"
        git log --no-merges --format='- %s (%h)' "$range"
        ;;
    release)
        changes=$(git status --porcelain --untracked-files=normal)
        [[ -z $changes ]] || die 'use a clean checkout of the verified commit'
        # Consume the whole file so git show never loses its pipe mid-write.
        notes=$(git show "$commit:CHANGELOG.md" | awk -v heading="## $tag" '
            /^## / { found = ($0 == heading); if (found) count++; next }
            found { print }
            END { if (count > 1) { print "Duplicate heading: " heading > "/dev/stderr"; exit 1 } }
        ')
        [[ $notes =~ [^[:space:]] ]] || die "commit notes under '## $tag' in CHANGELOG.md first"
        nodeinfo=$(git show "$commit:internal/ap/service_actor.go" |
            awk '$1 == "SoftwareVersion" && $2 == "=" { print $3 }')
        [[ $nodeinfo == "\"$VERSION\"" ]] || die "set NodeInfo SoftwareVersion to $VERSION in internal/ap/service_actor.go"
        # Default tag cleanup strips Markdown headings as comments.
        git tag -a "$tag" "$commit" --cleanup=whitespace -F - <<< "$notes"
        echo "Tagged $commit locally as $tag. Review with git show --no-patch $tag."
        ;;
    *) die 'use make release-notes or make release' ;;
esac
