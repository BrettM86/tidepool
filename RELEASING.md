# Cutting a milestone

Follow the [Coves release policy](https://tangled.org/bretton.dev/coves/blob/main/docs/RELEASES.md).
The version below is an example. Use a full checkout and fetch tags first.

1. Run `git fetch --tags origin`, then `make release-notes VERSION=0.1.0`.
   This prints commit subjects since the last milestone, or all non-merge
   commits for the first release. Treat them as a private draft.
2. In [CHANGELOG.md](CHANGELOG.md), keep `## Unreleased` at the top and add
   `## v0.1.0` on its own line below it. Move relevant entries there. Include
   the date, user-visible changes, protocol compatibility, configuration,
   migration order and whether the previous image can safely run afterward.
   Set `SoftwareVersion` in [service_actor.go](internal/ap/service_actor.go)
   to the same number without `v`. Both NodeInfo origins report this value.
   The tag command checks it before creating a release.
3. Commit the notes through normal review. From a clean checkout of the
   approved main commit, verify CI and the repository checks below.
4. Run `make release VERSION=0.1.0`. This creates only an annotated local
   tag at HEAD using the committed notes. Inspect `git show --no-patch v0.1.0`.
5. Once approved, publish only that tag with `git push origin refs/tags/v0.1.0`.
   Deploy separately. Neither Make command pushes, builds or deploys anything.

Run `make check-lexicons` and `make test`. Check federation side effects and
the [image rollback procedure](docs/DEPLOY.md#image-rollback) before recommending a downgrade.
Run `bash scripts/test-release.sh` to exercise the workflow in a disposable repo.
