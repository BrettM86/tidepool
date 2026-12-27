# Contributing to Tidepool

Bug fixes, tests, and documentation improvements are welcome. For a new feature
or a change to federation, moderation, consent, or privacy behavior, open an
[issue](https://tangled.org/bretton.dev/tidepool/issues) to discuss it first.

Bug reports should include reproduction steps, the affected revision, and what
happened versus what you expected. Remove credentials and personal data from
logs. Report vulnerabilities privately through [SECURITY.md](SECURITY.md).

## Development

Install Make, Docker, and the Go version specified in [go.mod](go.mod). Install
`goose` if you plan to run manual database migrations (`make db-migrate`).

Use an isolated worktree for feature work. From an up-to-date `main`:

```sh
git worktree add ../tidepool-my-change -b my-change main
cd ../tidepool-my-change
```

Start the local dev database and run the bridge:

```sh
make dev-up
make run
```

Builds and tests pass `-tags nodynamic` (handled by the [Makefile](Makefile)).
Only the tests need the tag: they encode AVIF fixtures with `gen2brain/avif`,
which would otherwise load a system `libavif`, and they refuse to run if it does.

## Tests

Start behavioral changes with a failing test, and reproduce bugs before fixing
them. Put most coverage in unit, store, and peer-conformance tests; use the
end-to-end suite for behavior that needs a live fediverse peer, relay,
Jetstream, or Coves AppView.

| Command | Runs |
| --- | --- |
| `make test` | Unit and integration tests against local Postgres and MinIO |
| `make fmt` | Formats Go code (`GO_FMT_FILE=<path> make fmt` formats one changed file before committing) |
| `make lint` | Formatting checks (`fmt-check`) and the pinned Go linter |
| `make check-lexicons` | Verifies vendored lexicons match `lexicons/MANIFEST.sha256` (and `../coves` when present) |
| `make e2e` | End-to-end suite in an isolated Docker Compose stack (defaults to `PEER=lemmy019`) |

`make test` starts the test Postgres (`localhost:5443`) and test MinIO
(`127.0.0.1:9010`) automatically. Store tests skip when
`TIDEPOOL_TEST_DATABASE_URL` is unset. Identity-minting tests need the local PLC
directory started by `make plc-up` (port `3002`); they refuse non-loopback
directories so tests never touch the public `plc.directory`.

The e2e stack also builds the Coves AppView from `../coves` (override with
`COVES_SOURCE`). Other peer lanes (`lemmy10`, `piefed`, `pylova`, `mbin`) run on
demand via `PEER=<name> make e2e`. See [docs/E2E.md](docs/E2E.md) for stack
details and lane rules.

## Code changes

- Keep changes focused. Leave unrelated cleanup for another pull request.
- Follow the package boundaries and conventions in [docs/PLAN.md](docs/PLAN.md)
  (decision 8): goose migrations, raw `database/sql`, `chi`, `log/slog`,
  sentinel errors wrapped with `%w`, and `context.Context` throughout.
- Validate ActivityPub input, verify HTTP signatures and origin authority at the
  boundary, preserve `#nobridge`/`#nobot` consent checks, and route remote
  fetches through the SSRF-guarded client.
- Use full words in names and return useful errors. Never log credentials,
  encryption keys, or personal data.
- Update [docs/CONFIGURATION.md](docs/CONFIGURATION.md) and
  [.env.prod.example](.env.prod.example) when adding or changing environment
  variables, and update [docs/PROTOCOL.md](docs/PROTOCOL.md),
  [docs/ADMIN_API.md](docs/ADMIN_API.md), or
  [docs/PEER_SUPPORT.md](docs/PEER_SUPPORT.md) when behavior changes.

Tidepool vendors Coves' `social.coves.*` schemas in [lexicons/](lexicons/README.md)
(while owning `social/coves/bridge/*` itself). After Coves lexicon changes,
re-sync and verify with:

```sh
scripts/sync-lexicons.sh
make check-lexicons
```

## AI-assisted contributions

AI and LLM tools are welcome. You are responsible for the changes you submit:
review properly, and run the relevant checks.

Keep pull requests focused and manageable to review. Around 1,000 changed lines
(additions plus deletions, including tests) is a guideline, not a hard limit.
Exclude generated files and lockfiles from that count. For larger changes,
consider splitting them into independently reviewable pull requests; if the
change needs to stay together, explain why in the description.

## Pull requests

Open a pull request against `main`. Explain the problem and what changed, link
any related issue, and list the checks you ran. Say which checks failed or
couldn't be run. Check documentation links against the files in the repository.

CI runs `go build -tags nodynamic ./...`, `go vet` (including `-tags e2e,nodynamic`),
`make lint`, `make check-lexicons`, and `make test`. Run these locally before
opening a PR, or note any check you could not run. Maintainers review and squash
changes into `main`.
