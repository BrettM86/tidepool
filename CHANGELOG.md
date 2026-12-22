# Changelog

## Unreleased

- Use `bash scripts/build-prod.sh` before the [targeted Compose restart](docs/DEPLOY.md#deploy-command).
  The build retains a commit-tagged image alongside `tidepool:prod`.
