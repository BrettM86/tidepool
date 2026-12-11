# E2E-ONLY relay image: the relay production runs, plus e2e-host-checks.patch.
#
# Production (docker-compose.prod.yml, service relay) builds indigo's
# cmd/relay/Dockerfile from the pinned commit below. This file repeats that
# Dockerfile's steps and base images, with two differences:
#   * the source is ADDed from the same pinned commit instead of being the
#     build context, so the patch next to this file can be applied;
#   * e2e-host-checks.patch is applied before the build. It lets the relay's
#     host checks reach compose hosts and accept the single-label name
#     `tidepool`; its header lists exactly what it changes.
# Bump INDIGO_COMMIT together with the production pin, and re-check that the
# patch still applies (the build fails if it does not).
#
# The ADD of a full commit SHA is cached by BuildKit, so rebuilds after the
# first reuse every layer.

ARG INDIGO_COMMIT=a20146f0f81d0b05296bee4fbced107885f4d31a

### Source stage: pinned indigo checkout with the e2e patch applied
FROM golang:1.27.3-alpine AS source
ARG INDIGO_COMMIT
RUN apk add --no-cache build-base make git
# --keep-git-dir: indigo's build step runs `git describe`, as production's
# BUILDKIT_CONTEXT_KEEP_GIT_DIR does for its git-URL context.
ADD --keep-git-dir=true https://github.com/bluesky-social/indigo.git#${INDIGO_COMMIT} /dockerbuild
WORKDIR /dockerbuild
COPY e2e-host-checks.patch /tmp/e2e-host-checks.patch
RUN git apply --verbose /tmp/e2e-host-checks.patch

### Compile stage (indigo cmd/relay/Dockerfile)
FROM source AS build-env
# timezone data for alpine builds
RUN GIT_VERSION=$(git describe --tags --long --always) && \
    go build -tags timetzdata -o /relay ./cmd/relay

### Build Frontend stage (indigo cmd/relay/Dockerfile)
FROM node:24-alpine AS web-builder

WORKDIR /app

COPY --from=source /dockerbuild/cmd/relay/relay-admin-ui /app/

RUN npm ci
RUN npm run build

### Run stage (indigo cmd/relay/Dockerfile)
FROM alpine:3.24

RUN apk add --no-cache --update dumb-init ca-certificates runit
ENTRYPOINT ["dumb-init", "--"]

WORKDIR /
RUN mkdir -p data/relay
COPY --from=build-env /relay /
COPY --from=web-builder /app/dist/ public/

# small things to make golang binaries work well under alpine
ENV GODEBUG=netdns=go
ENV TZ=Etc/UTC

EXPOSE 2470

CMD ["/relay", "serve"]
