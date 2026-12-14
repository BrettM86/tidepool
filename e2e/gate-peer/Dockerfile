# Minimal ActivityPub peer for the host-gate e2e scenario; see main.go. Same
# shape as e2e/plc-fixture: a static binary on alpine, which keeps busybox
# wget for the compose healthcheck.

FROM golang:1.27.4-alpine3.24 AS build

WORKDIR /src

COPY go.mod main.go ./
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/gate-peer .

FROM alpine:3.24.4

COPY --from=build /out/gate-peer /usr/local/bin/gate-peer

# Port 80 as a non-root user: Docker sets net.ipv4.ip_unprivileged_port_start
# to 0 in the container, as the bridge's own image relies on.
USER nobody

EXPOSE 80 3001
ENTRYPOINT ["gate-peer"]
