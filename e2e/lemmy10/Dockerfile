# Lemmy 1.0 (1.0.0-beta.3) built from source in DEBUG mode for the lemmy10
# e2e lane. Same reason as e2e/lemmy/Dockerfile: accepting http:// federation
# URLs, explicit ports and private addresses is a compile-time property.
# Lemmy 1.0 builds its federation config with `.debug(cfg!(debug_assertions))`
# (lemmy-1.0 crates/server/src/lib.rs:230), and its HTTP client's DNS
# resolver refuses private addresses unless debug_assertions is on
# (`ValidatingDnsResolver::new(allow_hosts, !cfg!(debug_assertions))`,
# lemmy-1.0 crates/api/api_utils/src/request.rs:64-68). Every published
# Lemmy image is a release build, so the lane builds its own debug binary,
# as upstream's docker/Dockerfile does with its default RUST_RELEASE_MODE=debug.
#
# Like the 0.19 build, this builds natively for whatever platform docker runs
# on instead of upstream's cargo-chef image. The toolchain is the one
# lemmy-1.0 rust-toolchain.toml pins (1.98). The first build is a full Rust
# compile; the source fetch layer and the target-dir cache mount (its own cache id,
# so it never shares a target dir with the 0.19 build) make rebuilds cheap.

FROM rust:1.98-trixie AS builder

# libpq for diesel's pq-sys, pkg-config to find it, git to fetch the source.
# Lemmy 1.0's TLS is rustls (no openssl-sys in its Cargo.lock).
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq-dev pkg-config git \
    && rm -rf /var/lib/apt/lists/*

# Pin the Lemmy release (1.0.0-beta.3) by commit, not by tag, so an upstream tag
# move cannot change or break the build. lemmy-translations is a git
# submodule required to compile (crates/email embeds it).
ARG LEMMY_COMMIT=dff7956e6aa580c80c446bdeedb664255b072bc9
RUN git init -q /lemmy \
    && cd /lemmy \
    && git fetch -q --depth 1 https://github.com/LemmyNet/lemmy.git ${LEMMY_COMMIT} \
    && git checkout -q FETCH_HEAD \
    && test "$(git rev-parse HEAD)" = "${LEMMY_COMMIT}" \
    && git submodule update --init --recursive --depth 1

WORKDIR /lemmy

# Debug build (no --release); see the header comment. As in the 0.19 build,
# dependencies are compiled at opt-level 3 so a registration's password hashing
# does not stall an actix worker past its 5 s request timeout (408s); Lemmy's
# own crates keep the dev profile, so http federation still works.
RUN --mount=type=cache,id=lemmy10-target,target=/lemmy/target,sharing=locked \
    cargo build --config 'profile.dev.package."*".opt-level=3' \
    && cp target/debug/lemmy_server /usr/local/bin/lemmy_server

FROM debian:trixie-slim

# libpq5 is linked by the binary (libssl3t64 comes with it and is listed for
# clarity), ca-certificates for any https egress, curl for the compose
# healthcheck and TestEgress_PeerContainerHasNoRouteOut, which also runs
# getent (libc-bin, part of the base image) in this container.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq5 libssl3t64 ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/bin/lemmy_server /usr/local/bin/lemmy_server

RUN useradd -m -u 1000 lemmy
USER lemmy

ENTRYPOINT ["lemmy_server"]
# lemmy10.hjson binds port 80 (portless federation ids).
EXPOSE 80
STOPSIGNAL SIGTERM
