# PieFed v1.8.8 for the piefed e2e lane, built from the upstream source at
# the pinned commit and following upstream's Dockerfile (piefed Dockerfile):
# a python:3.13-slim builder that pip-installs requirements.txt into /venv,
# and a python:3.13-slim runtime with the same apt packages, the app copied
# to /app and owned by the `python` user.
#
# Differences from upstream, all for the lane:
# - The source is fetched here by its pinned commit, never by tag (the build
#   context is this directory), so an upstream tag move cannot affect the build.
# - No supercronic download: the lane runs no cron (CRON=false upstream too),
#   and nothing at runtime may reach the internet anyway.
# - No gunicorn: the lane runs the Flask development server (FLASK_DEBUG=1,
#   FLASK_ENV=development), which is what turns off PieFed's private-address
#   fetch block (piefed app/utils.py is_invalid_get_request_uri) and runs
#   federation sends inline instead of through celery
#   (piefed app/activitypub/signature.py:85).
# - entrypoint.sh here replaces upstream's: it only builds the CA bundle that
#   makes PieFed trust handle-tls's local CA, then runs the compose command.
#   The compose command (docker-compose.e2e.yml, service piefed) does the
#   database setup and never runs populate_community_search, which fetches a
#   community list from the internet (piefed entrypoint.sh:8).
# - e2e_piefed.py adds the lane's deterministic admin (see that file).

FROM python:3.13-slim AS source

RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# PieFed v1.8.8, fetched by commit, not by tag, so an upstream tag move
# cannot change or break the build.
ARG PIEFED_COMMIT=c30e4e518a1653a28b0db103f131d8305b047655
RUN git init -q /src \
    && git -C /src fetch -q --depth 1 https://codeberg.org/rimu/pyfedi.git ${PIEFED_COMMIT} \
    && git -C /src checkout -q FETCH_HEAD \
    && test "$(git -C /src rev-parse HEAD)" = "${PIEFED_COMMIT}" \
    && rm -rf /src/.git

FROM python:3.13-slim AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libc6-dev \
    libpq-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

RUN python -m venv /venv
ENV PATH="/venv/bin:$PATH"

COPY --from=source /src/requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip,id=pip-py313-slim-piefed-e2e \
    pip install -r /tmp/requirements.txt

FROM python:3.13-slim AS runtime

RUN adduser --disabled-password --gecos "" python

# Upstream's runtime packages. curl also serves the compose healthcheck and
# TestEgress_PeerContainerHasNoRouteOut (which runs getent from libc-bin,
# part of the base image).
RUN apt-get update && apt-get install -y --no-install-recommends \
    tini \
    curl \
    ca-certificates \
    procps \
    postgresql-client \
    tesseract-ocr \
    tesseract-ocr-eng \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /venv /venv
ENV PATH="/venv/bin:$PATH"

COPY --from=source --chown=python:python /src /app
COPY --chown=python:python entrypoint.sh /app/e2e-entrypoint.sh
COPY --chown=python:python e2e_piefed.py /app/e2e_piefed.py

WORKDIR /app

RUN pybabel compile -d app/translations || true
RUN chmod u+x /app/e2e-entrypoint.sh

USER python
EXPOSE 5000
ENV FLASK_APP=pyfedi.py

ENTRYPOINT ["/usr/bin/tini", "--", "/app/e2e-entrypoint.sh"]
