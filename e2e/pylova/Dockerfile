# PyLova v0.3.0 for the pylova e2e lane, built from the upstream source at
# the pinned commit and following upstream's Dockerfile (pylova Dockerfile):
# one python:3.13-alpine stage with its apk packages, requirements.txt and
# gunicorn pip-installed, a `python` user, the app copied to /app and owned by
# it, and the translations compiled.
#
# The build context is e2e/ (docker-compose.e2e.yml, service pylova), so this
# image copies the piefed lane's e2e_piefed.py and entrypoint.sh unchanged:
# PyLova is a fork of PieFed and every model and function the script uses
# exists in it with the same meaning.
#
# Differences from upstream, all for the lane:
# - The source is fetched by its pinned commit in a stage of its own, never by
#   tag, so an upstream tag move cannot change or break the build.
# - curl, for the compose healthcheck and TestEgress_PeerContainerHasNoRouteOut
#   (getent is musl's, part of the base image), and tini, which reaps the
#   children of the compose command.
# - entrypoint.sh (e2e/piefed/entrypoint.sh) replaces upstream's: it only
#   builds the CA bundle that makes PyLova trust handle-tls's local CA, then
#   runs the compose command. The compose command (docker-compose.e2e.yml,
#   service pylova) does the database setup and never runs
#   populate_community_search, which fetches a community list from the
#   internet (pylova entrypoint.sh:9, app/cli.py:1066).
# - e2e_wsgi.py is the module gunicorn serves: PyLova's own app with its
#   Flask-Limiter instance switched off (see that file). Upstream serves
#   pyfedi:app with the same gunicorn.conf.py and --preload.
# - e2e_piefed.py adds the lane's deterministic admin and the seeder commands
#   (see that file).
# - No `--platform=$BUILDPLATFORM` on the stage: the image is built for the
#   platform it runs on, as every other lane image is.
# - No entrypoint_celery.sh or entrypoint_async.sh chmod: the lane runs no
#   celery worker and no async server.

FROM python:3.13-alpine AS source

RUN apk add --no-cache git

# PyLova v0.3.0, fetched by commit, not by tag: upstream re-pointed v0.3.0
# in December 2026 from e8a7b77 to 56716d5, and the conformance fixtures
# under internal/ap/testdata/pylova-0.3.0 record e8a7b77's behaviour.
ARG PYLOVA_COMMIT=e8a7b77282d590276ac541c3510fca9c36e878c2
RUN git init -q /src \
    && git -C /src fetch -q --depth 1 https://codeberg.org/quokkau/PyLova.git ${PYLOVA_COMMIT} \
    && git -C /src checkout -q FETCH_HEAD \
    && test "$(git -C /src rev-parse HEAD)" = "${PYLOVA_COMMIT}" \
    && rm -rf /src/.git

FROM python:3.13-alpine AS builder

RUN adduser -D python

RUN apk add --no-cache pkgconfig gcc python3-dev musl-dev tesseract-ocr tesseract-ocr-data-eng postgresql-client bash \
    curl tini

RUN --mount=type=cache,target=/root/.cache/pip,id=pip-py313-alpine-pylova-e2e \
    --mount=type=bind,from=source,source=/src/requirements.txt,target=/tmp/requirements.txt \
    pip3 install -r /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip,id=pip-py313-alpine-pylova-e2e \
    pip3 install gunicorn

COPY --from=source --chown=python:python /src /app
COPY --chown=python:python piefed/entrypoint.sh /app/e2e-entrypoint.sh
COPY --chown=python:python piefed/e2e_piefed.py /app/e2e_piefed.py
COPY --chown=python:python pylova/e2e_wsgi.py /app/e2e_wsgi.py

WORKDIR /app

RUN pybabel compile -d app/translations || true

RUN chmod u+x /app/e2e-entrypoint.sh

USER python
EXPOSE 5000
ENV FLASK_APP=pyfedi.py

ENTRYPOINT ["/sbin/tini", "--", "/app/e2e-entrypoint.sh"]
