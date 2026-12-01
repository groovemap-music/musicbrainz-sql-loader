# syntax=docker/dockerfile:1@sha256:bde3983e9c939224420ddaf6b784cc30e09b035a4dea01f581230c50809f372e

ARG PYTHON_IMAGE=python:3.14.7-slim@sha256:cad9a2c871761c413caa6fdd6441c783451e740a48aaeba60ae62a8b53525ef6

FROM ${PYTHON_IMAGE} AS builder

RUN pip install --no-cache-dir uv==0.13.7
WORKDIR /app

# `just prepare-runtime-wheel` stages these from uv.lock. Nothing is resolved here: third-party
# distributions come only from the hash-pinned export (wheels only, so no unpinned build backend
# is fetched), and the first-party wheels are installed without dependency resolution.
COPY .build/requirements.txt /wheels/
COPY .build/runtime/*.whl .build/project/*.whl /wheels/

RUN uv venv /app/.venv && \
    uv pip install --no-config --python /app/.venv/bin/python --require-hashes --only-binary :all: --requirements /wheels/requirements.txt && \
    uv pip install --no-config --python /app/.venv/bin/python --no-deps /wheels/*.whl && \
    find /app/.venv -type f -name '*.py[co]' -delete && \
    find /app/.venv -type d -name __pycache__ -prune -exec rm -rf '{}' +

FROM ${PYTHON_IMAGE}

ARG BUILD_DATE
ARG BUILD_VERSION=0.1.0
ARG VCS_REF

LABEL org.opencontainers.image.title="musicbrainz-sql-loader" \
      org.opencontainers.image.description="Load the complete MusicBrainz catalog into PostgreSQL" \
      org.opencontainers.image.authors="Robert Wlodarczyk <robert@simplicityguy.com>" \
      org.opencontainers.image.url="https://groovemap.music" \
      org.opencontainers.image.documentation="https://github.com/groovemap-music/musicbrainz-sql-loader/blob/main/README.md" \
      org.opencontainers.image.source="https://github.com/groovemap-music/musicbrainz-sql-loader" \
      org.opencontainers.image.vendor="GrooveMap" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${BUILD_VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.base.name="docker.io/library/python:3.14.7-slim"

RUN groupadd --gid 1000 groovemap && \
    useradd --uid 1000 --gid groovemap --create-home --shell /usr/sbin/nologin groovemap && \
    mkdir -p /app /logs && \
    chown -R 1000:1000 /app /logs

WORKDIR /app
COPY --from=builder --chown=1000:1000 /app/.venv /app/.venv

ENV HOME=/home/groovemap \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"

EXPOSE 8002
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD ["/app/.venv/bin/python", "-c", "import os; from urllib.request import urlopen; urlopen('http://127.0.0.1:' + os.environ.get('HEALTH_PORT', '8002') + '/health', timeout=5).read()"]

USER 1000:1000
ENTRYPOINT ["/app/.venv/bin/musicbrainz-sql-loader"]
