set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

setup:
    uv sync --dev --frozen

source-check: format-check lint contract-check

format-check:
    uv run ruff format --check .

lint:
    uv run ruff check .

contract-check:
    uv run python scripts/check-contracts.py

secret-scan:
    gitleaks git --redact --no-banner
    gitleaks dir . --redact --no-banner

check: source-check typecheck coverage secret-scan build install-check license-check bump-preview

format:
    uv run ruff format .
    uv run ruff check --fix .

typecheck:
    uv run mypy

test:
    uv run pytest -m "not integration" --cov=brainztableinator --cov-report=term-missing --cov-report=xml

coverage: test

# Starts a pinned disposable PostgreSQL container unless TEST_DATABASE_URL points
# at an existing disposable database. This lane is intentionally outside `check`.
# It deselects `parity`, which needs a second engine.
test-integration:
    bash scripts/test-integration.sh
    bash scripts/test-admission-integration.sh

# Owned RabbitMQ/PostgreSQL controls for shared database admission. This lane starts both
# disposable services itself and denies RabbitMQ global QoS. Outside `check`, but `test-integration` runs it, so CI does.
test-admission-integration:
    bash scripts/test-admission-integration.sh

# Cross-store parity against musicbrainz-graph-enricher: the same fixture events into
# this loader's PostgreSQL and the enricher's Neo4j, then a per-edge-label comparison
# of the two graphs. Starts both pinned containers and removes them, and their
# anonymous volumes, on the way out. Outside `check` because it is the one lane that
# needs Neo4j; CI runs it as the `parity` job on every PR and push to main. Documented in
# docs/store-parity.md.
test-parity:
    bash scripts/test-parity.sh

# Write-path benchmark: the real record processor into a disposable PostgreSQL (random loopback
# port, removed with its volume on exit). Opt-in and outside `check`. Arguments pass through, for
# example `just bench-write --records 5000 --latency-ms 1`. Documented in docs/write-benchmark.md.
bench-write *args:
    bash scripts/bench-write.sh {{args}}

build:
    uv build --out-dir dist --clear

install-check: build
    bash scripts/install-check.sh

license-check:
    uv run python scripts/check-license.py
    uv run pip-licenses --fail-on "GPL-2.0-only;GPL-3.0-only;AGPL-3.0-only"

audit:
    uv run pip-audit

prepare-runtime-wheel:
    bash scripts/prepare-runtime-wheel.sh

image: prepare-runtime-wheel
    bash scripts/build-image.sh
    uv run python scripts/check_image_deps.py musicbrainz-sql-loader:local
    docker run --rm --entrypoint /app/.venv/bin/python musicbrainz-sql-loader:local -c 'import brainztableinator.brainztableinator'
    test "$(docker run --rm --entrypoint /usr/bin/id musicbrainz-sql-loader:local -u):$(docker run --rm --entrypoint /usr/bin/id musicbrainz-sql-loader:local -g)" = "1000:1000"

bump-preview:
    uv run python scripts/check_bump_preview.py

# Update local version metadata and changelog only; do not commit, tag, push, or publish.
# scripts/bump_keeping_release_notes.py is vendored unmodified from groovemap-music/automation@d55ef787d397054b781473162aa6d475a9f376d9.
# It keeps the hand-written `## Unreleased` notes under the new version as `### Release notes`.
bump:
    uv run python scripts/bump_keeping_release_notes.py
    uv lock

release-dry-run: check
    bash scripts/release-dry-run.sh
