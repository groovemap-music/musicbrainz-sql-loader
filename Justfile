set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

setup:
    just hygiene --fetch
    uv sync --dev --frozen

source-check: format-check lint contract-check docs-check automation-pin-shape (hygiene "--base" "origin/main")

format-check:
    uv run ruff format --check .

lint:
    uv run ruff check .

contract-check:
    uv run python scripts/check-contracts.py

# Fail when README, CHANGELOG, docs/ or the package source use a private host name, tracker id or repository name.
docs-check:
    uv run python scripts/check_public_docs.py

secret-scan:
    gitleaks git --redact --no-banner
    gitleaks dir . --redact --no-banner

# Offline: every automation pin is '@<40 lowercase hex> # vX.Y.Z' (scripts/check_automation_pin.py fails closed).
automation-pin-shape:
    python3 -I -B scripts/check_automation_pin.py

# Network: also check each pinned SHA is the commit its tag peels to on the automation repository. CI runs this as "Automation pin".
automation-pin:
    python3 -I -B scripts/check_automation_pin.py --verify

# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    # The pin is read, and for --fetch verified against its release tag, by the repository's own verifier
    # before any automation code is fetched or run. Only a verified full SHA reaches `git fetch`.
    verify=()
    if [[ "${1:-}" == --fetch ]]; then verify=(--verify); fi
    pin="$(python3 -I -B scripts/check_automation_pin.py ${verify[@]+"${verify[@]}"} --print-sha reusable-ci.yml)"
    if [[ ! "$pin" =~ ^[0-9a-f]{40}$ ]]; then
      echo "ERROR .github/workflows/*.yml must pin reusable-ci.yml to exactly one full commit SHA" >&2
      exit 2
    fi
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/verified-$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      if [[ ! -s "$script" ]]; then
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"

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
