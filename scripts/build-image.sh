#!/usr/bin/env bash
set -euo pipefail

docker_config="$(mktemp -d)"
trap 'rm -rf "${docker_config}"' EXIT
# The isolated config keeps the operator's credential helper and auths out of the build.
# Docker only searches <config>/cli-plugins and system directories for CLI plugins, so an
# empty config hides the operator's buildx (Homebrew links it into ~/.docker/cli-plugins) and
# docker silently falls back to the legacy builder, which cannot cross-build. Point the
# isolated config at the same plugin directory the operator's config would use. Nothing else
# is copied across.
operator_docker_config="${DOCKER_CONFIG:-${HOME}/.docker}"
uv run python - "${docker_config}/config.json" "${operator_docker_config}/cli-plugins" <<'PY'
import json
import sys
from pathlib import Path

Path(sys.argv[1]).write_text(json.dumps({"cliPluginsExtraDirs": [sys.argv[2]]}) + "\n")
PY
active_context="$(docker context ls --format '{{if .Current}}{{.Name}}{{end}}' | sed -n '1p')"
docker_host="$(docker context inspect "${active_context}" --format '{{.Endpoints.docker.Host}}')"

# Fail loudly rather than fall back to the legacy builder, which cannot cross-build.
DOCKER_HOST="${docker_host}" docker --config "${docker_config}" buildx version >/dev/null

DOCKER_HOST="${docker_host}" docker --config "${docker_config}" buildx build --load \
  --tag musicbrainz-sql-loader:local .
