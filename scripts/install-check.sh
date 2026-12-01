#!/usr/bin/env bash
set -euo pipefail

bash scripts/prepare-runtime-wheel.sh
loader_tmp="$(mktemp -d)"
trap 'rm -rf "${loader_tmp}"' EXIT

uv venv "${loader_tmp}/venv"
uv pip install --no-config --python "${loader_tmp}/venv/bin/python" --require-hashes --requirements .build/requirements.txt
uv pip install --no-config --python "${loader_tmp}/venv/bin/python" --no-deps .build/runtime/*.whl dist/*.whl
uv pip check --python "${loader_tmp}/venv/bin/python"
"${loader_tmp}/venv/bin/python" -c 'import brainztableinator.brainztableinator; import brainztableinator.config'
