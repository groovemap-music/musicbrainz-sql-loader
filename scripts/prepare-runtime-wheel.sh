#!/usr/bin/env bash
set -euo pipefail

expected="c440b6f8c23850ab20eb2851d4603cb63a58ce91"
runtime_repo="${GROOVEMAP_RUNTIME_REPO:-../python-libraries}"
runtime_checkout=

runtime_is_valid() {
  [[ -d "${runtime_repo}/.git" ]] &&
    [[ "$(git -C "${runtime_repo}" rev-parse HEAD)" = "${expected}" ]] &&
    [[ -z "$(git -C "${runtime_repo}" status --short)" ]]
}

if ! runtime_is_valid; then
  if [[ -n "${GROOVEMAP_RUNTIME_REPO:-}" ]]; then
    echo "GROOVEMAP_RUNTIME_REPO must be a clean checkout at ${expected}." >&2
    exit 2
  fi
  runtime_checkout="$(mktemp -d)"
  case "${runtime_checkout}" in
  /tmp/* | /private/tmp/* | /var/folders/*) ;;
  *)
    echo "Unexpected temporary checkout path: ${runtime_checkout}" >&2
    exit 2
    ;;
  esac
  trap 'rm -rf -- "${runtime_checkout}"' EXIT
  runtime_repo="${runtime_checkout}/python-libraries"
  git clone --quiet --filter=blob:none --no-checkout \
    https://github.com/groovemap-music/python-libraries.git "${runtime_repo}"
  git -C "${runtime_repo}" checkout --quiet "${expected}"
fi

# Everything the image installs is staged here, so the Dockerfile resolves nothing: the
# hash-pinned third-party set exported from uv.lock, plus the two first-party wheels that
# have no registry hash. groovemap-runtime is a git source in the lock, so it is built from
# the pinned commit instead of appearing in the export.
mkdir -p .build/runtime .build/project
find .build/runtime .build/project -type f -name '*.whl' -delete
uv build --wheel --out-dir .build/runtime "${runtime_repo}"
uv build --wheel --out-dir .build/project .
uv export \
  --frozen \
  --no-dev \
  --no-emit-project \
  --no-emit-package groovemap-runtime \
  --output-file .build/requirements.txt \
  >/dev/null
