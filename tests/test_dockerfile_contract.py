"""Static regression tests for the repository-owned runtime image."""

import re
import shlex
from pathlib import Path


ROOT = Path(__file__).parent.parent
DOCKERFILE = (ROOT / "Dockerfile").read_text()
BUILD_SCRIPT = (ROOT / "scripts" / "build-image.sh").read_text()
RELEASE_WORKFLOW = (ROOT / ".github" / "workflows" / "release.yml").read_text()
SENSITIVE_ENV = re.compile(r"(?:PASSWORD|USERNAME|SECRET|TOKEN|CREDENTIAL|PRIVATE_KEY)(?:$|_)")


def _instructions() -> list[str]:
    instructions: list[str] = []
    parts: list[str] = []
    for raw_line in DOCKERFILE.splitlines():
        line = raw_line.strip()
        if not parts and (not line or line.startswith("#")):
            continue
        continued = line.endswith("\\")
        parts.append(line.removesuffix("\\").rstrip())
        if not continued:
            instructions.append(" ".join(parts))
            parts.clear()
    return instructions


def test_image_installs_only_the_hashed_export_and_staged_wheels() -> None:
    builder_runs = " ".join(line for line in _instructions() if line.startswith("RUN "))
    installs = [command.strip() for command in builder_runs.split("&&") if "uv pip install" in command]
    assert len(installs) == 2
    assert "--require-hashes --only-binary :all: --requirements /wheels/requirements.txt" in installs[0]
    assert installs[1].endswith("--no-deps /wheels/*.whl")


def test_image_recipe_checks_the_installed_set_against_the_lock() -> None:
    recipe = (ROOT / "Justfile").read_text().split("image: prepare-runtime-wheel\n", 1)[1].split("\n\n", 1)[0]
    assert "scripts/check_image_deps.py musicbrainz-sql-loader:local" in recipe


def test_image_metadata_uses_repository_name() -> None:
    assert 'org.opencontainers.image.title="musicbrainz-sql-loader"' in DOCKERFILE
    assert "github.com/groovemap-music/musicbrainz-sql-loader" in DOCKERFILE


def test_local_and_published_images_use_repository_name() -> None:
    assert "--tag musicbrainz-sql-loader:local" in BUILD_SCRIPT
    assert "repository-name: musicbrainz-sql-loader" in RELEASE_WORKFLOW


def test_isolated_build_config_keeps_operator_cli_plugins() -> None:
    # The temp config must point at the operator's cli-plugins dir, or buildx is invisible and
    # docker silently uses the legacy builder (which cannot cross-build for linux/amd64 on arm64).
    assert '"cliPluginsExtraDirs": [sys.argv[2]]' in BUILD_SCRIPT
    assert 'operator_docker_config="${DOCKER_CONFIG:-${HOME}/.docker}"' in BUILD_SCRIPT
    assert '"${operator_docker_config}/cli-plugins"' in BUILD_SCRIPT
    # Only the plugin directory is written: no credential helper, auths or other config leak in.
    assert "credsStore" not in BUILD_SCRIPT
    assert '"auths"' not in BUILD_SCRIPT
    assert BUILD_SCRIPT.count("json.dumps(") == 1


def test_build_uses_buildx_and_fails_loudly_without_it() -> None:
    version_check = BUILD_SCRIPT.index("buildx version")
    build = BUILD_SCRIPT.index("buildx build --load")
    assert version_check < build
    assert 'docker --config "${docker_config}" build ' not in BUILD_SCRIPT


def test_runtime_user_is_numeric_and_non_root() -> None:
    users = [line.removeprefix("USER ") for line in _instructions() if line.startswith("USER ")]
    assert users
    assert users[-1] in {"1000:1000", "${UID}:${GID}"}


def test_healthcheck_uses_exec_form() -> None:
    healthchecks = [line for line in _instructions() if line.startswith("HEALTHCHECK ")]
    assert healthchecks
    assert 'CMD ["' in healthchecks[0]


def test_health_port_defaults_to_role_port_and_healthcheck_honours_override() -> None:
    instructions = _instructions()
    assert "EXPOSE 8002" in instructions
    healthcheck = next(line for line in instructions if line.startswith("HEALTHCHECK "))
    assert "os.environ.get('HEALTH_PORT', '8002')" in healthcheck


def test_image_does_not_persist_credential_placeholders() -> None:
    for instruction in _instructions():
        if instruction.startswith("ENV "):
            keys = (assignment.split("=", 1)[0] for assignment in shlex.split(instruction.removeprefix("ENV ")))
            assert not [key for key in keys if SENSITIVE_ENV.search(key)]
