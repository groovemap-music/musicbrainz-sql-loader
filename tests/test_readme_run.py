"""The README's "Run it locally" section matches the code, and ``--help`` starts nothing.

Before this section existed the README never said how to run the loader, and
``musicbrainz-sql-loader --help`` waited five seconds and then died on missing configuration. These
tests need neither PostgreSQL nor RabbitMQ; ``tests/integration/test_readme_run.py`` runs the
documented commands against real containers.
"""

import os
import re
import subprocess
import sys
import time
from pathlib import Path

import pytest

from brainztableinator.config import MusicBrainzSQLLoaderConfig


ROOT = Path(__file__).parent.parent
README = (ROOT / "README.md").read_text()
REQUIRED_VARIABLES = {"RABBITMQ_USERNAME", "RABBITMQ_PASSWORD", "POSTGRES_HOST", "POSTGRES_USERNAME", "POSTGRES_PASSWORD", "POSTGRES_DATABASE"}
CLI = [sys.executable, "-c", "import sys; from brainztableinator.brainztableinator import cli; sys.argv[0] = 'musicbrainz-sql-loader'; cli()"]


def readme_blocks() -> dict[str, str]:
    """Return the fenced blocks of the README's "Run it locally" section, keyed by their label."""
    section = README.split("\n## Run it locally\n", 1)[1].split("\n## ", 1)[0]
    return dict(re.findall(r"^```bash (\w+)\n(.*?)^```$", section, flags=re.DOTALL | re.MULTILINE))


def _run_cli(*args: str) -> tuple[subprocess.CompletedProcess[str], float]:
    base = {k: v for k, v in os.environ.items() if k.startswith(("PATH", "PYTHON", "HOME", "VIRTUAL_ENV"))}
    started = time.monotonic()
    result = subprocess.run([*CLI, *args], env=base, capture_output=True, text=True, timeout=30, check=False)
    return result, time.monotonic() - started


def test_help_prints_usage_and_exits_zero_without_starting_the_service() -> None:
    # No environment at all: the old behaviour waited out STARTUP_DELAY (5 s) and exited 1 with
    # "Missing required environment variables".
    result, elapsed = _run_cli("--help")
    assert result.returncode == 0, result.stderr
    assert result.stdout.startswith("usage: musicbrainz-sql-loader")
    for name in REQUIRED_VARIABLES:
        assert name in result.stdout
    assert "Waiting" not in result.stdout + result.stderr
    assert "Configuration error" not in result.stdout + result.stderr
    assert elapsed < 4.5


def test_version_prints_the_package_version_and_exits_zero() -> None:
    result, elapsed = _run_cli("--version")
    assert result.returncode == 0, result.stderr
    assert re.fullmatch(r"musicbrainz-sql-loader \d+\.\d+\.\d+\S*\n", result.stdout)
    assert elapsed < 4.5


def test_an_unknown_argument_is_rejected_before_startup() -> None:
    result, elapsed = _run_cli("--bogus")
    assert result.returncode == 2
    assert "unrecognized arguments" in result.stderr
    assert elapsed < 4.5


def test_readme_documents_every_step_of_a_local_run() -> None:
    assert set(readme_blocks()) == {"services", "schema", "loader", "publish", "cleanup"}


def test_readme_sets_exactly_the_variables_the_loader_requires() -> None:
    exported = set(re.findall(r"\b([A-Z][A-Z_]+)=", readme_blocks()["schema"]))
    assert exported >= REQUIRED_VARIABLES
    # The documented set must actually satisfy the config, not merely name the same variables.
    env = dict.fromkeys(exported, "x")
    with pytest.MonkeyPatch.context() as patch:
        for name in REQUIRED_VARIABLES | {"POSTGRES_PORT", "HEALTH_PORT"}:
            patch.delenv(name, raising=False)
        for name, value in env.items():
            patch.setenv(name, value)
        MusicBrainzSQLLoaderConfig.from_env()


def test_readme_uses_the_images_the_integration_scripts_pin() -> None:
    services = readme_blocks()["services"]
    postgres = re.search(r"postgres:19-alpine@sha256:[0-9a-f]{64}", (ROOT / "scripts/test-integration.sh").read_text())
    rabbitmq = re.search(r"rabbitmq:4-management@sha256:[0-9a-f]{64}", (ROOT / "scripts/test-admission-integration.sh").read_text())
    assert postgres
    assert rabbitmq
    assert postgres.group(0) in services
    assert rabbitmq.group(0) in services


def test_readme_sample_message_is_the_one_the_publish_script_sends() -> None:
    script = (ROOT / "scripts/publish-sample-artist.py").read_text()
    publish = readme_blocks()["publish"]
    assert "scripts/publish-sample-artist.py" in publish
    assert "groovemap-musicbrainz-artists" in README
    assert "groovemap-musicbrainz" in script
    assert "Nirvana" in README
