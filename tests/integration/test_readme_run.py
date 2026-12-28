"""Run the README's "Run it locally" commands against throwaway containers.

The documented commands are executed as written, in order. Only what would collide on a shared
machine is substituted: the container names (made unique) and the published host ports (made
free). It pulls nothing: the pinned images must already be present, else the test skips.
"""

import os
import re
import shutil
import signal
import socket
import subprocess
import time
import uuid
from typing import TYPE_CHECKING

import pytest

from tests.test_readme_run import ROOT, readme_blocks


if TYPE_CHECKING:
    from collections.abc import Iterator


pytestmark = pytest.mark.integration


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _docker(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=False, timeout=120)


def _sh(script: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["bash", "-euo", "pipefail", "-c", script], cwd=ROOT, env=env, capture_output=True, text=True, check=False, timeout=240)


@pytest.fixture
def local_run() -> Iterator[dict[str, object]]:
    if shutil.which("docker") is None:
        pytest.skip("Docker is required")
    blocks = readme_blocks()
    for image in re.findall(r"^docker run .* (\S+@sha256:[0-9a-f]{64})$", blocks["services"], flags=re.MULTILINE):
        if _docker("image", "inspect", image).returncode != 0:
            pytest.skip(f"{image} is not present locally; this test pulls nothing")
    suffix = uuid.uuid4().hex[:8]
    ports = {"5432": str(_free_port()), "5672": str(_free_port())}

    def adapt(script: str) -> str:
        script = script.replace("msl-postgres", f"msl-postgres-{suffix}").replace("msl-rabbitmq", f"msl-rabbitmq-{suffix}")
        for container, host in ports.items():
            script = script.replace(f"127.0.0.1:{container}:{container}", f"127.0.0.1:{host}:{container}")
        return script

    env = {
        **{k: v for k, v in os.environ.items() if k.startswith(("PATH", "HOME", "VIRTUAL_ENV", "UV_", "TMPDIR"))},
        "POSTGRES_PORT": ports["5432"],
        "RABBITMQ_PORT": ports["5672"],
        "HEALTH_PORT": str(_free_port()),
        "UV_OFFLINE": "1",
    }
    try:
        yield {"blocks": {name: adapt(text) for name, text in blocks.items()}, "env": env, "suffix": suffix}
    finally:
        _docker("rm", "--force", "--volumes", f"msl-postgres-{suffix}", f"msl-rabbitmq-{suffix}")


def test_documented_commands_load_one_artist(local_run: dict[str, object]) -> None:
    blocks: dict[str, str] = local_run["blocks"]  # type: ignore[assignment]
    env: dict[str, str] = local_run["env"]  # type: ignore[assignment]
    log = ROOT / ".readme-run-loader.log"

    services = _sh(blocks["services"], env)
    assert services.returncode == 0, services.stderr
    schema = _sh(blocks["schema"], env)
    assert schema.returncode == 0, schema.stdout + schema.stderr
    assert "0 failures" in schema.stdout

    # The loader block is long-running; it uses the variables the schema block exported.
    exports = "\n".join(line for line in blocks["schema"].splitlines() if line.startswith("export "))
    with log.open("w") as sink:
        loader = subprocess.Popen(
            ["bash", "-euo", "pipefail", "-c", f"{exports}\n{blocks['loader']}"],
            cwd=ROOT,
            env=env,
            stdout=sink,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        deadline = time.monotonic() + 60
        while "started!" not in log.read_text() and time.monotonic() < deadline:
            assert loader.poll() is None, log.read_text()
            time.sleep(0.5)
        assert "started!" in log.read_text(), log.read_text()

        queries = [line for line in blocks["publish"].splitlines() if "psql" in line]
        query = queries[0]
        publish = _sh(f"{exports}\n{blocks['publish']}", env)
        assert publish.returncode == 0, publish.stdout + publish.stderr
        rows = ""
        deadline = time.monotonic() + 30
        while "Nirvana" not in rows and time.monotonic() < deadline:
            rows = _sh(query, env).stdout
            time.sleep(1)
        assert "Nirvana" in rows, log.read_text()
        assert "(1 row)" in rows
        assert "20261201" in rows
        children = "".join(_sh(line, env).stdout for line in queries[1:])
        assert "member of band" in children
        assert "official homepage" in children
    finally:
        os.killpg(loader.pid, signal.SIGINT)
        loader.wait(timeout=60)
        log.unlink(missing_ok=True)

    cleanup = _sh(blocks["cleanup"], env)
    assert cleanup.returncode == 0, cleanup.stderr
    suffix = local_run["suffix"]
    assert _docker("ps", "--all", "--quiet", "--filter", f"name={suffix}").stdout.strip() == ""
