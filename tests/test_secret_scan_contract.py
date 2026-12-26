"""The secret scan must actually detect secrets: an empty gitleaks config has zero rules and finds nothing."""

import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).parent.parent


def test_no_tracked_tool_config_is_empty() -> None:
    for name in (".gitleaks.toml", ".cz.toml"):
        path = ROOT / name
        assert not path.exists() or path.read_text().strip(), f"{name} is empty; delete it or configure it"


def test_secret_scan_finds_a_generated_secret(tmp_path: Path) -> None:
    gitleaks = shutil.which("gitleaks")
    if gitleaks is None:
        pytest.skip("gitleaks is not installed")
    # Built at test time so no secret-shaped literal is committed.
    key = "".join(["AKIA", "QYLPMN5HHHFPZAKR"])  # joined at runtime so bytecode holds no whole key
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    (scratch / "leak.txt").write_text(f'token = "{key}"\n')
    config = ROOT / ".gitleaks.toml"
    command = [gitleaks, "dir", str(scratch), "--no-banner", "--redact"]
    if config.is_file():
        command += ["--config", str(config)]
    result = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603 - fixed argv, no shell
    assert "leaks found" in result.stderr + result.stdout, "the secret scan is blind to a planted secret"
