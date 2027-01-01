"""The runtime this service requires is the runtime every pin and record names.

`override-dependencies` in pyproject.toml replaces this project's own `groovemap-runtime`
requirement when uv resolves, so a stale dependency line passes every local check and fails only
when the image runs `uv pip check`. These tests read the dependency line and compare it with each
other place that names the runtime.
"""

import json
import re
import tomllib
from pathlib import Path


ROOT = Path(__file__).parent.parent
REQUIREMENT = re.compile(r"^groovemap-runtime(?:\[[^\]]*\])?==(?P<version>[^\s;]+)$")
COMMIT = re.compile(r"[0-9a-f]{40}")


def _pyproject() -> dict:
    with (ROOT / "pyproject.toml").open("rb") as source:
        return tomllib.load(source)


def _dependency_line() -> str:
    lines = [line for line in _pyproject()["project"]["dependencies"] if line.startswith("groovemap-runtime")]
    assert len(lines) == 1
    return lines[0]


def _required_version() -> str:
    match = REQUIREMENT.match(_dependency_line())
    assert match, f"the runtime dependency must be pinned with ==: {_dependency_line()}"
    return match["version"]


def _locked_runtime() -> dict:
    with (ROOT / "uv.lock").open("rb") as source:
        packages = tomllib.load(source)["package"]
    (runtime,) = [package for package in packages if package["name"] == "groovemap-runtime"]
    return runtime


def test_dependency_line_names_the_locked_version() -> None:
    assert _locked_runtime()["version"] == _required_version()


def test_source_rev_matches_record_lock_override_and_wheel_guard() -> None:
    pyproject = _pyproject()
    rev = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]["rev"]
    assert COMMIT.fullmatch(rev)
    assert json.loads((ROOT / "contracts/runtime/compatibility.json").read_text())["runtime_commit"] == rev
    assert _locked_runtime()["source"]["git"].endswith(f"?rev={rev}#{rev}")
    overrides = [line for line in pyproject["tool"]["uv"].get("override-dependencies", []) if line.startswith("groovemap-runtime")]
    assert all(line.endswith(f"@{rev}") for line in overrides)
    assert f'expected="{rev}"' in (ROOT / "scripts/prepare-runtime-wheel.sh").read_text()


def test_override_keeps_the_extras_of_the_dependency_line() -> None:
    extras = re.search(r"\[([^\]]*)\]", _dependency_line())
    assert extras
    wanted = sorted(extras[1].split(","))
    for override in _pyproject()["tool"]["uv"].get("override-dependencies", []):
        if override.startswith("groovemap-runtime"):
            found = re.match(r"groovemap-runtime\[([^\]]*)\]", override)
            assert found
            assert sorted(found[1].split(",")) == wanted
