"""Check that a runtime image holds exactly the distributions uv.lock says it should.

The expected set is derived on the host from the checked-out lock (`uv export --frozen
--no-dev`), never from anything baked into the image, with environment markers evaluated for
the image's own interpreter. The check fails when a locked distribution is missing or at
another version, when an unlocked or duplicated distribution is installed, or when
`pip check` reports a broken requirement.
"""

import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

from packaging.requirements import Requirement


ROOT = Path(__file__).resolve().parents[1]
PROJECT = "groovemap-musicbrainz-sql-loader"
VENV_PYTHON = "/app/.venv/bin/python"
# The venv ships without pip, so the base interpreter's pip inspects it.
BASE_PYTHON = "/usr/local/bin/python"
# Runs inside the image: its PEP 508 marker environment and every installed distribution.
PROBE = """
import json, os, platform, sys
from importlib import metadata

info = sys.implementation.version
version = f"{info.major}.{info.minor}.{info.micro}"
if info.releaselevel != "final":
    version += info.releaselevel[0] + str(info.serial)
print(json.dumps({
    "environment": {
        "implementation_name": sys.implementation.name,
        "implementation_version": version,
        "os_name": os.name,
        "platform_machine": platform.machine(),
        "platform_python_implementation": platform.python_implementation(),
        "platform_release": platform.release(),
        "platform_system": platform.system(),
        "platform_version": platform.version(),
        "python_full_version": platform.python_version(),
        "python_version": ".".join(platform.python_version_tuple()[:2]),
        "sys_platform": sys.platform,
    },
    "distributions": [[d.metadata["Name"], d.version] for d in metadata.distributions()],
}))
"""


def normalize(name: str) -> str:
    """Return a normalized Python distribution name."""
    return re.sub(r"[-_.]+", "-", name).lower()


def locked_versions(lock_text: str) -> dict[str, set[str]]:
    """Map every package in uv.lock to the versions the lock records for it."""
    versions: dict[str, set[str]] = {}
    for package in tomllib.loads(lock_text)["package"]:
        versions.setdefault(normalize(package["name"]), set()).add(package["version"])
    return versions


def expected_distributions(export_text: str, lock_text: str, environment: dict[str, str]) -> dict[str, str]:
    """Return the name-to-version set the lock requires in an image with this environment."""
    versions = locked_versions(lock_text)

    def only_version(name: str) -> str:
        found = versions.get(name, set())
        if len(found) != 1:
            raise ValueError(f"uv.lock records no single version for {name}: {sorted(found)}")
        return next(iter(found))

    expected = {PROJECT: only_version(PROJECT)}
    for raw in export_text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        requirement = Requirement(line)
        if requirement.marker is not None and not requirement.marker.evaluate(environment):
            continue
        name = normalize(requirement.name)
        if requirement.url is not None:
            # A git source is exported as a URL; the lock still records its version.
            expected[name] = only_version(name)
            continue
        pins = [specifier.version for specifier in requirement.specifier if specifier.operator == "=="]
        if len(pins) != 1:
            raise ValueError(f"export line is not an exact pin: {line!r}")
        expected[name] = pins[0]
    return expected


def compare(expected: dict[str, str], installed: list[list[str]]) -> list[str]:
    """Describe every difference between the locked set and the installed distributions."""
    errors: list[str] = []
    found: dict[str, str] = {}
    for raw_name, version in installed:
        name = normalize(raw_name)
        if name in found:
            errors.append(f"distribution installed more than once: {name} ({found[name]}, {version})")
        found[name] = version
    for name, version in sorted(expected.items()):
        if name not in found:
            errors.append(f"locked distribution not installed: {name}=={version}")
        elif found[name] != version:
            errors.append(f"{name}: installed {found[name]} but uv.lock pins {version}")
    errors.extend(f"installed distribution not in the locked set: {name}=={found[name]}" for name in sorted(found.keys() - expected.keys()))
    return errors


def _run(command: list[str]) -> subprocess.CompletedProcess[str]:
    executable = shutil.which(command[0])
    if executable is None:
        raise RuntimeError(f"{command[0]} is required to check the image")
    return subprocess.run(  # noqa: S603 -- fixed argv, executable resolved from the operator's PATH
        [executable, *command[1:]],
        cwd=ROOT,
        capture_output=True,
        check=False,
        text=True,
        timeout=300,
    )


def _output(command: list[str]) -> str:
    result = _run(command)
    if result.returncode != 0:
        raise RuntimeError(f"{' '.join(command[:3])} failed: {result.stderr.strip()}")
    return result.stdout


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print("usage: check_image_deps.py IMAGE", file=sys.stderr)
        return 2
    image = argv[0]
    export = _output(["uv", "export", "--frozen", "--no-dev", "--no-emit-project", "--no-hashes", "--no-header", "--no-annotate"])
    probe = json.loads(_output(["docker", "run", "--rm", "--entrypoint", VENV_PYTHON, image, "-I", "-c", PROBE]))
    expected = expected_distributions(export, (ROOT / "uv.lock").read_text(), probe["environment"])
    errors = compare(expected, probe["distributions"])
    pip_check = _run(["docker", "run", "--rm", "--entrypoint", BASE_PYTHON, image, "-m", "pip", "--python", VENV_PYTHON, "check"])
    if pip_check.returncode != 0:
        errors.extend(f"pip check: {line}" for line in (pip_check.stdout + pip_check.stderr).splitlines() if line.strip())
    for error in errors:
        print(f"FAIL {error}", file=sys.stderr)
    if errors:
        return 1
    machine = probe["environment"]["platform_machine"]
    print(f"OK {image} ({machine}) holds exactly the {len(expected)} distributions locked in uv.lock; pip check is clean")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
