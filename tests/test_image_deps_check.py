"""The image dependency check must reject every way an image can drift from uv.lock."""

import importlib.util
from pathlib import Path

import pytest


ROOT = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("check_image_deps", ROOT / "scripts" / "check_image_deps.py")
assert SPEC is not None
assert SPEC.loader is not None
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

LOCK = """
[[package]]
name = "groovemap-musicbrainz-sql-loader"
version = "1.2.3"

[[package]]
name = "groovemap-runtime"
version = "0.1.0"
"""
EXPORT = """
orjson==3.13.0
groovemap-runtime @ git+https://example.invalid/python-libraries.git@abc
psycopg-binary==3.3.5 ; implementation_name != 'pypy'
tzdata==2026.3 ; sys_platform == 'win32'
"""
LINUX = {"implementation_name": "cpython", "sys_platform": "linux"}
EXPECTED = {
    "groovemap-musicbrainz-sql-loader": "1.2.3",
    "groovemap-runtime": "0.1.0",
    "orjson": "3.13.0",
    "psycopg-binary": "3.3.5",
}


def _installed(**changes: str | None) -> list[list[str]]:
    distributions: dict[str, str | None] = {**EXPECTED, **{name.replace("_", "-"): version for name, version in changes.items()}}
    return [[name, version] for name, version in distributions.items() if version is not None]


def test_expected_set_honours_markers_and_versions_git_sources_from_the_lock() -> None:
    assert check.expected_distributions(EXPORT, LOCK, LINUX) == EXPECTED


def test_an_unpinned_export_line_is_refused() -> None:
    with pytest.raises(ValueError, match="not an exact pin"):
        check.expected_distributions("orjson>=3", LOCK, LINUX)


def test_the_locked_set_passes() -> None:
    assert check.compare(EXPECTED, _installed()) == []


@pytest.mark.parametrize(
    ("installed", "message"),
    [
        (_installed(orjson="3.13.1"), "orjson: installed 3.13.1 but uv.lock pins 3.13.0"),
        (_installed(orjson=None), "locked distribution not installed: orjson==3.13.0"),
        (_installed(neo4j="6.3.1"), "installed distribution not in the locked set: neo4j==6.3.1"),
        ([*_installed(), ["ORJSON", "3.13.0"]], "distribution installed more than once: orjson (3.13.0, 3.13.0)"),
    ],
)
def test_drift_is_reported(installed: list[list[str]], message: str) -> None:
    assert check.compare(EXPECTED, installed) == [message]
