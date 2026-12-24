"""The README's account of what ``just check`` runs matches the Justfile's ``check`` dependencies."""

import re
from pathlib import Path


ROOT = Path(__file__).parent.parent
README = (ROOT / "README.md").read_text()
JUSTFILE = (ROOT / "Justfile").read_text()
OPT_IN = ["test-integration", "test-admission-integration", "test-parity", "bench-write"]


def recipe_dependencies(name: str) -> list[str]:
    match = re.search(rf"^{re.escape(name)}:(.*)$", JUSTFILE, flags=re.MULTILINE)
    assert match, f"no `{name}` recipe in the Justfile"
    return match.group(1).split()


def readme_list(text: str) -> list[str]:
    return re.findall(r"`([a-z][a-z-]*)`", text)


def test_prose_lists_exactly_the_check_dependencies() -> None:
    prose = re.search(r"It runs\s+(.*?), and nothing else\.", README, flags=re.DOTALL)
    assert prose, "README must say what `just check` runs, ending in 'and nothing else.'"
    assert readme_list(prose.group(1)) == recipe_dependencies("check")


def test_table_row_lists_exactly_the_check_dependencies() -> None:
    row = re.search(r"^\| `just check` \| (.*?) \|$", README, flags=re.MULTILINE)
    assert row, "README recipe table must have a `just check` row"
    assert readme_list(row.group(1)) == recipe_dependencies("check")


def test_opt_in_lanes_are_not_check_dependencies_and_are_named_as_outside_it() -> None:
    dependencies = recipe_dependencies("check")
    for lane in OPT_IN:
        assert lane not in dependencies
        assert f"`just {lane}`" in README
    assert "opt-in lanes outside it" in README
