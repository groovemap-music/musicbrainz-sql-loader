"""The entity kinds the README and package description claim must match ``PROCESSORS``.

The README and pyproject description used to say the loader loads "the complete
MusicBrainz dataset", while ``PROCESSORS`` only handles four entity kinds. These tests
read the claim sentence from each public description and require its entity list to be
exactly the set of ``PROCESSORS`` keys, so the wording cannot drift from the code again.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import brainztableinator.brainztableinator as service


ROOT = Path(__file__).resolve().parents[1]

# "loads MusicBrainz <kinds>, with their relationships and external links"
# ("load" in the package description, "loads" in the README).
CLAIM = re.compile(r"\bloads? MusicBrainz (?P<kinds>.+?), with their relationships and external links")


def _entity_kinds(text: str) -> list[str]:
    """Return the entity keys named in the claim sentence, in written order."""
    normalized = " ".join(text.split())
    match = CLAIM.search(normalized)
    assert match is not None, "the README/description no longer states its entity kinds"
    names = re.split(r",\s*|\s+and\s+", match.group("kinds"))
    return [name.strip().replace(" ", "-") for name in names if name.strip()]


def test_readme_entity_kinds_match_processors() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    kinds = _entity_kinds(readme)

    assert len(kinds) == len(set(kinds)), f"duplicate entity kinds in README: {kinds}"
    assert set(kinds) == set(service.PROCESSORS), f"README names {sorted(kinds)} but PROCESSORS handles {sorted(service.PROCESSORS)}"


def test_package_description_entity_kinds_match_processors() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    kinds = _entity_kinds(pyproject["project"]["description"])

    assert set(kinds) == set(service.PROCESSORS), f"pyproject description names {sorted(kinds)} but PROCESSORS handles {sorted(service.PROCESSORS)}"


def test_entity_kinds_parser_reads_multi_word_kinds() -> None:
    text = "loads MusicBrainz artists, labels, release groups and releases, with their relationships and external links"

    assert _entity_kinds(text) == ["artists", "labels", "release-groups", "releases"]
