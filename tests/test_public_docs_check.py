from __future__ import annotations

from pathlib import Path

from scripts import check_public_docs


ROOT = Path(__file__).parent.parent


def _tree(tmp_path: Path, readme: str, doc: str, changelog: str = "", source: str = "") -> Path:
    (tmp_path / "docs").mkdir()
    (tmp_path / "brainztableinator").mkdir()
    (tmp_path / "README.md").write_text(readme, encoding="utf-8")
    (tmp_path / "CHANGELOG.md").write_text(changelog, encoding="utf-8")
    (tmp_path / "docs" / "page.md").write_text(doc, encoding="utf-8")
    (tmp_path / "brainztableinator" / "module.py").write_text(source, encoding="utf-8")
    return tmp_path


def test_flags_each_kind_of_private_name(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        "Runs on lux.\n",
        "See gm-deployment-xnd8.\nKept in the planning-archive repo.\n",
    )
    assert check_public_docs.violations(root) == [
        "README.md:1: host name 'lux'",
        "docs/page.md:1: tracker id",
        "docs/page.md:2: private repository 'planning-archive'",
    ]


def test_checks_the_changelog_and_source_comments(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        "",
        "",
        changelog="- Fixed on Lux after the upgrade.\n",
        source='"""Docstring."""\n\n# Measured in gm-database-schema-9c8.2.\nVALUE = 1\n',
    )
    assert check_public_docs.violations(root) == [
        "CHANGELOG.md:1: host name 'lux'",
        "brainztableinator/module.py:3: tracker id",
    ]


def test_accepts_clean_docs_and_words_that_merely_contain_lux(tmp_path: Path) -> None:
    root = _tree(tmp_path, "A deluxe edition.\n", "The reference deployment. See gm-style naming.\n")
    assert check_public_docs.violations(root) == []


def test_this_repositorys_public_docs_are_clean() -> None:
    assert check_public_docs.violations(ROOT) == []
