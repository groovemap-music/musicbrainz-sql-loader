"""`REQUIRED_COLUMNS` names every table and column a record's write uses.

If a relation is missing at run time and this list does not know it, the startup and run-time
probes answer "whole" and every affected record is dead-lettered one by one. This test fails when
a statement names a table or column the list lacks. The real-schema counterpart is
`tests/integration/test_required_schema_postgres.py`.
"""

import ast
import re
from pathlib import Path

import common.identity as identity

from brainztableinator import _persistence
from brainztableinator._persistence import ARTIST_WRITES, ENTITY_TABLES, REQUIRED_COLUMNS, REQUIRED_FUNCTIONS


ROOT = Path(_persistence.__file__).parent
SOURCES = [ROOT / "_persistence.py", ROOT / "_record_processing.py"]

# Names a statement defines for itself rather than tables of the database.
LOCAL_NAMES = {"src", "old", "updated", "inserted", "upsert", "unnest", "t", "k", "candidate", "minted", "alias", "set"}
# Columns the entity writes name that exist only in a later schema version, and whose probes keep the
# older spelling of the write otherwise. They are optional by design.
OPTIONAL_COLUMNS = {"dump_version"}
# Tables the same modules mention that the schema may lack without losing a record: the seen lists,
# the extraction latch and the derived refresh, each behind a probe.
OPTIONAL_TABLE_PREFIXES = ("loader_", "information_schema.")

TABLE = re.compile(r"\b(?:INSERT\s+INTO|UPDATE|FROM|JOIN)\s+([a-z_]+(?:\.[a-z_]+)?)\b", re.IGNORECASE)
INSERT_COLUMNS = re.compile(r"INSERT\s+INTO\s+([a-z_.]+)\s*\(([^)]*)\)", re.IGNORECASE)
UPDATE_SET = re.compile(r"UPDATE\s+([a-z_.]+)(?:\s+AS\s+\w+)?\s+SET\s+(.*?)(?:\s+(?:FROM|WHERE)\b|$)", re.IGNORECASE | re.DOTALL)
ASSIGNED = re.compile(r"(?:^|,)\s*([a-z_]+)\s*=", re.IGNORECASE)


def _statements() -> list[str]:
    found: list[str] = []
    for source in SOURCES:
        tree = ast.parse(source.read_text())
        docstrings = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)}
        found.extend(
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings and TABLE.search(node.value)
        )
    # The entity writes are composed from the table definitions, and common.identity owns the alias SQL.
    found.extend(ARTIST_WRITES.values())
    for module_name in dir(_persistence):
        value = getattr(_persistence, module_name)
        if module_name.endswith("_WRITES") and isinstance(value, dict):
            found.extend(value.values())
    found.extend(getattr(identity, name) for name in ("_SELECT_ALIASES", "_MINT_CATALOG_ITEMS", "_INSERT_ALIASES", "_DELETE_ORPHANED_CATALOG_ITEMS"))
    return found


def _qualified(name: str) -> str:
    return name if "." in name else f"public.{name}"


def test_every_table_a_write_names_is_required() -> None:
    unknown: set[str] = set()
    for statement in _statements():
        for match in TABLE.finditer(statement):
            name = match.group(1).lower()
            if name.split(".")[0] in LOCAL_NAMES or name.startswith(OPTIONAL_TABLE_PREFIXES):
                continue
            if _qualified(name) not in REQUIRED_COLUMNS:
                unknown.add(name)
    assert not unknown, f"statements name tables REQUIRED_COLUMNS lacks: {sorted(unknown)}"


def test_every_column_a_write_names_is_required() -> None:
    unknown: set[str] = set()
    for statement in _statements():
        pairs = [(m.group(1), [c.strip() for c in m.group(2).split(",")]) for m in INSERT_COLUMNS.finditer(statement)]
        pairs += [(m.group(1), ASSIGNED.findall(m.group(2))) for m in UPDATE_SET.finditer(statement)]
        for table, columns in pairs:
            qualified = _qualified(table.lower())
            if qualified not in REQUIRED_COLUMNS:
                continue
            unknown.update(
                f"{qualified}.{c}" for c in columns if c and c not in REQUIRED_COLUMNS[qualified] and c not in OPTIONAL_COLUMNS and c != "updated_at"
            )
    assert not unknown, f"statements name columns REQUIRED_COLUMNS lacks: {sorted(unknown)}"


def test_the_parser_sees_the_statements_it_guards() -> None:
    """A guard that parses nothing passes for nothing."""
    statements = " ".join(_statements())
    for table in (
        "musicbrainz.relationships",
        "musicbrainz.external_links",
        "graph.issued_on",
        "graph.medium",
        "public.identity_link_events",
        "provider_aliases",
        "catalog_items",
    ):
        assert table in statements


def test_entity_tables_and_columns_are_all_listed() -> None:
    for entity in ENTITY_TABLES.values():
        assert set(REQUIRED_COLUMNS[entity.table]) >= {name for name, _type in entity.columns}
    assert REQUIRED_FUNCTIONS == ("musicbrainz.relationship_key",)
