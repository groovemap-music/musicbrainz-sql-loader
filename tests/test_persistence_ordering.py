"""Offline coverage for the ordering guard: a record older than the stored row writes nothing.

An older message can arrive after a newer one for the same MBID (a dead letter replayed once the
next dump has loaded, or a redelivery). Before the guard, the value-only no-op check wrote the
older record back over the newer row and recorded a link change that never happened. The real
behaviour against PostgreSQL is in ``tests/integration/test_ordering.py``; these tests pin the
statement shapes, the version shapes the processor trusts, that a stale record reaches no writer
operation at all, and the startup probe that switches the guard on.
"""

from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from brainztableinator import _persistence
from brainztableinator._persistence import (
    DUMP_VERSION_COLUMN,
    DUMP_VERSION_COLUMN_TYPE,
    ENTITY_TABLES,
    RECORD_LOCK,
    PostgreSQLMusicBrainzWriter,
    dump_version_columns_present,
)
from brainztableinator._record_processing import MusicBrainzRecordProcessor, _dump_version
from tests.test_persistence_native_id import UPSERTS, _values


WRITES = {
    "upsert_artist": _persistence.ARTIST_WRITES,
    "upsert_label": _persistence.LABEL_WRITES,
    "upsert_release": _persistence.RELEASE_WRITES,
    "upsert_release_group": _persistence.RELEASE_GROUP_WRITES,
}
GUARD = f'AND (t.{DUMP_VERSION_COLUMN} IS NULL OR (src.{DUMP_VERSION_COLUMN} IS NOT NULL AND src.{DUMP_VERSION_COLUMN} >= t.{DUMP_VERSION_COLUMN} COLLATE "C"))'
DUMP_VERSION = "20261201"


# ── Statement shapes ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("method", WRITES)
def test_the_unversioned_write_names_no_dump_version_column(method: str) -> None:
    """Against a schema without the column, the statement must not mention it."""
    assert DUMP_VERSION_COLUMN not in WRITES[method][False]


@pytest.mark.parametrize("method", WRITES)
def test_the_versioned_write_stores_the_version_and_refuses_an_older_record(method: str) -> None:
    statement = WRITES[method][True]

    assert GUARD in statement
    assert f"{DUMP_VERSION_COLUMN} = src.{DUMP_VERSION_COLUMN}" in statement
    # The insert stores it with a new row, and the no-op comparison leaves it out, so an
    # unchanged record from a newer dump still writes nothing.
    insert_columns = statement.split("inserted AS (INSERT INTO ", 1)[1].split(")", 1)[0]
    assert insert_columns.endswith(f", {DUMP_VERSION_COLUMN}")
    compared = statement.split("IS DISTINCT FROM", 1)[0].rsplit("AND (", 1)[1]
    assert DUMP_VERSION_COLUMN not in compared


@pytest.mark.parametrize(("method", "native_id_position"), [(method, position) for method, _table, position in UPSERTS])
@pytest.mark.asyncio
async def test_a_guarded_write_passes_the_version_after_the_record_s_values(
    mock_connection: Any,
    mock_cursor: Any,
    method: str,
    native_id_position: int,
) -> None:
    values = _values(method, uuid4(), native_id_position)
    writer = PostgreSQLMusicBrainzWriter(version_guard=True)

    await getattr(writer, method)(mock_connection, values, "20261201", DUMP_VERSION)

    sql, params = mock_cursor.execute.await_args.args
    assert sql == WRITES[method][True]
    assert sql.count("%s") == len(params)
    assert params[-3:] == (DUMP_VERSION, values[0], "20261201")


@pytest.mark.parametrize("method", WRITES)
@pytest.mark.asyncio
async def test_an_unguarded_write_keeps_the_unversioned_statement(mock_connection: Any, mock_cursor: Any, method: str) -> None:
    position = next(position for name, _table, position in UPSERTS if name == method)
    await getattr(PostgreSQLMusicBrainzWriter(), method)(mock_connection, _values(method, None, position), "20261201", DUMP_VERSION)

    sql, params = mock_cursor.execute.await_args.args
    assert sql == WRITES[method][False]
    assert DUMP_VERSION not in params[:-1]


# ── The stale-row lookup ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_lookup_costs_no_round_trip_while_the_guard_is_off(mock_connection: Any, mock_cursor: Any) -> None:
    assert await PostgreSQLMusicBrainzWriter().newer_stored_version(mock_connection, "artist", str(uuid4()), DUMP_VERSION) is None
    mock_cursor.execute.assert_not_awaited()


@pytest.mark.parametrize("entity", ENTITY_TABLES)
@pytest.mark.asyncio
async def test_the_lookup_returns_the_newer_stored_version(mock_connection: Any, mock_cursor: Any, entity: str) -> None:
    mbid = str(uuid4())
    mock_cursor.fetchone.return_value = ("20261201",)

    stored = await PostgreSQLMusicBrainzWriter(version_guard=True).newer_stored_version(mock_connection, entity, mbid, "20261101")

    assert stored == "20261201"
    sql, params = mock_cursor.execute.await_args.args
    assert f"FROM {ENTITY_TABLES[entity].table} " in sql
    assert params == (mbid, "20261101", "20261101")


@pytest.mark.asyncio
async def test_the_lookup_returns_none_when_no_newer_row_is_stored(mock_connection: Any, mock_cursor: Any) -> None:
    mock_cursor.fetchone.return_value = None

    assert await PostgreSQLMusicBrainzWriter(version_guard=True).newer_stored_version(mock_connection, "label", str(uuid4()), DUMP_VERSION) is None


# ── The record lock ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_record_lock_is_a_transaction_scoped_advisory_lock_on_the_mbid(mock_connection: Any, mock_cursor: Any) -> None:
    mbid = str(uuid4())

    await PostgreSQLMusicBrainzWriter().lock_record(mock_connection, mbid)

    sql, params = mock_cursor.execute.await_args.args
    assert sql == RECORD_LOCK
    assert sql == "SELECT pg_advisory_xact_lock(hashtextextended('mb:' || %s::uuid::text, 0))"
    assert params == (mbid,)


@pytest.mark.parametrize("guarded", [False, True])
@pytest.mark.asyncio
async def test_the_record_lock_is_taken_whether_or_not_the_guard_is_on(mock_connection: Any, mock_cursor: Any, guarded: bool) -> None:
    """The ledger needs the lock even before the schema declares `dump_version`."""
    await PostgreSQLMusicBrainzWriter(version_guard=guarded).lock_record(mock_connection, str(uuid4()))

    mock_cursor.execute.assert_awaited_once()


# ── The versions the processor trusts ────────────────────────────────────────


@pytest.mark.parametrize("version", ["20261201", "20261201-001001"])
def test_a_dump_shaped_version_orders_the_record(version: str) -> None:
    assert _dump_version({"dump_version": version}) == version


@pytest.mark.parametrize(
    "record",
    [{}, {"dump_version": None}, {"dump_version": ""}, {"dump_version": 20261201}, {"dump_version": "bench"}, {"dump_version": "20261201x"}],
)
def test_anything_else_is_no_version_for_ordering(record: dict[str, Any]) -> None:
    """A value like `bench` sorts after every real dump and would pin the row against them all."""
    assert _dump_version(record) is None


# ── The processor ────────────────────────────────────────────────────────────

PROCESSES = (
    ("process_artist", "artist", "upsert_artist", {"discogs_artist_id": 100}),
    ("process_label", "label", "upsert_label", {"discogs_label_id": 100}),
    ("process_release", "release", "upsert_release", {"discogs_release_id": 100, "barcode": "5012345678900"}),
    ("process_release_group", "release-group", "upsert_release_group", {"discogs_master_id": 100}),
)
WRITE_OPERATIONS = (
    "upsert_artist",
    "upsert_label",
    "upsert_release",
    "upsert_release_group",
    "insert_relationships",
    "insert_external_links",
    "upsert_media_families",
    "upsert_media",
    "lock_release_media",
    "replace_release_media_edges",
)


def _writer(stored: str | None) -> MagicMock:
    writer = MagicMock()
    for operation in WRITE_OPERATIONS:
        setattr(writer, operation, AsyncMock())
    writer.lock_record = AsyncMock()
    writer.mark_entity_seen = AsyncMock()
    writer.newer_stored_version = AsyncMock(return_value=stored)
    return writer


def _stale_record(fields: dict[str, Any]) -> dict[str, Any]:
    return {
        "mbid": str(uuid4()),
        "name": "Artist OLD",
        "dump_version": "20261101",
        "relations": [{"target_mbid": str(uuid4()), "target_type": "label", "type": "contract"}],
        "external_links": [{"url": "https://example.com", "service": "homepage"}],
        "media": {"items": [{"medium": "cd", "family": "disc", "qty": 1}]},
        **fields,
    }


@pytest.mark.parametrize(("process", "entity", "_upsert", "fields"), PROCESSES)
@pytest.mark.asyncio
async def test_a_record_older_than_the_stored_row_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
    process: str,
    entity: str,
    _upsert: str,
    fields: dict[str, Any],
) -> None:
    resolve, attach = AsyncMock(return_value={}), AsyncMock(return_value={})
    monkeypatch.setattr("brainztableinator._record_processing.resolve_aliases", resolve)
    monkeypatch.setattr("brainztableinator._record_processing.attach_aliases", attach)
    writer = _writer(stored="20261201")
    record = _stale_record(fields)

    await getattr(MusicBrainzRecordProcessor(writer, MagicMock(), MagicMock()), process)(MagicMock(), record)

    writer.lock_record.assert_awaited_once()
    writer.newer_stored_version.assert_awaited_once()
    assert writer.newer_stored_version.await_args.args[1:] == (entity, record["mbid"], "20261101")
    for operation in WRITE_OPERATIONS:
        getattr(writer, operation).assert_not_awaited()
    resolve.assert_not_awaited()
    attach.assert_not_awaited()


@pytest.mark.parametrize(("process", "_entity", "upsert", "fields"), PROCESSES)
@pytest.mark.asyncio
async def test_a_current_record_hands_its_version_to_the_write(process: str, _entity: str, upsert: str, fields: dict[str, Any]) -> None:
    writer = _writer(stored=None)

    await getattr(MusicBrainzRecordProcessor(writer, MagicMock(), MagicMock()), process)(MagicMock(), _stale_record(fields))

    getattr(writer, upsert).assert_awaited_once()
    assert getattr(writer, upsert).await_args.args[3] == "20261101"
    writer.insert_relationships.assert_awaited_once()
    writer.insert_external_links.assert_awaited_once()


@pytest.mark.parametrize(("process", "entity", "upsert", "fields"), PROCESSES)
@pytest.mark.parametrize("stored", [None, "20261201"])
@pytest.mark.asyncio
async def test_every_record_takes_its_lock_before_any_other_statement(
    monkeypatch: pytest.MonkeyPatch,
    process: str,
    entity: str,
    upsert: str,
    fields: dict[str, Any],
    stored: str | None,
) -> None:
    """Two messages for one MBID overlap in a consumer; the lock must precede every read they make.

    The stale check, the alias reads and the entity write all run after it, so a second message
    waits for the first and then sees what it committed. Taken for a stale record too, which is
    what lets its check see a newer message that was still in flight.
    """
    order: list[str] = []

    def _track(name: str) -> AsyncMock:
        return AsyncMock(side_effect=lambda *_args, **_kwargs: order.append(name) or {})

    monkeypatch.setattr("brainztableinator._record_processing.resolve_aliases", _track("resolve_aliases"))
    monkeypatch.setattr("brainztableinator._record_processing.attach_aliases", _track("attach_aliases"))
    writer = _writer(stored=stored)
    writer.lock_record.side_effect = lambda *_args: order.append("lock_record")
    writer.newer_stored_version.side_effect = lambda *_args: order.append("newer_stored_version") or stored
    for operation in WRITE_OPERATIONS:
        getattr(writer, operation).side_effect = lambda *_args, _name=operation: order.append(_name)
    record = _stale_record(fields)
    conn = MagicMock()

    await getattr(MusicBrainzRecordProcessor(writer, MagicMock(), MagicMock()), process)(conn, record)

    assert order[:2] == ["lock_record", "newer_stored_version"]
    assert order.count("lock_record") == 1
    assert writer.lock_record.await_args.args == (conn, record["mbid"])
    assert writer.newer_stored_version.await_args.args[1] == entity
    if stored is None:
        assert upsert in order
    if stored is None and process == "process_release":
        assert order.index("lock_release_media") == 2


# ── The startup probe ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_probe_finds_the_column_on_every_entity_table(mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
    mock_cursor.fetchone.side_effect = [(DUMP_VERSION_COLUMN_TYPE,)] * len(ENTITY_TABLES)

    assert await dump_version_columns_present(mock_async_pool, MagicMock()) is True

    parameters = [call.args[1] for call in mock_cursor.execute.await_args_list]
    assert parameters == [(*entity.table.split("."), DUMP_VERSION_COLUMN) for entity in ENTITY_TABLES.values()]
    for call in mock_cursor.execute.await_args_list:
        assert call.args[0].lstrip().upper().startswith("SELECT")


@pytest.mark.asyncio
async def test_the_probe_keeps_the_guard_off_while_a_table_lacks_the_column(mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
    mock_cursor.fetchone.side_effect = [(DUMP_VERSION_COLUMN_TYPE,), None, (DUMP_VERSION_COLUMN_TYPE,), (DUMP_VERSION_COLUMN_TYPE,)]
    logger = MagicMock()

    assert await dump_version_columns_present(mock_async_pool, logger) is False

    logger.warning.assert_called_once()
    assert logger.warning.call_args.kwargs["missing"] == ["musicbrainz.labels"]


@pytest.mark.asyncio
async def test_the_probe_refuses_a_column_of_another_type(mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
    mock_cursor.fetchone.side_effect = [(DUMP_VERSION_COLUMN_TYPE,), (DUMP_VERSION_COLUMN_TYPE,), ("integer",), (DUMP_VERSION_COLUMN_TYPE,)]
    logger = MagicMock()

    assert await dump_version_columns_present(mock_async_pool, logger) is False

    logger.error.assert_called_once()
    assert logger.error.call_args.kwargs["wrong_type"] == {"musicbrainz.releases": "integer"}
