"""Real-PostgreSQL regressions for a record that arrives after a newer one for the same MBID.

The scenario is the ship-readiness finding: artist v2 (dump 20261201, Discogs id 200) loads, then
v1 (dump 20261101, Discogs id 100) is delivered again. Before the ordering guard the row went back
to v1 and `public.identity_link_events` gained a `link_changed` 200 -> 100 dated by the replay, a
change MusicBrainz never made. With the guard on, the stale record writes nothing.

The pinned schema (database-schema 0.19.0) declares `musicbrainz.*.dump_version`. Each test still
adds it with `IF NOT EXISTS` inside its own transaction, so the suite also runs against an older
schema; the addition is rolled back with everything else.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from common import AsyncPostgreSQLPool
from common.media import map_musicbrainz_release
from psycopg.conninfo import conninfo_to_dict

from brainztableinator._persistence import ENTITY_TABLES, PostgreSQLMusicBrainzWriter, dump_version_columns_present
from brainztableinator._record_processing import MusicBrainzRecordProcessor
from tests.integration.test_link_events import EVERY_KIND, KINDS, MBID, Kind, _events, _Observer, _stored_id, conn, database_url


if TYPE_CHECKING:
    import psycopg

__all__ = ["conn", "database_url"]

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

V1 = "20261101"
V2 = "20261201"
V3 = "20270101"


async def _add_dump_version_columns(conn: psycopg.AsyncConnection[Any]) -> None:
    """Make sure the column is there, whichever schema the test database carries; rolled back with the test."""
    for entity in ENTITY_TABLES.values():
        await conn.execute(f"ALTER TABLE {entity.table} ADD COLUMN IF NOT EXISTS dump_version TEXT")


def _processor(*, guarded: bool) -> MusicBrainzRecordProcessor:
    return MusicBrainzRecordProcessor(PostgreSQLMusicBrainzWriter(version_guard=guarded), _Observer(), map_musicbrainz_release)


async def _load(conn: psycopg.AsyncConnection[Any], kind: Kind, name: str, discogs_id: int | None, dump_version: str | None, **extra: Any) -> None:
    record: dict[str, Any] = {"mbid": MBID, "name": name, kind.id_field: discogs_id, **extra}
    if dump_version is not None:
        record["dump_version"] = dump_version
    await getattr(_processor(guarded=True), kind.process)(conn, record)


async def _row(conn: psycopg.AsyncConnection[Any], kind: Kind) -> tuple[Any, ...]:
    async with conn.cursor() as cursor:
        await cursor.execute(f"SELECT name, {kind.id_field}, dump_version FROM {kind.table} WHERE mbid = %s", (MBID,))  # noqa: S608 - fixed test constants
        row = await cursor.fetchone()
    assert row is not None
    return row


@EVERY_KIND
async def test_a_stale_record_delivered_after_a_newer_one_changes_nothing(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "Artist OLD", 100, V1)
    await _load(conn, kind, "Artist NEW", 200, V2)
    await _load(conn, kind, "Artist OLD", 100, V1)

    assert await _row(conn, kind) == ("Artist NEW", 200, V2)
    assert await _events(conn) == [(kind.entity_kind, "link_changed", 100, 200, "groovemap_load", V2, "musicbrainz", MBID)]


@EVERY_KIND
async def test_a_stale_record_never_seen_before_the_newer_one_changes_nothing(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "Artist NEW", 200, V2)
    await _load(conn, kind, "Artist OLD", 100, V1)

    assert await _row(conn, kind) == ("Artist NEW", 200, V2)
    assert await _events(conn) == []


@EVERY_KIND
async def test_an_unchanged_newer_dump_still_refuses_an_older_record(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    """An unchanged row keeps the version of the dump that last changed it, and that is enough."""
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "A", 100, V1)
    await _load(conn, kind, "B", 200, V2)
    await _load(conn, kind, "B", 200, V3)  # unchanged: a no-op, the stored version stays V2
    await _load(conn, kind, "A", 100, V1)

    assert await _row(conn, kind) == ("B", 200, V2)
    assert [event[1:4] for event in await _events(conn)] == [("link_changed", 100, 200)]


@EVERY_KIND
async def test_newer_dumps_and_redeliveries_still_apply(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "A", 100, V1)
    await _load(conn, kind, "A", 100, V1)  # redelivery of the same dump
    await _load(conn, kind, "B", 200, V3)

    assert await _row(conn, kind) == ("B", 200, V3)
    assert [event[1:4] for event in await _events(conn)] == [("link_changed", 100, 200)]


@EVERY_KIND
async def test_an_unversioned_record_never_replaces_a_versioned_row(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    """A message without `dump_version` predates the producer stamping it, so it is older than any versioned row."""
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "Artist NEW", 200, V2)
    await _load(conn, kind, "Artist OLD", 100, None)
    await _load(conn, kind, "Artist OLD", 100, "bench")

    assert await _row(conn, kind) == ("Artist NEW", 200, V2)
    assert await _events(conn) == []


@EVERY_KIND
async def test_a_row_written_before_the_column_takes_any_record(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    await _add_dump_version_columns(conn)
    await _load(conn, kind, "Legacy", 100, None)
    await _load(conn, kind, "Current", 200, V1)

    assert await _row(conn, kind) == ("Current", 200, V1)
    assert await _stored_id(conn, kind) == 200


async def test_a_stale_record_writes_none_of_its_child_rows(conn: psycopg.AsyncConnection[Any]) -> None:
    """v2 dropped a relationship and a link; the stale v1 must not bring them back."""
    await _add_dump_version_columns(conn)
    kind = next(kind for kind in KINDS if kind.entity_kind == "artist")
    target = "1f2e3d4c-5b6a-4978-8a9b-0c1d2e3f4a5b"
    await _load(conn, kind, "Artist NEW", 200, V2)
    await _load(
        conn,
        kind,
        "Artist OLD",
        100,
        V1,
        relations=[{"target_mbid": target, "target_type": "label", "type": "contract"}],
        external_links=[{"url": "https://example.com/old", "service": "homepage"}],
    )

    async with conn.cursor() as cursor:
        await cursor.execute("SELECT count(*) FROM musicbrainz.relationships WHERE source_mbid = %s", (MBID,))
        assert await cursor.fetchone() == (0,)
        await cursor.execute("SELECT count(*) FROM musicbrainz.external_links WHERE mbid = %s", (MBID,))
        assert await cursor.fetchone() == (0,)


@EVERY_KIND
async def test_without_the_column_the_loader_keeps_its_old_behaviour(conn: psycopg.AsyncConnection[Any], kind: Kind) -> None:
    """The guard is off until the schema carries the column: the stale record still wins, as before."""
    unguarded = _processor(guarded=False)
    await getattr(unguarded, kind.process)(conn, {"mbid": MBID, "name": "Artist NEW", kind.id_field: 200, "dump_version": V2})
    await getattr(unguarded, kind.process)(conn, {"mbid": MBID, "name": "Artist OLD", kind.id_field: 100, "dump_version": V1})

    assert await _stored_id(conn, kind) == 100


async def test_the_probe_reads_the_real_schema(database_url: str) -> None:
    pool = AsyncPostgreSQLPool(connection_params=conninfo_to_dict(database_url), max_retries=1)
    await pool.initialize()
    try:
        # The pinned schema (database-schema 0.19.0) declares the column on all four entity tables.
        assert await dump_version_columns_present(pool, _NullLogger()) is True
    finally:
        await pool.close()


async def test_the_probe_accepts_the_column_once_it_is_there(conn: psycopg.AsyncConnection[Any]) -> None:
    await _add_dump_version_columns(conn)

    class _Pool:
        def connection(self) -> Any:
            return _Borrowed(conn)

    assert await dump_version_columns_present(_Pool(), _NullLogger()) is True


class _Borrowed:
    """An async context handing out the test's own connection, so the probe sees its uncommitted DDL."""

    def __init__(self, conn: psycopg.AsyncConnection[Any]) -> None:
        self._conn = conn

    async def __aenter__(self) -> psycopg.AsyncConnection[Any]:
        return self._conn

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _NullLogger:
    def warning(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def error(self, *_args: Any, **_kwargs: Any) -> None:
        return None


# ── A change in the child rows alone ────────────────────────────────────────
# The record's `sha256` is held constant in these, as it is for a producer whose hash does not
# cover the children: the loader's own digest of them must be what moves the stored version.

TARGET_A = "1f2e3d4c-5b6a-4978-8a9b-0c1d2e3f4a5b"
TARGET_B = "2a3b4c5d-6e7f-4a89-9bab-1c2d3e4f5a6b"
TARGET_C = "3b4c5d6e-7f80-4b9a-8cbc-2d3e4f5a6b7c"


def _artist(dump_version: str, *, relations: list[dict[str, Any]] | None = None, links: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    record: dict[str, Any] = {
        "mbid": MBID,
        "name": "Artist C",
        "discogs_artist_id": 500,
        "sha256": "same-for-every-dump",
        "dump_version": dump_version,
    }
    if relations is not None:
        record["relations"] = relations
    if links is not None:
        record["external_links"] = links
    return record


def _relation(target: str) -> dict[str, Any]:
    return {"target_mbid": target, "target_type": "label", "type": "contract"}


def _link(name: str) -> dict[str, Any]:
    return {"url": f"https://example.org/{name}", "service": "homepage"}


async def _artist_version(conn: psycopg.AsyncConnection[Any]) -> str | None:
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT dump_version FROM musicbrainz.artists WHERE mbid = %s", (MBID,))
        row = await cursor.fetchone()
    assert row is not None
    return row[0]


async def _targets(conn: psycopg.AsyncConnection[Any]) -> list[str]:
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT target_mbid::text FROM musicbrainz.relationships WHERE source_mbid = %s ORDER BY 1", (MBID,))
        return [row[0] for row in await cursor.fetchall()]


async def _urls(conn: psycopg.AsyncConnection[Any]) -> list[str]:
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT url FROM musicbrainz.external_links WHERE mbid = %s ORDER BY 1", (MBID,))
        return [row[0] for row in await cursor.fetchall()]


async def _process(conn: psycopg.AsyncConnection[Any], record: dict[str, Any]) -> None:
    await _processor(guarded=True).process_artist(conn, record)


async def test_a_new_relation_alone_advances_the_stored_version(conn: psycopg.AsyncConnection[Any]) -> None:
    await _add_dump_version_columns(conn)
    await _process(conn, _artist(V1, relations=[_relation(TARGET_A)]))
    await _process(conn, _artist(V2, relations=[_relation(TARGET_B)]))

    assert await _artist_version(conn) == V2

    await _process(conn, _artist(V1, relations=[_relation(TARGET_C)]))

    assert await _targets(conn) == sorted([TARGET_A, TARGET_B])


async def test_a_new_link_alone_advances_the_stored_version(conn: psycopg.AsyncConnection[Any]) -> None:
    await _add_dump_version_columns(conn)
    await _process(conn, _artist(V1, links=[_link("a")]))
    await _process(conn, _artist(V2, links=[_link("b")]))

    assert await _artist_version(conn) == V2

    await _process(conn, _artist(V1, links=[_link("c")]))

    assert await _urls(conn) == ["https://example.org/a", "https://example.org/b"]


async def test_dropping_every_child_row_alone_advances_the_stored_version(conn: psycopg.AsyncConnection[Any]) -> None:
    """Children, then none, then children again: each step is a change, and an older replay of any is refused."""
    await _add_dump_version_columns(conn)
    await _process(conn, _artist(V1, relations=[_relation(TARGET_A)], links=[_link("a")]))
    await _process(conn, _artist(V2))

    assert await _artist_version(conn) == V2

    await _process(conn, _artist(V3, relations=[_relation(TARGET_A)], links=[_link("a")]))

    assert await _artist_version(conn) == V3

    await _process(conn, _artist(V2))

    assert await _artist_version(conn) == V3


async def test_a_row_stored_before_the_digest_existed_advances_on_a_record_with_no_children(conn: psycopg.AsyncConnection[Any]) -> None:
    """The upgrade case: the stored `data` has no digest, the first record after it has no child rows."""
    await _add_dump_version_columns(conn)
    await _process(conn, _artist(V1, relations=[_relation(TARGET_A)]))
    await conn.execute("UPDATE musicbrainz.artists SET data = data - '_children_sha256' WHERE mbid = %s", (MBID,))

    await _process(conn, _artist(V2))

    assert await _artist_version(conn) == V2


async def test_the_first_load_after_the_change_logs_no_link_event(conn: psycopg.AsyncConnection[Any]) -> None:
    """Rewriting the row for its new `data` must not look like a change to its Discogs link."""
    await _add_dump_version_columns(conn)
    await _process(conn, {**_artist(V1, relations=[_relation(TARGET_A)]), "discogs_artist_id": 400})
    await _process(conn, _artist(V2, relations=[_relation(TARGET_A)]))
    before = await _events(conn)
    await conn.execute("UPDATE musicbrainz.artists SET data = data - '_children_sha256' WHERE mbid = %s", (MBID,))

    await _process(conn, _artist(V2, relations=[_relation(TARGET_A)]))

    assert await _events(conn) == before
    assert len(before) == 1


async def test_a_reload_of_the_same_record_with_its_children_reordered_changes_nothing(conn: psycopg.AsyncConnection[Any]) -> None:
    await _add_dump_version_columns(conn)
    relations = [_relation(TARGET_A), _relation(TARGET_B)]
    links = [_link("a"), _link("b")]
    await _process(conn, _artist(V1, relations=relations, links=links))
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT updated_at, dump_version FROM musicbrainz.artists WHERE mbid = %s", (MBID,))
        before = await cursor.fetchone()

    reordered = [{key: relation[key] for key in reversed(list(relation))} for relation in reversed(relations)]
    await _process(conn, _artist(V2, relations=reordered, links=list(reversed(links))))

    async with conn.cursor() as cursor:
        await cursor.execute("SELECT updated_at, dump_version FROM musicbrainz.artists WHERE mbid = %s", (MBID,))
        assert await cursor.fetchone() == before
