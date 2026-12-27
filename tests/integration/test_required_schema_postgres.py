"""Against the real schema: dropping any column or table a record's write needs is reported by the probe.

For every table in `REQUIRED_COLUMNS`, and for each column the table really has, the column (or the
table) is dropped inside a rolled-back savepoint and one record of every kind is written through the
real processors. A write that fails with a missing-relation error must be a gap `schema_problems`
names, because otherwise the loader would judge the record its own fault and dead-letter it. The
list is also checked from the other side: on the untouched schema nothing is reported.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import psycopg
import pytest
import pytest_asyncio
from common import AsyncPostgreSQLPool
from common.media import map_musicbrainz_release
from groovemap_schema.postgres import create_postgres_schema
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

import brainztableinator.brainztableinator as service
from brainztableinator._persistence import REQUIRED_COLUMNS, REQUIRED_FUNCTIONS, PostgreSQLMusicBrainzWriter, schema_problems
from brainztableinator._record_processing import MusicBrainzRecordProcessor


if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from contextlib import AbstractContextManager

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

MBID = "6a5b4c3d-2e1f-4a0b-9c8d-7e6f5a4b3c2d"


class _Observer:
    def flush(self, _entity: str) -> AbstractContextManager[Any]:
        return MagicMock()

    def record(self, _entity: str, _size: int, _duration_s: float, _outcome: str) -> None:
        return None

    def set_outcome(self, _span: Any, _outcome: str) -> None:
        return None


class _OneConnection:
    """The pool's `connection()` seam over one connection, so `schema_problems` sees its uncommitted DDL."""

    def __init__(self, conn: psycopg.AsyncConnection[Any]) -> None:
        self._conn = conn

    def connection(self) -> Any:
        conn = self._conn

        class _Context:
            async def __aenter__(self) -> psycopg.AsyncConnection[Any]:
                return conn

            async def __aexit__(self, *_exc: object) -> None:
                return None

        return _Context()


def _records(discogs_id: int) -> list[tuple[str, dict[str, Any]]]:
    common = {
        "name": "A Row",
        "dump_version": "20261021-001001",
        "relations": [
            {
                "target_mbid": "1b2c3d4e-5f60-4a71-8b92-a3b4c5d6e7f8",
                "target_type": "artist",
                "type": "member of band",
                "attributes": [],
                "ended": False,
            }
        ],
        "external_links": [{"url": "https://example.org/x", "service": "official homepage"}],
    }
    media = map_musicbrainz_release({"media": [{"format": '12" Vinyl'}, {"format": "CD"}], "status": "Official"})
    return [
        ("process_artist", {"mbid": MBID, "discogs_artist_id": discogs_id, **common}),
        ("process_label", {"mbid": MBID, "discogs_label_id": discogs_id, **common}),
        ("process_release_group", {"mbid": MBID, "discogs_master_id": discogs_id, **common}),
        ("process_release", {"mbid": MBID, "discogs_release_id": discogs_id, "media": media, **common}),
    ]


async def _write_every_kind(conn: psycopg.AsyncConnection[Any]) -> None:
    processor = MusicBrainzRecordProcessor(PostgreSQLMusicBrainzWriter(), _Observer(), map_musicbrainz_release)
    # The second pass changes the Discogs id, which is what writes an identity-ledger event.
    for discogs_id in (7001, 7002):
        for method, record in _records(discogs_id):
            await getattr(processor, method)(conn, record)


@pytest_asyncio.fixture
async def conn() -> AsyncIterator[psycopg.AsyncConnection[Any]]:
    database_url = os.environ.get("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = AsyncPostgreSQLPool(connection_params=conninfo_to_dict(database_url), max_retries=1)
    await pool.initialize()
    try:
        assert await create_postgres_schema(pool) == 0
    finally:
        await pool.close()
    connection = await psycopg.AsyncConnection.connect(database_url)
    await connection.set_autocommit(False)
    try:
        yield connection
    finally:
        await connection.rollback()
        await connection.close()


async def _real_columns(conn: psycopg.AsyncConnection[Any], qualified: str) -> list[str]:
    schema, table = qualified.split(".", 1)
    cursor = await conn.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s", (schema, table))
    return [row[0] for row in await cursor.fetchall()]


async def test_the_whole_schema_reports_nothing_and_every_kind_writes(conn: psycopg.AsyncConnection[Any]) -> None:
    assert await schema_problems(_OneConnection(conn)) == []
    await _write_every_kind(conn)


async def test_every_write_that_fails_for_a_missing_relation_is_named_by_the_probe(conn: psycopg.AsyncConnection[Any]) -> None:
    probe = _OneConnection(conn)
    unlisted: list[str] = []
    exercised = 0
    for qualified in REQUIRED_COLUMNS:
        schema, table = qualified.split(".", 1)
        drops: list[tuple[str, sql.Composed]] = [
            (qualified, sql.SQL("DROP TABLE {}.{} CASCADE").format(sql.Identifier(schema), sql.Identifier(table)))
        ]
        drops += [
            (
                f"{qualified}.{column}",
                sql.SQL("ALTER TABLE {}.{} DROP COLUMN {} CASCADE").format(sql.Identifier(schema), sql.Identifier(table), sql.Identifier(column)),
            )
            for column in await _real_columns(conn, qualified)
        ]
        for name, statement in drops:
            try:
                async with conn.transaction(force_rollback=True):
                    await conn.execute(statement)
                    reported = await schema_problems(probe)
                    try:
                        async with conn.transaction(force_rollback=True):
                            await _write_every_kind(conn)
                    except service.SCHEMA_MISSING_ERRORS:
                        exercised += 1
                        if not reported:
                            unlisted.append(name)
                    except psycopg.Error:
                        # Another verdict (a constraint the drop broke): not a missing relation, so not the probe's.
                        continue
            except psycopg.errors.DependentObjectsStillExist:  # pragma: no cover - CASCADE avoids it
                continue
    assert exercised > 20, "the drops should break many writes, or this test guards nothing"
    assert not unlisted, f"a write fails for a missing relation the probe does not report: {unlisted}"


async def test_the_probe_names_a_dropped_function(conn: psycopg.AsyncConnection[Any]) -> None:
    function = REQUIRED_FUNCTIONS[0]
    cursor = await conn.execute("SELECT pg_get_function_identity_arguments(oid) FROM pg_proc WHERE oid = to_regproc(%s)", (function,))
    arguments = (await cursor.fetchone())[0]
    async with conn.transaction(force_rollback=True):
        await conn.execute(sql.SQL(f"DROP FUNCTION {function}({arguments}) CASCADE"))
        assert f"{function}()" in await schema_problems(_OneConnection(conn))
