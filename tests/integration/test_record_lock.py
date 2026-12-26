"""Real-PostgreSQL regressions for two messages for one MBID whose transactions overlap.

The scenario is the ship-readiness finding: a record loaded at v0 (Discogs id 1), then v1 (id 2)
and v2 (id 3) published back to back. A consumer runs up to twelve deliveries at once, each in its
own transaction, so v1 and v2 overlapped. v2's write read the stored Discogs id from before v1
committed, and the identity ledger recorded `1 -> 3` beside v1's `1 -> 2`: a change that never
happened. An older message whose stale check ran while the newer one was still in flight also
wrote its child rows. Each message now takes a transaction-scoped advisory lock on its MBID
first, so the second waits for the first and reads what it committed.

These tests need transactions that genuinely overlap, so unlike most integration tests they
commit on several connections and delete what they wrote. The pinned schema declares
`musicbrainz.*.dump_version`; against an older one the guarded tests add it for their duration and
drop it again.
"""

from __future__ import annotations

import asyncio
import os
from typing import TYPE_CHECKING, Any
from uuid import UUID

import psycopg
import pytest
import pytest_asyncio
from common import AsyncPostgreSQLPool
from common.media import map_musicbrainz_release
from groovemap_schema.postgres import create_postgres_schema
from psycopg.conninfo import conninfo_to_dict

from brainztableinator._persistence import DUMP_VERSION_COLUMN, ENTITY_TABLES, PostgreSQLMusicBrainzWriter
from brainztableinator._record_processing import MusicBrainzRecordProcessor
from tests.integration.test_link_events import EVERY_KIND, KINDS, Kind, _Observer


if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

MBID = "7d6c5b4a-3f2e-4d1c-9b0a-8f7e6d5c4b3a"
TARGET_MBID = "2e3f4a5b-6c7d-4e8f-9a0b-1c2d3e4f5a6b"
# Discogs ids far from any other test's, so the aliases they mint are this module's alone.
V0_ID, V1_ID, V2_ID = 9_400_000_001, 9_400_000_002, 9_400_000_003
V0, V1, V2 = "20261001", "20261101", "20261201"
# The scenario's size and the consumer's per-delivery concurrency (`postgres_pool_max_size`).
SCENARIO_RECORDS = 120
CONSUMER_CONCURRENCY = 12
# Hard bound on every wait: a timeout is a failure, never a hang.
DEADLINE_S = 20.0


def _processor(*, guarded: bool) -> MusicBrainzRecordProcessor:
    return MusicBrainzRecordProcessor(PostgreSQLMusicBrainzWriter(version_guard=guarded), _Observer(), map_musicbrainz_release)


def _record(kind: Kind, name: str, discogs_id: int, dump_version: str, *, mbid: str = MBID, **extra: Any) -> dict[str, Any]:
    return {"mbid": mbid, "name": name, kind.id_field: discogs_id, "dump_version": dump_version, **extra}


def _scenario_mbids() -> list[str]:
    return [str(UUID(int=(0x7D6C5B4A_3F2E_4D1C_9B0A_000000000000 + index))) for index in range(SCENARIO_RECORDS)]


async def _wipe(url: str) -> None:
    mbids = [MBID, *_scenario_mbids()]
    discogs_ids = [str(value) for value in (V0_ID, V1_ID, V2_ID)]
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        await conn.execute("DELETE FROM public.identity_link_events WHERE provider = 'musicbrainz' AND external_id = ANY(%s)", (mbids,))
        await conn.execute("DELETE FROM musicbrainz.relationships WHERE source_mbid = ANY(%s::uuid[])", (mbids,))
        await conn.execute("DELETE FROM graph.issued_on WHERE release_id = ANY(%s)", (discogs_ids,))
        for entity in ENTITY_TABLES.values():
            await conn.execute(f"DELETE FROM {entity.table} WHERE mbid = ANY(%s::uuid[])", (mbids,))  # noqa: S608 - fixed test constants
        native = await conn.execute(
            "DELETE FROM provider_aliases WHERE (provider = 'musicbrainz' AND external_id = ANY(%s)) "
            "OR (provider = 'discogs' AND external_id = ANY(%s)) RETURNING native_id",
            (mbids, discogs_ids),
        )
        orphans = [row[0] for row in await native.fetchall()]
        await conn.execute(
            "DELETE FROM catalog_items WHERE id = ANY(%s::uuid[]) AND NOT EXISTS (SELECT 1 FROM provider_aliases WHERE native_id = catalog_items.id)",
            (orphans,),
        )


@pytest_asyncio.fixture
async def database_url() -> AsyncIterator[str]:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = AsyncPostgreSQLPool(connection_params=conninfo_to_dict(url), max_retries=1)
    await pool.initialize()
    try:
        assert await create_postgres_schema(pool) == 0
    finally:
        await pool.close()
    await _wipe(url)
    yield url
    await _wipe(url)


@pytest_asyncio.fixture
async def versioned_url(database_url: str) -> AsyncIterator[str]:
    """Commit `dump_version` on every entity table for one test, then drop what this fixture added."""
    added: list[str] = []
    async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
        for entity in ENTITY_TABLES.values():
            schema, table = entity.table.split(".", 1)
            cursor = await conn.execute(
                "SELECT 1 FROM information_schema.columns WHERE table_schema = %s AND table_name = %s AND column_name = %s",
                (schema, table, DUMP_VERSION_COLUMN),
            )
            if await cursor.fetchone() is None:
                await conn.execute(f"ALTER TABLE {entity.table} ADD COLUMN {DUMP_VERSION_COLUMN} TEXT")
                added.append(entity.table)
    try:
        yield database_url
    finally:
        await _wipe(database_url)
        async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as conn:
            for table in added:
                await conn.execute(f"ALTER TABLE {table} DROP COLUMN {DUMP_VERSION_COLUMN}")


async def _committed(url: str, write: Callable[[psycopg.AsyncConnection[Any]], Awaitable[None]]) -> None:
    async with await psycopg.AsyncConnection.connect(url) as conn:
        await write(conn)
        await conn.commit()


async def _wait_until_blocked(url: str, pid: int) -> None:
    """Return once backend `pid` is waiting on a lock, so the overlap is real rather than timed."""
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as observer:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + DEADLINE_S
        while loop.time() < deadline:
            cursor = await observer.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (pid,))
            row = await cursor.fetchone()
            if row is not None and row[0] == "Lock":
                return
            await asyncio.sleep(0.02)
    pytest.fail(f"backend {pid} never waited on a lock")


async def _overlap(url: str, first: Any, second: Any) -> None:
    """Run `first` and leave it uncommitted, start `second`, and commit `first` once `second` waits on it."""
    holder = await psycopg.AsyncConnection.connect(url)
    waiter = await psycopg.AsyncConnection.connect(url)
    try:
        await asyncio.wait_for(first(holder), DEADLINE_S)
        late = asyncio.create_task(second(waiter))
        await _wait_until_blocked(url, waiter.info.backend_pid)
        await holder.commit()
        await asyncio.wait_for(late, DEADLINE_S)
        await waiter.commit()
    finally:
        await holder.close()
        await waiter.close()


async def _ledger(url: str, mbids: list[str]) -> dict[str, list[tuple[int | None, int | None]]]:
    async with await psycopg.AsyncConnection.connect(url) as conn:
        cursor = await conn.execute(
            "SELECT external_id, discogs_id_before, discogs_id_after FROM public.identity_link_events "
            "WHERE provider = 'musicbrainz' AND external_id = ANY(%s) ORDER BY recorded_at, id",
            (mbids,),
        )
        ledger: dict[str, list[tuple[int | None, int | None]]] = {mbid: [] for mbid in mbids}
        for mbid, before, after in await cursor.fetchall():
            ledger[mbid].append((before, after))
        return ledger


async def _rows(url: str, kind: Kind, mbids: list[str]) -> dict[str, tuple[str, int]]:
    async with await psycopg.AsyncConnection.connect(url) as conn:
        cursor = await conn.execute(
            f"SELECT mbid::text, name, {kind.id_field} FROM {kind.table} WHERE mbid = ANY(%s::uuid[])",  # noqa: S608 - fixed test constants
            (mbids,),
        )
        return {row[0]: (row[1], row[2]) for row in await cursor.fetchall()}


async def _v1_then_v2_overlapping(url: str, kind: Kind, *, guarded: bool) -> None:
    """v1 holds its transaction open while v2 arrives: the ledger must read `1 -> 2`, then `2 -> 3`."""
    process = getattr(_processor(guarded=guarded), kind.process)
    await _committed(url, lambda conn: process(conn, _record(kind, "v0", V0_ID, V0)))

    await _overlap(
        url,
        lambda conn: process(conn, _record(kind, "v1", V1_ID, V1)),
        lambda conn: process(conn, _record(kind, "v2", V2_ID, V2)),
    )

    assert await _rows(url, kind, [MBID]) == {MBID: ("v2", V2_ID)}
    assert (await _ledger(url, [MBID]))[MBID] == [(V0_ID, V1_ID), (V1_ID, V2_ID)]


@EVERY_KIND
async def test_overlapping_messages_record_each_link_change_as_it_happened(database_url: str, kind: Kind) -> None:
    """Before the record lock, v2 read the Discogs id stored before v1 committed and recorded `1 -> 3`.

    The ledger needs the lock before the schema declares `dump_version` too, so this runs unguarded.
    """
    await _v1_then_v2_overlapping(database_url, kind, guarded=False)


@EVERY_KIND
async def test_overlapping_messages_record_each_link_change_with_the_guard_on(versioned_url: str, kind: Kind) -> None:
    await _v1_then_v2_overlapping(versioned_url, kind, guarded=True)


@EVERY_KIND
async def test_an_older_message_that_waited_on_a_newer_one_writes_nothing(versioned_url: str, kind: Kind) -> None:
    """v2 reaches the lock first and v1 waits on it: v1 is stale once v2 commits, child rows included.

    Before the lock, v1's stale check ran while v2 was still in flight and found v0: the guard
    kept the row, but v1's relationship (one v2 does not have) was written anyway.
    """
    processor = _processor(guarded=True)
    process = getattr(processor, kind.process)
    await _committed(versioned_url, lambda conn: process(conn, _record(kind, "v0", V0_ID, V0)))
    stale_relation = [{"target_mbid": TARGET_MBID, "target_type": "label", "type": "contract"}]

    await _overlap(
        versioned_url,
        lambda conn: process(conn, _record(kind, "v2", V2_ID, V2)),
        lambda conn: process(conn, _record(kind, "v1", V1_ID, V1, relations=stale_relation)),
    )

    assert await _rows(versioned_url, kind, [MBID]) == {MBID: ("v2", V2_ID)}
    assert (await _ledger(versioned_url, [MBID]))[MBID] == [(V0_ID, V2_ID)]
    async with await psycopg.AsyncConnection.connect(versioned_url) as conn:
        cursor = await conn.execute("SELECT count(*) FROM musicbrainz.relationships WHERE source_mbid = %s", (MBID,))
        assert await cursor.fetchone() == (0,)


async def test_the_finding_s_scenario_ends_on_the_newest_version_with_a_true_ledger(versioned_url: str) -> None:
    """The judge's run, through the processor: v0 loaded, then v1 and v2 for every record, adjacent and in order.

    Each message is one transaction on one of twelve connections, as a consumer runs them. Every
    record must end on v2, and its ledger must be one unbroken chain from v0's id to v2's: either
    `1 -> 2, 2 -> 3`, or `1 -> 3` when v2 took the lock first and v1 was refused as stale.
    """
    kind = next(kind for kind in KINDS if kind.entity_kind == "artist")
    mbids = _scenario_mbids()
    processor = _processor(guarded=True)
    connections = asyncio.Queue[psycopg.AsyncConnection[Any]]()
    for _ in range(CONSUMER_CONCURRENCY):
        connections.put_nowait(await psycopg.AsyncConnection.connect(versioned_url))

    async def deliver(record: dict[str, Any]) -> None:
        conn = await connections.get()
        try:
            async with conn.transaction():
                await processor.process_artist(conn, record)
        finally:
            connections.put_nowait(conn)

    try:
        await asyncio.wait_for(asyncio.gather(*(deliver(_record(kind, "v0", V0_ID, V0, mbid=mbid)) for mbid in mbids)), DEADLINE_S)
        published = [record for mbid in mbids for record in (_record(kind, "v1", V1_ID, V1, mbid=mbid), _record(kind, "v2", V2_ID, V2, mbid=mbid))]
        await asyncio.wait_for(asyncio.gather(*(deliver(record) for record in published)), DEADLINE_S)
    finally:
        while not connections.empty():
            await connections.get_nowait().close()

    rows = await _rows(versioned_url, kind, mbids)
    assert sorted(set(rows.values())) == [("v2", V2_ID)]
    assert len(rows) == SCENARIO_RECORDS
    broken = {mbid: events for mbid, events in (await _ledger(versioned_url, mbids)).items() if not _is_chain(events, V0_ID, V2_ID)}
    assert broken == {}


def _is_chain(events: list[tuple[int | None, int | None]], start: int, end: int) -> bool:
    """Whether the events, in any order, form one path from `start` to `end` that uses each of them once."""
    remaining = list(events)
    current = start
    while remaining:
        step = next((event for event in remaining if event[0] == current), None)
        if step is None:
            return False
        remaining.remove(step)
        current = step[1]  # type: ignore[assignment]
    return current == end
