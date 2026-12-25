"""Real-PostgreSQL regressions for purging entities deleted or merged upstream.

An artist, label, release group or release that a new MusicBrainz dump no longer carries used to
stay in PostgreSQL for good. The purge removed its relationships and external links and left the
row, so a merged artist stayed a ghost with a live-looking Discogs link, a removed release kept
its media edges, and no ``link_removed`` event was ever written. These tests run the scenario end
to end, with nothing stubbed below the processor: two dumps, the second without one entity of
each kind, then the seen purge.

They need a schema that declares the entity seen lists, ``loader_seen.musicbrainz_<kind>``
(``groovemap-database-schema`` 0.19.0). Against an older one every test here skips.
"""

from __future__ import annotations

import os
import uuid
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from common import AsyncPostgreSQLPool, WriteAdmission
from groovemap_schema.postgres import create_postgres_schema
from psycopg.conninfo import conninfo_to_dict

from brainztableinator._persistence import PostgreSQLMusicBrainzWriter
from brainztableinator._reconciliation import StaleChildRowPurge
from brainztableinator._record_processing import MusicBrainzRecordProcessor
from brainztableinator._seen_lists import ReloadMode, entity_seen_lists_present


if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from datetime import datetime


pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

DATA_TYPES = ("artists", "labels", "release-groups", "releases")
LISTS = ("relationships", "external_links", "artists", "labels", "release_groups", "releases")
CHILD_TABLES = ("musicbrainz.relationships", "musicbrainz.external_links")
ENTITY_TABLES = ("musicbrainz.artists", "musicbrainz.labels", "musicbrainz.release_groups", "musicbrainz.releases")
FIRST_DUMP = "20261001-001001"
SECOND_DUMP = "20261101-001001"

KEPT_ARTIST = str(uuid.UUID(int=0xA1))
GHOST_ARTIST = str(uuid.UUID(int=0xA2))
KEPT_LABEL = str(uuid.UUID(int=0xB1))
GHOST_LABEL = str(uuid.UUID(int=0xB2))
KEPT_GROUP = str(uuid.UUID(int=0xC1))
GHOST_GROUP = str(uuid.UUID(int=0xC2))
KEPT_RELEASE = str(uuid.UUID(int=0xD1))
GHOST_RELEASE = str(uuid.UUID(int=0xD2))
# A second MusicBrainz release naming the kept release's Discogs release: its media range must
# survive the ghost release that shares nothing with it, and the kept one's must too.
GHOST_DISCOGS_RELEASE = 9002
KEPT_DISCOGS_RELEASE = 9001
GHOSTS = {
    "musicbrainz.artists": GHOST_ARTIST,
    "musicbrainz.labels": GHOST_LABEL,
    "musicbrainz.release_groups": GHOST_GROUP,
    "musicbrainz.releases": GHOST_RELEASE,
}


class _NullObserver:
    def flush(self, entity: str) -> Any:
        del entity
        return nullcontext(None)

    def record(self, entity: str, size: int, duration_s: float, outcome: str) -> None:
        del entity, size, duration_s, outcome

    def alias_conflict(self, entity: str, identifier: str) -> None:
        del entity, identifier

    def set_outcome(self, span: Any, outcome: str) -> None:
        del span, outcome


@pytest_asyncio.fixture
async def pool() -> AsyncIterator[AsyncPostgreSQLPool]:
    database_url = os.environ.get("TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
    built = AsyncPostgreSQLPool(connection_params=conninfo_to_dict(database_url), max_retries=1)
    await built.initialize()
    try:
        failures = await create_postgres_schema(built)
        assert failures == 0, f"{failures} schema statements failed against the integration container"
        if not await entity_seen_lists_present(built, MagicMock(), ReloadMode.SEEN):
            pytest.skip("the schema under test has no entity seen lists (loader_seen.musicbrainz_<kind>)")
        await _truncate(built)
        yield built
    finally:
        await _truncate(built)
        await built.close()


async def _execute(pool: AsyncPostgreSQLPool, statement: str, params: Any = None) -> list[tuple[Any, ...]]:
    async with pool.connection() as conn:
        await conn.set_autocommit(True)
        cursor = await conn.execute(statement, params)
        return await cursor.fetchall() if cursor.description else []


async def _scalar(pool: AsyncPostgreSQLPool, statement: str, params: Any = None) -> Any:
    return (await _execute(pool, statement, params))[0][0]


async def _truncate(pool: AsyncPostgreSQLPool) -> None:
    await _execute(pool, f"TRUNCATE {', '.join((*CHILD_TABLES, *ENTITY_TABLES))}")
    await _execute(pool, "TRUNCATE public.identity_link_events")
    await _execute(pool, "DELETE FROM graph.issued_on WHERE source = 'musicbrainz'")
    for data_type in LISTS:
        await _execute(pool, "SELECT loader_seen.start('musicbrainz', %s)", (data_type,))


def _processor(mode: ReloadMode, *, entity_lists: bool = True) -> MusicBrainzRecordProcessor:
    writer = PostgreSQLMusicBrainzWriter(
        refresh_updated_at=True, reload_mode=mode, version_guard=True, entity_seen_lists=entity_lists and mode.appends
    )
    return MusicBrainzRecordProcessor(writer, _NullObserver(), lambda record: record)


def _artist(mbid: str, discogs_id: int, dump_version: str) -> dict[str, Any]:
    return {
        "id": mbid,
        "mbid": mbid,
        "name": f"Artist {discogs_id}",
        "dump_version": dump_version,
        "discogs_artist_id": discogs_id,
        "relations": [{"target_mbid": KEPT_LABEL, "target_type": "label", "type": "recording contract"}],
        "external_links": [{"url": f"https://example.com/artist/{discogs_id}", "service": "official homepage"}],
    }


def _label(mbid: str, discogs_id: int, dump_version: str) -> dict[str, Any]:
    return {"id": mbid, "mbid": mbid, "name": f"Label {discogs_id}", "dump_version": dump_version, "discogs_label_id": discogs_id}


def _group(mbid: str, discogs_id: int, dump_version: str) -> dict[str, Any]:
    return {"id": mbid, "mbid": mbid, "name": f"Group {discogs_id}", "dump_version": dump_version, "discogs_master_id": discogs_id}


def _release(mbid: str, discogs_id: int, dump_version: str) -> dict[str, Any]:
    return {
        "id": mbid,
        "mbid": mbid,
        "name": f"Release {discogs_id}",
        "dump_version": dump_version,
        "release_group_mbid": KEPT_GROUP,
        "discogs_release_id": discogs_id,
        "media": {"items": [{"medium": "vinyl-lp", "family": "vinyl", "qty": 1}]},
    }


def _dump(dump_version: str, *, ghosts: bool) -> dict[str, list[dict[str, Any]]]:
    """One extraction per entity kind: the kept entity of each, and the ghost too when GHOSTS."""
    dump: dict[str, list[dict[str, Any]]] = {
        "artist": [_artist(KEPT_ARTIST, 101, dump_version)],
        "label": [_label(KEPT_LABEL, 201, dump_version)],
        "release-group": [_group(KEPT_GROUP, 301, dump_version)],
        "release": [_release(KEPT_RELEASE, KEPT_DISCOGS_RELEASE, dump_version)],
    }
    if ghosts:
        dump["artist"].append(_artist(GHOST_ARTIST, 102, dump_version))
        dump["label"].append(_label(GHOST_LABEL, 202, dump_version))
        dump["release-group"].append(_group(GHOST_GROUP, 302, dump_version))
        dump["release"].append(_release(GHOST_RELEASE, GHOST_DISCOGS_RELEASE, dump_version))
    return dump


_PROCESS = {
    "artist": "process_artist",
    "label": "process_label",
    "release-group": "process_release_group",
    "release": "process_release",
}


async def _run(pool: AsyncPostgreSQLPool, processor: MusicBrainzRecordProcessor, dump: dict[str, list[dict[str, Any]]]) -> None:
    for kind, records in dump.items():
        for record in records:
            async with pool.connection() as conn:
                await conn.set_autocommit(False)
                async with conn.transaction():
                    await getattr(processor, _PROCESS[kind])(conn, record)


async def _previous_extraction(pool: AsyncPostgreSQLPool) -> datetime:
    """Age every row and restart every list, as the previous extraction's settlement did; return the next start."""
    for table in (*CHILD_TABLES, *ENTITY_TABLES):
        await _execute(pool, f"UPDATE {table} SET updated_at = NOW() - INTERVAL '1 day'")  # noqa: S608 -- module constants
    for data_type in LISTS:
        await _execute(pool, "SELECT loader_seen.start('musicbrainz', %s)", (data_type,))
    await _execute(pool, "UPDATE loader_seen.lists SET opened_at = NOW() - INTERVAL '1 hour' WHERE loader = 'musicbrainz'")
    started_at: datetime = await _scalar(pool, "SELECT NOW() - INTERVAL '30 minutes'")
    return started_at


def _signal(started_at: datetime, record_counts: dict[str, int] | None = None) -> dict[str, Any]:
    return {
        "type": "extraction_complete",
        "version": SECOND_DUMP,
        "timestamp": started_at.isoformat(),
        "started_at": started_at.isoformat(),
        "record_counts": record_counts or dict.fromkeys(DATA_TYPES, 1),
    }


def _latched(pool: AsyncPostgreSQLPool, started_at: datetime, mode: ReloadMode = ReloadMode.SEEN, **signal: Any) -> StaleChildRowPurge:
    purge = StaleChildRowPurge(pool, MagicMock(), admission=WriteAdmission(4), mode=mode, entity_lists=True)
    for data_type in DATA_TYPES:
        purge.record_completion(data_type, _signal(started_at, **signal))
    return purge


async def _mbids(pool: AsyncPostgreSQLPool) -> dict[str, set[str]]:
    return {table: {row[0] for row in await _execute(pool, f"SELECT mbid::text FROM {table}")} for table in ENTITY_TABLES}  # noqa: S608


async def _link_events(pool: AsyncPostgreSQLPool) -> list[tuple[Any, ...]]:
    return await _execute(
        pool,
        "SELECT entity_kind, external_id, event, discogs_id_before, discogs_id_after, dated_from, source_ref "
        "FROM public.identity_link_events ORDER BY entity_kind",
    )


async def _media_ranges(pool: AsyncPostgreSQLPool) -> set[str]:
    return {row[0] for row in await _execute(pool, "SELECT DISTINCT release_id FROM graph.issued_on WHERE source = 'musicbrainz'")}


async def _first_dump_then_second(pool: AsyncPostgreSQLPool, mode: ReloadMode = ReloadMode.SEEN) -> datetime:
    await _run(pool, _processor(mode), _dump(FIRST_DUMP, ghosts=True))
    started_at = await _previous_extraction(pool)
    await _run(pool, _processor(mode), _dump(SECOND_DUMP, ghosts=False))
    return started_at


def _everything() -> dict[str, set[str]]:
    return {
        "musicbrainz.artists": {KEPT_ARTIST, GHOST_ARTIST},
        "musicbrainz.labels": {KEPT_LABEL, GHOST_LABEL},
        "musicbrainz.release_groups": {KEPT_GROUP, GHOST_GROUP},
        "musicbrainz.releases": {KEPT_RELEASE, GHOST_RELEASE},
    }


# ── The scenario in the finding ─────────────────────────────────────────────


async def test_a_seen_purge_removes_every_entity_the_new_dump_dropped_and_files_its_link_removal(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    assert await _scalar(pool, "SELECT count(*) FROM public.identity_link_events") == 0

    deleted = await _latched(pool, started_at).purge()

    assert {table: deleted[table] for table in ENTITY_TABLES} == dict.fromkeys(ENTITY_TABLES, 1)
    assert await _mbids(pool) == {
        "musicbrainz.artists": {KEPT_ARTIST},
        "musicbrainz.labels": {KEPT_LABEL},
        "musicbrainz.release_groups": {KEPT_GROUP},
        "musicbrainz.releases": {KEPT_RELEASE},
    }
    # The ghost artist's own relationship and link went with it, as before; the kept ones stayed.
    assert {row[0] for row in await _execute(pool, "SELECT source_mbid::text FROM musicbrainz.relationships")} == {KEPT_ARTIST}
    assert {row[0] for row in await _execute(pool, "SELECT url FROM musicbrainz.external_links")} == {"https://example.com/artist/101"}
    # Each removed entity's Discogs link leaves the identity ledger with it.
    assert await _link_events(pool) == [
        ("artist", GHOST_ARTIST, "link_removed", 102, None, "groovemap_load", SECOND_DUMP),
        ("label", GHOST_LABEL, "link_removed", 202, None, "groovemap_load", SECOND_DUMP),
        ("master", GHOST_GROUP, "link_removed", 302, None, "groovemap_load", SECOND_DUMP),
        ("release", GHOST_RELEASE, "link_removed", 9002, None, "groovemap_load", SECOND_DUMP),
    ]
    # The removed release's media edges are gone; the kept release's are untouched.
    assert await _media_ranges(pool) == {str(KEPT_DISCOGS_RELEASE)}
    # Every list restarted for the next extraction.
    opened = dict(await _execute(pool, "SELECT data_type, opened_at FROM loader_seen.lists WHERE loader = 'musicbrainz'"))
    assert set(opened) == set(LISTS)
    assert all(value > started_at for value in opened.values())


async def test_a_media_range_another_live_release_still_names_is_kept(pool: AsyncPostgreSQLPool) -> None:
    # The ghost release shares its Discogs release with a release that is still upstream.
    sibling = str(uuid.UUID(int=0xD3))
    first = _dump(FIRST_DUMP, ghosts=True)
    first["release"].append(_release(sibling, GHOST_DISCOGS_RELEASE, FIRST_DUMP))
    await _run(pool, _processor(ReloadMode.SEEN), first)
    started_at = await _previous_extraction(pool)
    second = _dump(SECOND_DUMP, ghosts=False)
    second["release"].append(_release(sibling, GHOST_DISCOGS_RELEASE, SECOND_DUMP))
    await _run(pool, _processor(ReloadMode.SEEN), second)

    await _latched(pool, started_at, record_counts={**dict.fromkeys(DATA_TYPES, 1), "releases": 2}).purge()

    assert (await _mbids(pool))["musicbrainz.releases"] == {KEPT_RELEASE, sibling}
    assert await _media_ranges(pool) == {str(KEPT_DISCOGS_RELEASE), str(GHOST_DISCOGS_RELEASE)}


async def test_a_record_older_than_the_stored_row_still_keeps_its_entity(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    # A late message from the first dump for the kept artist: refused, but it is upstream.
    await _run(pool, _processor(ReloadMode.SEEN), {"artist": [_artist(KEPT_ARTIST, 101, FIRST_DUMP)]})
    seen = await _scalar(pool, "SELECT seen_keys FROM loader_seen.status('musicbrainz', 'artists', %s)", (started_at,))
    assert seen == 1

    await _latched(pool, started_at).purge()

    assert KEPT_ARTIST in (await _mbids(pool))["musicbrainz.artists"]


# ── The guards: nothing purges unless the extraction was seen whole ─────────


async def test_an_extraction_this_loader_did_not_see_whole_purges_nothing(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    # The extractor sent two artists; one never reached the loader (a queue emptied part-way).
    purge = _latched(pool, started_at, record_counts={**dict.fromkeys(DATA_TYPES, 1), "artists": 2})

    assert await purge.purge() == {}

    assert purge.lost_lists == ("loader_seen.musicbrainz_artists",)
    assert await _mbids(pool) == _everything()
    # Not even the child rows of the ghost: its records' relationships may be upstream too.
    assert await _scalar(pool, "SELECT count(*) FROM musicbrainz.relationships") == 2
    assert await _link_events(pool) == []


async def test_a_resumed_extraction_whose_records_predate_its_start_purges_nothing(pool: AsyncPostgreSQLPool) -> None:
    await _run(pool, _processor(ReloadMode.SEEN), _dump(FIRST_DUMP, ghosts=True))
    await _previous_extraction(pool)
    await _run(pool, _processor(ReloadMode.SEEN), _dump(SECOND_DUMP, ghosts=False))
    # The producer restarted and reports the types it finished earlier with their full counts,
    # under a start later than every sighting.
    resumed_at: datetime = await _scalar(pool, "SELECT NOW() + INTERVAL '1 second'")
    await _execute(pool, "UPDATE loader_seen.lists SET opened_at = %s - INTERVAL '1 hour' WHERE loader = 'musicbrainz'", (resumed_at,))

    purge = _latched(pool, resumed_at)
    assert await purge.purge() == {}

    assert set(purge.lost_lists) == {f"loader_seen.musicbrainz_{table}" for table in ("artists", "labels", "release_groups", "releases")}
    assert await _mbids(pool) == _everything()


async def test_a_list_emptied_by_a_crash_purges_nothing(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    await _execute(pool, "TRUNCATE loader_seen.lists, loader_seen.musicbrainz_releases")

    purge = _latched(pool, started_at)
    assert await purge.purge() == {}

    assert "loader_seen.musicbrainz_releases" in purge.lost_lists
    assert await _mbids(pool) == _everything()
    assert await _media_ranges(pool) == {str(KEPT_DISCOGS_RELEASE), str(GHOST_DISCOGS_RELEASE)}


async def test_a_dead_letter_purges_no_entity(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    purge = _latched(pool, started_at)
    purge.record_dead_letter("labels")

    assert await purge.purge() == {}
    assert await _mbids(pool) == _everything()


async def test_a_shrink_past_the_cap_is_refused(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    purge = StaleChildRowPurge(pool, MagicMock(), admission=WriteAdmission(4), mode=ReloadMode.SEEN, entity_lists=True, max_delete_fraction=0.5)
    for data_type in DATA_TYPES:
        purge.record_completion(data_type, _signal(started_at))

    deleted = await purge.purge()

    assert {table: deleted[table] for table in ENTITY_TABLES} == dict.fromkeys(ENTITY_TABLES, 0)
    assert await _mbids(pool) == _everything()


# ── Replays and out-of-order signals ────────────────────────────────────────


async def test_a_replayed_signal_even_after_a_restart_deletes_and_files_nothing_more(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool)
    await _latched(pool, started_at).purge()
    after = await _mbids(pool)
    events = await _link_events(pool)
    # The next extraction's first record has already been written.
    await _run(pool, _processor(ReloadMode.SEEN), {"artist": [_artist(GHOST_ARTIST, 102, "20261201-001001")]})

    # A fresh process, as after a restart, sees the same four signals redelivered: the lists
    # restarted when the extraction settled, after it began, so none is intact for it.
    replay = _latched(pool, started_at)
    assert await replay.purge() == {}

    assert await _mbids(pool) == {**after, "musicbrainz.artists": {KEPT_ARTIST, GHOST_ARTIST}}
    assert await _link_events(pool) == events


async def test_shadow_appends_but_purges_no_entity(pool: AsyncPostgreSQLPool) -> None:
    started_at = await _first_dump_then_second(pool, ReloadMode.SHADOW)
    seen = await _scalar(pool, "SELECT seen_keys FROM loader_seen.status('musicbrainz', 'releases', %s)", (started_at,))
    assert seen == 1

    deleted = await _latched(pool, started_at, ReloadMode.SHADOW).purge()

    assert not set(deleted) & set(ENTITY_TABLES)
    assert await _mbids(pool) == _everything()
    assert await _link_events(pool) == []


async def test_without_the_entity_lists_seen_mode_leaves_the_entities_as_before(pool: AsyncPostgreSQLPool) -> None:
    await _run(pool, _processor(ReloadMode.SEEN, entity_lists=False), _dump(FIRST_DUMP, ghosts=True))
    started_at = await _previous_extraction(pool)
    await _run(pool, _processor(ReloadMode.SEEN, entity_lists=False), _dump(SECOND_DUMP, ghosts=False))
    purge = StaleChildRowPurge(pool, MagicMock(), admission=WriteAdmission(4), mode=ReloadMode.SEEN)
    for data_type in DATA_TYPES:
        purge.record_completion(data_type, _signal(started_at))

    await purge.purge()

    assert await _mbids(pool) == _everything()
