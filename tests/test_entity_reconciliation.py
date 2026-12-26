"""Unit coverage for reconciling the four MusicBrainz entity tables from their seen lists.

An artist, label, release group or release deleted or merged upstream used to stay in PostgreSQL
for good: the purge reached only the child tables, so the entity row, its Discogs link and (for a
release) its media edges looked live forever, and no ``link_removed`` event was filed. These tests
pin the statements the fix issues, and the guards that keep an incomplete, failed or partial
extraction from purging anything. The same behaviour against a real schema is in
``tests/integration/test_reload_seen_lists.py``.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from common import WriteAdmission

from brainztableinator._persistence import PostgreSQLMusicBrainzWriter
from brainztableinator._reconciliation import StaleChildRowPurge
from brainztableinator._record_processing import MusicBrainzRecordProcessor
from brainztableinator._seen_lists import (
    DEFAULT_SEEN_MIN_FRACTION,
    ENTITY_SEEN_APPENDS,
    ENTITY_SEEN_LISTS,
    ReloadMode,
    entity_seen_lists_present,
    parse_seen_min_fraction,
)
from brainztableinator.config import MusicBrainzSQLLoaderConfig
from tests.test_seen_lists import BOUNDARY, DATA_TYPES, _ScriptedCursor, _signal


RECORD_COUNT = 1000
ALL_LISTS = ("relationships", "external_links", "artists", "labels", "release_groups", "releases")
ENTITY_TABLES = ("musicbrainz.artists", "musicbrainz.labels", "musicbrainz.release_groups", "musicbrainz.releases")


def _latched(
    mock_async_pool: MagicMock,
    mode: ReloadMode = ReloadMode.SEEN,
    logger: MagicMock | None = None,
    min_seen_fraction: float = DEFAULT_SEEN_MIN_FRACTION,
    signal: dict[str, Any] | None = None,
) -> StaleChildRowPurge:
    purge = StaleChildRowPurge(
        mock_async_pool,
        logger or MagicMock(),
        admission=WriteAdmission(4),
        mode=mode,
        entity_lists=True,
        min_seen_fraction=min_seen_fraction,
    )
    for data_type in DATA_TYPES:
        purge.record_completion(data_type, signal or _signal())
    assert purge.is_latched()
    return purge


def _answers(seen_keys: dict[str, int] | None = None, stale: int = 3, total: int = 100, **extra: Any) -> dict[str, Any]:
    """Answer a seen-mode purge: every list intact and full, `stale` of `total` rows stale in each table."""
    seen = seen_keys or {}
    return {
        # First: the entity delete's final SELECT also reads `count(*) FROM gone`.
        "WITH gone AS": (stale, 2),
        "loader_seen.intact": (True,),
        "loader_seen.status": lambda params: (BOUNDARY - timedelta(days=1), True, seen.get(params[1], RECORD_COUNT)),
        'SELECT count(*) FROM "stale_': (stale,),
        "SELECT count(*) FROM": (total,),
        "rowcount": stale,
        **extra,
    }


def _entity_deletes(script: _ScriptedCursor) -> list[tuple[str, Any]]:
    return script.matching("WITH gone AS")


def _no_writes(script: _ScriptedCursor) -> None:
    texts = script.texts()
    assert not [text for text in texts if text.startswith(("DELETE", "WITH gone", "CREATE TEMP"))]


class TestSeenModePurgesEntities:
    @pytest.mark.asyncio
    async def test_each_entity_table_is_purged_from_its_list_with_link_removed_events(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        purge = _latched(mock_async_pool)

        deleted = await purge.purge()

        assert deleted == {"musicbrainz.relationships": 3, "musicbrainz.external_links": 3, **dict.fromkeys(ENTITY_TABLES, 3)}
        # Every list is checked and restarted, the entity lists with the child lists.
        assert [params[1] for _text, params in script.matching("loader_seen.intact")] == list(ALL_LISTS)
        assert [params[1] for _text, params in script.matching("loader_seen.start")] == list(ALL_LISTS)
        stale = [text for text, _params in script.matching("CREATE TEMP TABLE") if "mbid" in text]
        assert stale == [
            f'CREATE TEMP TABLE "stale_{table}" ON COMMIT DROP AS SELECT mbid FROM "loader_seen"."musicbrainz_{table}_stale"(%s)'  # noqa: S608 -- the statement text under test
            for table in ("artists", "labels", "release_groups", "releases")
        ]
        deletes = _entity_deletes(script)
        assert [text.split("DELETE FROM ")[1].split(" AS t")[0] for text, _params in deletes] == [
            '"musicbrainz"."artists"',
            '"musicbrainz"."labels"',
            '"musicbrainz"."release_groups"',
            '"musicbrainz"."releases"',
        ]
        # The event's entity kind is the ledger's (`master` for a release group), and its source
        # ref is the extraction whose dump no longer had the entity.
        assert [params for _text, params in deletes] == [
            ("artist", "2026-11-01"),
            ("label", "2026-11-01"),
            ("master", "2026-11-01"),
            ("release", "2026-11-01"),
        ]
        for (text, _params), link in zip(deletes, ("discogs_artist_id", "discogs_label_id", "discogs_master_id", "discogs_release_id"), strict=True):
            assert f'RETURNING t.mbid, t."{link}" AS link' in text
            assert "'link_removed', gone.link, NULL" in text
            assert "WHERE gone.link IS NOT NULL" in text
        assert purge.lost_lists == ()
        assert purge.is_settled

    @pytest.mark.asyncio
    async def test_a_removed_release_prunes_its_media_edges_before_the_row_goes(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())

        await _latched(mock_async_pool).purge()

        texts = script.texts()
        prunes = [index for index, text in enumerate(texts) if text.startswith("DELETE FROM graph.issued_on")]
        release_delete = next(index for index, text in enumerate(texts) if 'DELETE FROM "musicbrainz"."releases"' in text)
        assert len(prunes) == 1
        assert prunes[0] < release_delete
        prune_text, prune_params = script.statements[prunes[0]]
        assert prune_params == ("musicbrainz",)
        # Only this loader's half, and never a range a surviving release still names.
        assert "e.source = %s" in prune_text
        assert 'NOT EXISTS (SELECT 1 FROM "stale_releases" AS gone WHERE gone.mbid = live.mbid)' in prune_text

    @pytest.mark.asyncio
    async def test_a_signal_without_a_version_files_its_events_under_the_boundary(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        signal = {**_signal(), "version": None}

        await _latched(mock_async_pool, signal=signal).purge()

        assert {params[1] for _text, params in _entity_deletes(script)} == {BOUNDARY.isoformat()}


class TestTheGuardsKeepAPartialExtractionFromPurging:
    @pytest.mark.asyncio
    async def test_a_list_short_of_the_record_count_vetoes_the_whole_purge(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        # One label the extractor sent never reached its list: a resumed extraction, a queue
        # emptied part-way. Its row, and its relationships and links, may still be upstream.
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers({"labels": RECORD_COUNT - 1}))
        logger = MagicMock()
        purge = _latched(mock_async_pool, logger=logger)

        assert await purge.purge() == {}

        _no_writes(script)
        assert purge.lost_lists == ("loader_seen.musicbrainz_labels",)
        assert [params[1] for _text, params in script.matching("loader_seen.start")] == list(ALL_LISTS)
        assert purge.is_settled
        logger.error.assert_called_once()
        assert logger.error.call_args.kwargs["lists"] == {"labels": {"seen_keys": RECORD_COUNT - 1, "record_count": RECORD_COUNT, "required": 1000.0}}

    @pytest.mark.asyncio
    async def test_the_guard_fraction_is_configurable(self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers({"labels": 995}))

        deleted = await _latched(mock_async_pool, min_seen_fraction=0.99).purge()

        assert deleted["musicbrainz.labels"] == 3
        assert len(_entity_deletes(script)) == 4

    @pytest.mark.asyncio
    async def test_an_entity_list_that_is_not_intact_purges_nothing(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        answers = _answers()
        answers["loader_seen.intact"] = lambda params: (params[1] != "releases",)
        script = _ScriptedCursor(mock_cursor, mock_connection, answers)
        purge = _latched(mock_async_pool)

        assert await purge.purge() == {}

        _no_writes(script)
        assert purge.lost_lists == ("loader_seen.musicbrainz_releases",)
        assert len(script.matching("loader_seen.start")) == len(ALL_LISTS)

    @pytest.mark.asyncio
    async def test_the_delete_fraction_cap_refuses_an_entity_shrink_that_large(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers(stale=90, total=100))

        deleted = await _latched(mock_async_pool).purge()

        assert deleted == dict.fromkeys(("musicbrainz.relationships", "musicbrainz.external_links", *ENTITY_TABLES), 0)
        assert not [text for text in script.texts() if text.startswith(("DELETE", "WITH gone"))]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("veto", ["dead_letter", "retry", "empty_count", "partial_signals"])
    async def test_every_existing_veto_also_keeps_the_entities(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock, veto: str
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        purge = StaleChildRowPurge(mock_async_pool, MagicMock(), admission=WriteAdmission(4), mode=ReloadMode.SEEN, entity_lists=True)
        signals = DATA_TYPES[:3] if veto == "partial_signals" else DATA_TYPES
        for data_type in signals:
            signal = _signal()
            if veto == "empty_count":
                signal["record_counts"] = {**signal["record_counts"], "releases": 0}
            purge.record_completion(data_type, signal)
        if veto == "dead_letter":
            purge.record_dead_letter("artists")
        if veto == "retry":
            purge.record_retry("labels", str(uuid4()))

        assert await purge.purge() == {}
        _no_writes(script)


class TestReplaysAndOutOfOrderSignals:
    @pytest.mark.asyncio
    async def test_a_replayed_signal_after_the_purge_deletes_nothing_and_restarts_nothing(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        purge = _latched(mock_async_pool)
        await purge.purge()
        ran = len(script.statements)

        for data_type in DATA_TYPES:
            purge.record_completion(data_type, _signal())
        assert await purge.purge() == {}

        # Not even a list restart: the next extraction may already be appending.
        assert len(script.statements) == ran

    @pytest.mark.asyncio
    async def test_a_late_signal_from_an_older_extraction_cannot_drag_the_boundary_back(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        purge = _latched(mock_async_pool)
        await purge.purge()
        ran = len(script.statements)

        purge.record_completion("artists", _signal(BOUNDARY - timedelta(days=30)))
        assert purge.boundary == BOUNDARY
        assert await purge.purge() == {}
        assert len(script.statements) == ran

    @pytest.mark.asyncio
    async def test_a_newer_extraction_relatches_and_files_its_own_version(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        script = _ScriptedCursor(mock_cursor, mock_connection, _answers())
        purge = _latched(mock_async_pool)
        await purge.purge()

        newer = BOUNDARY + timedelta(days=30)
        for data_type in DATA_TYPES:
            purge.record_completion(data_type, {**_signal(newer), "version": "2026-12-01"})
        await purge.purge()

        assert [params[1] for _text, params in _entity_deletes(script)] == ["2026-11-01"] * 4 + ["2026-12-01"] * 4


class TestOtherModesNeverPurgeEntities:
    @pytest.mark.asyncio
    async def test_shadow_logs_each_entity_list_and_deletes_no_entity(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        shadow = (True, 100, 97, 3, 0, 0, [], [])
        script = _ScriptedCursor(mock_cursor, mock_connection, {"_shadow": shadow, **_answers()})
        logger = MagicMock()

        deleted = await _latched(mock_async_pool, ReloadMode.SHADOW, logger).purge()

        # The child tables keep their touch purge; no entity row is deleted.
        assert set(deleted) == {"musicbrainz.relationships", "musicbrainz.external_links"}
        assert not _entity_deletes(script)
        assert [
            text for text, _params in script.matching("_shadow") if "musicbrainz_" in text and "relationships" not in text and "external" not in text
        ] == [
            f'SELECT intact, total_rows, touch_purge, seen_purge, refreshed_not_seen, seen_not_refreshed, refreshed_not_seen_sample, seen_not_refreshed_sample FROM "loader_seen"."musicbrainz_{table}_shadow"(%s)'  # noqa: S608 -- the statement text under test
            for table in ("artists", "labels", "release_groups", "releases")
        ]
        entity_logs = [call for call in logger.info.call_args_list if call.kwargs.get("table") in ENTITY_TABLES and "guard_passes" in call.kwargs]
        assert len(entity_logs) == 4
        assert all(call.kwargs["matches"] and call.kwargs["seen_purge"] == 3 and "touch_purge" not in call.kwargs for call in entity_logs)
        assert len(script.matching("loader_seen.start")) == len(ALL_LISTS)

    @pytest.mark.asyncio
    async def test_shadow_warns_when_seen_mode_would_not_trust_a_list(
        self, mock_async_pool: MagicMock, mock_connection: MagicMock, mock_cursor: MagicMock
    ) -> None:
        shadow = (True, 100, 97, 3, 0, 0, [], [])
        _ScriptedCursor(mock_cursor, mock_connection, {"_shadow": shadow, **_answers({"artists": 10})})
        logger = MagicMock()

        await _latched(mock_async_pool, ReloadMode.SHADOW, logger).purge()

        warned = [call for call in logger.warning.call_args_list if call.kwargs.get("table") == "musicbrainz.artists"]
        assert len(warned) == 1
        assert warned[0].kwargs["guard_passes"] is False

    def test_touch_mode_reconciles_no_entity_table_even_with_the_lists(self, mock_async_pool: MagicMock) -> None:
        purge = StaleChildRowPurge(mock_async_pool, MagicMock(), mode=ReloadMode.TOUCH, entity_lists=True)
        assert purge.entity_tables == ()
        assert purge.list_data_types == ("relationships", "external_links")

    def test_without_the_lists_seen_mode_reconciles_only_the_child_tables(self, mock_async_pool: MagicMock) -> None:
        purge = StaleChildRowPurge(mock_async_pool, MagicMock(), mode=ReloadMode.SEEN)
        assert purge.entity_tables == ()


class TestEntityAppends:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("method", "kind", "values"),
        [
            ("upsert_artist", "artist", (None,) * 17),
            ("upsert_label", "label", (None,) * 12),
            ("upsert_release", "release", (None,) * 9),
            ("upsert_release_group", "release-group", (None,) * 9),
        ],
    )
    async def test_every_entity_write_appends_its_mbid_in_the_same_transaction(
        self, mock_connection: MagicMock, mock_cursor: MagicMock, method: str, kind: str, values: tuple[Any, ...]
    ) -> None:
        mbid = str(uuid4())
        writer = PostgreSQLMusicBrainzWriter(reload_mode=ReloadMode.SEEN, entity_seen_lists=True)

        await getattr(writer, method)(mock_connection, (mbid, *values[1:]), "20261101")

        statements = [call.args for call in mock_cursor.execute.await_args_list]
        assert statements[-1] == (ENTITY_SEEN_APPENDS[kind], (mbid,))
        assert ENTITY_SEEN_APPENDS[kind] == f"INSERT INTO {ENTITY_SEEN_LISTS[kind].relation} (seen_key) VALUES (%s::uuid)"  # noqa: S608 -- the statement text under test

    @pytest.mark.asyncio
    async def test_no_append_without_the_lists(self, mock_connection: MagicMock, mock_cursor: MagicMock) -> None:
        writer = PostgreSQLMusicBrainzWriter(reload_mode=ReloadMode.SEEN)

        await writer.upsert_label(mock_connection, (str(uuid4()), *(None,) * 11), "20261101")

        assert not [call for call in mock_cursor.execute.await_args_list if "loader_seen" in str(call.args[0])]

    @pytest.mark.asyncio
    async def test_a_record_older_than_the_stored_row_still_counts_as_seen(self, mock_connection: MagicMock) -> None:
        # A newer dump wrote the row, so the entity is upstream; without the sighting the list
        # would fall short of `record_counts` and the guard would veto every purge.
        writer = MagicMock()
        writer.lock_record = AsyncMock()
        writer.mark_entity_seen = AsyncMock()
        writer.newer_stored_version = AsyncMock(return_value="20261201")
        writer.upsert_artist = AsyncMock()
        processor = MusicBrainzRecordProcessor(writer, MagicMock(), MagicMock())
        mbid = str(uuid4())

        await processor.process_artist(mock_connection, {"mbid": mbid, "name": "Old", "dump_version": "20261101"})

        writer.mark_entity_seen.assert_awaited_once_with(mock_connection, "artist", mbid)
        writer.upsert_artist.assert_not_awaited()


class TestTheEntityProbe:
    @pytest.mark.asyncio
    async def test_touch_mode_never_probes(self, mock_async_pool: MagicMock) -> None:
        assert await entity_seen_lists_present(mock_async_pool, MagicMock(), ReloadMode.TOUCH) is False
        mock_async_pool.connection.assert_not_called()

    @pytest.mark.asyncio
    async def test_it_asks_for_the_four_lists_and_their_functions(self, mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
        mock_cursor.fetchall.return_value = []

        assert await entity_seen_lists_present(mock_async_pool, MagicMock(), ReloadMode.SHADOW) is True

        params = mock_cursor.execute.await_args.args[1]
        assert params["relations"] == [f"loader_seen.musicbrainz_{table}" for table in ("artists", "labels", "release_groups", "releases")]
        assert "loader_seen.musicbrainz_releases_stale(timestamp with time zone)" in params["functions"]
        assert "loader_seen.musicbrainz_artists_shadow(timestamp with time zone, integer)" in params["functions"]

    @pytest.mark.asyncio
    async def test_a_schema_without_them_leaves_the_entities_unreconciled(self, mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
        mock_cursor.fetchall.return_value = [("loader_seen.musicbrainz_artists",)]
        logger = MagicMock()

        assert await entity_seen_lists_present(mock_async_pool, logger, ReloadMode.SEEN) is False
        logger.warning.assert_called_once()

    @pytest.mark.asyncio
    async def test_a_failed_probe_leaves_them_unreconciled(self, mock_async_pool: MagicMock, mock_cursor: MagicMock) -> None:
        mock_cursor.execute.side_effect = RuntimeError("down")
        logger = MagicMock()

        assert await entity_seen_lists_present(mock_async_pool, logger, ReloadMode.SEEN) is False
        logger.error.assert_called_once()


class TestSeenMinFraction:
    def test_unset_or_blank_is_every_record(self) -> None:
        assert DEFAULT_SEEN_MIN_FRACTION == 1.0
        assert parse_seen_min_fraction(None) == 1.0
        assert parse_seen_min_fraction(" ") == 1.0

    def test_a_fraction_in_range_parses(self) -> None:
        assert parse_seen_min_fraction("0.95") == 0.95

    @pytest.mark.parametrize("raw", ["0", "1.5", "-1", "most", "nan"])
    def test_anything_else_is_a_configuration_error(self, raw: str) -> None:
        with pytest.raises(ValueError, match="SEEN_MIN_FRACTION"):
            parse_seen_min_fraction(raw)

    def test_the_configuration_reads_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name, value in {
            "RABBITMQ_USERNAME": "u",
            "RABBITMQ_PASSWORD": "p",
            "POSTGRES_HOST": "h",
            "POSTGRES_USERNAME": "u",
            "POSTGRES_PASSWORD": "p",
            "POSTGRES_DATABASE": "d",
        }.items():
            monkeypatch.setenv(name, value)
        monkeypatch.delenv("SEEN_MIN_FRACTION", raising=False)
        assert MusicBrainzSQLLoaderConfig.from_env().seen_min_fraction == 1.0
        monkeypatch.setenv("SEEN_MIN_FRACTION", "0.98")
        assert MusicBrainzSQLLoaderConfig.from_env().seen_min_fraction == 0.98


def test_the_entity_lists_cover_every_producer_type_once() -> None:
    assert sorted(entity.record_type for entity in ENTITY_SEEN_LISTS.values()) == sorted(DATA_TYPES)
