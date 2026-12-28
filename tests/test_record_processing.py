"""Tests for the private MusicBrainz record-processing boundary."""

from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
import structlog
from common.identifiers import IdentifierValidationError
from common.identity import AliasRef

from brainztableinator import _persistence
from brainztableinator._record_processing import (
    MusicBrainzRecordProcessor,
    _AliasConflictSummary,
    _legacy_identifiers_block,
    children_digest,
    json_type_name,
    malformed_child_rows,
)


ROOT = Path(__file__).parent.parent


class _Observer:
    def __init__(self) -> None:
        self.records: list[tuple[str, int, str]] = []
        self.conflicts: list[tuple[str, str]] = []

    @contextmanager
    def flush(self, _entity: str) -> Any:
        yield MagicMock()

    def record(self, entity: str, size: int, _duration_s: float, outcome: str) -> None:
        self.records.append((entity, size, outcome))

    def alias_conflict(self, entity: str, identifier: str) -> None:
        self.conflicts.append((entity, identifier))

    def set_outcome(self, span: Any, outcome: str) -> None:
        span.set_attribute("outcome", outcome)


def _writer() -> MagicMock:
    writer = MagicMock()
    for operation in (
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
    ):
        setattr(writer, operation, AsyncMock())
    writer.lock_record = AsyncMock()
    writer.mark_entity_seen = AsyncMock()
    writer.newer_stored_version = AsyncMock(return_value=None)
    return writer


@pytest.mark.asyncio
async def test_record_processor_maps_an_artist_before_delegating_writes() -> None:
    writer = _writer()
    observer = _Observer()
    processor = MusicBrainzRecordProcessor(writer, observer, MagicMock())
    conn = MagicMock()
    record = {
        "id": "artist-id",
        "name": "Artist",
        "life_span": {"ended": None},
        "aliases": None,
        "relations": [{"target_mbid": "label-id", "target_type": "label", "type": "contract"}],
        "external_links": [{"url": "https://example.com", "service": "homepage"}],
    }

    await processor.process_artist(conn, record)

    values = writer.upsert_artist.await_args.args[1]
    assert values[0] == "artist-id"
    assert values[7] is False
    assert values[13] == []
    # The stored document keeps everything the record carried except the two keys that are
    # written to their own tables; the caller's record is left untouched.
    # They come back as one digest, so a change in them alone is a change to the row.
    assert values[15] == {
        **{key: value for key, value in record.items() if key not in ("relations", "external_links")},
        "_children_sha256": children_digest(record),
    }
    assert "relations" in record
    assert "relations" not in values[15]
    assert "external_links" not in values[15]
    writer.insert_relationships.assert_awaited_once()
    writer.insert_external_links.assert_awaited_once()
    assert [record[:2] for record in observer.records] == [("artist", 1), ("artist", 1)]


def test_runtime_module_contains_no_entity_sql() -> None:
    runtime = (ROOT / "brainztableinator/brainztableinator.py").read_text(encoding="utf-8")
    statements = [
        *(("artists", statement) for statement in _persistence.ARTIST_WRITES.values()),
        *(("labels", statement) for statement in _persistence.LABEL_WRITES.values()),
        *(("releases", statement) for statement in _persistence.RELEASE_WRITES.values()),
        *(("release_groups", statement) for statement in _persistence.RELEASE_GROUP_WRITES.values()),
        ("relationships", _persistence.RELATIONSHIP_SEEN_INSERT),
        ("external_links", _persistence.EXTERNAL_LINK_SEEN_INSERT),
    ]

    assert "INSERT INTO musicbrainz" not in runtime
    assert "UPDATE musicbrainz" not in runtime
    for table, statement in statements:
        assert f"INSERT INTO musicbrainz.{table}" in statement


def _identity(
    monkeypatch: pytest.MonkeyPatch,
    *,
    resolved: dict[AliasRef, UUID] | None = None,
    attached: dict[AliasRef, UUID] | None = None,
) -> tuple[AsyncMock, AsyncMock]:
    """Replace the two identity calls with recorders that answer from fixed tables.

    A ref absent from ``resolved`` is an alias no provider has claimed, which is what an
    unresolvable Discogs id looks like from the loader's side.
    """
    resolve = AsyncMock(side_effect=lambda _conn, refs: {ref: (resolved or {})[ref] for ref in refs if ref in (resolved or {})})
    attach = AsyncMock(side_effect=lambda _conn, mapping: {ref: (attached or mapping)[ref] for ref in mapping})
    monkeypatch.setattr("brainztableinator._record_processing.resolve_aliases", resolve)
    monkeypatch.setattr("brainztableinator._record_processing.attach_aliases", attach)
    return resolve, attach


@pytest.mark.asyncio
async def test_a_release_naming_a_discogs_id_attaches_to_that_item_instead_of_minting(monkeypatch: pytest.MonkeyPatch) -> None:
    discogs_ref = AliasRef("discogs", "release", "4242")
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    native_id = uuid4()
    resolve, attach = _identity(monkeypatch, resolved={discogs_ref: native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())
    conn = MagicMock()

    await processor.process_release(conn, {"mbid": "release-mbid", "discogs_release_id": 4242, "media": {}})

    # The Discogs alias is read first and the MusicBrainz alias is attached to what it named,
    # so no second catalog item is minted for a record the Discogs loader already owns.
    resolve.assert_awaited_once_with(conn, [discogs_ref])
    attach.assert_awaited_once_with(conn, {musicbrainz_ref: native_id})
    assert writer.upsert_release.await_args.args[1][8] == native_id


@pytest.mark.asyncio
async def test_an_attach_losing_to_an_existing_alias_writes_the_id_that_alias_already_names(monkeypatch: pytest.MonkeyPatch) -> None:
    discogs_ref = AliasRef("discogs", "artist", "77")
    musicbrainz_ref = AliasRef("musicbrainz", "artist", "artist-mbid")
    discogs_native_id, incumbent_id = uuid4(), uuid4()
    _identity(monkeypatch, resolved={discogs_ref: discogs_native_id}, attached={musicbrainz_ref: incumbent_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())

    await processor.process_artist(MagicMock(), {"mbid": "artist-mbid", "discogs_artist_id": 77})

    # attach_aliases never overwrites: the row keeps whatever the existing alias resolves to.
    assert writer.upsert_artist.await_args.args[1][16] == incumbent_id


@pytest.mark.asyncio
async def test_a_label_without_a_discogs_id_mints_through_its_own_musicbrainz_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "label", "label-mbid")
    native_id = uuid4()
    resolve, attach = _identity(monkeypatch, resolved={musicbrainz_ref: native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())
    conn = MagicMock()

    await processor.process_label(conn, {"mbid": "label-mbid"})

    resolve.assert_awaited_once_with(conn, [musicbrainz_ref])
    attach.assert_not_awaited()
    assert writer.upsert_label.await_args.args[1][11] == native_id


@pytest.mark.asyncio
async def test_a_discogs_id_no_alias_claims_falls_back_to_minting_through_musicbrainz(monkeypatch: pytest.MonkeyPatch) -> None:
    discogs_ref = AliasRef("discogs", "master", "999")
    musicbrainz_ref = AliasRef("musicbrainz", "master", "release-group-mbid")
    native_id = uuid4()
    resolve, attach = _identity(monkeypatch, resolved={musicbrainz_ref: native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())
    conn = MagicMock()

    await processor.process_release_group(conn, {"mbid": "release-group-mbid", "discogs_master_id": 999})

    # A release group resolves as the master kind, and a Discogs id no alias claims yet mints
    # rather than blocking the row; reconciling the pair later is the reconciliation job's work.
    assert [call.args for call in resolve.await_args_list] == [(conn, [discogs_ref]), (conn, [musicbrainz_ref])]
    attach.assert_not_awaited()
    assert writer.upsert_release_group.await_args.args[1][8] == native_id


@pytest.mark.asyncio
async def test_a_record_without_an_mbid_writes_no_native_id_rather_than_building_an_empty_ref(monkeypatch: pytest.MonkeyPatch) -> None:
    resolve, attach = _identity(monkeypatch)
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())

    await processor.process_artist(MagicMock(), {"name": "Nameless"})

    # AliasRef rejects an empty external id, so a record the producer emitted without one must
    # not reach the identity calls at all.
    resolve.assert_not_awaited()
    attach.assert_not_awaited()
    assert writer.upsert_artist.await_args.args[1][16] is None


BARCODE_REF = AliasRef("barcode", "release", "077774644421")
FIRST_CATALOG_NUMBER_REF = AliasRef("catalog_number", "release", "PCS 7088")
SECOND_CATALOG_NUMBER_REF = AliasRef("catalog_number", "release", "1E 062-04243")


def _release_with_identifiers() -> dict[str, Any]:
    """A release carrying the barcode and catalogue numbers the promoted producer now sends.

    The values are written the way a dump prints them -- the barcode with grouping spaces, one
    catalogue number lower-cased and double-spaced -- so the assertions below measure the
    shared normalization rather than a pass-through.
    """
    record = {
        "mbid": "release-mbid",
        "media": {},
        "barcode": "0 77774 64442 1",
        "catalog_numbers": [
            {"catalog_number": "pcs  7088", "label_mbid": "label-mbid", "label_name": "Parlophone"},
            {"catalog_number": "1E 062-04243", "label_mbid": None, "label_name": "Odeon"},
        ],
    }
    record["identifiers"] = {
        "identifiers_version": "1",
        "items": [
            {
                "type": "barcode",
                "value": record["barcode"],
                "description": None,
                "source": {"provider": "musicbrainz", "type": None, "field": "barcode"},
            },
            *[
                {
                    "type": "catalog_number",
                    "value": entry["catalog_number"],
                    "description": None,
                    "source": {"provider": "musicbrainz", "type": None, "field": "label-info[].catalog-number"},
                }
                for entry in record["catalog_numbers"]
            ],
        ],
        "types": ["barcode", "catalog_number"],
        "aliases": [],
        "unmapped": {"types": []},
    }
    return record


@pytest.mark.asyncio
async def test_a_release_attaches_its_barcode_and_every_catalogue_number_to_its_native_id(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    native_id = uuid4()
    _resolve, attach = _identity(monkeypatch, resolved={musicbrainz_ref: native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())
    conn = MagicMock()

    await processor.process_release(conn, _release_with_identifiers())

    # One attach for the whole release, after the row it describes, on the message's own
    # connection. The barcode is compared as digits and the catalogue numbers upper-cased with
    # their whitespace collapsed, which is what makes a Discogs-sourced value resolve here.
    attach.assert_awaited_once_with(
        conn,
        {BARCODE_REF: native_id, FIRST_CATALOG_NUMBER_REF: native_id, SECOND_CATALOG_NUMBER_REF: native_id},
    )
    assert writer.upsert_release.await_args.args[1][8] == native_id
    assert attach.await_args.args[0] is conn


@pytest.mark.asyncio
async def test_a_release_with_neither_a_barcode_nor_a_catalogue_number_attaches_no_identifier_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    _resolve, attach = _identity(monkeypatch, resolved={musicbrainz_ref: uuid4()})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())

    await processor.process_release(MagicMock(), {"mbid": "release-mbid", "media": {}, "barcode": None, "catalog_numbers": []})

    # The fields are present and empty, so there is nothing to normalize and no statement to
    # run; the release is still written with the native id it resolved.
    attach.assert_not_awaited()
    writer.upsert_release.assert_awaited_once()


@pytest.mark.asyncio
async def test_new_event_uses_producer_block_instead_of_raw_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _release_with_identifiers()
    record["barcode"] = "999999"
    record["catalog_numbers"] = []
    native_id = uuid4()
    _identity(monkeypatch, resolved={AliasRef("musicbrainz", "release", "release-mbid"): native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())

    await processor.process_release(MagicMock(), record)

    assert writer.upsert_release.await_args.args[1][8] == native_id
    # The producer's values, not conflicting legacy fields, are authoritative.
    from brainztableinator._record_processing import attach_aliases

    assert set(attach_aliases.await_args.args[1]) == {BARCODE_REF, FIRST_CATALOG_NUMBER_REF, SECOND_CATALOG_NUMBER_REF}


@pytest.mark.asyncio
async def test_legacy_event_uses_musicbrainz_provenance(monkeypatch: pytest.MonkeyPatch) -> None:
    record = _release_with_identifiers()
    del record["identifiers"]
    legacy_block = _legacy_identifiers_block(record)
    assert legacy_block is not None
    assert {item["source"]["provider"] for item in legacy_block["items"]} == {"musicbrainz"}
    native_id = uuid4()
    _resolve, attach = _identity(monkeypatch, resolved={AliasRef("musicbrainz", "release", "release-mbid"): native_id})
    processor = MusicBrainzRecordProcessor(_writer(), _Observer(), MagicMock())

    await processor.process_release(MagicMock(), record)

    assert set(attach.await_args.args[1]) == {BARCODE_REF, FIRST_CATALOG_NUMBER_REF, SECOND_CATALOG_NUMBER_REF}


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_block", [None, {}, {"identifiers_version": "2"}])
async def test_malformed_present_block_is_rejected_without_legacy_fallback(monkeypatch: pytest.MonkeyPatch, bad_block: Any) -> None:
    record = _release_with_identifiers()
    record["identifiers"] = bad_block
    _resolve, attach = _identity(monkeypatch, resolved={AliasRef("musicbrainz", "release", "release-mbid"): uuid4()})
    processor = MusicBrainzRecordProcessor(_writer(), _Observer(), MagicMock())

    with pytest.raises((IdentifierValidationError, TypeError)):
        await processor.process_release(MagicMock(), record)
    attach.assert_not_awaited()


@pytest.mark.asyncio
async def test_reprocessing_release_reattaches_same_aliases_to_same_native_id(monkeypatch: pytest.MonkeyPatch) -> None:
    native_id = uuid4()
    _resolve, attach = _identity(monkeypatch, resolved={AliasRef("musicbrainz", "release", "release-mbid"): native_id})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())
    record = _release_with_identifiers()
    conn = MagicMock()

    await processor.process_release(conn, record)
    await processor.process_release(conn, record)

    assert attach.await_count == 2
    assert attach.await_args_list[0].args[1] == attach.await_args_list[1].args[1]
    assert set(attach.await_args.args[1].values()) == {native_id}
    assert all(call.args[1][8] == native_id for call in writer.upsert_release.await_args_list)


@pytest.mark.asyncio
async def test_an_identifier_alias_another_catalog_claims_is_counted_rather_than_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    native_id, incumbent_id = uuid4(), uuid4()
    _resolve, attach = _identity(
        monkeypatch,
        resolved={musicbrainz_ref: native_id},
        attached={BARCODE_REF: incumbent_id, FIRST_CATALOG_NUMBER_REF: native_id, SECOND_CATALOG_NUMBER_REF: native_id},
    )
    writer = _writer()
    observer = _Observer()
    processor = MusicBrainzRecordProcessor(writer, observer, MagicMock())

    with structlog.testing.capture_logs() as entries:
        await processor.process_release(MagicMock(), _release_with_identifiers())

    # attach_aliases never overwrites, so the barcode comes back naming the item another catalog
    # already claimed. That disagreement is counted and logged, not raised, and the release keeps
    # the id its own alias resolved.
    attach.assert_awaited_once()
    assert writer.upsert_release.await_args.args[1][8] == native_id
    # `process_release` also logs the media write, so the alias log is selected by its own key
    # rather than by position.
    conflict_logs = [entry for entry in entries if entry.get("conflicts")]
    assert [(entry["log_level"], entry["attached"], entry["conflicts"]) for entry in conflict_logs] == [("debug", 3, 1)]
    assert not [entry for entry in entries if entry["log_level"] in ("warning", "error")]
    assert observer.conflicts == [("release", "barcode")]


@pytest.mark.asyncio
async def test_alias_conflicts_are_summarized_at_info_once_per_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    native_id, incumbent_id = uuid4(), uuid4()
    _resolve, _attach = _identity(
        monkeypatch,
        resolved={musicbrainz_ref: native_id},
        attached={BARCODE_REF: incumbent_id, FIRST_CATALOG_NUMBER_REF: native_id, SECOND_CATALOG_NUMBER_REF: native_id},
    )
    processor = MusicBrainzRecordProcessor(_writer(), _Observer(), MagicMock())
    # A zero interval makes every conflict due, so the summary is observable per release.
    processor._alias_conflicts = _AliasConflictSummary(interval_s=0.0)

    with structlog.testing.capture_logs() as entries:
        await processor.process_release(MagicMock(), _release_with_identifiers())

    summaries = [entry for entry in entries if entry["event"].startswith("🔗 Release identifier alias conflicts")]
    assert [(entry["log_level"], entry["conflicts"], entry["by_kind"]) for entry in summaries] == [("info", 1, {"release/barcode": 1})]
    assert not [entry for entry in entries if entry["log_level"] in ("warning", "error")]


@pytest.mark.asyncio
async def test_alias_conflicts_inside_the_interval_stay_out_of_the_info_log(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    native_id, incumbent_id = uuid4(), uuid4()
    _resolve, _attach = _identity(
        monkeypatch,
        resolved={musicbrainz_ref: native_id},
        attached={BARCODE_REF: incumbent_id, FIRST_CATALOG_NUMBER_REF: native_id, SECOND_CATALOG_NUMBER_REF: native_id},
    )
    observer = _Observer()
    processor = MusicBrainzRecordProcessor(_writer(), observer, MagicMock())

    with structlog.testing.capture_logs() as entries:
        for _ in range(3):
            await processor.process_release(MagicMock(), _release_with_identifiers())

    # The default interval has not passed, so no summary yet; every conflict still reaches the observer.
    assert not [entry for entry in entries if entry["event"].startswith("🔗 Release identifier alias conflicts")]
    assert observer.conflicts == [("release", "barcode")] * 3


@pytest.mark.asyncio
async def test_a_legacy_release_event_without_the_identifier_fields_attaches_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    musicbrainz_ref = AliasRef("musicbrainz", "release", "release-mbid")
    _resolve, attach = _identity(monkeypatch, resolved={musicbrainz_ref: uuid4()})
    writer = _writer()
    processor = MusicBrainzRecordProcessor(writer, _Observer(), MagicMock())

    await processor.process_release(MagicMock(), {"mbid": "release-mbid", "media_raw": [], "status": "Official"})

    # An in-flight or dead-lettered event published before the producer carried either field
    # has no identifiers at all, and must not be rejected for it.
    attach.assert_not_awaited()
    writer.upsert_release.assert_awaited_once()


@pytest.mark.parametrize(
    "record",
    [
        {"id": "x"},
        {"id": "x", "relations": [], "external_links": []},
        {"id": "x", "relations": [{"target_mbid": "y", "target_type": "label", "type": "contract"}, {}]},
        {"id": "x", "external_links": [{"url": "https://example.com", "service": "homepage"}]},
    ],
)
def test_child_rows_the_writers_can_read_pass(record: dict[str, Any]) -> None:
    assert malformed_child_rows(record) is None


@pytest.mark.parametrize(
    ("record", "reason"),
    [
        ({"relations": "oops"}, "relations: must be an array of objects, not string"),
        ({"relations": None}, "relations: must be an array of objects, not null"),
        ({"relations": {"type": "member"}}, "relations: must be an array of objects, not object"),
        ({"relations": [{}, None]}, "relations[1]: must be an object, not null"),
        ({"relations": [["nested"]]}, "relations[0]: must be an object, not array"),
        ({"external_links": 5}, "external_links: must be an array of objects, not number"),
        ({"external_links": ["https://example.com"]}, "external_links[0]: must be an object, not string"),
        ({"external_links": [True]}, "external_links[0]: must be an object, not boolean"),
    ],
)
def test_child_rows_the_writers_would_fail_on_are_named(record: dict[str, Any], reason: str) -> None:
    """Every shape here raised from `.get` or iteration inside the write, on every delivery."""
    assert malformed_child_rows(record) == reason


def test_json_type_names_follow_json() -> None:
    assert [json_type_name(value) for value in (None, True, 0, 1.5, "s", [], {})] == [
        "null",
        "boolean",
        "number",
        "number",
        "string",
        "array",
        "object",
    ]
