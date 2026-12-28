"""Private MusicBrainz mapping and batch coordination."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections import Counter
from typing import TYPE_CHECKING, Any, Protocol

import structlog
from common.identifiers import alias_refs_for_release
from common.identity import AliasRef, attach_aliases, resolve_aliases
from common.media import medium_label


if TYPE_CHECKING:
    from collections.abc import Callable
    from uuid import UUID

    from brainztableinator._persistence import MusicBrainzWriter


class BatchObserver(Protocol):
    """Telemetry operations surrounding a relationship or link batch."""

    def flush(self, entity: str) -> Any: ...

    def record(self, entity: str, size: int, duration_s: float, outcome: str) -> None: ...

    def set_outcome(self, span: Any, outcome: str) -> None: ...

    def alias_conflict(self, entity: str, identifier: str) -> None: ...


logger = structlog.get_logger(__name__)

# An info summary of alias conflicts is emitted at most this often, so a load that conflicts on
# nearly every release logs one line a minute instead of one per release.
ALIAS_CONFLICT_SUMMARY_INTERVAL_S = 60.0


class _AliasConflictSummary:
    """Pending alias conflicts, logged as one info line per interval rather than per record."""

    def __init__(self, interval_s: float = ALIAS_CONFLICT_SUMMARY_INTERVAL_S) -> None:
        self._interval_s = interval_s
        self._pending: Counter[tuple[str, str]] = Counter()
        self._last_emitted = time.monotonic()

    def add(self, entity: str, identifier: str) -> None:
        self._pending[(entity, identifier)] += 1
        now = time.monotonic()
        if now - self._last_emitted < self._interval_s:
            return
        logger.info(
            "🔗 Release identifier alias conflicts since the last summary",
            conflicts=sum(self._pending.values()),
            by_kind={f"{entity}/{identifier}": count for (entity, identifier), count in sorted(self._pending.items())},
        )
        self._pending.clear()
        self._last_emitted = now


_ENTITY_TYPE_ALIASES = {"release_group": "release-group"}

# The identity vocabulary's kind for a MusicBrainz release group is `master`: both name the
# abstract work a release is an edition of, and ADR 0009 keeps one kind per concept rather than
# one per provider's spelling of it.
RELEASE_GROUP_ENTITY_KIND = "master"

# `identity_link_events.source_ref` is NOT NULL, and a load event names the dump it came from.
# The producer stamps `dump_version` on every record message, but messages published before it
# did (still possible in a dead-letter queue) carry none, so a record without `dump_version` is
# recorded under this fixed value rather than under a guess at which dump it belonged to.
UNVERSIONED_SOURCE_REF = "unversioned"

# The shapes a MusicBrainz dump version takes: the producer's `YYYYMMDD`, and the dump
# directory's `YYYYMMDD-HHMMSS`. For these, byte order is dump order, which is what the ordering
# guard compares (`_persistence`, "Ordering"). Anything else is no version for ordering: a value
# like `bench` would otherwise sort after every real dump and pin the row against them all.
_DUMP_VERSION_SHAPE = re.compile(r"\d{8}(?:-\d{6})?")

# Only pre-identifiers MusicBrainz events need this compatibility block. Current events carry
# the producer's authoritative block, including its MusicBrainz provenance, unchanged.
_IDENTIFIERS_VERSION = "1"
_IDENTIFIER_BLOCK_PROVIDER = "musicbrainz"

# The block's source fields name the MusicBrainz release resource paths for legacy values.
_BARCODE_SOURCE_FIELD = "barcode"
_CATALOG_NUMBER_SOURCE_FIELD = "label-info[].catalog-number"


def _identifier_item(identifier_type: str, value: str, source_field: str) -> dict[str, Any]:
    """Return one identifiers-block item, with every field version 1 requires."""
    return {
        "type": identifier_type,
        "value": value,
        "description": None,
        "source": {"provider": _IDENTIFIER_BLOCK_PROVIDER, "type": None, "field": source_field},
    }


def _legacy_identifiers_block(record: dict[str, Any]) -> dict[str, Any] | None:
    """Return a compatibility block for events published before ``identifiers`` existed.

    Only the two alias-bearing fields a MusicBrainz release carries become items: the barcode,
    and one item per entry of ``catalog_numbers`` that names a catalogue number. An absent,
    null, or blank value contributes nothing, and a malformed ``catalog_numbers`` entry is
    skipped rather than rejecting the message, which is the rule ADR 0011 sets for a malformed
    entry. A release with neither field, and a legacy event predating both, produce ``None``
    rather than an empty block, so no alias work is attempted for them at all.
    """
    items: list[dict[str, Any]] = []

    barcode = record.get("barcode")
    if isinstance(barcode, str) and barcode.strip():
        items.append(_identifier_item("barcode", barcode, _BARCODE_SOURCE_FIELD))

    catalog_numbers = record.get("catalog_numbers")
    if isinstance(catalog_numbers, list):
        for entry in catalog_numbers:
            if not isinstance(entry, dict):
                continue
            catalog_number = entry.get("catalog_number")
            if isinstance(catalog_number, str) and catalog_number.strip():
                items.append(_identifier_item("catalog_number", catalog_number, _CATALOG_NUMBER_SOURCE_FIELD))

    if not items:
        return None

    return {
        "identifiers_version": _IDENTIFIERS_VERSION,
        "items": items,
        "types": list(dict.fromkeys(item["type"] for item in items)),
        "aliases": [],
        "unmapped": {"types": []},
    }


def _get_or(record: dict[str, Any], key: str, default: Any) -> Any:
    """Return the default when a producer emitted an explicit JSON null."""
    value = record.get(key)
    return default if value is None else value


def _source_ref(record: dict[str, Any]) -> str:
    """Return the dump version this record's link events are filed under."""
    dump_version = record.get("dump_version")
    return dump_version if isinstance(dump_version, str) and dump_version else UNVERSIONED_SOURCE_REF


def _dump_version(record: dict[str, Any]) -> str | None:
    """Return the dump version this record is ordered by, or `None` when it has no usable one."""
    dump_version = record.get("dump_version")
    return dump_version if isinstance(dump_version, str) and _DUMP_VERSION_SHAPE.fullmatch(dump_version) else None


# `relations` and `external_links` are written, row for row, to `musicbrainz.relationships` and
# `musicbrainz.external_links`, which is what every reader queries. Keeping them in the entity's
# `data` document as well stored every relation twice and, for an artist with dozens of them, made
# them the bulk of the row. No reader takes them from `data`: the schema's views and indexes, the
# catalog API and the graph enricher (which reads the message, not this column) were checked.
_CHILD_ROW_KEYS = frozenset({"relations", "external_links"})


def json_type_name(value: object) -> str:
    """Name a decoded JSON value's type as JSON does, for a log line about a malformed message."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    return type(value).__name__


def malformed_child_rows(record: dict[str, Any]) -> str | None:
    """Name the child-row field a record cannot be written with, or return `None` when it can.

    `relations` and `external_links` may be absent, and otherwise must be an array of JSON objects:
    the writers read each entry with `.get`. Any other shape fails the same way on every delivery,
    so it is a verdict on the record, found before a connection or write slot is taken for it.
    An explicit `null` is refused too: read as "no rows", it would let the purge delete the
    record's stored relationships, and a dead letter vetoes the purge instead.
    """
    for key in sorted(_CHILD_ROW_KEYS):
        if key not in record:
            continue
        rows = record[key]
        if not isinstance(rows, list):
            return f"{key}: must be an array of objects, not {json_type_name(rows)}"
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                return f"{key}[{index}]: must be an object, not {json_type_name(row)}"
    return None


# `dump_version` is the envelope's, not the entity's: it names the dump the message came from and
# changes every month for a record whose content did not, which is why the producer keeps it out of
# the record's `sha256`. Stored in `data`, it made every reload look like a change to every entity,
# so the upserts' no-op check could never skip one. It still reaches the link-change event as its
# `source_ref` (see `_source_ref`) and, once the schema carries the column, the row's own
# `dump_version` (see `_dump_version`), and no reader takes it from `data`.
_ENVELOPE_KEYS = frozenset({"dump_version"})

_UNSTORED_KEYS = _CHILD_ROW_KEYS | _ENVELOPE_KEYS


# The children are not stored in `data`, so a change in them alone would leave the row looking
# unchanged: the upsert would not fire, the stored `dump_version` would not advance, and an older
# replay would pass the ordering guard and bring back what the newer dump dropped. A digest of
# them stands in. It is canonical (keys sorted, entries sorted, so the same record in another
# order is not a change, which is the trap the envelope comment above describes) and is always
# stored, even for a record with no child rows: a row written before this key existed then differs
# from the first record after the upgrade whatever that record carries, so the one transition that
# would otherwise rest on the producer's `sha256` alone is covered too.
CHILDREN_DIGEST_KEY = "_children_sha256"


def children_digest(record: dict[str, Any]) -> str:
    """Return a hash of the record's relations and external links; a record with neither has a fixed one."""
    parts: dict[str, list[str]] = {}
    for key in sorted(_CHILD_ROW_KEYS):
        rows = record.get(key)
        if isinstance(rows, list) and rows:
            parts[key] = sorted(json.dumps(row, sort_keys=True, separators=(",", ":"), default=str) for row in rows)
    return hashlib.sha256(json.dumps(parts, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _stored_data(record: dict[str, Any]) -> dict[str, Any]:
    """Return the record as the entity's `data` document, without child rows or per-dump envelope fields.

    The child rows come back as `_children_sha256`, so a change in them alone is a change to the row.
    """
    data = {key: value for key, value in record.items() if key not in _UNSTORED_KEYS}
    data[CHILDREN_DIGEST_KEY] = children_digest(record)
    return data


def _life_span(record: dict[str, Any]) -> dict[str, Any]:
    life_span = record.get("life_span")
    return life_span if isinstance(life_span, dict) else {}


def _canonical_entity_type(entity_type: str) -> str:
    """Normalize the legacy producer spelling used by in-flight or DLQ events."""
    return _ENTITY_TYPE_ALIASES.get(entity_type, entity_type)


# ── The MusicBrainz half of graph.issued_on ──────────────────────────────────
# Everything from here to `media_edge_rows` derives the shared media relations
# exactly as brainzgraphinator — the MusicBrainz graph enricher — derives the
# `:Medium` nodes and `[:ISSUED_ON]` edges it writes into Neo4j, so a release
# projects to the same media, under the same key, with the same quantity in both
# stores. The functions mirrored are `media_edge_rows`, `_medium_label`, and
# `reconcile_release_media` in `brainzgraphinator/_projections.py`, together with
# `MEDIA_SOURCE` and the two Cypher statements those run.
#
# The same rows are also what `groovemap_schema.postgres` projects out of the
# stored media block: `_MEDIA_SOURCE`'s `musicbrainz` branch unnests
# `musicbrainz.releases.media -> 'items'` and the `issued_on` body groups it by
# `(release_id, medium_id, provider)` summing `qty`. This module writes the rows
# that projection would produce for the document it is writing in the same
# transaction, which is what keeps the dual write and the bootstrap fill in
# agreement rather than merely adjacent.
MEDIA_SOURCE = "musicbrainz"

# The quantity rule, from the same two places. brainzgraphinator keeps a `qty`
# that is a non-boolean `int` of at least one and defaults everything else to
# one. The nine-digit ceiling is the schema's addition, not the enricher's:
# `_MEDIUM_QUANTITY` bounds the value it casts so a pathological quantity
# defaults rather than overflowing, and `graph.issued_on.qty` is the same
# `bigint` column here, so the bound is kept rather than left to the column.
_MAX_MEDIUM_QUANTITY = 999_999_999


def _medium_quantity(value: object) -> int:
    """Return one media entry's unit count, defaulting to one."""
    if isinstance(value, bool) or not isinstance(value, int):
        return 1
    return value if 1 <= value <= _MAX_MEDIUM_QUANTITY else 1


def _medium_label(medium_id: str) -> str:
    """Return a medium's taxonomy label, falling back to its id.

    `medium_label` raises `KeyError` for an id the vendored vocabulary does not hold, which a
    block written under an older taxonomy version can still carry. The enricher falls back to
    the id itself, and so does `graph.medium_label`, whose `CASE` ends in `ELSE medium_id`.
    """
    try:
        return medium_label(medium_id)
    except KeyError:
        return medium_id


def media_edge_rows(media: dict[str, Any]) -> list[dict[str, Any]]:
    """Collapse a canonical media block into one deterministic row per canonical medium.

    Two format entries that resolve to the same medium — a 2xLP the provider states as two
    entries — are one edge whose quantity is their sum, which is what the enricher's
    `media_edge_rows` does and what the schema's `issued_on` body does with its `GROUP BY ...
    SUM(media.qty)`. An entry whose medium or family is missing, not a string, or empty
    contributes nothing: the enricher drops a non-string, and the schema's `_MEDIA_SOURCE`
    drops an empty one through `_non_empty`, so requiring both holds either rule.

    Rows come back ordered by medium id. The enricher returns them in first-seen order, which
    is equivalent for a set of rows keyed on the medium; sorting makes the statements this
    feeds take the vocabulary's row locks in one order across concurrent messages.
    """
    rows: dict[str, dict[str, Any]] = {}
    for item in media.get("items") or []:
        if not isinstance(item, dict):
            continue
        medium_id = item.get("medium")
        family = item.get("family")
        if not isinstance(medium_id, str) or not medium_id or not isinstance(family, str) or not family:
            continue
        quantity = _medium_quantity(item.get("qty"))
        row = rows.get(medium_id)
        if row is None:
            rows[medium_id] = {"medium": medium_id, "family": family, "label": _medium_label(medium_id), "qty": quantity}
        else:
            row["qty"] += quantity
    return [rows[medium_id] for medium_id in sorted(rows)]


class MusicBrainzRecordProcessor:
    """Map catalog records and coordinate their child-row batches."""

    def __init__(
        self,
        writer: MusicBrainzWriter,
        observer: BatchObserver,
        media_mapper: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        self._writer = writer
        self._observer = observer
        self._media_mapper = media_mapper
        self._alias_conflicts = _AliasConflictSummary()

    async def insert_relationships(
        self,
        conn: Any,
        source_mbid: str,
        source_type: str,
        relationships: list[dict[str, Any]],
    ) -> None:
        canonical_source_type = _canonical_entity_type(source_type)
        rows = []
        for relationship in relationships:
            if not (relationship.get("target_mbid") and relationship.get("target_type") and relationship.get("type")):
                continue

            target_type = _canonical_entity_type(relationship["target_type"])
            if relationship.get("direction") == "backward":
                row_source_mbid, row_source_type = relationship["target_mbid"], target_type
                row_target_mbid, row_target_type = source_mbid, canonical_source_type
            else:
                row_source_mbid, row_source_type = source_mbid, canonical_source_type
                row_target_mbid, row_target_type = relationship["target_mbid"], target_type

            rows.append(
                (
                    row_source_mbid,
                    row_source_type,
                    row_target_mbid,
                    row_target_type,
                    relationship.get("type", ""),
                    _get_or(relationship, "attributes", []),
                    relationship.get("begin_date"),
                    relationship.get("end_date"),
                    _get_or(relationship, "ended", False),
                )
            )

        with self._observer.flush(canonical_source_type) as span:
            if not rows:
                self._observer.record(canonical_source_type, 0, 0.0, "skipped")
                self._observer.set_outcome(span, "skipped")
                return
            started = time.perf_counter()
            try:
                await self._writer.insert_relationships(conn, rows)
            except Exception:
                self._observer.record(canonical_source_type, len(rows), time.perf_counter() - started, "failed")
                self._observer.set_outcome(span, "failed")
                raise
            self._observer.record(canonical_source_type, len(rows), time.perf_counter() - started, "processed")
            self._observer.set_outcome(span, "processed")

    async def insert_external_links(
        self,
        conn: Any,
        mbid: str,
        entity_type: str,
        links: list[dict[str, Any]],
    ) -> None:
        canonical_entity_type = _canonical_entity_type(entity_type)
        rows = [
            (mbid, canonical_entity_type, link.get("url", ""), link.get("service", "")) for link in links if link.get("url") and link.get("service")
        ]
        with self._observer.flush(canonical_entity_type) as span:
            if not rows:
                self._observer.record(canonical_entity_type, 0, 0.0, "skipped")
                self._observer.set_outcome(span, "skipped")
                return
            started = time.perf_counter()
            try:
                await self._writer.insert_external_links(conn, rows)
            except Exception:
                self._observer.record(canonical_entity_type, len(rows), time.perf_counter() - started, "failed")
                self._observer.set_outcome(span, "failed")
                raise
            self._observer.record(canonical_entity_type, len(rows), time.perf_counter() - started, "processed")
            self._observer.set_outcome(span, "processed")

    async def _lock_and_check_stale(self, conn: Any, entity: str, mbid: str, dump_version: str | None) -> bool:
        """Take the record lock, then report whether a newer dump already wrote this row.

        The lock is the first statement of every message, so another message for the same MBID
        that is still in flight finishes first, and everything this one reads afterwards
        (the stored version here, the aliases, the stored Discogs id the identity ledger
        compares against) is what that one committed. See `_persistence`, `lock_record`.

        A record older than the stored row is acknowledged without a write: not the row, whose
        upsert refuses it anyway, and not its relationships, external links, media edges or
        aliases, which would otherwise bring back what the newer dump dropped and refresh the
        `updated_at` the stale-row purge reads. See `_persistence`, "Ordering".
        """
        await self._writer.lock_record(conn, mbid)
        stored = await self._writer.newer_stored_version(conn, entity, mbid, dump_version)
        if stored is None:
            return False
        # Refused, but still upstream: a newer dump wrote the row. Its sighting keeps the entity
        # out of the purge and counts toward the list's guard against `record_counts`.
        await self._writer.mark_entity_seen(conn, entity, mbid)
        logger.info(
            "⏭️ Skipped a record older than the stored row",
            entity=entity,
            mbid=mbid,
            dump_version=dump_version,
            stored_dump_version=stored,
        )
        return True

    async def _native_id(self, conn: Any, entity_kind: str, mbid: str, discogs_id: Any) -> UUID | None:
        """Return the native catalog id this record belongs to, attaching to a Discogs item when it names one.

        A MusicBrainz row that carries its Discogs counterpart's identifier must share that
        item's native id rather than mint a parallel one, so the Discogs alias is resolved first
        and the MusicBrainz alias is attached to whatever it already resolves to. The existing
        alias always wins, so the attach returns the id to use even when another writer got
        there first. A record with no Discogs identifier, or one no Discogs row has claimed yet,
        mints through its own MusicBrainz alias instead; reconciling those two items once the
        Discogs side arrives is the reconciliation job's work, not this loader's.

        Both calls run on the message's own connection inside the message's transaction, so a
        failed write rolls the alias back with the row it was minted for.
        """
        if not mbid:
            return None

        musicbrainz_ref = AliasRef("musicbrainz", entity_kind, mbid)
        if discogs_id:
            discogs_ref = AliasRef("discogs", entity_kind, str(discogs_id))
            native_id = (await resolve_aliases(conn, [discogs_ref])).get(discogs_ref)
            if native_id is not None:
                attached = await attach_aliases(conn, {musicbrainz_ref: native_id})
                return attached.get(musicbrainz_ref, native_id)

        return (await resolve_aliases(conn, [musicbrainz_ref])).get(musicbrainz_ref)

    async def process_artist(self, conn: Any, record: dict[str, Any]) -> None:
        mbid = record.get("mbid", record.get("id", ""))
        dump_version = _dump_version(record)
        if await self._lock_and_check_stale(conn, "artist", mbid, dump_version):
            return
        life_span = _life_span(record)
        gm_item_id = await self._native_id(conn, "artist", mbid, record.get("discogs_artist_id"))
        async with conn.pipeline():
            await self._writer.upsert_artist(
                conn,
                (
                    mbid,
                    record.get("name", ""),
                    record.get("sort_name", ""),
                    record.get("mb_type", ""),
                    record.get("gender", ""),
                    _get_or(record, "begin_date", life_span.get("begin")),
                    _get_or(record, "end_date", life_span.get("end")),
                    _get_or(record, "ended", _get_or(life_span, "ended", False)),
                    record.get("area", ""),
                    record.get("begin_area", ""),
                    record.get("end_area", ""),
                    record.get("disambiguation", ""),
                    record.get("discogs_artist_id"),
                    _get_or(record, "aliases", []),
                    _get_or(record, "tags", []),
                    _stored_data(record),
                    gm_item_id,
                ),
                _source_ref(record),
                dump_version,
            )
            await self.insert_relationships(conn, mbid, "artist", record.get("relations", []))
            await self.insert_external_links(conn, mbid, "artist", record.get("external_links", []))

    async def process_label(self, conn: Any, record: dict[str, Any]) -> None:
        mbid = record.get("mbid", record.get("id", ""))
        dump_version = _dump_version(record)
        if await self._lock_and_check_stale(conn, "label", mbid, dump_version):
            return
        life_span = _life_span(record)
        gm_item_id = await self._native_id(conn, "label", mbid, record.get("discogs_label_id"))
        async with conn.pipeline():
            await self._writer.upsert_label(
                conn,
                (
                    mbid,
                    record.get("name", ""),
                    record.get("mb_type", ""),
                    record.get("label_code"),
                    _get_or(record, "begin_date", life_span.get("begin")),
                    _get_or(record, "end_date", life_span.get("end")),
                    _get_or(record, "ended", _get_or(life_span, "ended", False)),
                    record.get("area", ""),
                    record.get("disambiguation", ""),
                    record.get("discogs_label_id"),
                    _stored_data(record),
                    gm_item_id,
                ),
                _source_ref(record),
                dump_version,
            )
            await self.insert_relationships(conn, mbid, "label", record.get("relations", []))
            await self.insert_external_links(conn, mbid, "label", record.get("external_links", []))

    def release_media_block(self, record: dict[str, Any]) -> dict[str, Any]:
        """Use canonical producer media, deriving it only for legacy events."""
        media = record.get("media")
        if isinstance(media, dict):
            return media
        return self._media_mapper(
            {
                "media": record.get("media_raw") or [],
                "status": record.get("status"),
                "packaging": record.get("packaging"),
                "release_group": record.get("release_group"),
            }
        )

    async def write_release_media(self, conn: Any, record: dict[str, Any], media: dict[str, Any]) -> bool:
        """Write this release's half of `graph.issued_on` and top up the shared media vocabulary.

        Answers whether media was written, so a caller can count what it skipped.

        **The release key.** The graph keys a release on its Discogs id:
        `graph.release.release_id` is `public.releases.data_id` as text, and the schema's own
        projection of these rows reaches the MusicBrainz side through
        `musicbrainz.releases.discogs_release_id`. A MusicBrainz release that names no
        `discogs_release_id` therefore has no key to write a row under, and is skipped.
        `enrich_release` in brainzgraphinator does exactly that with the same record — it
        counts it under `entities_skipped_no_discogs_match` and reconciles no media — because
        its `MATCH (r:Release {id: $discogs_id})` has nothing to bind either. Neither side
        invents a key, and neither drops the message: the release row itself is still written,
        and the media rows appear once a reconciliation supplies the Discogs id.

        **What is not gated.** The row is written whether or not `public.releases` already
        holds that Discogs release. No edge table in the `graph` schema declares a foreign
        key, and the schema says why: a loader writes an edge in the same transaction as the
        document it came from and may legitimately name an entity it has not ingested yet,
        exactly as the enricher merges a target node as it writes the edge.

        **What is pruned.** The write is a delete-then-insert scoped to this release *and*
        this source, so the rows `discogs-sql-loader` wrote under `source = 'discogs'` are
        untouched. A release whose media block no longer yields a medium prunes to nothing
        rather than keeping a stale row, which is what the enricher's prune does when its
        `$medium_ids` comes back empty and what the schema's projection of the block this
        loader just stored would produce.
        """
        discogs_release_id = record.get("discogs_release_id")
        if discogs_release_id is None:
            logger.debug("⏭️ Skipped release media with no Discogs release key", mbid=record.get("mbid", record.get("id", "")))
            return False

        release_id = str(discogs_release_id)
        rows = media_edge_rows(media)
        await self._writer.upsert_media_families(conn, sorted({row["family"] for row in rows}))
        await self._writer.upsert_media(conn, [(row["medium"], row["family"], row["label"]) for row in rows])
        await self._writer.replace_release_media_edges(
            conn,
            release_id,
            MEDIA_SOURCE,
            [(release_id, row["medium"], MEDIA_SOURCE, row["qty"]) for row in rows],
        )
        logger.debug("💿 Wrote release media edges", release_id=release_id, source=MEDIA_SOURCE, media=len(rows))
        return True

    async def _attach_identifier_aliases(self, conn: Any, mbid: str, record: dict[str, Any], native_id: UUID | None) -> None:
        """Attach aliases from the authoritative or legacy release identifiers block.

        A barcode or catalogue number learned from MusicBrainz must resolve to the same native
        item a Discogs-sourced value does, so the value is normalized once, by the shared
        ``common.identifiers`` helper, rather than a second time here: a barcode compares as
        digits alone and a catalogue number without case or internal spacing, whichever catalog
        published it. A value that normalizes away to nothing mints no alias.

        ``attach_aliases`` never overwrites. A ref another catalog already claims comes back
        naming that catalog's item instead of this one, which is evidence the two disagree
        about which release a printed number belongs to rather than a failure of this message:
        the conflict is counted and logged, the release keeps the id ``_native_id`` resolved,
        and nothing is raised. A database error still propagates, because this write runs on the
        message's own connection inside the message's transaction, right after the row it
        describes, and must roll back with it.
        """
        if native_id is None:
            return

        # Presence, not truthiness, distinguishes a new event from a legacy event. A malformed
        # producer block must fail validation and follow the caller's message error policy;
        # silently rebuilding it from raw fields would conceal producer corruption.
        if "identifiers" in record:
            refs = alias_refs_for_release(record["identifiers"])
        else:
            block = _legacy_identifiers_block(record)
            if block is None:
                return
            refs = alias_refs_for_release(block)
        if not refs:
            return

        attached = await attach_aliases(conn, dict.fromkeys(refs, native_id))
        conflicting = [ref for ref, resolved in attached.items() if resolved != native_id]
        for ref in conflicting:
            self._observer.alias_conflict(ref.entity_kind, ref.provider)
            self._alias_conflicts.add(ref.entity_kind, ref.provider)
        logger.debug("🔗 Attached release identifier aliases", mbid=mbid, attached=len(refs), conflicts=len(conflicting))

    async def process_release(self, conn: Any, record: dict[str, Any]) -> None:
        mbid = record.get("mbid", record.get("id", ""))
        dump_version = _dump_version(record)
        if await self._lock_and_check_stale(conn, "release", mbid, dump_version):
            return
        # First write of the transaction, and the only lock taken after the record lock:
        # concurrent releases that resolve to one Discogs release take the same lock before
        # touching any row, and always in that order, so they serialize without a cycle.
        if record.get("discogs_release_id") is not None:
            await self._writer.lock_release_media(conn, str(record["discogs_release_id"]), MEDIA_SOURCE)
        gm_item_id = await self._native_id(conn, "release", mbid, record.get("discogs_release_id"))
        # The block is derived once and both written and projected: the row stored in
        # `musicbrainz.releases.media` and the `graph.issued_on` rows below must describe the
        # same media, and they are committed together by the caller's transaction.
        media = self.release_media_block(record)
        async with conn.pipeline():
            await self._writer.upsert_release(
                conn,
                (
                    mbid,
                    record.get("name", ""),
                    record.get("barcode"),
                    record.get("status", ""),
                    record.get("release_group_mbid"),
                    record.get("discogs_release_id"),
                    media,
                    _stored_data(record),
                    gm_item_id,
                ),
                _source_ref(record),
                dump_version,
            )
            await self.write_release_media(conn, record, media)
            await self.insert_relationships(conn, mbid, "release", record.get("relations", []))
            await self.insert_external_links(conn, mbid, "release", record.get("external_links", []))

        await self._attach_identifier_aliases(conn, mbid, record, gm_item_id)

    async def process_release_group(self, conn: Any, record: dict[str, Any]) -> None:
        mbid = record.get("mbid", record.get("id", ""))
        dump_version = _dump_version(record)
        if await self._lock_and_check_stale(conn, "release-group", mbid, dump_version):
            return
        gm_item_id = await self._native_id(conn, RELEASE_GROUP_ENTITY_KIND, mbid, record.get("discogs_master_id"))
        async with conn.pipeline():
            await self._writer.upsert_release_group(
                conn,
                (
                    mbid,
                    record.get("name", ""),
                    record.get("mb_type", ""),
                    _get_or(record, "secondary_types", []),
                    record.get("first_release_date"),
                    record.get("disambiguation", ""),
                    record.get("discogs_master_id"),
                    _stored_data(record),
                    gm_item_id,
                ),
                _source_ref(record),
                dump_version,
            )
            await self.insert_relationships(conn, mbid, "release-group", record.get("relations", []))
            await self.insert_external_links(conn, mbid, "release-group", record.get("external_links", []))
