"""The reload seen lists: how a reload proves a child row is still upstream without rewriting it.

The stale-row purge deletes the ``musicbrainz.relationships`` and ``musicbrainz.external_links``
rows an extraction did not reach. It used to learn that from ``updated_at`` alone, so every upsert
rewrote its row on every conflict, changed or not, and a reload cost as much as the first load.
``groovemap-database-schema`` adds a seen list per child table, in the ``loader_seen`` schema: the
loader appends each row's key in the message's transaction, and the purge deletes a row only when
it is older than the extraction **and** not in the list. The design, its measurements and its
safety argument are in database-schema's ``docs/architecture.md``, "Reload seen lists", and the
persistence contract's ``reload_seen_lists`` entry. This module holds the loader's half of it: the
mode, the startup probe, and the append statements.

Three modes, chosen by ``RELOAD_MODE`` and narrowed by the probe:

* ``touch``: today's behaviour. Every child-row conflict refreshes ``updated_at`` and the purge
  deletes by it. Nothing is appended. This is also what runs whenever the schema has no
  ``loader_seen`` objects, so the loader can ship before the schema does.
* ``shadow``: the touch and the ``updated_at`` purge exactly as in ``touch``, plus the appends. At
  each purge it logs ``loader_seen.<list>_shadow`` for both lists, so one full reload shows whether
  the seen purge would delete exactly what the touch purge does. Then it restarts both lists.
* ``seen``: the child upserts stop rewriting unchanged rows, and the purge deletes by
  ``loader_seen.<list>_stale``. Switching to it needs operator approval after a matching shadow
  reload (``refreshed_not_seen = 0`` and ``touch_purge = seen_purge`` on both lists).

The four entity tables (``musicbrainz.artists``, ``labels``, ``release_groups`` and ``releases``)
have a list each too, keyed on the row's ``mbid`` (``groovemap-database-schema`` 0.19.0). Their
upserts skip unchanged rows in every mode, so ``updated_at`` was never evidence that a reload saw
an entity, and an entity deleted or merged upstream stayed in PostgreSQL for good. Its list is
the only evidence there is, so the entity tables are purged in ``seen`` mode alone: ``shadow``
appends and logs ``loader_seen.musicbrainz_<kind>_shadow``, and ``touch`` never purges an
entity. The entity lists have a probe of their own (:func:`entity_seen_lists_present`), so a
schema that has only the child lists keeps the child lists' mode and leaves the entity tables
unpurged.

Every MusicBrainz record appends its entity's MBID, so a list's distinct keys can be held
against the producer's ``record_counts`` for its type: :data:`DEFAULT_SEEN_MIN_FRACTION`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final

from psycopg import sql


if TYPE_CHECKING:
    from collections.abc import Iterable


SEEN_LIST_LOADER: Final = "musicbrainz"


class ReloadMode(StrEnum):
    """How a reload proves a child row is still upstream: see the module docstring."""

    TOUCH = "touch"
    SHADOW = "shadow"
    SEEN = "seen"

    @property
    def appends(self) -> bool:
        """Whether child-row writes append their keys to the seen lists."""
        return self is not ReloadMode.TOUCH

    @property
    def touches(self) -> bool:
        """Whether every child-row conflict refreshes ``updated_at``, changed or not."""
        return self is not ReloadMode.SEEN


# The default once the schema carries the lists. `seen` is never a default: it needs a matching
# shadow reload and the operator's approval first.
DEFAULT_RELOAD_MODE: Final = ReloadMode.SHADOW


def parse_reload_mode(raw: str | None) -> ReloadMode:
    """Return the configured mode, the default when unset; raise ``ValueError`` on anything else."""
    if raw is None or not raw.strip():
        return DEFAULT_RELOAD_MODE
    try:
        return ReloadMode(raw.strip().lower())
    except ValueError:
        choices = ", ".join(mode.value for mode in ReloadMode)
        raise ValueError(f"RELOAD_MODE must be one of {choices}, got {raw!r}") from None


# The share of the producer's `record_counts` for a type that the type's entity list must hold,
# in distinct MBIDs appended since the extraction began, before anything is purged. Every
# record the loader accepts appends its MBID, on every write path, and every record it refuses is
# dead-lettered, which vetoes the purge on its own; so a complete extraction meets 1.0 exactly,
# and anything less is an extraction this loader did not fully consume: a resumed one, whose
# earlier session's records were appended before `started_at`, a queue purged part-way, or a
# database clock behind the extractor's. A row its list lacks would then be deleted while live.
# Discogs defaults to 0.95; this loader can demand every record, because none is skipped silently.
DEFAULT_SEEN_MIN_FRACTION: Final = 1.0


def parse_seen_min_fraction(raw: str | None) -> float:
    """Return ``SEEN_MIN_FRACTION``, the default when unset; it must lie in (0, 1]."""
    if raw is None or not raw.strip():
        return DEFAULT_SEEN_MIN_FRACTION
    try:
        fraction = float(raw)
    except ValueError:
        fraction = 0.0
    if not 0.0 < fraction <= 1.0:
        raise ValueError(f"SEEN_MIN_FRACTION must be a number in (0, 1], got {raw!r}")
    return fraction


# The seen list of each reconciled table, keyed by the table's name. The data type is the name
# `loader_seen.start`, `intact` and `status` take, and `loader_seen.musicbrainz_<data type>` is the
# list itself.
SEEN_LIST_DATA_TYPES: Final[dict[str, str]] = {
    "relationships": "relationships",
    "external_links": "external_links",
}


def seen_list_relation(data_type: str) -> str:
    """Return the list relation for one data type, e.g. ``loader_seen.musicbrainz_relationships``."""
    return f"loader_seen.{SEEN_LIST_LOADER}_{data_type}"


@dataclass(frozen=True)
class EntitySeenList:
    """One entity table's seen list: the table, its Discogs link, and the producer's name for its records."""

    # The record processor's entity name, as `_persistence.ENTITY_TABLES` keys it.
    entity: str
    # The producer's data type: the queue, and the key of `record_counts` on `extraction_complete`.
    record_type: str
    # The table's name, which is also the list's data type for `loader_seen.start`, `intact` and `status`.
    table: str
    # `identity_link_events.entity_kind` for the row: `master` for a release group.
    entity_kind: str
    link_column: str

    @property
    def data_type(self) -> str:
        return self.table

    @property
    def qualified(self) -> str:
        return f"musicbrainz.{self.table}"

    @property
    def relation(self) -> str:
        return seen_list_relation(self.data_type)


ENTITY_SEEN_LISTS: Final[dict[str, EntitySeenList]] = {
    "artist": EntitySeenList("artist", "artists", "artists", "artist", "discogs_artist_id"),
    "label": EntitySeenList("label", "labels", "labels", "label", "discogs_label_id"),
    "release-group": EntitySeenList("release-group", "release-groups", "release_groups", "master", "discogs_master_id"),
    "release": EntitySeenList("release", "releases", "releases", "release", "discogs_release_id"),
}


# Every object the loader calls, by the signature `to_regprocedure` resolves. The probe requires
# all of them, so a schema that is part-way through the upgrade runs in touch mode.
_REQUIRED_RELATIONS: Final = ("loader_seen.lists", *(seen_list_relation(data_type) for data_type in SEEN_LIST_DATA_TYPES.values()))
_REQUIRED_FUNCTIONS: Final = (
    "loader_seen.start(text, text)",
    "loader_seen.intact(text, text, timestamp with time zone)",
    "loader_seen.status(text, text, timestamp with time zone)",
    "loader_seen.hash_key(bytea)",
    "musicbrainz.external_link_key(uuid, text, text, text)",
    *(
        f"loader_seen.{SEEN_LIST_LOADER}_{data_type}_{suffix}"
        for data_type in SEEN_LIST_DATA_TYPES.values()
        for suffix in ("stale(timestamp with time zone)", "shadow(timestamp with time zone, integer)")
    ),
)

_MISSING_OBJECTS = """
SELECT name FROM unnest(%(relations)s::text[]) AS name WHERE pg_catalog.to_regclass(name) IS NULL
UNION ALL
SELECT name FROM unnest(%(functions)s::text[]) AS name WHERE pg_catalog.to_regprocedure(name) IS NULL
"""


# The entity lists, probed apart from the child lists: a schema older than 0.19.0
# has the child lists only, and must keep the child lists' mode.
_ENTITY_REQUIRED_RELATIONS: Final = tuple(entity.relation for entity in ENTITY_SEEN_LISTS.values())
_ENTITY_REQUIRED_FUNCTIONS: Final = tuple(
    f"{entity.relation}_{suffix}"
    for entity in ENTITY_SEEN_LISTS.values()
    for suffix in ("stale(timestamp with time zone)", "shadow(timestamp with time zone, integer)")
)


async def missing_seen_list_objects(
    connection_pool: Any,
    relations: Iterable[str] = _REQUIRED_RELATIONS,
    functions: Iterable[str] = _REQUIRED_FUNCTIONS,
) -> list[str]:
    """Return the ``loader_seen`` objects the schema does not declare, empty when all are there."""
    async with connection_pool.connection() as conn, conn.cursor() as cursor:
        await cursor.execute(_MISSING_OBJECTS, {"relations": list(relations), "functions": list(functions)})
        rows = await cursor.fetchall()
    return [str(row[0]) for row in rows]


async def entity_seen_lists_present(connection_pool: Any, logger: Any, mode: ReloadMode) -> bool:
    """Report whether entity rows are appended to, and reconciled from, their seen lists this run.

    Only in a mode that appends, and only once the schema declares all four entity lists with
    their ``_stale`` and ``_shadow`` functions. Off, the entity tables are not purged, as before
    the lists existed; a probe that fails turns them off the same way.
    """
    if not mode.appends:
        return False
    try:
        missing = await missing_seen_list_objects(connection_pool, _ENTITY_REQUIRED_RELATIONS, _ENTITY_REQUIRED_FUNCTIONS)
    except Exception as error:
        logger.error(
            "❌ Could not probe for the entity seen lists, so entities deleted upstream are not purged this run", error_type=type(error).__name__
        )
        return False
    if missing:
        logger.warning(
            "⚠️ Entity seen lists absent: artists, labels, release groups and releases deleted upstream stay in PostgreSQL "
            "until the schema carrying loader_seen.musicbrainz_<kind> is deployed",
            missing=missing,
        )
        return False
    logger.info("🧭 Entity seen lists present: entity rows are appended, and purged in seen mode", reload_mode=mode.value)
    return True


async def resolve_reload_mode(connection_pool: Any, logger: Any, configured: ReloadMode) -> ReloadMode:
    """Return the mode this run uses: the configured one, or ``touch`` when the schema lacks the lists.

    ``touch`` is today's behaviour, so falling back to it is always safe: the loader keeps
    touching and purging by ``updated_at``. A probe that fails falls back the same way.
    """
    if configured is ReloadMode.TOUCH:
        logger.info("🧭 Reload mode touch: child rows are refreshed on every conflict and purged by updated_at", reload_mode=configured.value)
        return ReloadMode.TOUCH
    try:
        missing = await missing_seen_list_objects(connection_pool)
    except Exception as error:
        logger.error(
            f"❌ Could not probe for the reload seen lists, running in touch mode instead of {configured.value}",
            configured=configured.value,
            error_type=type(error).__name__,
        )
        return ReloadMode.TOUCH
    if missing:
        logger.warning(
            f"⚠️ Reload seen lists absent, running in touch mode instead of {configured.value}; "
            f"the mode applies once the schema carrying loader_seen is deployed",
            configured=configured.value,
            missing=missing,
        )
        return ReloadMode.TOUCH
    logger.info(f"🧭 Reload mode {configured.value}", reload_mode=configured.value)
    return configured


# The appends, one statement per list per message, in the message's own transaction. Each key is
# computed in the database by the functions the list's purge uses, over the values the upsert
# wrote, so the list and the stale set can never disagree about how a row is keyed. Duplicates
# (a relationship seen from both endpoints, a redelivered message) are expected and harmless.
#
# The relationship key's arguments are in `musicbrainz.relationship_key`'s order, which is not the
# insert's column order.
RELATIONSHIP_SEEN_APPEND: Final = (
    f"INSERT INTO {seen_list_relation('relationships')} (seen_key) "  # noqa: S608 -- module constants only
    "SELECT loader_seen.hash_key(musicbrainz.relationship_key("
    "k.source_mbid, k.target_mbid, k.source_entity_type, k.target_entity_type, k.relationship_type, k.begin_date, k.end_date, k.attributes)) "
    "FROM unnest(%s::uuid[], %s::uuid[], %s::text[], %s::text[], %s::text[], %s::text[], %s::text[], %s::jsonb[]) "
    "AS k(source_mbid, target_mbid, source_entity_type, target_entity_type, relationship_type, begin_date, end_date, attributes)"
)

# One statement per entity list: the message's MBID, appended whatever the write did (inserted,
# changed, unchanged, or refused as older than the stored row), because each says the entity is
# still upstream.
ENTITY_SEEN_APPENDS: Final[dict[str, str]] = {
    kind: f"INSERT INTO {entity.relation} (seen_key) VALUES (%s::uuid)"  # noqa: S608 -- module constants only
    for kind, entity in ENTITY_SEEN_LISTS.items()
}

EXTERNAL_LINK_SEEN_APPEND: Final = (
    f"INSERT INTO {seen_list_relation('external_links')} (seen_key) "  # noqa: S608 -- module constants only
    "SELECT loader_seen.hash_key(musicbrainz.external_link_key(k.mbid, k.entity_type, k.service_name, k.url)) "
    "FROM unnest(%s::uuid[], %s::text[], %s::text[], %s::text[]) AS k(mbid, entity_type, service_name, url)"
)


# ── The keeper: re-open a list whose registry row a PostgreSQL reset took ────
#
# The lists and `loader_seen.lists` are unlogged, so crash recovery, an immediate shutdown, a
# restore or a botched major upgrade (the reference deployment, 2026-11-30) empties them
# together, and a list with no registry row is never intact. Only the purge's own restart
# re-opened such a list, at the next extraction_complete, after the next extraction had begun, so
# that whole reload could never be intact. Re-opened within one interval instead, the list is
# intact for every extraction that begins more than the clock margin after it.
#
# Unlike the Discogs loader, this one needs no in-process record of its re-opens. `StaleChildRowPurge`
# asks `loader_seen.intact` for every decision and never infers that an earlier delivery already
# settled an extraction from the database alone (`is_settled` is its own state), so a list
# re-opened while the extraction was still running, stamped after it began, still vetoes.
DEFAULT_KEEPER_INTERVAL_S: Final = 300.0
# A re-open TRUNCATEs the list, which waits for the batch transactions appending to it. Give up
# quickly and try again next interval rather than queue every later append behind the lock.
KEEPER_LOCK_TIMEOUT: Final = "5s"

_REGISTERED = "SELECT data_type FROM loader_seen.lists WHERE loader = %s"
_OPENED_AT = "SELECT opened_at FROM loader_seen.lists WHERE loader = %s AND data_type = %s"


def parse_keeper_interval(raw: str | None) -> float:
    """Return ``SEEN_LIST_CHECK_INTERVAL`` in seconds, the default when unset; it must be positive."""
    if raw is None or not raw.strip():
        return DEFAULT_KEEPER_INTERVAL_S
    try:
        interval = float(raw)
    except ValueError:
        interval = 0.0
    if not interval > 0.0 or interval == float("inf"):
        raise ValueError(f"SEEN_LIST_CHECK_INTERVAL must be a positive number of seconds, got {raw!r}")
    return interval


async def reopen_lost_lists(connection_pool: Any, logger: Any, data_types: Iterable[str] = tuple(SEEN_LIST_DATA_TYPES.values())) -> list[str]:
    """Re-open every list whose registry row is gone, each in its own transaction. Returns their data types.

    A list with no registry row is never intact (`loader_seen.intact` reads only that row), so
    `loader_seen.start` here loses nothing a purge could have trusted. It stamps the row with the
    database's `now()`: an extraction already running began before that and still refuses, as
    the guard requires, while the next extraction finds the list intact. A failure is logged and
    left for the next interval.
    """
    reopened: list[str] = []
    async with connection_pool.connection() as conn:
        await conn.set_autocommit(False)
        async with conn.transaction(), conn.cursor() as cursor:
            await cursor.execute(_REGISTERED, (SEEN_LIST_LOADER,))
            registered = {str(row[0]) for row in await cursor.fetchall()}
        for data_type in data_types:
            if data_type in registered:
                continue
            try:
                async with conn.transaction(), conn.cursor() as cursor:
                    await cursor.execute(  # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
                        sql.SQL("SET LOCAL lock_timeout = {value}").format(value=sql.Literal(KEEPER_LOCK_TIMEOUT))
                    )
                    await cursor.execute("SELECT loader_seen.start(%s, %s)", (SEEN_LIST_LOADER, data_type))
                    await cursor.execute(_OPENED_AT, (SEEN_LIST_LOADER, data_type))
                    row = await cursor.fetchone()
            except Exception as error:
                logger.error("❌ Could not re-open a seen list that lost its registry row", data_type=data_type, error_type=type(error).__name__)
                continue
            opened_at = row[0] if row else None
            reopened.append(data_type)
            logger.warning(
                "⚠️ Re-opened a seen list that had lost its registry row (PostgreSQL reset its unlogged "
                "relations: crash recovery, an immediate shutdown, a restore or an upgrade). An extraction "
                "already running still cannot purge from it; the next one will find it intact.",
                data_type=data_type,
                seen_list=seen_list_relation(data_type),
                opened_at=opened_at.isoformat() if opened_at else None,
            )
    return reopened
