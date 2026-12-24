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

The entity upserts skip unchanged rows in every mode: the MusicBrainz entity tables are not
purged, so nothing reads their ``updated_at`` as evidence of a sighting.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any, Final

from psycopg import sql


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


async def missing_seen_list_objects(connection_pool: Any) -> list[str]:
    """Return the ``loader_seen`` objects the schema does not declare, empty when all are there."""
    async with connection_pool.connection() as conn, conn.cursor() as cursor:
        await cursor.execute(_MISSING_OBJECTS, {"relations": list(_REQUIRED_RELATIONS), "functions": list(_REQUIRED_FUNCTIONS)})
        rows = await cursor.fetchall()
    return [str(row[0]) for row in rows]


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


async def reopen_lost_lists(connection_pool: Any, logger: Any) -> list[str]:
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
        for data_type in SEEN_LIST_DATA_TYPES.values():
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
