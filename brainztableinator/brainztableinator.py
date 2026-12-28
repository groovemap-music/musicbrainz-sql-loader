import argparse
import asyncio
import contextlib
import importlib.metadata
import os
import signal
import sys
import time
import uuid
from asyncio import run
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from typing import Any

import structlog
from aio_pika.abc import AbstractIncomingMessage  # noqa: TC002 - runtime annotation introspection
from common import (
    AsyncPostgreSQLPool,
    AsyncResilientRabbitMQ,
    DatabaseUnavailableError,
    DeliveryResult,
    FailureKind,
    HealthServer,
    OutageBackoff,
    Settlement,
    WriteAdmission,
    extract_context,
    flush_span,
    get_meter,
    get_tracer,
    map_musicbrainz_release,
    parse_postgres_host_port,
    run_delivery,
    setup_logging,
    setup_telemetry,
    shutdown_telemetry,
    start_event_loop_monitor,
)
from common.postgres_resilient import is_permanent_operational_error
from common.runtime_metrics import SECONDS_DURATION_BUCKETS
from meteorjson import loads
from opentelemetry.trace import SpanKind, Status, StatusCode
from psycopg import IsolationLevel
from psycopg.errors import InterfaceError, InvalidSchemaName, OperationalError, UndefinedColumn, UndefinedFunction, UndefinedTable

from brainztableinator._derived_refresh import close_superseded_latches, derived_refresh_available, refresh_derived_relations
from brainztableinator._persistence import PostgreSQLMusicBrainzWriter, dump_version_columns_present, schema_problems
from brainztableinator._purge_veto import (
    consecutive_vetoes,
    extraction_key,
    purge_veto_column_present,
    record_extraction,
    recorded_vetoes,
)
from brainztableinator._reconciliation import StaleChildRowPurge, reconciliation_columns_present
from brainztableinator._record_processing import MusicBrainzRecordProcessor, json_type_name, malformed_child_rows
from brainztableinator._seen_lists import entity_seen_lists_present, reopen_lost_lists, resolve_reload_mode
from brainztableinator.config import MusicBrainzSQLLoaderConfig
from brainztableinator.queue_names import (
    AMQP_EXCHANGE_TYPE,
    CONSUMER_SOURCES,
    MUSICBRAINZ_DATA_TYPES,
)
from brainztableinator.queue_names import (
    dead_letter_exchange_name as catalog_dead_letter_exchange_name,
)
from brainztableinator.queue_names import (
    dead_letter_queue_name as catalog_dead_letter_queue_name,
)
from brainztableinator.queue_names import (
    exchange_name as catalog_exchange_name,
)
from brainztableinator.queue_names import (
    queue_name as catalog_queue_name,
)


logger = structlog.get_logger(__name__)

SERVICE_NAME = "musicbrainz-sql-loader"
DISTRIBUTION_NAME = "groovemap-musicbrainz-sql-loader"
# The queue suffix is a durable broker identifier used by deployed installations.
# Changing it would create new queues and strand messages in the existing queues.
AMQP_CONSUMER_ID = "brainztableinator"
STARTUP_BANNER = r"""
+--------------------------------+
| GrooveMap                      |
| musicbrainz-sql-loader         |
+--------------------------------+
""".strip("\n")

# One meter for this service, resolved lazily (see ``_instrument``) so the first real call
# always lands after ``main`` has called ``setup_telemetry`` — before that, a message cannot
# reach ``on_data_message`` and a batch cannot reach ``_insert_relationships`` /
# ``_insert_external_links``, because no consumer is registered until after telemetry setup.
METRICS_SCOPE = "groovemap.brainztableinator"

PIPELINE_SOURCE = CONSUMER_SOURCES[AMQP_CONSUMER_ID]["source"]

PIPELINE_MESSAGES = "groovemap.pipeline.messages"
PIPELINE_MESSAGE_DURATION = "groovemap.pipeline.message.duration"
PIPELINE_BATCH_SIZE = "groovemap.pipeline.batch.size"
PIPELINE_BATCH_FLUSH_DURATION = "groovemap.pipeline.batch.flush.duration"
PIPELINE_CONSUMERS_ACTIVE = "groovemap.pipeline.consumers.active"
PIPELINE_PURGE_CONSECUTIVE_VETOES = "groovemap.pipeline.purge.consecutive_vetoes"
PIPELINE_ALIAS_CONFLICTS = "groovemap.pipeline.alias.conflicts"

# The shared delivery runner delegates observation to this service, so these instruments keep
# their established names and attributes while terminal settlement stays centralized.
MESSAGING_CONSUMED_MESSAGES = "messaging.client.consumed.messages"
MESSAGING_OPERATION_DURATION = "messaging.client.operation.duration"
MESSAGING_SYSTEM = "rabbitmq"

STORE = "postgresql"

# Metrics use singular entity names even though queue data types are plural.
_ENTITY_LABELS = {
    "artists": "artist",
    "labels": "label",
    "release-groups": "release-group",
    "releases": "release",
}

_instruments_lock = Lock()
_instruments: dict[str, Any] | None = None


def _build_instruments() -> dict[str, Any]:
    """Create every domain instrument from the currently installed meter provider."""
    meter = get_meter(METRICS_SCOPE)
    return {
        PIPELINE_MESSAGES: meter.create_counter(
            PIPELINE_MESSAGES,
            description="MusicBrainz pipeline messages settled (acked or nacked).",
        ),
        PIPELINE_MESSAGE_DURATION: meter.create_histogram(
            PIPELINE_MESSAGE_DURATION,
            unit="s",
            description="Duration of handling one MusicBrainz pipeline message.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
        PIPELINE_BATCH_SIZE: meter.create_histogram(
            PIPELINE_BATCH_SIZE,
            unit="{items}",
            description="Records flushed to PostgreSQL in one relationship/external-link batch.",
        ),
        PIPELINE_BATCH_FLUSH_DURATION: meter.create_histogram(
            PIPELINE_BATCH_FLUSH_DURATION,
            unit="s",
            description="Duration of flushing one relationship/external-link batch to PostgreSQL.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
        PIPELINE_CONSUMERS_ACTIVE: meter.create_up_down_counter(
            PIPELINE_CONSUMERS_ACTIVE,
            description="Active MusicBrainz pipeline consumers.",
        ),
        PIPELINE_ALIAS_CONFLICTS: meter.create_counter(
            PIPELINE_ALIAS_CONFLICTS,
            description="Release identifier aliases another catalog already claims, by entity and identifier kind.",
        ),
        PIPELINE_PURGE_CONSECUTIVE_VETOES: meter.create_gauge(
            PIPELINE_PURGE_CONSECUTIVE_VETOES,
            description="Extractions in a row that vetoed the delete-reconciliation.",
        ),
        MESSAGING_CONSUMED_MESSAGES: meter.create_counter(
            MESSAGING_CONSUMED_MESSAGES,
            description="Messages consumed from the broker.",
        ),
        MESSAGING_OPERATION_DURATION: meter.create_histogram(
            MESSAGING_OPERATION_DURATION,
            unit="s",
            description="Duration of a messaging client operation.",
            explicit_bucket_boundaries_advisory=list(SECONDS_DURATION_BUCKETS),
        ),
    }


def _instrument(name: str) -> Any:
    """Return one cached OpenTelemetry instrument, building the cache on first use."""
    global _instruments
    with _instruments_lock:
        if _instruments is None:
            _instruments = _build_instruments()
        return _instruments[name]


def reset_metric_instruments() -> None:
    """Drop the cached instruments so the next use rebuilds them. Test seam only."""
    global _instruments
    with _instruments_lock:
        _instruments = None


def _record_pipeline_message(entity: str, outcome: str, duration_s: float) -> None:
    """Record one settled pipeline message against the shared molecule conventions."""
    try:
        _instrument(PIPELINE_MESSAGES).add(1, {"source": PIPELINE_SOURCE, "entity": entity, "outcome": outcome})
        _instrument(PIPELINE_MESSAGE_DURATION).record(duration_s, {"source": PIPELINE_SOURCE, "entity": entity})
    except Exception:
        logger.debug("Could not record pipeline message metrics", exc_info=True)


def _record_consumed_message(destination: str, duration_s: float, error_type: str | None) -> None:
    """Record one consumed message through the shared delivery observer."""
    attributes: dict[str, str] = {
        "messaging.system": MESSAGING_SYSTEM,
        "messaging.destination.name": destination,
        "messaging.operation.name": "process",
    }
    if error_type is not None:
        attributes["error.type"] = error_type
    try:
        _instrument(MESSAGING_CONSUMED_MESSAGES).add(1, attributes)
        _instrument(MESSAGING_OPERATION_DURATION).record(duration_s, attributes)
    except Exception:
        logger.debug("Could not record consumed-message metrics", exc_info=True)


def _record_batch_flush(entity: str, size: int, duration_s: float, outcome: str) -> None:
    """Record one relationship/external-link batch flush to PostgreSQL."""
    attributes = {"store": STORE, "entity": entity, "outcome": outcome}
    try:
        _instrument(PIPELINE_BATCH_SIZE).record(size, attributes)
        _instrument(PIPELINE_BATCH_FLUSH_DURATION).record(duration_s, attributes)
    except Exception:
        logger.debug("Could not record batch flush metrics", exc_info=True)


def _record_purge_consecutive_vetoes(count: int) -> None:
    """Record how many extractions in a row vetoed the delete-reconciliation."""
    try:
        _instrument(PIPELINE_PURGE_CONSECUTIVE_VETOES).set(count, {"source": PIPELINE_SOURCE})
    except Exception:
        logger.debug("Could not record the consecutive purge veto metric", exc_info=True)


def _record_alias_conflict(entity: str, identifier: str) -> None:
    """Count one release identifier alias that another catalog already claims."""
    try:
        _instrument(PIPELINE_ALIAS_CONFLICTS).add(1, {"source": PIPELINE_SOURCE, "entity": entity, "identifier": identifier})
    except Exception:
        logger.debug("Could not record the alias conflict metric", exc_info=True)


def _record_consumer_delta(delta: int) -> None:
    """Adjust the active-consumer gauge by ``delta`` (+1 on start, -1 on stop)."""
    try:
        _instrument(PIPELINE_CONSUMERS_ACTIVE).add(delta, {"source": PIPELINE_SOURCE})
    except Exception:
        logger.debug("Could not record consumer count metric", exc_info=True)


# Spans report under the same instrumentation scope as the metrics above, so an operator
# reads one scope name for both signals. The tracer is resolved per span rather than cached
# at import time: ``main`` installs the TracerProvider inside ``setup_telemetry``, and a
# tracer captured before that would keep pointing at whatever was installed then.
#
# Every span opened here sets ``record_exception=False`` / ``set_status_on_exception=False``
# and marks a failure with a status plus ``error.type`` by hand, per the GrooveMap span
# conventions: no message, no stack trace, no span event carrying a payload. The shared
# helpers in ``common.tracing`` already do the same, so nesting reads consistently.

# The current delivery context lets private batch processing link its flush span without
# coupling record mapping or persistence to OpenTelemetry.
_message_span_context: ContextVar[Any | None] = ContextVar("brainztableinator_message_span", default=None)


def _mark_span_failed(span: Any, error_type: str) -> None:
    """Fail a span with ``error.type`` only. Never raises."""
    if span is None:
        return
    try:
        span.set_attribute("error.type", error_type)
        span.set_status(Status(StatusCode.ERROR))
    except Exception:
        logger.debug("Could not mark a span as failed", exc_info=True)


def _set_span_outcome(span: Any, outcome: str) -> None:
    """Record the closed-set outcome on a span. Never raises."""
    if span is None:
        return
    try:
        span.set_attribute("outcome", outcome)
    except Exception:
        logger.debug("Could not record a span outcome", exc_info=True)


@contextmanager
def _consume_span(destination: str, headers: Mapping[str, Any] | None) -> Iterator[Any]:
    """Open the CONSUMER span for one delivery: ``process {destination}``.

    The span joins the trace the extractor's publish started, which reaches this process as
    the ``traceparent`` header on the AMQP message; a delivery without a readable one starts
    a new trace rather than failing. The local delivery observer opens it from the same stable
    helpers used before shared settlement, preserving its name, kind, and attributes.

    Yields ``None`` when no span could be started, so the caller stays branch-free.
    """
    try:
        manager = get_tracer(METRICS_SCOPE).start_as_current_span(
            f"process {destination}",
            context=extract_context(headers) if headers else None,
            kind=SpanKind.CONSUMER,
            attributes={
                "messaging.system": MESSAGING_SYSTEM,
                "messaging.destination.name": destination,
                "messaging.operation.name": "process",
            },
            record_exception=False,
            set_status_on_exception=False,
        )
    except Exception:
        logger.debug("Could not start the consumer span", exc_info=True)
        yield None
        return

    with manager as span:
        yield span


def _span_context_of(span: Any) -> Any:
    """Return a span's context, or None when there is no recording span to link to.

    A no-op tracer yields the invalid span, whose context would otherwise become a link
    pointing nowhere. Never raises.
    """
    if span is None:
        return None
    try:
        context = span.get_span_context()
    except Exception:
        logger.debug("Could not read a span context", exc_info=True)
        return None
    return context if context is not None and context.is_valid else None


def _flush_links() -> list[Any]:
    """Return the message span contexts the batch flush about to run covers.

    One delivery drives one flush in this service, so this is a single-element list.
    ``common.flush_span`` applies the 64-link cap the conventions set, which is what bounds a
    consumer that instead flushes many deliveries in one batch.
    """
    context = _message_span_context.get()
    return [] if context is None else [context]


class _RuntimeBatchObserver:
    """Bridge record-batch events into the service's telemetry lifecycle."""

    def flush(self, entity: str) -> Any:
        return flush_span(STORE, entity, links=_flush_links())

    def record(self, entity: str, size: int, duration_s: float, outcome: str) -> None:
        _record_batch_flush(entity, size, duration_s, outcome)

    def alias_conflict(self, entity: str, identifier: str) -> None:
        _record_alias_conflict(entity, identifier)

    def set_outcome(self, span: Any, outcome: str) -> None:
        _set_span_outcome(span, outcome)


# Held by name so the startup probe can turn the delete-reconciliation column's
# refresh on; the writer emits no reference to a column the schema has not declared.
_persistence_writer = PostgreSQLMusicBrainzWriter()

_record_processor = MusicBrainzRecordProcessor(
    _persistence_writer,
    _RuntimeBatchObserver(),
    map_musicbrainz_release,
)


@contextmanager
def _delivery_observation(destination: str, headers: object | None) -> Iterator[Any]:
    """Keep local delivery telemetry and child-row flush links around shared settlement."""
    mapping_headers = headers if isinstance(headers, Mapping) else None
    with _consume_span(destination, mapping_headers) as span:
        span_token = _message_span_context.set(_span_context_of(span))
        destination_token = _delivery_destination.set(destination)
        try:
            yield span
        finally:
            _delivery_destination.reset(destination_token)
            _message_span_context.reset(span_token)


class _DeliveryObserver:
    """Bridge the shared delivery contract to this service's existing telemetry."""

    def consume(self, destination: str, headers: object | None) -> Any:
        return _delivery_observation(destination, headers)

    def settled(self, *, entity: str, result: DeliveryResult, duration_s: float, span: Any) -> None:
        local_outcome = result.outcome if result.settlement is Settlement.ACK else "failed"
        _record_pipeline_message(entity, local_outcome, duration_s)
        _record_consumed_message(_delivery_destination.get(), duration_s, result.error_type)
        _set_span_outcome(span, local_outcome)
        if result.error_type is not None:
            _mark_span_failed(span, result.error_type)


_delivery_destination: ContextVar[str] = ContextVar("brainztableinator_delivery_destination", default="unknown")
_delivery_observer = _DeliveryObserver()


class ReconciliationFailed(Exception):
    """The delete-reconciliation failed, so its ``extraction_complete`` signal must retry."""


def _broker_handouts(message: AbstractIncomingMessage) -> int:
    """Return how often RabbitMQ has handed this message out before this delivery.

    ``x-acquired-count`` rises on every return of any kind. ``x-delivery-count`` misses nacks,
    so it is only the fallback here. A first delivery carries neither.
    """
    headers: object = message.headers
    if not isinstance(headers, Mapping):
        return 0
    counts = (headers.get(name) for name in ("x-acquired-count", "x-delivery-count"))
    return max((count for count in counts if isinstance(count, int)), default=0)


# SQLSTATE 42P01, 42703, 42883 and 3F000: what the database says when a table, column, function or
# schema is not there. Whether it is the schema or the record is settled by probing; see `SchemaMissing`.
SCHEMA_MISSING_ERRORS = (UndefinedTable, UndefinedColumn, UndefinedFunction, InvalidSchemaName)
SCHEMA_HINT = "run `uv run python scripts/apply-schema.py` (README, 'Run it locally', step 2) against POSTGRES_DATABASE"
# Attempts, and seconds between them, for a startup probe before the loader gives up.
PROBE_ATTEMPTS = 4
PROBE_DELAY = 5.0
# Seconds between re-probes of a schema that was found missing while running, doubling to the cap.
SCHEMA_REPROBE_START = 2.0
SCHEMA_REPROBE_CAP = 60.0


class SchemaMissing(Exception):
    """The database lacks tables or columns this loader writes, confirmed by probing it."""

    def __init__(self, missing: list[str]) -> None:
        super().__init__(f"database schema lacks {', '.join(missing)}")
        self.missing = missing


# What the last probe found missing while running, or None when the schema is whole. While it is
# set, the consumers are cancelled (see `_watch_schema`) and `get_health_data` reports it.
schema_missing: list[str] | None = None
# Set once the consumers are cancelled, the point from which a delivery may go back to the queue.
_schema_paused = asyncio.Event()
_schema_watch: asyncio.Task[None] | None = None
# The streams cancelled for the hold, resubscribed when the schema is back.
_schema_paused_types: list[str] = []
# Set when the hold had to close the broker connection: only `_recover_consumers` brings it back.
_schema_recover = False


def _stopping() -> bool:
    """Whether shutdown was requested; a function so a checker does not narrow the flag across awaits."""
    return shutdown_requested


async def _wait_for_schema() -> None:
    """Hold a delivery until the consumers are cancelled, so its requeue is not redelivered at once."""
    # Polled, not awaited: an Event that is awaited binds to the loop that first waits on it.
    while not _schema_paused.is_set() and not _stopping():
        await asyncio.sleep(0.1)


async def _pause_consumers() -> None:
    """Cancel every consumer, confirmed, so held messages wait in the queue instead of unacked.

    Unacked past RabbitMQ's `consumer_timeout` (30 minutes by default) a delivery makes the broker
    close the channel, and each such close can spend the queue's `x-delivery-limit` (20) and
    dead-letter. Messages left in the queue with no consumer age without any of that, for as long
    as the schema stays missing. Deliveries already out are given back once, by the requeue that
    follows `_wait_for_schema`.
    """
    global _schema_recover
    for data_type, consumer_tag in list(consumer_tags.items()):
        queue = queues.get(data_type)
        if queue is None:
            continue
        try:
            await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
        except Exception as e:
            # A consumer that may still be live would have its requeues spend the delivery limit, and a
            # dead channel cannot cancel at all. Closing the connection ends every subscription and
            # returns what is unacked; the way back is `_recover_consumers`, not these queue objects.
            logger.warning(
                "⚠️ Could not cancel a consumer for the schema hold, closing the connection", data_type=data_type, error_type=type(e).__name__
            )
            _schema_recover = True
            _schema_paused_types.clear()
            await close_rabbitmq_connection()
            break
        if consumer_tags.get(data_type) == consumer_tag:
            del consumer_tags[data_type]
            _record_consumer_delta(-1)
        _schema_paused_types.append(data_type)
    logger.critical(
        "🚨 Consumption paused until the database schema is applied", paused=list(_schema_paused_types), missing=schema_missing, hint=SCHEMA_HINT
    )


async def _resume_consumers() -> bool:
    """Subscribe again every stream paused for the hold; False when one could not be."""
    for data_type in list(_schema_paused_types):
        queue = queues.get(data_type)
        if queue is None:
            _schema_paused_types.remove(data_type)
            continue
        try:
            consumer_tag = await queue.consume(make_data_handler(data_type))
        except Exception as e:
            logger.warning("⚠️ Could not resubscribe a consumer after the schema hold", data_type=data_type, error_type=type(e).__name__)
            return False
        _register_consumer(data_type, consumer_tag, recovered=True)
        _schema_paused_types.remove(data_type)
    return True


async def _watch_schema() -> None:
    """Pause consumption, re-probe with backoff until the schema is whole, then resume."""
    global schema_missing, _schema_recover
    try:
        await _pause_consumers()
        _schema_paused.set()
        delay = SCHEMA_REPROBE_START
        while not shutdown_requested:
            waited = 0.0
            while waited < delay and not shutdown_requested:
                await asyncio.sleep(min(0.25, delay))
                waited += 0.25
            delay = min(delay * 2, SCHEMA_REPROBE_CAP)
            try:
                problems = await schema_problems(connection_pool)
            except Exception as e:
                logger.warning("⚠️ Could not re-probe the database schema", error_type=type(e).__name__)
                continue
            if problems:
                schema_missing = problems
                continue
            if _stopping():
                continue
            # Resubscribe on the queues the hold cancelled; if the connection was closed, or the channel
            # died during the hold so those queue objects cannot subscribe, reconnect the way a stuck
            # consumer does. `schema_missing` stays set until here so nothing else subscribes first.
            if _schema_recover or not await _resume_consumers():
                await _recover_consumers(from_schema_watch=True)
            _schema_recover = False
            schema_missing = None
            logger.info("✅ The database schema is whole again, consumption resumed")
            return
    finally:
        _schema_paused.set()


async def _confirm_schema_missing(error: BaseException) -> None:
    """Turn a missing-relation error into `SchemaMissing` when the schema really lacks it.

    The same SQLSTATEs can come from one record's own data, which must still be isolated alone, so
    the database is asked. A probe that fails is an outage, and its error is what the delivery
    reports.
    """
    global schema_missing, _schema_watch
    problems = await schema_problems(connection_pool)
    if not problems:
        return
    schema_missing = problems
    if _schema_watch is None or _schema_watch.done():
        _schema_paused.clear()
        _schema_watch = asyncio.create_task(_watch_schema())
    raise SchemaMissing(problems) from error


class _MusicBrainzFailureClassifier:
    """Classify persistence failures, and end a retry once its requeue budget is spent.

    Only a database that is down or unreachable is worth retrying. Anything else a record raises
    (a validation error, a bad field, a bug) fails the same way on every delivery, so it is
    dead-lettered at once, where the purge's dead-letter veto sees it. Retried instead, the record
    sat unacked in its live queue, invisible to the veto, while the purge deleted its children.

    The verdict is told to the purge before ``run_delivery`` settles the message, so no signal
    running concurrently can latch and purge in between: a requeued record is marked as retrying
    (see `StaleChildRowPurge.record_retry`), and a rejected one as a dead letter.
    """

    def __init__(self, data_type: str, handouts: int = 0) -> None:
        self._data_type = data_type
        self._handouts = handouts
        # The record this delivery carries, set by `_handle_data_message` once the id is known.
        self.record_id: str | None = None
        # Identifies a delivery with no record id (a signal) in the retry tally.
        self.message_key: str = f"{data_type}-signal"

    @property
    def retry_key(self) -> str:
        return self.record_id or self.message_key

    def __call__(self, error: BaseException) -> FailureKind:
        kind = self._classify(error)
        if kind is FailureKind.TRANSIENT and self._handouts >= MAX_REQUEUES and not isinstance(error, SchemaMissing):
            logger.critical(
                "🚨 Requeue budget spent, dead-lettering a message that kept failing",
                data_type=self._data_type,
                deliveries=self._handouts + 1,
                error_type=type(error).__name__,
                error=str(error),
            )
            kind = FailureKind.DETERMINISTIC
        if kind is FailureKind.TRANSIENT:
            _mark_retrying(self._data_type, self.retry_key, type(error).__name__)
        self._tell_the_purge(error, kind)
        return kind

    def _tell_the_purge(self, error: BaseException, kind: FailureKind) -> None:
        purge = stale_row_purge
        if purge is None or isinstance(error, ReconciliationFailed):
            # A failed signal protects no rows of its own; see `on_data_message`.
            return
        if kind is FailureKind.DETERMINISTIC:
            purge.record_dead_letter(self._data_type)
        elif self.record_id is not None:
            purge.record_retry(self._data_type, self.record_id)

    def _classify(self, error: BaseException) -> FailureKind:
        if is_permanent_operational_error(error):
            # SQLSTATE class 54 (e.g. ProgramLimitExceeded: index row size) is a verdict on the
            # record, not the connection. Retrying it requeues the same poison message forever and
            # stalls the consumer, so quarantine it. Checked before the outage branch: psycopg
            # raises it as an OperationalError subclass.
            logger.error(
                "❌ Permanent database error for record, nacking without requeue",
                data_type=self._data_type,
                sqlstate=getattr(error, "sqlstate", None),
                error=str(error),
            )
            return FailureKind.DETERMINISTIC
        if isinstance(error, SchemaMissing):
            # The database lacks a table or column this loader writes: a wrong POSTGRES_DATABASE, or
            # the schema step not yet run. That is no verdict on this record, and dead-lettering it
            # would send the whole dump there at full speed. Consumption pauses and the delivery goes
            # back to its queue once (see `wait_before_requeue`, `_pause_consumers`); a re-probe
            # resumes it. Never spent from the requeue budget: the operator applies the schema and
            # the stream resumes with nothing lost.
            logger.critical(
                "🚨 The database schema lacks something this loader writes, pausing consumption; apply the schema",
                data_type=self._data_type,
                missing=error.missing,
                hint=SCHEMA_HINT,
            )
            return FailureKind.TRANSIENT
        if isinstance(error, (InterfaceError, OperationalError, DatabaseUnavailableError)):
            logger.warning("⚠️ Database connection issue, will retry", error=str(error))
            return FailureKind.TRANSIENT
        if isinstance(error, ReconciliationFailed):
            # The delete-reconciliation itself failed: the signal is good, so it must come back.
            logger.error("❌ Failed to process message", data_type=self._data_type, error=str(error))
            return FailureKind.TRANSIENT
        logger.error(
            "❌ Failed to process message, nacking without requeue",
            data_type=self._data_type,
            error_type=type(error).__name__,
            error=str(error),
        )
        return FailureKind.DETERMINISTIC

    async def wait_before_requeue(self) -> None:
        """Wait on every call: an unpaced nack comes straight back, hundreds of times a second.

        While the schema is missing, the delivery waits until the consumers are cancelled, then goes
        back once: a requeue to a live consumer would come straight back and spend the broker's
        delivery limit, which dead-letters.
        """
        if schema_missing is not None:
            await _wait_for_schema()
        if self._data_type in consumer_tags or schema_missing is None:
            # Still subscribed (the cancel failed), or not a schema hold at all: pace the requeue.
            await outage_backoff.wait()


config: MusicBrainzSQLLoaderConfig | None = None

# Fallback prefetch when config is not yet loaded (matches MusicBrainzSQLLoaderConfig default).
_DEFAULT_POOL_MAX = 12


def _consumer_prefetch() -> int:
    """Return each consumer's delivery limit, coupled to the shared pool budget."""
    return config.postgres_pool_max_size if config is not None else _DEFAULT_POOL_MAX


async def _configure_consumer_qos(channel: Any) -> None:
    """Set supported per-consumer QoS before registering consumers on this channel."""
    prefetch = _consumer_prefetch()
    await channel.set_qos(prefetch_count=prefetch, global_=False)
    logger.info("RabbitMQ per-consumer delivery limit configured", per_consumer_delivery_limit=prefetch)


message_counts = {"artists": 0, "labels": 0, "release-groups": 0, "releases": 0}
progress_interval = 100
last_message_time = {
    "artists": 0.0,
    "labels": 0.0,
    "release-groups": 0.0,
    "releases": 0.0,
}
completed_files: set[str] = set()

# Deliveries that failed transiently and are waiting out a requeue, per stream. Each entry is
# the record id (or, for a signal without one, the broker message id), so a message that fails
# again on every redelivery counts once. Surfaced by `get_health_data`.
retrying_keys: dict[str, set[str]] = {data_type: set() for data_type in MUSICBRAINZ_DATA_TYPES}
# Exception class name of the most recent requeue; never its message, which can hold record
# data or connection details. Reset when no message is retrying any more.
last_retry_error_type: str | None = None


def _retrying_counts() -> dict[str, int]:
    return {data_type: len(keys) for data_type, keys in retrying_keys.items()}


def _mark_retrying(data_type: str, key: str, error_type: str) -> None:
    """Count a delivery as retrying from the moment its failure is classified, backoff included."""
    global last_retry_error_type
    retrying_keys.setdefault(data_type, set()).add(key)
    last_retry_error_type = error_type


def _clear_retrying(data_type: str, key: str) -> None:
    """Drop a delivery that succeeded or was dead-lettered; forget the error once none retry."""
    global last_retry_error_type
    retrying_keys.setdefault(data_type, set()).discard(key)
    if not any(retrying_keys.values()):
        last_retry_error_type = None


# Paces every requeue, because nothing else does: RabbitMQ 4.3.5 and 4.4.0 do not spend
# x-delivery-limit on nack(requeue=True), so a nacked message comes straight back forever.
outage_backoff = OutageBackoff(SERVICE_NAME)
# Requeues a message may use before it is dead-lettered, read from x-acquired-count. At the
# 60 s backoff cap this is about 8.2 hours, so an outage does not dead-letter good records.
MAX_REQUEUES = 500
# Extractions in a row that may veto the delete-reconciliation before it is reported as an alert.
# Dumps are a month apart, so one veto is a bad record to deal with and two mean rows are piling up.
PURGE_VETO_ALERT_RUNS = 2
current_task = None
current_progress = 0.0

consumer_tags: dict[str, str] = {}
# Keep the complete registration set for the current AMQP connection.  Entries stay
# here after a normal per-stream cancellation so connection-close logs can distinguish
# "never registered" from "registered, then intentionally cancelled/dropped".
connection_consumer_tags: dict[str, str] = {}
consumer_watch_started_at = 0.0
consumer_cancel_tasks: dict[str, asyncio.Task[None]] = {}
queues: dict[str, Any] = {}
CONSUMER_CANCEL_TIMEOUT = 5.0  # Bound cancel-ok and uncertain-channel closure.
consumer_cancellation_failed = False
CONSUMER_CANCEL_DELAY = int(os.environ.get("CONSUMER_CANCEL_DELAY", "300"))

QUEUE_CHECK_INTERVAL = int(os.environ.get("QUEUE_CHECK_INTERVAL", "3600"))

STUCK_CHECK_INTERVAL = int(os.environ.get("STUCK_CHECK_INTERVAL", "30"))

STARTUP_IDLE_TIMEOUT = int(os.environ.get("STARTUP_IDLE_TIMEOUT", "30"))
IDLE_LOG_INTERVAL = int(os.environ.get("IDLE_LOG_INTERVAL", "300"))

idle_mode = False

connection_params: dict[str, Any] = {}

connection_pool: AsyncPostgreSQLPool | None = None
write_admission: WriteAdmission | None = None
_lifecycle_cleanup_uncertain = False

# Built in main() once the pool is up, because it needs both the pool and a run start
# read from the database clock. None until then, which is what makes every consumer of
# it a no-op in the unit suite and in any process that never reached a live database.
stale_row_purge: StaleChildRowPurge | None = None
derived_refresh_enabled: bool = False

rabbitmq_manager: Any = None  # Will hold AsyncResilientRabbitMQ instance
active_connection: Any = None
active_channel: Any = None
connection_check_task: asyncio.Task[None] | None = None  # Background task for periodic queue checks


def _register_consumer(data_type: str, consumer_tag: str, *, recovered: bool) -> None:
    """Record and instrument one broker consumer registration."""
    consumer_tags[data_type] = consumer_tag
    connection_consumer_tags[data_type] = consumer_tag
    _record_consumer_delta(1)
    logger.info(
        "Registered RabbitMQ consumer",
        data_type=data_type,
        queue_name=catalog_queue_name(AMQP_CONSUMER_ID, data_type),
        consumer_tag=consumer_tag,
        recovered=recovered,
    )


def _consumer_alarm_types(current_time: float | None = None) -> list[str]:
    """Return incomplete streams whose consumer is missing or never delivered.

    Missing registrations are actionable even when the process has not handled any
    message. A registered stream that still has no first delivery after every sibling
    completed is also actionable. The check waits for the startup grace period so
    registration can complete before health and recovery classify a stream as stuck.
    """
    if schema_missing is not None:
        # Cancelled on purpose while the schema is missing; resubscribing would only fail again.
        return []
    now = time.time() if current_time is None else current_time
    traffic_seen = any(count > 0 for count in message_counts.values())
    grace_expired = consumer_watch_started_at > 0 and (now - consumer_watch_started_at) >= STARTUP_IDLE_TIMEOUT
    if not traffic_seen and not grace_expired:
        return []

    alarm_types = []
    all_siblings_complete = len(completed_files) >= len(MUSICBRAINZ_DATA_TYPES) - 1
    for data_type in MUSICBRAINZ_DATA_TYPES:
        if data_type in completed_files:
            continue
        if data_type not in consumer_tags or (grace_expired and all_siblings_complete and last_message_time.get(data_type, 0.0) <= 0):
            alarm_types.append(data_type)
    return alarm_types


def get_health_data() -> dict[str, Any]:
    """Get current health data for monitoring."""
    active_task = None
    current_time = time.time()

    for data_type, last_time in last_message_time.items():
        if last_time > 0 and (current_time - last_time) < 10:
            active_task = f"Processing {data_type}"
            break

    if active_task is None and len(consumer_tags) > 0:
        active_task = "Idle - waiting for messages"

    retrying_messages = _retrying_counts()
    retrying_total = sum(retrying_messages.values())
    if retrying_total and active_task is not None and not active_task.startswith("Processing"):
        active_task = f"Retrying {retrying_total} message{'' if retrying_total == 1 else 's'}"

    alarm_types = _consumer_alarm_types(current_time)
    is_stuck = bool(alarm_types)

    if is_stuck:
        active_task = "STUCK - consumers died, awaiting recovery"
    if schema_missing is not None:
        active_task = f"Holding deliveries - database schema lacks {', '.join(schema_missing[:5])}"

    if connection_pool is None:
        if len(consumer_tags) == 0 and all(c == 0 for c in message_counts.values()):
            status = "starting"
            active_task = "Initializing PostgreSQL connection"
        else:
            status = "unhealthy"
    elif is_stuck or consumer_cancellation_failed or schema_missing is not None:
        status = "unhealthy"
    else:
        status = "healthy"

    return {
        "status": status,
        "service": SERVICE_NAME,
        "current_task": active_task,
        "progress": current_progress,
        "message_counts": message_counts.copy(),
        "last_message_time": last_message_time.copy(),
        "consumer_cancellation_failed": consumer_cancellation_failed,
        "active_consumers": list(consumer_tags.keys()),
        "consumer_alarm_types": alarm_types,
        "retrying_messages": retrying_messages,
        "schema_missing": schema_missing,
        "last_error_type": last_retry_error_type,
        "completed_files": list(completed_files),
        "timestamp": datetime.now(UTC).isoformat(),
    }


shutdown_requested = False
# Signal number recorded by signal_handler and logged once by _announce_shutdown_signal().
pending_shutdown_signal: int | None = None


def signal_handler(signum: int, _frame: Any) -> None:
    """Record a shutdown request. Runs between bytecodes of the main thread, so it does no I/O.

    A logger write here can re-enter a stdout write already in progress and raise
    RuntimeError('reentrant call inside <stdout>'), so the receipt is logged from normal code.
    """
    global shutdown_requested, pending_shutdown_signal
    pending_shutdown_signal = signum
    shutdown_requested = True


def _announce_shutdown_signal() -> None:
    """Log a recorded shutdown signal, once, from normal (non-signal) code."""
    global pending_shutdown_signal
    if pending_shutdown_signal is None:
        return
    logger.info("🛑 Received signal, initiating graceful shutdown...", signum=pending_shutdown_signal)
    pending_shutdown_signal = None


def get_connection() -> Any:
    """Get a database connection from the pool."""
    if connection_pool is None:
        raise RuntimeError("Connection pool not initialized")

    return connection_pool.connection()


async def schedule_consumer_cancellation(data_type: str, queue: Any) -> None:
    """Schedule cancellation of a consumer after a delay."""

    consumer_tag = consumer_tags.get(data_type)

    async def cancel_after_delay() -> None:
        global consumer_cancellation_failed
        cancel_started = False
        try:
            await asyncio.sleep(CONSUMER_CANCEL_DELAY)

            if consumer_tag is not None and consumer_tags.get(data_type) == consumer_tag:
                logger.info(
                    f"🔧 Canceling consumer for {data_type} after {CONSUMER_CANCEL_DELAY}s grace period",
                    data_type=data_type,
                    CONSUMER_CANCEL_DELAY=CONSUMER_CANCEL_DELAY,
                )

                # Confirm cancel-ok, with both broker RPC and task deadlines. Completion
                # state alone is never evidence that the subscriber has stopped.
                cancel_started = True
                await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)

                # Remove from tracking
                if consumer_tags.get(data_type) == consumer_tag:
                    del consumer_tags[data_type]
                    _record_consumer_delta(-1)

                logger.info(
                    f"✅ Consumer for {data_type} successfully canceled",
                    data_type=data_type,
                )

                # Check if all consumers are now idle
                if await check_all_consumers_idle():
                    logger.info("🔧 All consumers idle, closing RabbitMQ connection")
                    await close_rabbitmq_connection()
        except asyncio.CancelledError:
            if cancel_started:
                consumer_cancellation_failed = True
            raise
        except Exception as e:
            consumer_cancellation_failed = True
            logger.error("❌ Failed to confirm consumer cancel; recovery required", data_type=data_type, error_type=type(e).__name__)
        finally:
            # Clean up the task reference
            if consumer_cancel_tasks.get(data_type) is asyncio.current_task():
                consumer_cancel_tasks.pop(data_type, None)

    # Cancel any existing scheduled cancellation
    if data_type in consumer_cancel_tasks:
        consumer_cancel_tasks[data_type].cancel()

    # Schedule new cancellation
    consumer_cancel_tasks[data_type] = asyncio.create_task(cancel_after_delay())


async def cancel_all_consumers() -> None:
    """Stop new deliveries at shutdown by cancelling every consumer.

    Shutdown previously had no deregistration phase at all: the flag flipped, the
    consumers stayed subscribed, and the per-message guard nacked whatever the
    broker kept pushing. Cancelling here closes the delivery tap BEFORE the
    seconds-long flush/teardown sequence, so nothing is redelivered into a
    service that is on its way out. Best-effort: teardown continues regardless.
    """
    global consumer_cancellation_failed

    # Prevent completion timers from racing shutdown's confirmed cancellation RPCs.
    pending = list(consumer_cancel_tasks.values())
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    for data_type, consumer_tag in list(consumer_tags.items()):
        queue = queues.get(data_type)
        if queue is None:
            consumer_cancellation_failed = True
            logger.warning("⚠️ Missing consumer queue at shutdown; cancellation unconfirmed", data_type=data_type)
            continue
        try:
            await asyncio.wait_for(queue.cancel(consumer_tag, nowait=False, timeout=CONSUMER_CANCEL_TIMEOUT), timeout=CONSUMER_CANCEL_TIMEOUT)
            if consumer_tags.get(data_type) == consumer_tag:
                consumer_tags.pop(data_type, None)
                _record_consumer_delta(-1)
        except Exception as e:
            consumer_cancellation_failed = True
            logger.warning("⚠️ Failed to confirm consumer cancel during shutdown", data_type=data_type, error_type=type(e).__name__)
            # A timed-out RPC can poison this channel. Close it once during teardown
            # rather than spending one full deadline per remaining subscriber.
            break
    logger.info("Consumer shutdown cancellation finished", unconfirmed_consumers=list(consumer_tags))


async def close_rabbitmq_connection() -> bool:
    """Close the delivery channel with deadlines; keep uncertain tags until confirmed.

    Preserve per-connection registration evidence for close logs, including normally
    cancelled streams. A timeout is not proof of closure and must not erase state.
    """
    global active_connection, active_channel, consumer_cancellation_failed

    logger.info(
        "Closing RabbitMQ connection",
        registered_consumer_tags=connection_consumer_tags.copy(),
        active_consumer_tags=consumer_tags.copy(),
        completed_files=sorted(completed_files),
        shutdown_requested=shutdown_requested,
    )
    confirmed = active_connection is None and active_channel is None and not consumer_tags
    if active_channel is not None:
        try:
            await asyncio.wait_for(active_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
            active_channel = None
            confirmed = True
            logger.info("🔧 Closed RabbitMQ delivery channel")
        except Exception as error:
            logger.warning("⚠️ Could not confirm channel closure", error_type=type(error).__name__)

    if active_connection is not None:
        try:
            await asyncio.wait_for(active_connection.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
            active_connection = None
            active_channel = None
            confirmed = True
            logger.info("🔧 Closed RabbitMQ connection")
        except Exception as error:
            logger.warning("⚠️ Could not confirm connection closure", error_type=type(error).__name__)

    if not confirmed:
        consumer_cancellation_failed = True
        logger.error("❌ Delivery channel closure unconfirmed; consumer recovery remains pending")
        return False

    _record_consumer_delta(-len(consumer_tags))
    consumer_tags.clear()
    connection_consumer_tags.clear()
    consumer_cancellation_failed = active_connection is not None
    logger.info(
        f"✅ RabbitMQ delivery channel closed. Will check for new messages every {QUEUE_CHECK_INTERVAL}s",
        QUEUE_CHECK_INTERVAL=QUEUE_CHECK_INTERVAL,
    )
    return not consumer_cancellation_failed


async def check_all_consumers_idle() -> bool:
    """Check if all consumers are cancelled (idle) AND all files completed.

    Requiring every data type in ``completed_files`` (not just an empty ``consumer_tags``)
    is what keeps ``close_rabbitmq_connection`` from ever running while a stream still holds
    an unconsumed backlog: a stream only reaches ``completed_files`` via its own
    ``extraction_complete`` delivery, so a stream whose consumer never registered, or that
    never received a delivery, can never be "idle" here even though it holds zero local
    tags. See ``test_check_all_consumers_idle_false_files_incomplete``.
    """
    return len(consumer_tags) == 0 and len(MUSICBRAINZ_DATA_TYPES) == len(completed_files)


async def check_consumers_unexpectedly_dead() -> bool:
    """Check if an incomplete stream has no viable consumer after startup grace.

    This catches both a wholly dropped connection and a single stream that was never
    registered or never received its first delivery while sibling streams progressed.

    Returns:
        True if consumers appear to have died unexpectedly
    """
    return bool(_consumer_alarm_types())


async def periodic_queue_checker() -> None:
    """Periodically check queue health and recover from stuck states."""

    last_full_check = 0.0

    while not shutdown_requested:
        try:
            await asyncio.sleep(STUCK_CHECK_INTERVAL)

            if consumer_cancellation_failed:
                await _recover_consumers()
                continue

            current_time = time.time()

            if await check_consumers_unexpectedly_dead():
                logger.warning(
                    "⚠️ Detected stuck consumer state. Attempting recovery...",
                    active_consumers=len(consumer_tags),
                    alarm_types=_consumer_alarm_types(current_time),
                    completed_files=list(completed_files),
                    message_counts=message_counts,
                )
                await _recover_consumers()
                continue

            time_since_last_check = current_time - last_full_check
            if time_since_last_check < QUEUE_CHECK_INTERVAL:
                continue

            if active_connection or len(consumer_tags) > 0:
                continue

            last_full_check = current_time
            logger.info("🔄 Checking all queues for new messages...")
            await _recover_consumers()

        except asyncio.CancelledError:
            logger.info("🛑 Queue checker task cancelled")
            break
        except Exception as e:
            logger.error("❌ Error in periodic queue checker", error=str(e))


async def _recover_consumers(*, from_schema_watch: bool = False) -> None:
    """Recover consumers by reconnecting to RabbitMQ and restarting consumption.

    Never subscribes during a schema hold, whoever asks: only the hold's own watcher, once the
    schema is whole again, may.
    """
    global active_connection, active_channel, queues, idle_mode, consumer_watch_started_at

    if schema_missing is not None and not from_schema_watch:
        logger.info("⏸️ Not recovering consumers while the database schema is missing")
        return

    if active_connection is not None or active_channel is not None or consumer_cancellation_failed:
        logger.warning(
            "Dropping RabbitMQ connection for consumer recovery",
            registered_consumer_tags=connection_consumer_tags.copy(),
            active_consumer_tags=consumer_tags.copy(),
        )
        if not await close_rabbitmq_connection():
            return

    try:
        temp_connection = await rabbitmq_manager.connect()
        temp_channel = await temp_connection.channel()
    except Exception as e:
        logger.error("❌ Failed to connect to RabbitMQ for recovery", error=str(e))
        return

    try:
        queues_with_messages = []
        for data_type in MUSICBRAINZ_DATA_TYPES:
            queue_name = catalog_queue_name(AMQP_CONSUMER_ID, data_type)

            declared_queue = await temp_channel.declare_queue(name=queue_name, passive=True)

            if declared_queue.declaration_result.message_count > 0:
                queues_with_messages.append((data_type, declared_queue.declaration_result.message_count))

        if queues_with_messages:
            total_messages = sum(count for _, count in queues_with_messages)
            logger.info(
                "📬 Found messages in queues, restarting consumers",
                queues=queues_with_messages,
                total_messages=total_messages,
            )

            active_connection = temp_connection
            active_channel = temp_channel
            connection_consumer_tags.clear()
            consumer_watch_started_at = time.time()

            await _configure_consumer_qos(active_channel)

            queues = {}
            for data_type in MUSICBRAINZ_DATA_TYPES:
                exchange_name = catalog_exchange_name(data_type)
                queue_name = catalog_queue_name(AMQP_CONSUMER_ID, data_type)
                dlx_name = catalog_dead_letter_exchange_name(AMQP_CONSUMER_ID, data_type)
                dlq_name = catalog_dead_letter_queue_name(AMQP_CONSUMER_ID, data_type)

                exchange = await active_channel.declare_exchange(
                    exchange_name,
                    AMQP_EXCHANGE_TYPE,
                    durable=True,
                    auto_delete=False,
                )

                dlx_exchange = await active_channel.declare_exchange(
                    dlx_name,
                    AMQP_EXCHANGE_TYPE,
                    durable=True,
                    auto_delete=False,
                )

                dlq = await active_channel.declare_queue(
                    auto_delete=False,
                    durable=True,
                    name=dlq_name,
                    arguments={"x-queue-type": "classic"},
                )
                await dlq.bind(dlx_exchange)

                queue_args = {
                    "x-queue-type": "quorum",
                    "x-dead-letter-exchange": dlx_name,
                    "x-delivery-limit": 20,
                }
                queue = await active_channel.declare_queue(
                    auto_delete=False,
                    durable=True,
                    name=queue_name,
                    arguments=queue_args,
                )
                await queue.bind(exchange)
                queues[data_type] = queue

            # Start consumers for ALL data types lacking one — not just those
            # with a current backlog. A type whose queue was empty at the
            # passive-declare instant still needs a consumer; otherwise messages
            # that arrive later are never consumed, because once active_connection
            # is set and consumer_tags is non-empty both periodic recovery routes
            # are permanently gated off, silently starving that data type.
            pending_counts = dict(queues_with_messages)
            for data_type in MUSICBRAINZ_DATA_TYPES:
                if data_type in queues and data_type not in consumer_tags:
                    handler = make_data_handler(data_type)
                    consumer_tag = await queues[data_type].consume(handler)
                    _register_consumer(data_type, consumer_tag, recovered=True)
                    # Only un-complete a type that actually has a backlog, so
                    # genuinely-finished types stay marked complete.
                    if data_type in pending_counts:
                        completed_files.discard(data_type)
                    last_message_time[data_type] = time.time()
                    logger.info(
                        f"✅ Started consumer for {data_type}",
                        data_type=data_type,
                        pending_messages=pending_counts.get(data_type, 0),
                    )

            logger.info(
                "✅ Recovery complete - consumers restarted",
                active_consumers=list(consumer_tags.keys()),
            )
            idle_mode = False
        else:
            logger.info("⏳ No messages in any queue, connection remains closed")
            await asyncio.wait_for(temp_channel.close(), timeout=CONSUMER_CANCEL_TIMEOUT)
            await asyncio.wait_for(temp_connection.close(), timeout=CONSUMER_CANCEL_TIMEOUT)

    except Exception as e:
        logger.error("❌ Error during consumer recovery", error=str(e))
        # Partially registered subscriptions still belong to this temporary broker
        # session. Keep its handles/tags if closure fails; never erase uncertain state.
        active_connection = temp_connection
        active_channel = temp_channel
        if await close_rabbitmq_connection():
            queues = {}


async def _insert_relationships(conn: Any, source_mbid: str, source_type: str, rels: list[dict[str, Any]]) -> None:
    """Preserve the established relationship-batch entry point."""
    await _record_processor.insert_relationships(conn, source_mbid, source_type, rels)


async def _insert_external_links(conn: Any, mbid: str, entity_type: str, links: list[dict[str, Any]]) -> None:
    """Preserve the established external-link batch entry point."""
    await _record_processor.insert_external_links(conn, mbid, entity_type, links)


async def process_artist(conn: Any, record: dict[str, Any]) -> None:
    """Insert or update a MusicBrainz artist record in PostgreSQL."""
    await _record_processor.process_artist(conn, record)


async def process_label(conn: Any, record: dict[str, Any]) -> None:
    """Insert or update a MusicBrainz label record in PostgreSQL."""
    await _record_processor.process_label(conn, record)


async def process_release(conn: Any, record: dict[str, Any]) -> None:
    """Insert or update a MusicBrainz release record in PostgreSQL."""
    await _record_processor.process_release(conn, record)


async def process_release_group(conn: Any, record: dict[str, Any]) -> None:
    """Insert or update a MusicBrainz release-group record in PostgreSQL."""
    await _record_processor.process_release_group(conn, record)


PROCESSORS: dict[str, Any] = {
    "artists": process_artist,
    "labels": process_label,
    "release-groups": process_release_group,
    "releases": process_release,
}


def make_data_handler(
    data_type: str,
) -> Any:
    """Create a per-data-type message handler that injects data_type context."""

    async def handler(message: AbstractIncomingMessage) -> DeliveryResult:
        admission = write_admission
        if admission is None:
            raise RuntimeError("Write admission not initialized")
        async with admission.handler():
            return await on_data_message(message, data_type)

    return handler


async def dead_letters_waiting(data_type: str) -> int | None:
    """Return how many dead letters the broker holds for one type, or None if it cannot say.

    The broker is the only record that survives a restart and sees its own delivery_limit
    dead-letters, which never reach this process. A new channel, because a passive declare
    reads the live count only on a channel that does not know the queue yet.
    """
    connection = active_connection
    if connection is None:
        return None
    channel = None
    try:
        channel = await connection.channel()
        dlq = await channel.declare_queue(
            name=catalog_dead_letter_queue_name(AMQP_CONSUMER_ID, data_type),
            passive=True,
            robust=False,
        )
        return int(dlq.declaration_result.message_count)
    except Exception as error:
        logger.warning("⚠️ Could not read the dead-letter queue", data_type=data_type, error_type=type(error).__name__)
        return None
    finally:
        if channel is not None:
            with contextlib.suppress(Exception):
                await channel.close()


async def _settle_purge_veto(purge: StaleChildRowPurge, data: dict[str, Any]) -> None:
    """Gather every source of the veto onto the purge, and record it on the latch.

    A dead-lettered record never refreshed its rows, so a purge would delete current ones, and
    neither has a record still being retried. Any dead letter counts, including a dead-lettered ``extraction_complete``, and a broker that
    cannot answer counts too: the veto holds until they are replayed or cleared.

    Raises:
        Exception: Whatever PostgreSQL raised. The caller must requeue the signal, because
            acking it would leave no record of the veto.
    """
    if purge.is_settled:
        return
    for vetoing_type in sorted(purge.expected_data_types):
        waiting = await dead_letters_waiting(vetoing_type)
        if waiting is None or waiting > 0:
            purge.record_dead_letter(vetoing_type)

    pool = connection_pool
    admission = write_admission
    version = extraction_key(data)
    if pool is None or version is None:
        return
    if admission is None:
        raise DatabaseUnavailableError("Write admission not initialized")
    async with admission.slot():
        for vetoing_type in await recorded_vetoes(pool, version):
            purge.record_dead_letter(vetoing_type)
        await record_extraction(pool, version, sorted(purge.vetoing))


async def _record_lost_seen_lists(purge: StaleChildRowPurge, data: dict[str, Any]) -> None:
    """Record a seen-mode purge that a lost seen list skipped, as a dead-letter veto is recorded.

    A list a crash emptied, or one started after the extraction began, cannot say what the
    extraction saw, so the purge skipped it. Recording the list in ``purge_vetoed`` lets the
    consecutive-veto alert count it: stale rows are not clearing.

    Raises:
        Exception: Whatever PostgreSQL raised. The caller requeues the signal; the purge is
            already settled, so the retry only records again, and the record is a union.
    """
    pool = connection_pool
    version = extraction_key(data)
    if not purge.lost_lists or pool is None or version is None:
        return
    admission = write_admission
    if admission is None:
        raise DatabaseUnavailableError("Write admission not initialized")
    async with admission.slot():
        await record_extraction(pool, version, sorted(purge.lost_lists))


async def keep_seen_lists() -> list[str]:
    """Re-open every seen list whose registry row is gone, once. Never raises.

    PostgreSQL empties unlogged relations, the lists and their registry alike, on crash recovery,
    an immediate shutdown, a restore or a botched upgrade. See `_seen_lists.reopen_lost_lists`
    for why a re-open can never make a list intact for an extraction already running.
    """
    purge = stale_row_purge
    pool = connection_pool
    admission = write_admission
    if purge is None or pool is None or admission is None or not purge.mode.appends:
        return []
    try:
        async with admission.slot():
            return await reopen_lost_lists(pool, logger, purge.list_data_types)
    except Exception as error:
        logger.error("❌ Could not check the seen lists' registry", error_type=type(error).__name__)
        return []


async def seen_list_keeper(interval: float) -> None:
    """Run `keep_seen_lists` every INTERVAL seconds, for the process's lifetime."""
    while not shutdown_requested:
        await asyncio.sleep(interval)
        await keep_seen_lists()


async def _refresh_derived_graph(data: dict[str, Any]) -> bool:
    """Rebuild ``graph.artist_member_of`` then ``graph.vertex_degree`` for a completed extraction.

    Runs after the purge, so the rebuild sees the rows the reconciliation left. Returns ``False``
    only when the refresh failed, which is the case the signal must be requeued for: the job is
    already recorded as ``retry`` and a redelivery runs the same pass again.
    """
    pool = connection_pool
    admission = write_admission
    version = extraction_key(data)
    if not derived_refresh_enabled or pool is None or admission is None:
        return True
    if version is None:
        logger.warning("⚠️ extraction_complete carried no version or started_at — derived graph refresh skipped")
        return True
    try:
        async with admission.slot():
            await refresh_derived_relations(pool, logger, version)
    except Exception as error:
        logger.error("❌ Derived graph refresh failed, requeueing extraction_complete", version=version, error=str(error))
        return False
    return True


async def _report_purge_vetoes() -> None:
    """Report how many extractions in a row vetoed the purge, and shout at the threshold.

    One veto followed by a clean purge is normal. A record rejected in every dump is not: its
    veto protects live rows, but stale rows then never clear. Reporting must not hold up the
    signal, so a failure here is only logged.
    """
    pool = connection_pool
    admission = write_admission
    if pool is None or admission is None:
        return
    try:
        async with admission.slot():
            consecutive = await consecutive_vetoes(pool)
    except Exception as error:
        logger.warning("⚠️ Could not count consecutive purge vetoes", error_type=type(error).__name__)
        return
    _record_purge_consecutive_vetoes(consecutive)
    if consecutive >= PURGE_VETO_ALERT_RUNS:
        logger.error(
            "🚨 Delete-reconciliation vetoed on consecutive extractions, so stale rows are not clearing: see docs/database-resilience.md",
            consecutive=consecutive,
        )


async def _reconcile_deleted_child_rows(data_type: str, data: dict[str, Any]) -> bool:
    """Reconcile the child-row tables, and in seen mode the entity tables, once every entity type has signalled completion.

    ``musicbrainz.relationships`` and ``musicbrainz.external_links`` are written by all
    four entity kinds, so the purge cannot fire on the first ``extraction_complete`` —
    it would delete every row the other three kinds have not sent yet. The boundary and
    the per-type record counts both come from the message, never from this process, so a
    restart cannot move them; see the ``_reconciliation`` module docstring. Returns
    ``False`` only when the reconciliation was attempted and failed, which is the one
    case the signal must be requeued for.
    """
    purge = stale_row_purge
    if purge is None:
        return True

    purge.record_completion(data_type, data)
    if not purge.is_latched():
        logger.info(
            "⏳ Deferring MusicBrainz delete-reconciliation until every entity type completes",
            signalled=sorted(purge.signalled),
            pending=purge.pending_data_types(),
            boundary=purge.boundary.isoformat() if purge.boundary else None,
        )
        return True

    try:
        await _settle_purge_veto(purge, data)
        await purge.purge()
        await _record_lost_seen_lists(purge, data)
    except Exception as error:
        logger.error(
            "❌ Delete-reconciliation failed, requeueing extraction_complete",
            error=str(error),
        )
        return False
    if not await _refresh_derived_graph(data):
        return False
    outage_backoff.reset()
    await _report_purge_vetoes()
    return True


def _reject(data_type: str, error_type: str) -> DeliveryResult:
    """Reject a delivery to the dead-letter queue, vetoing the reconciliation first.

    The veto is recorded here rather than only after ``run_delivery`` returns because
    settlement and the mark are otherwise two steps with a gap between them: with a
    prefetch above one, an ``extraction_complete`` delivery running concurrently can
    latch and purge in that gap, after this record was nacked and before the mark that
    protects it exists. Marking before the broker is told closes the window for every
    rejection this function names. A raised failure the classifier rejects is marked by
    the classifier, before settlement too. ``on_data_message`` still marks afterwards,
    because ``run_delivery`` can turn a spent requeue budget into a rejection no classifier
    sees; the mark is a set membership, so recording it twice costs nothing.

    A mark can only ever *skip* a purge, never widen one, so recording one early is the
    safe direction to be wrong in.
    """
    if stale_row_purge is not None:
        stale_row_purge.record_dead_letter(data_type)
    return DeliveryResult(Settlement.REJECT, "failed", error_type)


async def _handle_data_message(
    message: AbstractIncomingMessage,
    data_type: str,
    classifier: _MusicBrainzFailureClassifier | None = None,
) -> DeliveryResult:
    """Run one local transaction and return settlement intent without touching the broker.

    ``classifier`` learns the record's id before the write, so a failure can mark it retrying.
    """
    try:
        decoded: Any = loads(message.body)
    except Exception as error:
        logger.error("❌ Failed to parse message", error=str(error))
        return _reject(data_type, type(error).__name__)
    if not isinstance(decoded, dict):
        # Valid JSON is not yet a message: every record and signal is an object. Anything else
        # (`[]`, `null`, a string) fails the same way on every delivery, so it is dead-lettered
        # here, named for what it is, rather than failing further in on a missing `.get`.
        logger.error("❌ Message body is not a JSON object", data_type=data_type, body_type=json_type_name(decoded))
        return _reject(data_type, "ValidationError")
    data: dict[str, Any] = decoded

    if data.get("type") not in ("file_complete", "extraction_complete"):
        # The next extraction's first record re-arms starvation/completion detection
        # and invalidates the previous extraction's grace-period timer.
        completed_files.discard(data_type)
        pending_cancel = consumer_cancel_tasks.pop(data_type, None)
        if pending_cancel is not None:
            pending_cancel.cancel()

    if data.get("type") == "file_complete":
        total_processed = data.get("total_processed", 0)
        logger.info(f"✅ File processing complete for {data_type}! Total records processed: {total_processed}")
        if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
            await schedule_consumer_cancellation(data_type, queues[data_type])
        completed_files.add(data_type)
        return DeliveryResult(Settlement.ACK, "skipped")

    if data.get("type") == "extraction_complete":
        logger.info(
            "🏁 Received extraction_complete signal",
            data_type=data_type,
            version=data.get("version"),
        )
        # The grace timer file_complete armed must not fire while this signal waits out a
        # failure: it would come back to a queue with no consumer. Success re-arms the timer.
        pending_cancel = consumer_cancel_tasks.pop(data_type, None)
        if pending_cancel is not None:
            pending_cancel.cancel()
        completed_files.add(data_type)
        if not await _reconcile_deleted_child_rows(data_type, data):
            # The reconciliation is this run's only chance to remove rows dropped
            # upstream, so a failure requeues the signal rather than acking past it.
            # Completion is withdrawn with it: the signal is still pending, and idle
            # detection must not treat this type as finished while it is. Raised, so it
            # goes through the classifier and the wait like any other failure.
            completed_files.discard(data_type)
            raise ReconciliationFailed(data_type)
        if CONSUMER_CANCEL_DELAY > 0 and data_type in queues:
            await schedule_consumer_cancellation(data_type, queues[data_type])
        return DeliveryResult(Settlement.ACK, "skipped")

    if "id" not in data:
        logger.error("❌ Message missing 'id' field", data=data)
        return _reject(data_type, "ValidationError")

    data_id: str = data["id"]
    if not data_id:
        logger.warning("⚠️ Nacking record with empty mbid/id", data_type=data_type)
        return _reject(data_type, "ValidationError")

    try:
        uuid.UUID(data_id)
    except ValueError, AttributeError, TypeError:
        logger.warning(
            "⚠️ Nacking record with non-UUID mbid/id",
            data_type=data_type,
            data_id=data_id,
        )
        return _reject(data_type, "ValidationError")

    processor = PROCESSORS.get(data_type)
    if processor is None:
        logger.error("❌ No processor for data type", data_type=data_type)
        return _reject(data_type, "UnknownEntity")

    sha256 = data.get("sha256")
    if not isinstance(sha256, str) or not sha256:
        # The producer's event schema requires it on every record. Refused by name rather than
        # written without it: a record the loader cannot compare is one it cannot order.
        logger.error(
            "❌ Nacking record with no sha256", data_type=data_type, data_id=data_id, error=f"sha256: required, not {json_type_name(sha256)}"
        )
        return _reject(data_type, "ValidationError")

    malformed = malformed_child_rows(data)
    if malformed is not None:
        # Checked before a connection is taken: the write would fail on it every time.
        logger.error("❌ Nacking record with malformed child rows", data_type=data_type, data_id=data_id, error=malformed)
        return _reject(data_type, "ValidationError")

    if classifier is not None:
        classifier.record_id = data_id

    record_name = data.get("name", "Unknown")
    logger.debug(
        "🔄 Processing record",
        data_type=data_type[:-1],
        data_id=data_id,
        record_name=record_name,
    )

    # The database being unready is not a verdict on the record, so these must stay transient.
    if connection_pool is None:
        raise DatabaseUnavailableError("Connection pool not initialized")

    admission = write_admission
    if admission is None:
        raise DatabaseUnavailableError("Write admission not initialized")

    async with admission.slot(), connection_pool.connection() as conn:
        await conn.set_autocommit(False)
        # Stated rather than inherited from the server's `default_transaction_isolation`: each
        # message's first statement waits on its MBID's record lock, and only READ COMMITTED gives
        # the statements after the wait a snapshot that sees what the message it waited on wrote.
        await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)
        async with conn.transaction():
            await processor(conn, data)

        logger.debug(
            "🐘 Updated record in PostgreSQL",
            data_type=data_type[:-1],
            data_id=data_id,
        )

    return DeliveryResult(Settlement.ACK, "processed")


async def _handle_data_message_checked(message: AbstractIncomingMessage, data_type: str, classifier: _MusicBrainzFailureClassifier) -> DeliveryResult:
    """Handle a delivery, telling a database missing its schema from a record that fails alone."""
    try:
        return await _handle_data_message(message, data_type, classifier)
    except SCHEMA_MISSING_ERRORS as first:
        # The probe runs after the error, and the schema may have come back in between (someone is
        # applying it while deliveries are in flight). A record is only judged by its own fault when
        # it fails again against a schema just seen whole.
        await _confirm_schema_missing(first)
    try:
        return await _handle_data_message(message, data_type, classifier)
    except SCHEMA_MISSING_ERRORS as second:
        await _confirm_schema_missing(second)
        raise


async def on_data_message(message: AbstractIncomingMessage, data_type: str) -> DeliveryResult:
    """Process and settle one delivery through the shared settlement authority."""
    if shutdown_requested:
        # A still-subscribed consumer would immediately redeliver a requeue, in a hot loop.
        # Connection close requeues this unsettled delivery once, spending one x-delivery-count.
        logger.debug("🛑 Shutdown requested, leaving message unacked for redelivery")
        return DeliveryResult(Settlement.DEFER, "deferred")

    entity = _ENTITY_LABELS.get(data_type, data_type)
    try:
        destination = catalog_queue_name(AMQP_CONSUMER_ID, data_type)
    except ValueError:
        destination = "unknown"

    classifier = _MusicBrainzFailureClassifier(data_type, _broker_handouts(message))
    classifier.message_key = str(getattr(message, "message_id", None) or classifier.message_key)
    result = await run_delivery(
        message,
        lambda: _handle_data_message_checked(message, data_type, classifier),
        classifier=classifier,
        observer=_delivery_observer,
        destination=destination,
        entity=entity,
        headers=message.headers,
        wait_before_requeue=classifier.wait_before_requeue,
    )
    if result.settlement is Settlement.REJECT and stale_row_purge is not None and result.error_type != ReconciliationFailed.__name__:
        # A rejected record is dead-lettered with its row never upserted, so that row's
        # updated_at was never refreshed even though the record is still present upstream.
        # Purging on top of that would delete a still-current record beyond the dead-letter
        # queue, so a rejected record vetoes the reconciliation. A rejected extraction_complete
        # marks nothing here: replaying it must be able to recover its run. While it sits in
        # the DLQ it still vetoes, through _settle_purge_veto, as any dead letter does.
        stale_row_purge.record_dead_letter(data_type)
    if stale_row_purge is not None and classifier.record_id is not None and result.settlement in (Settlement.ACK, Settlement.REJECT):
        # Written, or dead-lettered with its mark already made above: no longer retrying. A
        # requeued or deferred record keeps its mark until a later delivery settles it.
        stale_row_purge.record_resolved(data_type, classifier.record_id)
    if result.settlement in (Settlement.ACK, Settlement.REJECT):
        _clear_retrying(data_type, classifier.retry_key)
    if result.settlement is Settlement.ACK and result.outcome == "processed":
        outage_backoff.reset()
        if data_type in message_counts:
            message_counts[data_type] += 1
            last_message_time[data_type] = time.time()
            if message_counts[data_type] % progress_interval == 0:
                logger.info(
                    "📊 Processed records in PostgreSQL",
                    count=message_counts[data_type],
                    data_type=data_type,
                )
    return result


async def progress_reporter() -> None:
    """Report processing progress periodically."""
    global idle_mode

    report_count = 0
    startup_time = time.time()
    last_idle_log = 0.0

    while not shutdown_requested:
        if report_count < 3:
            await asyncio.sleep(10)
        else:
            await asyncio.sleep(30)
        report_count += 1

        if len(completed_files) == len(MUSICBRAINZ_DATA_TYPES):
            continue

        total = sum(message_counts.values())
        current_time = time.time()

        if not idle_mode and total == 0 and (current_time - startup_time) >= STARTUP_IDLE_TIMEOUT:
            idle_mode = True
            last_idle_log = current_time
            logger.info(
                f"😴 No messages received after {STARTUP_IDLE_TIMEOUT}s, entering idle mode. Consumers remain connected, reporting paused.",
                startup_idle_timeout=STARTUP_IDLE_TIMEOUT,
            )
            continue

        if idle_mode:
            if total > 0:
                idle_mode = False
                logger.info("🔄 Messages detected, resuming normal operation")
            elif (current_time - last_idle_log) >= IDLE_LOG_INTERVAL:
                last_idle_log = current_time
                logger.info(
                    "😴 Idle mode - waiting for messages. Consumers connected.",
                )
            continue

        stalled_consumers = _consumer_alarm_types(current_time)
        for data_type, last_time in last_message_time.items():
            stopped_after_start = last_time > 0 and (current_time - last_time) > 120
            if data_type not in completed_files and stopped_after_start and data_type not in stalled_consumers:
                stalled_consumers.append(data_type)

        if stalled_consumers:
            logger.error(f"⚠️ Stalled consumers detected: {stalled_consumers}. No messages processed for >2 minutes.")

        progress_parts = []
        for data_type in ["artists", "labels", "release-groups", "releases"]:
            emoji = "✅ " if data_type in completed_files else ""
            progress_parts.append(f"{emoji}{data_type.capitalize()}: {message_counts[data_type]}")

        logger.info(f"📊 MusicBrainz PostgreSQL Progress: {total} total messages processed ({', '.join(progress_parts)})")

        if total == 0:
            logger.info("⏳ Waiting for messages to process...")
        elif all(current_time - last_time < 5 for last_time in last_message_time.values() if last_time > 0):
            logger.info("✅ All consumers actively processing")
        elif any(last_time > 0 and 5 < current_time - last_time < 120 for last_time in last_message_time.values()):
            slow_consumers = [dt for dt, lt in last_message_time.items() if lt > 0 and 5 < current_time - lt < 120]
            logger.warning(
                f"⚠️ Slow consumers detected: {slow_consumers}",
                slow_consumers=slow_consumers,
            )

        active_consumers = list(consumer_tags.keys())
        canceled_consumers = [dt for dt in MUSICBRAINZ_DATA_TYPES if dt not in consumer_tags and dt in completed_files]

        if canceled_consumers:
            logger.info(
                f"🔧 Canceled consumers: {canceled_consumers}",
                canceled_consumers=canceled_consumers,
            )
        if active_consumers:
            logger.info(
                f"✅ Active consumers: {active_consumers}",
                active_consumers=active_consumers,
            )


class StartupError(Exception):
    """Startup gave up; the cli boundary turns this into exit status 1."""


async def _probe_with_retries[T](name: str, probe: Callable[[], Awaitable[T]]) -> T:
    """Run a startup probe, retrying an error a few times; the last error propagates."""
    attempt = 1
    while True:
        try:
            return await probe()
        except Exception as e:
            if attempt >= PROBE_ATTEMPTS:
                raise
            logger.warning(f"⚠️ Startup {name} failed, retrying", attempt=attempt, error=str(e), wait_seconds=PROBE_DELAY)
            attempt += 1
            await asyncio.sleep(PROBE_DELAY)


async def _close_pool_and_health(health_server: HealthServer) -> None:
    """Release what a failed start already opened."""
    health_server.stop()
    await _dispose_retained_delivery_lifecycle()


async def _dispose_retained_delivery_lifecycle() -> bool:
    """Close the broker, drain shared work, then release this lifespan's pool."""
    global connection_pool, write_admission, stale_row_purge, derived_refresh_enabled, _lifecycle_cleanup_uncertain

    broker_closed = await close_rabbitmq_connection()
    admission = write_admission
    drained = await admission.drain(timeout=CONSUMER_CANCEL_TIMEOUT) if broker_closed and admission is not None else admission is None
    if not broker_closed or not drained:
        _lifecycle_cleanup_uncertain = True
        logger.error("Delivery lifecycle cleanup is unconfirmed; retaining pool and write admission")
        return False

    if connection_pool is not None:
        try:
            await connection_pool.close()
        except Exception as error:
            _lifecycle_cleanup_uncertain = True
            logger.warning("⚠️ Error closing connection pool", error=str(error))
            return False

    connection_pool = None
    write_admission = None
    stale_row_purge = None
    _lifecycle_cleanup_uncertain = False
    return True


async def main() -> None:
    """Main entry point for the MusicBrainz SQL loader service."""
    global \
        connection_pool, \
        write_admission, \
        config, \
        connection_params, \
        queues, \
        rabbitmq_manager, \
        active_connection, \
        active_channel, \
        connection_check_task, \
        consumer_watch_started_at, \
        stale_row_purge, \
        derived_refresh_enabled, \
        _lifecycle_cleanup_uncertain

    if (
        _lifecycle_cleanup_uncertain
        or connection_pool is not None
        or active_connection is not None
        or active_channel is not None
        or consumer_tags
        or connection_consumer_tags
        or consumer_cancellation_failed
    ):
        raise StartupError("previous delivery lifecycle has not drained")

    # The guard proved there is no retained pool/lifecycle. A budget without its pool
    # cannot own live SQL work; discard it before this new loop's pool is constructed.
    write_admission = None
    stale_row_purge = None

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    setup_logging(SERVICE_NAME, log_file=Path(f"/logs/{SERVICE_NAME}.log"))
    setup_telemetry(AMQP_CONSUMER_ID)
    # Sample this loop's scheduling delay into groovemap.runtime.event_loop.lag. It has to be
    # started from the running loop, which is why it lives here and not next to the process
    # metrics setup_telemetry installs. shutdown_telemetry() cancels the sampling task.
    start_event_loop_monitor()
    logger.info("🚀 Starting GrooveMap musicbrainz-sql-loader with connection pooling")

    startup_delay = int(os.environ.get("STARTUP_DELAY", "5"))
    if startup_delay > 0:
        logger.info(
            f"⏳ Waiting {startup_delay} seconds for dependent services to start...",
            startup_delay=startup_delay,
        )
        await asyncio.sleep(startup_delay)

    # Config is loaded first because it carries HEALTH_PORT; an invalid value must fail here
    # rather than leave a health endpoint on a silently defaulted port.
    try:
        config = MusicBrainzSQLLoaderConfig.from_env()
    except ValueError as e:
        logger.error("❌ Configuration error", error=str(e))
        raise StartupError("configuration error") from e

    health_server = HealthServer(config.health_port, get_health_data)
    health_server.start_background()
    logger.info(f"🏥 Health server started on port {config.health_port}", health_port=config.health_port)

    host, port = parse_postgres_host_port(config.postgres_host)

    connection_params = {
        "host": str(host),
        "port": int(port),
        "dbname": str(config.postgres_database),
        "user": str(config.postgres_username),
        "password": str(config.postgres_password),
    }

    try:
        connection_pool = AsyncPostgreSQLPool(
            connection_params=connection_params,
            max_connections=config.postgres_pool_max_size,
            min_connections=config.postgres_pool_min_size,
            max_retries=5,
            health_check_interval=30,
        )
        await connection_pool.initialize()
        # One shared permit budget for this pool lifespan, built before consumers
        # or same-pool maintenance tasks can start. Broker recovery retains it.
        write_admission = WriteAdmission(config.postgres_pool_max_size)
        logger.info("🐘 Connected to PostgreSQL with async resilient connection pool")
        logger.info(
            "✅ Async connection pool initialized (min: %d, max: %d connections)",
            config.postgres_pool_min_size,
            config.postgres_pool_max_size,
        )
    except Exception as e:
        logger.error("❌ Failed to initialize connection pool", error=str(e))
        await _close_pool_and_health(health_server)
        raise StartupError("connection pool initialization failed") from e

    # A database without the tables this loader writes would dead-letter every record. Stop here
    # and say which step is missing, before any consumer is attached.
    try:
        missing_tables = await _probe_with_retries("schema check", lambda: schema_problems(connection_pool))
    except Exception as e:
        logger.error("❌ Could not check the database schema", error=str(e))
        await _close_pool_and_health(health_server)
        raise StartupError("database schema check failed") from e
    if missing_tables:
        logger.critical(
            "🚨 The database lacks tables or columns this loader writes; refusing to consume. Apply the schema, then restart",
            missing=missing_tables,
            hint=SCHEMA_HINT,
        )
        await _close_pool_and_health(health_server)
        raise StartupError("database schema missing")

    # Delete-reconciliation is maintenance, not ingestion, and this loader issues no DDL:
    # it probes for the column groovemap-database-schema owns and stays off until it is
    # there. Both the probe answering False and the probe itself failing leave
    # `stale_row_purge` None, so every call site no-ops, the upserts emit no reference to
    # a column the schema has not declared, and the loader keeps loading either way.
    stale_row_purge = None
    derived_refresh_enabled = False
    try:
        derived_refresh_enabled = await derived_refresh_available(connection_pool)
        if not derived_refresh_enabled:
            logger.warning("⚠️ Derived graph refresh disabled — the schema lacks the refresh job relations or functions; loading continues")
    except Exception as e:
        logger.error("❌ Derived graph refresh unavailable this run", error=str(e))
    if derived_refresh_enabled and write_admission is not None:
        # Latches an earlier release left open close now, not at the next dump's refresh.
        try:
            async with write_admission.slot():
                await close_superseded_latches(connection_pool, logger)
        except Exception as e:
            logger.warning("⚠️ Could not close superseded extraction latches", error_type=type(e).__name__)
    try:
        if await reconciliation_columns_present(connection_pool, logger):
            if await purge_veto_column_present(connection_pool):
                _persistence_writer.set_refresh_updated_at(True)
                # Shadow by default, narrowed to touch while the schema has no seen lists, so this
                # loader can ship before the schema that carries them. See `_seen_lists`.
                reload_mode = await resolve_reload_mode(connection_pool, logger, config.reload_mode)
                _persistence_writer.set_reload_mode(reload_mode)
                # The entity tables have lists of their own, probed apart: without them, entities
                # deleted upstream stay, as before. With them, they are appended in shadow and
                # seen modes and purged in seen mode. See `_seen_lists`.
                entity_lists = await entity_seen_lists_present(connection_pool, logger, reload_mode)
                _persistence_writer.set_entity_seen_lists(entity_lists)
                stale_row_purge = StaleChildRowPurge(
                    connection_pool,
                    logger,
                    admission=write_admission,
                    mode=reload_mode,
                    entity_lists=entity_lists,
                    min_seen_fraction=config.seen_min_fraction,
                )
                # The gauge lives in this process, so a restart must not read as the problem going away.
                await _report_purge_vetoes()
                # A reset while this service was down is repaired now, before any extraction is
                # consumed, rather than at the next extraction_complete.
                await keep_seen_lists()
            else:
                logger.warning("⚠️ Delete-reconciliation disabled — the schema has no purge_vetoed column; loading continues")
    except Exception as e:
        logger.error("❌ Delete-reconciliation unavailable this run", error=str(e))

    # The ordering guard keys on `dump_version`, a column groovemap-database-schema owns, so it is
    # probed before any consumer starts and stays off until it is there: a record older than the
    # stored row then overwrites it as before. See `_persistence`, "Ordering".
    # A probe that errors is retried, and when it still fails the loader stops: one that cannot tell
    # whether its guard is on must not consume, or the run stores no versions and the guard stays
    # off for rows changed in it. A column that is truly absent answers False and loading goes on.
    try:
        _persistence_writer.set_version_guard(
            await _probe_with_retries("ordering guard probe", lambda: dump_version_columns_present(connection_pool, logger))
        )
    except Exception as e:
        logger.error("❌ Cannot tell whether the out-of-order guard is on, refusing to consume", error=str(e))
        await _close_pool_and_health(health_server)
        raise StartupError("ordering guard probe failed") from e

    print(STARTUP_BANNER)

    rabbitmq_manager = AsyncResilientRabbitMQ(
        connection_url=config.amqp_connection,
        max_retries=10,
        heartbeat=600,
        connection_attempts=10,
        retry_delay=5.0,
    )

    max_startup_retries = 5
    startup_retry = 0
    amqp_connection = None

    while startup_retry < max_startup_retries and not shutdown_requested:
        try:
            logger.info(
                "🐰 Attempting to connect to RabbitMQ",
                attempt=startup_retry + 1,
                max_attempts=max_startup_retries,
            )
            amqp_connection = await rabbitmq_manager.connect()
            active_connection = amqp_connection
            break
        except Exception as e:
            startup_retry += 1
            if startup_retry < max_startup_retries:
                wait_time = min(30, 5 * startup_retry)
                logger.warning(
                    "⚠️ RabbitMQ connection failed. Retrying...",
                    error=str(e),
                    wait_seconds=wait_time,
                )
                await asyncio.sleep(wait_time)
            else:
                logger.error(
                    "❌ Failed to connect to AMQP broker",
                    max_attempts=max_startup_retries,
                    error=str(e),
                )
                await _close_pool_and_health(health_server)
                raise StartupError("AMQP broker unreachable") from e

    if amqp_connection is None:
        if shutdown_requested:
            # A signal arrived while connecting: that is a requested stop, not a failed start.
            _announce_shutdown_signal()
            logger.info("🛑 Shutdown requested before the AMQP connection was established")
            await _close_pool_and_health(health_server)
            shutdown_telemetry()
            return
        logger.error("❌ No AMQP connection available")
        await _close_pool_and_health(health_server)
        raise StartupError("no AMQP connection available")

    async with amqp_connection:
        channel = await amqp_connection.channel()
        active_channel = channel

        # Per-consumer deliveries plus shared pool-capped database write admission.
        await _configure_consumer_qos(channel)

        queues = {}
        for data_type in MUSICBRAINZ_DATA_TYPES:
            exchange_name = catalog_exchange_name(data_type)
            queue_name = catalog_queue_name(AMQP_CONSUMER_ID, data_type)
            dlx_name = catalog_dead_letter_exchange_name(AMQP_CONSUMER_ID, data_type)
            dlq_name = catalog_dead_letter_queue_name(AMQP_CONSUMER_ID, data_type)

            exchange = await channel.declare_exchange(exchange_name, AMQP_EXCHANGE_TYPE, durable=True, auto_delete=False)

            dlx_exchange = await channel.declare_exchange(dlx_name, AMQP_EXCHANGE_TYPE, durable=True, auto_delete=False)

            dlq = await channel.declare_queue(
                auto_delete=False,
                durable=True,
                name=dlq_name,
                arguments={"x-queue-type": "classic"},
            )
            await dlq.bind(dlx_exchange)

            queue_args = {
                "x-queue-type": "quorum",
                "x-dead-letter-exchange": dlx_name,
                "x-delivery-limit": 20,
            }
            queue = await channel.declare_queue(
                auto_delete=False,
                durable=True,
                name=queue_name,
                arguments=queue_args,
            )
            await queue.bind(exchange)
            queues[data_type] = queue

        connection_consumer_tags.clear()
        consumer_watch_started_at = time.time()
        for data_type in MUSICBRAINZ_DATA_TYPES:
            handler = make_data_handler(data_type)
            consumer_tag = await queues[data_type].consume(handler)
            _register_consumer(data_type, consumer_tag, recovered=False)

        logger.info(
            f"🚀 {SERVICE_NAME} started! Connected to AMQP broker ({len(MUSICBRAINZ_DATA_TYPES)} fanout exchanges). "
            f"Consuming from {len(MUSICBRAINZ_DATA_TYPES)} queues with connection pool (max {config.postgres_pool_max_size} connections). "
            "Ready to process MusicBrainz messages into PostgreSQL. Press CTRL+C to exit"
        )

        progress_task = asyncio.create_task(progress_reporter())

        connection_check_task = asyncio.create_task(periodic_queue_checker())
        logger.info(
            f"🔄 Started periodic queue checker (interval: {QUEUE_CHECK_INTERVAL}s)",
            QUEUE_CHECK_INTERVAL=QUEUE_CHECK_INTERVAL,
        )

        seen_keeper_task = asyncio.create_task(seen_list_keeper(config.seen_list_check_interval))

        try:
            shutdown_event = asyncio.Event()

            while not shutdown_requested:
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=1.0)
                    break
                except TimeoutError:
                    continue

        except KeyboardInterrupt:
            logger.info("🛑 Received interrupt signal, shutting down gracefully")
        finally:
            _announce_shutdown_signal()
            # Stop new deliveries FIRST, before the multi-second flush/teardown
            # below: a still-subscribed consumer keeps being handed messages it
            # can only leave unacked.
            await cancel_all_consumers()

            if _schema_watch is not None:
                _schema_watch.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await _schema_watch

            progress_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await progress_task

            seen_keeper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await seen_keeper_task

            if connection_check_task:
                connection_check_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await connection_check_task
                logger.info("✅ Queue checker task stopped")

            cancel_tasks = list(consumer_cancel_tasks.values())
            for task in cancel_tasks:
                task.cancel()
            if cancel_tasks:
                await asyncio.gather(*cancel_tasks, return_exceptions=True)
            consumer_cancel_tasks.clear()

            if await _dispose_retained_delivery_lifecycle():
                logger.info("✅ Async PostgreSQL pool and write admission closed")

        health_server.stop()

        shutdown_telemetry()


CLI_DESCRIPTION = (
    "Consume MusicBrainz catalog events from RabbitMQ and load them into PostgreSQL. Run with no arguments to start the service; it takes no options."
)
CLI_EPILOG = (
    "Required environment: RABBITMQ_USERNAME, RABBITMQ_PASSWORD, POSTGRES_HOST, POSTGRES_USERNAME, "
    "POSTGRES_PASSWORD, POSTGRES_DATABASE (credentials also read NAME_FILE). Optional: RABBITMQ_HOST "
    "(default rabbitmq), RABBITMQ_PORT, POSTGRES_PORT, HEALTH_PORT (8002), STARTUP_DELAY (5). "
    "See README.md 'Run it locally' and docs/configuration.md."
)


def _package_version() -> str:
    """Return the installed distribution version, or ``unknown`` when run from an unbuilt tree."""
    try:
        return importlib.metadata.version(DISTRIBUTION_NAME)
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


def parse_cli_args(argv: list[str] | None = None) -> None:
    """Handle ``--help`` and ``--version``, and reject anything else, before the service starts.

    argparse prints and exits 0 for the two flags, and exits 2 on an unknown argument, so none of
    them reach logging, telemetry, the startup delay or any connection.
    """
    parser = argparse.ArgumentParser(prog=SERVICE_NAME, description=CLI_DESCRIPTION, epilog=CLI_EPILOG)
    parser.add_argument("--version", action="version", version=f"%(prog)s {_package_version()}")
    parser.parse_args(argv)


def cli() -> None:
    """Run the async service from a console-script entry point.

    A startup give-up exits 1 so Docker's restart: on-failure policy sees a failure; a
    signal-driven shutdown returns normally and exits 0. ``--help`` and ``--version`` exit 0
    before anything starts.
    """
    parse_cli_args()
    try:
        run(main())
    except StartupError:
        shutdown_telemetry()
        sys.exit(1)


if __name__ == "__main__":
    try:
        cli()
    except KeyboardInterrupt:
        logger.warning("⚠️ Application interrupted")
    except Exception as e:
        logger.error("❌ Application error", error=str(e))
    finally:
        logger.info(f"✅ {SERVICE_NAME} service shutdown complete")
