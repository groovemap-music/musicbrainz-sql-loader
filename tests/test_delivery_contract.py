"""Service-level contract for shared delivery settlement."""

from __future__ import annotations

import asyncio
from pathlib import Path
from time import perf_counter
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from common import MIN_PACED_WAIT_S, DeliveryResult, FailureKind, OutageBackoff, Settlement
from psycopg.errors import (
    DataError,
    IntegrityError,
    InterfaceError,
    InvalidAuthorizationSpecification,
    OperationalError,
    ProgramLimitExceeded,
    UndefinedColumn,
    UndefinedTable,
)

import brainztableinator.brainztableinator as service


ROOT = Path(__file__).parent.parent
RUNTIME_REVISION = "a7d41d06190426cb0394cc72a5a48cb9ae63c73f"


class _UnreviewedClassError(OperationalError):
    """An OperationalError whose SQLSTATE class is not on the permanent allow-list."""

    sqlstate = "XX001"


VALID_BODY = b'{"sha256":"hash","id":"550e8400-e29b-41d4-a716-446655440000","name":"Artist"}'


class StrictDelivery:
    """Fail a test immediately if production attempts a second terminal call."""

    def __init__(self, body: bytes = VALID_BODY, *, terminal_error: Exception | None = None) -> None:
        self.body = body
        self.headers: dict[str, Any] = {}
        self.calls: list[tuple[str, bool | None]] = []
        self._terminal_error = terminal_error

    async def ack(self) -> None:
        self._record("ack", None)

    async def nack(self, *, requeue: bool) -> None:
        self._record("nack", requeue)

    def _record(self, operation: str, requeue: bool | None) -> None:
        if self.calls:
            raise AssertionError(f"second terminal call after {self.calls!r}")
        self.calls.append((operation, requeue))
        if self._terminal_error is not None:
            raise self._terminal_error


def _pool() -> tuple[MagicMock, AsyncMock]:
    connection = AsyncMock()
    transaction = AsyncMock()
    transaction.__aenter__ = AsyncMock(return_value=None)
    transaction.__aexit__ = AsyncMock(return_value=None)
    connection.transaction = MagicMock(return_value=transaction)
    checkout = AsyncMock()
    checkout.__aenter__ = AsyncMock(return_value=connection)
    checkout.__aexit__ = AsyncMock(return_value=None)
    pool = MagicMock()
    pool.connection = MagicMock(return_value=checkout)
    return pool, connection


@pytest.mark.asyncio
async def test_ack_uses_one_transaction_and_one_terminal_call() -> None:
    delivery = StrictDelivery()
    processor = AsyncMock()
    pool, connection = _pool()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service, "message_counts", {"artists": 0}),
        patch.object(service, "last_message_time", {"artists": 0.0}),
    ):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.ACK, "processed")
    assert delivery.calls == [("ack", None)]
    pool.connection.assert_called_once_with()
    connection.transaction.assert_called_once_with()
    processor.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        b'{"name":"missing"}',
        b'{"id":""}',
        b'{"id":"not-a-uuid"}',
        # The producer's event schema requires `sha256`; a record without it is dead-lettered by name.
        b'{"id":"550e8400-e29b-41d4-a716-446655440000","name":"no hash"}',
        b'{"sha256":"","id":"550e8400-e29b-41d4-a716-446655440000"}',
        b'{"sha256":7,"id":"550e8400-e29b-41d4-a716-446655440000"}',
    ],
)
async def test_invalid_input_is_rejected_once(body: bytes) -> None:
    delivery = StrictDelivery(body)
    with patch.object(service, "shutdown_requested", False):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.REJECT, "failed", "ValidationError")
    assert delivery.calls == [("nack", False)]


_POISON_ID = "550e8400-e29b-41d4-a716-446655440000"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "logged"),
    [
        pytest.param(b"[]", {"body_type": "array"}, id="array"),
        pytest.param(b"null", {"body_type": "null"}, id="null"),
        pytest.param(b'"artist"', {"body_type": "string"}, id="string"),
        pytest.param(b"7", {"body_type": "number"}, id="number"),
        pytest.param(b"true", {"body_type": "boolean"}, id="boolean"),
        pytest.param(
            f'{{"sha256":"hash","id":"{_POISON_ID}","relations":"oops"}}'.encode(),
            {"error": "relations: must be an array of objects, not string"},
            id="relations-string",
        ),
        pytest.param(
            f'{{"sha256":"hash","id":"{_POISON_ID}","relations":[null]}}'.encode(),
            {"error": "relations[0]: must be an object, not null"},
            id="relations-null-entry",
        ),
        pytest.param(
            f'{{"sha256":"hash","id":"{_POISON_ID}","relations":null}}'.encode(),
            {"error": "relations: must be an array of objects, not null"},
            id="relations-null",
        ),
        pytest.param(
            f'{{"sha256":"hash","id":"{_POISON_ID}","external_links":{{"url":"https://example.com"}}}}'.encode(),
            {"error": "external_links: must be an array of objects, not object"},
            id="external-links-object",
        ),
        pytest.param(
            f'{{"sha256":"hash","id":"{_POISON_ID}","external_links":[{{"url":"https://example.com","service":"homepage"}},"x"]}}'.encode(),
            {"error": "external_links[1]: must be an object, not string"},
            id="external-links-string-entry",
        ),
    ],
)
async def test_a_record_that_can_never_be_written_is_dead_lettered_at_once(body: bytes, logged: dict[str, str]) -> None:
    """F4: these looped for 500 requeues, logged as a database outage, holding a delivery slot.

    Each is rejected by name before a connection or write slot is taken, the purge is told before
    the broker, and nothing waits out a backoff meant for an outage.
    """
    delivery = StrictDelivery(body)
    pool, _ = _pool()
    processor = AsyncMock()
    wait = AsyncMock()
    purge = MagicMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service, "stale_row_purge", purge),
        patch.object(service.outage_backoff, "wait", wait),
        patch.object(service, "logger") as logger,
    ):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]

    assert result == DeliveryResult(Settlement.REJECT, "failed", "ValidationError")
    assert delivery.calls == [("nack", False)]
    wait.assert_not_awaited()
    pool.connection.assert_not_called()
    processor.assert_not_awaited()
    purge.record_dead_letter.assert_called_with("artists")
    purge.record_retry.assert_not_called()
    assert any(logged.items() <= call.kwargs.items() for call in logger.error.call_args_list), logger.error.call_args_list


@pytest.mark.asyncio
async def test_well_formed_child_rows_reach_the_write() -> None:
    """The shape check refuses only what cannot be written: empty and absent lists pass."""
    body = (
        f'{{"sha256": "hash", "id": "{_POISON_ID}","relations":[],"external_links":[{{"url":"https://example.com","service":"homepage"}}]}}'.encode()
    )
    delivery = StrictDelivery(body)
    pool, _ = _pool()
    processor = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service, "message_counts", {"artists": 0}),
        patch.object(service, "last_message_time", {"artists": 0.0}),
    ):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.ACK, "processed")
    processor.assert_awaited_once()


@pytest.mark.asyncio
async def test_unknown_entity_is_rejected_once() -> None:
    delivery = StrictDelivery()
    with patch.object(service, "shutdown_requested", False):
        result = await service.on_data_message(delivery, "not-an-entity")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.REJECT, "failed", "UnknownEntity")
    assert delivery.calls == [("nack", False)]


@pytest.mark.asyncio
async def test_database_outage_waits_then_requeues_once() -> None:
    delivery = StrictDelivery()
    pool = MagicMock()
    pool.connection.side_effect = OperationalError("offline")
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.REQUEUE, "transient", "OperationalError")
    wait.assert_awaited_once_with()
    assert delivery.calls == [("nack", True)]


@pytest.mark.asyncio
async def test_unknown_failure_is_dead_lettered_at_once() -> None:
    """Only a database outage is retried: retried, a bad record hid from the purge veto."""
    delivery = StrictDelivery()
    pool = MagicMock()
    pool.connection.side_effect = RuntimeError("unexpected")
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.REJECT, "deterministic", "RuntimeError")
    wait.assert_not_awaited()
    assert delivery.calls == [("nack", False)]


@pytest.mark.asyncio
async def test_defer_and_cancellation_have_no_terminal_call() -> None:
    deferred = StrictDelivery()
    with patch.object(service, "shutdown_requested", True):
        result = await service.on_data_message(deferred, "artists")  # type: ignore[arg-type]
    assert result == DeliveryResult(Settlement.DEFER, "deferred")
    assert deferred.calls == []

    cancelled = StrictDelivery()
    processor = AsyncMock(side_effect=asyncio.CancelledError)
    pool, _ = _pool()
    classifier = MagicMock(wraps=service._MusicBrainzFailureClassifier("artists"))
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service, "_MusicBrainzFailureClassifier", return_value=classifier),
        pytest.raises(asyncio.CancelledError),
    ):
        await service.on_data_message(cancelled, "artists")  # type: ignore[arg-type]
    assert cancelled.calls == []
    classifier.assert_not_called()
    classifier.wait_before_requeue.assert_not_called()


@pytest.mark.asyncio
async def test_settlement_failure_is_visible_without_false_success_or_retry() -> None:
    failure = RuntimeError("broker settlement failed")
    delivery = StrictDelivery(terminal_error=failure)
    processor = AsyncMock()
    pool, _ = _pool()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service, "_record_pipeline_message") as pipeline_metric,
        patch.object(service, "_record_consumed_message") as consumed_metric,
        pytest.raises(RuntimeError, match="broker settlement failed"),
    ):
        await service.on_data_message(delivery, "artists")  # type: ignore[arg-type]
    assert delivery.calls == [("ack", None)]
    pipeline_metric.assert_not_called()
    consumed_metric.assert_not_called()


@pytest.mark.parametrize(
    ("error", "kind"),
    [
        (InterfaceError("interface"), FailureKind.TRANSIENT),
        (OperationalError("operation"), FailureKind.TRANSIENT),
        (InvalidAuthorizationSpecification("credentials"), FailureKind.TRANSIENT),
        (_UnreviewedClassError("unreviewed class"), FailureKind.TRANSIENT),
        (service.DatabaseUnavailableError("pool"), FailureKind.TRANSIENT),
        # 54000 program_limit_exceeded is a verdict on the record (index row size), not a connection problem.
        (ProgramLimitExceeded("index row size exceeds btree maximum"), FailureKind.DETERMINISTIC),
        (DataError("data"), FailureKind.DETERMINISTIC),
        (IntegrityError("integrity"), FailureKind.DETERMINISTIC),
        # Only a database that is down is worth a retry. Anything else fails the same way on every
        # delivery, and retried it sat in its live queue where the purge veto could not see it.
        (RuntimeError("unknown"), FailureKind.DETERMINISTIC),
        (ValueError("identifiers_version: must be '1'"), FailureKind.DETERMINISTIC),
        (KeyError("name"), FailureKind.DETERMINISTIC),
        (service.ReconciliationFailed("artists"), FailureKind.TRANSIENT),
    ],
)
def test_local_failure_classifier_preserves_policy(error: Exception, kind: FailureKind) -> None:
    classifier = service._MusicBrainzFailureClassifier("artists")
    assert classifier(error) is kind


@pytest.mark.parametrize("error", [OperationalError("operation"), service.DatabaseUnavailableError("pool"), service.ReconciliationFailed("artists")])
def test_a_spent_budget_turns_a_transient_failure_into_a_rejection(error: Exception) -> None:
    assert service._MusicBrainzFailureClassifier("artists", service.MAX_REQUEUES)(error) is FailureKind.DETERMINISTIC
    assert service._MusicBrainzFailureClassifier("artists", service.MAX_REQUEUES - 1)(error) is FailureKind.TRANSIENT


def test_a_confirmed_missing_schema_is_held_never_dead_lettered_even_past_the_budget() -> None:
    error = service.SchemaMissing(["musicbrainz.artists"])
    assert service._MusicBrainzFailureClassifier("artists")(error) is FailureKind.TRANSIENT
    assert service._MusicBrainzFailureClassifier("artists", service.MAX_REQUEUES + 100)(error) is FailureKind.TRANSIENT


def test_a_missing_relation_error_alone_is_one_records_verdict() -> None:
    """Without the probe's confirmation (`SchemaMissing`), the raw database error isolates its record."""
    assert service._MusicBrainzFailureClassifier("artists")(UndefinedTable("relation")) is FailureKind.DETERMINISTIC
    assert service._MusicBrainzFailureClassifier("artists")(UndefinedColumn("column")) is FailureKind.DETERMINISTIC


@pytest.mark.asyncio
async def test_a_held_delivery_waits_for_the_consumers_to_be_cancelled_then_requeues_unpaced() -> None:
    classifier = service._MusicBrainzFailureClassifier("artists")
    service._schema_paused.clear()
    with (
        patch.object(service, "schema_missing", ["musicbrainz.artists"]),
        patch.object(service, "consumer_tags", {}),
        patch.object(service.outage_backoff, "wait", AsyncMock()) as backoff,
    ):
        waiter = asyncio.create_task(classifier.wait_before_requeue())
        await asyncio.sleep(0.05)
        assert not waiter.done()
        service._schema_paused.set()
        await asyncio.wait_for(waiter, 3)
    backoff.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_schema_watch_cancels_consumers_then_resubscribes_when_the_schema_returns() -> None:
    queue = MagicMock()
    queue.cancel = AsyncMock()
    queue.consume = AsyncMock(return_value="tag-2")
    answers = [["musicbrainz.artists"], []]
    with (
        patch.object(service, "schema_missing", ["musicbrainz.artists"]),
        patch.object(service, "consumer_tags", {"artists": "tag-1"}),
        patch.object(service, "queues", {"artists": queue}),
        patch.object(service, "SCHEMA_REPROBE_START", 0.01),
        patch.object(service, "schema_problems", AsyncMock(side_effect=answers)),
        patch.object(service, "_register_consumer") as register,
        patch.object(service, "_record_consumer_delta"),
    ):
        service._schema_paused.clear()
        await asyncio.wait_for(service._watch_schema(), 10)
        queue.cancel.assert_awaited_once()
        assert queue.cancel.await_args.args[0] == "tag-1"
        queue.consume.assert_awaited_once()
        register.assert_called_once_with("artists", "tag-2", recovered=True)
        assert service.schema_missing is None
        assert service._schema_paused.is_set()


@pytest.mark.asyncio
async def test_shutdown_during_a_hold_ends_the_watch_without_resubscribing() -> None:
    queue = MagicMock()
    queue.cancel = AsyncMock()
    queue.consume = AsyncMock()
    with (
        patch.object(service, "schema_missing", ["musicbrainz.artists"]),
        patch.object(service, "consumer_tags", {"artists": "tag-1"}),
        patch.object(service, "queues", {"artists": queue}),
        patch.object(service, "schema_problems", AsyncMock(return_value=["musicbrainz.artists"])),
        patch.object(service, "_record_consumer_delta"),
    ):
        service._schema_paused.clear()
        task = asyncio.create_task(service._watch_schema())
        await asyncio.sleep(0.1)
        with patch.object(service, "shutdown_requested", True):
            await asyncio.wait_for(task, 5)
        queue.consume.assert_not_awaited()
        assert service._schema_paused.is_set()


@pytest.mark.asyncio
async def test_the_health_body_names_what_the_schema_lacks() -> None:
    with patch.object(service, "schema_missing", ["musicbrainz.artists"]), patch.object(service, "connection_pool", MagicMock()):
        health = service.get_health_data()
    assert health["status"] == "unhealthy"
    assert health["schema_missing"] == ["musicbrainz.artists"]
    assert "musicbrainz.artists" in health["current_task"]


@pytest.mark.parametrize(
    ("headers", "expected"),
    [(None, 0), ({}, 0), ({"x-acquired-count": 7}, 7), ({"x-acquired-count": 29, "x-delivery-count": 20}, 29), ({"x-acquired-count": "9"}, 0)],
)
def test_handouts_read_the_broker_count(headers: object, expected: int) -> None:
    assert service._broker_handouts(SimpleNamespace(headers=headers)) == expected  # type: ignore[arg-type]


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [RuntimeError("unknown"), OperationalError("outage")])
async def test_every_failure_kind_waits_before_its_requeue(error: Exception) -> None:
    classifier = service._MusicBrainzFailureClassifier("artists")
    classifier(error)
    with patch.object(service.outage_backoff, "wait", AsyncMock()) as wait:
        await classifier.wait_before_requeue()
    wait.assert_awaited_once()


@pytest.mark.asyncio
async def test_program_limit_is_quarantined_and_consumer_keeps_going() -> None:
    poison = StrictDelivery()
    processor = AsyncMock(side_effect=ProgramLimitExceeded("index row size exceeds btree maximum"))
    pool, _ = _pool()
    wait = AsyncMock()
    with (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "connection_pool", pool),
        patch.dict(service.PROCESSORS, {"artists": processor}),
        patch.object(service.outage_backoff, "wait", wait),
    ):
        result = await service.on_data_message(poison, "artists")  # type: ignore[arg-type]
        assert result.settlement is Settlement.REJECT
        assert poison.calls == [("nack", False)]
        wait.assert_not_awaited()

        healthy = StrictDelivery()
        processor.side_effect = None
        processor.return_value = None
        next_result = await service.on_data_message(healthy, "artists")  # type: ignore[arg-type]
    assert next_result == DeliveryResult(Settlement.ACK, "processed")
    assert healthy.calls == [("ack", None)]


def test_runtime_pin_and_private_batch_boundary_are_static() -> None:
    pyproject = (ROOT / "pyproject.toml").read_text()
    lockfile = (ROOT / "uv.lock").read_text()
    source = (ROOT / "brainztableinator" / "brainztableinator.py").read_text()
    processor = (ROOT / "brainztableinator" / "_record_processing.py").read_text()

    assert pyproject.count(RUNTIME_REVISION) == 2  # active source and schema-dev override
    assert lockfile.count(RUNTIME_REVISION) == 4  # override, requirement, resolved URL and fragment
    assert "common.batch" not in source
    assert "WriteAdmission" in source
    assert "DeliveryAdmission" not in source
    assert "AsyncBatchEngine" not in source
    assert "class BatchObserver" in processor
    assert "class _RuntimeBatchObserver" in source


def test_the_pace_stays_above_what_earns_the_default_budget() -> None:
    """The runtime's default budget needs a wait of MIN_PACED_WAIT_S on every call."""
    backoff = service.outage_backoff
    assert backoff.initial_delay >= MIN_PACED_WAIT_S
    assert backoff.multiplier >= 1
    assert backoff.max_delay >= backoff.initial_delay


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [RuntimeError("unknown"), OperationalError("outage"), service.ReconciliationFailed("artists"), None])
async def test_the_wait_really_waits_on_every_call_whatever_failed(error: Exception | None) -> None:
    """Timed, not mocked: run_delivery measures this call, so a call that returns at once earns no budget."""
    classifier = service._MusicBrainzFailureClassifier("artists")
    if error is not None:
        classifier(error)
    backoff = OutageBackoff("test", initial_delay=MIN_PACED_WAIT_S, max_delay=MIN_PACED_WAIT_S)
    with patch.object(service, "outage_backoff", backoff):
        started = perf_counter()
        await classifier.wait_before_requeue()
    assert perf_counter() - started >= MIN_PACED_WAIT_S


class _KeyedDelivery(StrictDelivery):
    def __init__(self, body: bytes = VALID_BODY, message_id: str | None = None) -> None:
        super().__init__(body)
        self.message_id = message_id


def _health_state() -> Any:
    """Isolate the retry tally and give health a pool so status is not 'starting'."""
    return (
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "retrying_keys", {t: set() for t in service.MUSICBRAINZ_DATA_TYPES}),
        patch.object(service, "last_retry_error_type", None),
        patch.object(service, "consumer_tags", dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, "tag")),
        patch.object(service, "message_counts", dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0)),
        patch.object(service, "last_message_time", dict.fromkeys(service.MUSICBRAINZ_DATA_TYPES, 0.0)),
        patch.object(service.outage_backoff, "wait", AsyncMock()),
    )


@pytest.mark.asyncio
async def test_health_reports_retrying_messages_and_clears_on_success_and_dead_letter() -> None:
    pool, _ = _pool()
    failing = MagicMock()
    failing.connection.side_effect = OperationalError("password=hunter2 host=db.internal offline")
    other_id = "650e8400-e29b-41d4-a716-446655440001"
    body_two = f'{{"sha256":"hash","id":"{other_id}","name":"Two"}}'.encode()
    p = _health_state()
    with p[0], p[1], p[2], p[3], p[4], p[5], p[6], patch.object(service, "connection_pool", failing):
        idle = service.get_health_data()
        assert idle["current_task"] == "Idle - waiting for messages"
        assert idle["retrying_messages"]["artists"] == 0
        assert idle["last_error_type"] is None

        first, second = _KeyedDelivery(), _KeyedDelivery(body_two)
        await service.on_data_message(first, "artists")  # type: ignore[arg-type]
        await service.on_data_message(second, "artists")  # type: ignore[arg-type]
        # The same record failing again is still one message in retry.
        await service.on_data_message(_KeyedDelivery(), "artists")  # type: ignore[arg-type]

        health = service.get_health_data()
        assert health["status"] == "healthy"
        assert health["current_task"] == "Retrying 2 messages"
        assert health["retrying_messages"] == {"artists": 2, "labels": 0, "release-groups": 0, "releases": 0}
        assert health["last_error_type"] == "OperationalError"
        assert "hunter2" not in repr(health)
        assert "db.internal" not in repr(health)

        # One succeeds.
        with patch.object(service, "connection_pool", pool), patch.dict(service.PROCESSORS, {"artists": AsyncMock()}):
            await service.on_data_message(_KeyedDelivery(), "artists")  # type: ignore[arg-type]
        service.last_message_time["artists"] = 0.0  # a success within 10 s reads as "Processing"
        health = service.get_health_data()
        assert health["retrying_messages"]["artists"] == 1
        assert health["current_task"] == "Retrying 1 message"

        # The other is dead-lettered once it fails permanently.
        broken = MagicMock()
        broken.connection.side_effect = RuntimeError("boom")
        with patch.object(service, "connection_pool", broken):
            result = await service.on_data_message(_KeyedDelivery(body_two), "artists")  # type: ignore[arg-type]
        assert result.settlement is Settlement.REJECT
        health = service.get_health_data()
        assert health["retrying_messages"]["artists"] == 0
        assert health["last_error_type"] is None
        assert health["current_task"] == "Idle - waiting for messages"


@pytest.mark.asyncio
async def test_a_record_is_retried_before_it_is_judged_when_the_schema_came_back() -> None:
    """The probe runs after the error: the schema may have returned in between."""
    attempts = AsyncMock(side_effect=[UndefinedTable("relation"), DeliveryResult(Settlement.ACK, "processed")])
    with patch.object(service, "_handle_data_message", attempts), patch.object(service, "schema_problems", AsyncMock(return_value=[])):
        result = await service._handle_data_message_checked(MagicMock(), "artists", MagicMock())
    assert result.outcome == "processed"
    assert attempts.await_count == 2


@pytest.mark.asyncio
async def test_a_record_that_fails_twice_against_a_whole_schema_is_its_own_fault() -> None:
    attempts = AsyncMock(side_effect=[UndefinedColumn("column"), UndefinedColumn("column")])
    with (
        patch.object(service, "_handle_data_message", attempts),
        patch.object(service, "schema_problems", AsyncMock(return_value=[])),
        pytest.raises(UndefinedColumn),
    ):
        await service._handle_data_message_checked(MagicMock(), "artists", MagicMock())
    assert attempts.await_count == 2
    assert service.schema_missing is None


@pytest.mark.asyncio
async def test_a_record_failing_against_a_missing_schema_raises_schema_missing() -> None:
    attempts = AsyncMock(side_effect=UndefinedTable("relation"))
    watch = MagicMock()
    with (
        patch.object(service, "_handle_data_message", attempts),
        patch.object(service, "schema_problems", AsyncMock(return_value=["musicbrainz.artists"])),
        patch.object(service, "schema_missing", None),
        patch.object(service, "_schema_watch", None),
        patch.object(service, "_watch_schema", watch),
        patch("asyncio.create_task", MagicMock()),
        pytest.raises(service.SchemaMissing),
    ):
        await service._handle_data_message_checked(MagicMock(), "artists", MagicMock())
    assert attempts.await_count == 1


@pytest.mark.asyncio
async def test_a_failed_cancel_closes_the_connection_and_marks_the_hold_for_recovery() -> None:
    queue = MagicMock()
    queue.cancel = AsyncMock(side_effect=RuntimeError("channel closed"))
    close = AsyncMock(return_value=True)
    with (
        patch.object(service, "consumer_tags", {"artists": "tag"}),
        patch.object(service, "queues", {"artists": queue}),
        patch.object(service, "close_rabbitmq_connection", close),
        patch.object(service, "_schema_recover", False),
    ):
        await service._pause_consumers()
        assert service._schema_recover is True
    close.assert_awaited_once()


@pytest.mark.asyncio
async def test_the_watch_reconnects_through_recovery_when_resubscribing_fails_or_the_connection_was_closed() -> None:
    queue = MagicMock()
    queue.cancel = AsyncMock()
    queue.consume = AsyncMock(side_effect=RuntimeError("channel closed"))
    recover = AsyncMock()
    with (
        patch.object(service, "schema_missing", ["musicbrainz.artists"]),
        patch.object(service, "consumer_tags", {"artists": "tag-1"}),
        patch.object(service, "queues", {"artists": queue}),
        patch.object(service, "SCHEMA_REPROBE_START", 0.01),
        patch.object(service, "schema_problems", AsyncMock(return_value=[])),
        patch.object(service, "_recover_consumers", recover),
        patch.object(service, "_record_consumer_delta"),
        patch.object(service, "_schema_paused_types", []),
    ):
        service._schema_paused.clear()
        await asyncio.wait_for(service._watch_schema(), 10)
    recover.assert_awaited_once_with(from_schema_watch=True)


@pytest.mark.asyncio
async def test_nothing_subscribes_through_recovery_during_a_hold() -> None:
    manager = MagicMock()
    manager.connect = AsyncMock()
    with patch.object(service, "schema_missing", ["musicbrainz.artists"]), patch.object(service, "rabbitmq_manager", manager, create=True):
        await service._recover_consumers()
    manager.connect.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_long_outage_leaves_every_delivery_settled_past_the_1025th_failure() -> None:
    """python-libraries F1: the shared backoff raised OverflowError at the 1025th transient failure in a row.

    `run_delivery` then sent neither ack nor nack, so the message stayed unsettled. This drives the
    service's real delivery path and its real, shared `outage_backoff` (only the sleep is stubbed)
    through 1,100 failures in a row and requires every message to be settled with a requeue.
    """
    failing = MagicMock()
    failing.connection.side_effect = OperationalError("database offline")
    backoff = OutageBackoff(service.SERVICE_NAME)
    sleep = AsyncMock()
    deliveries = [StrictDelivery() for _ in range(1_100)]
    p = _health_state()
    with (
        p[0],
        p[1],
        p[2],
        p[3],
        p[4],
        p[5],
        patch.object(service, "connection_pool", failing),
        patch.object(service, "outage_backoff", backoff),
        patch("common.outage_backoff.asyncio.sleep", sleep),
    ):
        results = [await service.on_data_message(delivery, "artists") for delivery in deliveries]  # type: ignore[arg-type]

    assert backoff.consecutive_failures == 1_100
    assert sleep.await_count == 1_100
    assert max(call.args[0] for call in sleep.await_args_list) == backoff.max_delay
    assert [result.settlement for result in results] == [Settlement.REQUEUE] * 1_100
    assert [delivery.calls for delivery in deliveries] == [[("nack", True)]] * 1_100
