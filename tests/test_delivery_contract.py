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
)

import brainztableinator.brainztableinator as service


ROOT = Path(__file__).parent.parent
RUNTIME_REVISION = "a81314453ac6d72870d415567d0fac330e5a9278"


class _UnreviewedClassError(OperationalError):
    """An OperationalError whose SQLSTATE class is not on the permanent allow-list."""

    sqlstate = "XX001"


VALID_BODY = b'{"id":"550e8400-e29b-41d4-a716-446655440000","name":"Artist"}'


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
    [b'{"name":"missing"}', b'{"id":""}', b'{"id":"not-a-uuid"}'],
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
            f'{{"id":"{_POISON_ID}","relations":"oops"}}'.encode(),
            {"error": "relations: must be an array of objects, not string"},
            id="relations-string",
        ),
        pytest.param(
            f'{{"id":"{_POISON_ID}","relations":[null]}}'.encode(),
            {"error": "relations[0]: must be an object, not null"},
            id="relations-null-entry",
        ),
        pytest.param(
            f'{{"id":"{_POISON_ID}","relations":null}}'.encode(),
            {"error": "relations: must be an array of objects, not null"},
            id="relations-null",
        ),
        pytest.param(
            f'{{"id":"{_POISON_ID}","external_links":{{"url":"https://example.com"}}}}'.encode(),
            {"error": "external_links: must be an array of objects, not object"},
            id="external-links-object",
        ),
        pytest.param(
            f'{{"id":"{_POISON_ID}","external_links":[{{"url":"https://example.com","service":"homepage"}},"x"]}}'.encode(),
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
    body = f'{{"id":"{_POISON_ID}","relations":[],"external_links":[{{"url":"https://example.com","service":"homepage"}}]}}'.encode()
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
    body_two = f'{{"id":"{other_id}","name":"Two"}}'.encode()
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
