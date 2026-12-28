"""Requeue pacing and the requeue budget on real RabbitMQ and real PostgreSQL.

The queue is declared like production: quorum, ``x-delivery-limit`` 20, with a dead-letter exchange.
PostgreSQL is reached through a TCP proxy this test can cut, so the pool sees a real outage.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, patch

import aio_pika
import psycopg
import pytest
import pytest_asyncio
from common import AsyncPostgreSQLPool, WriteAdmission
from common.identifiers import IdentifierValidationError
from groovemap_schema.postgres import create_postgres_schema
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg.errors import UndefinedColumn

import brainztableinator.brainztableinator as service
from brainztableinator._reconciliation import StaleChildRowPurge


if TYPE_CHECKING:
    from collections.abc import AsyncIterator


pytestmark = [pytest.mark.asyncio, pytest.mark.integration, pytest.mark.timeout(120)]

# Preserved before the default suite fixture stubs them: these are what is under test.
_DEAD_LETTERS_WAITING = service.dead_letters_waiting
_RECORDED_VETOES = service.recorded_vetoes
_RECORD_EXTRACTION = service.record_extraction
_CONSECUTIVE_VETOES = service.consecutive_vetoes
_SCHEMA_APPLIED: list[bool] = []


class TcpProxy:
    """A TCP proxy that can drop every connection and refuse new ones."""

    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self.listen_port = 0
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()

    async def open(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", self.listen_port)
        self.listen_port = self._server.sockets[0].getsockname()[1]

    async def cut(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None
        for writer in list(self._writers):
            writer.transport.abort()
        self._writers.clear()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream_reader, upstream_writer = await asyncio.open_connection(self.host, self.port)
        self._writers.update((writer, upstream_writer))
        await asyncio.gather(self._pipe(reader, upstream_writer), self._pipe(upstream_reader, writer))

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError, RuntimeError):
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        writer.close()
        self._writers.discard(writer)


@dataclass
class Stack:
    proxy: TcpProxy
    dsn: str
    schema: str
    channel: aio_pika.abc.AbstractChannel
    queue: aio_pika.abc.AbstractQueue
    dlq: aio_pika.abc.AbstractQueue
    tag: str = ""
    boundary: datetime = field(default_factory=lambda: datetime.now(UTC))
    deliveries: list[float] = field(default_factory=list)

    async def publish(self, body: dict[str, Any]) -> None:
        """Publish a record as the producer does: with the `sha256` its event schema requires."""
        await self.publish_raw(json.dumps({"sha256": "fixture-hash", **body}).encode())

    async def publish_raw(self, body: bytes) -> None:
        message = aio_pika.Message(body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
        await self.channel.default_exchange.publish(message, routing_key=self.queue.name)

    async def signal(self, version: str = "20261105") -> None:
        await self.publish(
            {
                "type": "extraction_complete",
                "version": version,
                "timestamp": self.boundary.isoformat(),
                "started_at": self.boundary.isoformat(),
                "record_counts": {"artists": 1},
            }
        )

    async def vetoed(self, version: str = "20261105") -> list[str]:
        async with await psycopg.AsyncConnection.connect(self.dsn) as connection:
            cursor = await connection.execute(
                "SELECT purge_vetoed FROM loader_extraction_latch WHERE loader = 'musicbrainz' AND version = %s", (version,)
            )
            row = await cursor.fetchone()
        return list(row[0]) if row else []

    async def rows(self) -> int:
        async with await psycopg.AsyncConnection.connect(self.dsn) as connection:
            cursor = await connection.execute(sql.SQL("SELECT count(*) FROM {}.purge_rows").format(sql.Identifier(self.schema)))
            row = await cursor.fetchone()
        assert row is not None
        return int(row[0])

    async def dead_letter_reason(self) -> str | None:
        deadline = asyncio.get_running_loop().time() + 3.0
        while (message := await self.dlq.get(fail=False, timeout=5)) is None:
            if asyncio.get_running_loop().time() >= deadline:
                return None
            await asyncio.sleep(0.05)
        await message.ack()
        reason = (message.headers or {}).get("x-first-death-reason")
        return reason if isinstance(reason, str) else None


async def until(predicate: Any, timeout: float) -> None:
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(0.05)


@pytest_asyncio.fixture
async def stack() -> AsyncIterator[Stack]:
    """The real handler consuming a production-shaped queue, with PostgreSQL behind the proxy."""
    dsn = os.environ.get("TEST_DATABASE_URL")
    amqp_url = os.environ.get("TEST_RABBITMQ_URL")
    if not dsn or not amqp_url:
        pytest.skip("owned integration script must set TEST_DATABASE_URL and TEST_RABBITMQ_URL")

    schema = f"pacing_{uuid.uuid4().hex}"
    boundary = datetime.now(UTC)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        identifier = sql.Identifier(schema)
        await admin.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        await admin.execute(sql.SQL("CREATE TABLE {}.purge_rows (id integer PRIMARY KEY, updated_at timestamptz NOT NULL)").format(identifier))
        await admin.execute(
            sql.SQL("INSERT INTO {}.purge_rows (id, updated_at) VALUES (%s, %s), (%s, %s), (%s, %s)").format(identifier),
            (1, boundary - timedelta(days=1), 2, boundary, 3, boundary),
        )

    params = conninfo_to_dict(dsn)
    proxy = TcpProxy(str(params["host"]), int(params["port"]))
    await proxy.open()
    pool = AsyncPostgreSQLPool(
        connection_params={
            "host": "127.0.0.1",
            "port": proxy.listen_port,
            "dbname": params["dbname"],
            "user": params["user"],
            "password": params["password"],
        },
        min_connections=1,
        max_connections=4,
        max_retries=1,
    )
    await pool.initialize()
    if not _SCHEMA_APPLIED:
        assert await create_postgres_schema(pool) == 0
        _SCHEMA_APPLIED.append(True)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        await admin.execute("DELETE FROM loader_extraction_latch WHERE loader = 'musicbrainz'")
    admission = WriteAdmission(2)
    purge = StaleChildRowPurge(pool, service.logger, tables=((schema, "purge_rows"),), expected_data_types=("artists",), admission=admission)

    connection = await aio_pika.connect_robust(amqp_url)
    channel = await connection.channel(publisher_confirms=True)
    await channel.set_qos(prefetch_count=4, global_=False)
    name = f"gm-vd2q-{uuid.uuid4().hex[:8]}"
    exchange = await channel.declare_exchange(f"{name}.dlx", aio_pika.ExchangeType.FANOUT, durable=True)
    dlq = await channel.declare_queue(f"{name}.dlq", durable=True, arguments={"x-queue-type": "classic"})
    await dlq.bind(exchange)
    queue = await channel.declare_queue(
        name, durable=True, arguments={"x-queue-type": "quorum", "x-delivery-limit": 20, "x-dead-letter-exchange": f"{name}.dlx"}
    )
    built = Stack(proxy, dsn, schema, channel, queue, dlq, boundary=boundary)
    handler = service.make_data_handler("artists")
    loop = asyncio.get_running_loop()

    async def handle(message: aio_pika.abc.AbstractIncomingMessage) -> None:
        built.deliveries.append(loop.time())
        await handler(message)

    service.outage_backoff.reset()
    with (
        patch.object(service, "connection_pool", pool),
        patch.object(service, "active_connection", connection),
        patch.object(service, "dead_letters_waiting", _DEAD_LETTERS_WAITING),
        patch.object(service, "recorded_vetoes", _RECORDED_VETOES),
        patch.object(service, "record_extraction", _RECORD_EXTRACTION),
        patch.object(service, "consecutive_vetoes", _CONSECUTIVE_VETOES),
        patch.object(service, "catalog_dead_letter_queue_name", lambda _consumer, _data_type: dlq.name),
        patch.object(service, "write_admission", admission),
        patch.object(service, "stale_row_purge", purge),
        patch.object(service, "shutdown_requested", False),
        patch.object(service, "CONSUMER_CANCEL_DELAY", 0),
        patch.object(service, "completed_files", set()),
        patch.object(service, "consumer_cancel_tasks", {}),
    ):
        built.tag = await queue.consume(handle)
        try:
            yield built
        finally:
            for task in list(service.consumer_cancel_tasks.values()):
                task.cancel()
            with contextlib.suppress(Exception):
                await queue.cancel(built.tag)
            await proxy.cut()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(pool.close(), 5)
            await queue.delete(if_unused=False, if_empty=False)
            await dlq.delete(if_unused=False, if_empty=False)
            await exchange.delete()
            await connection.close()
            async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
                await admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


async def test_a_short_outage_loses_no_signal_and_the_deletes_reconcile(stack: Stack) -> None:
    """A failed reconciliation requeues at the backoff's pace, then the stale row goes."""
    await stack.proxy.cut()
    await stack.signal()
    await asyncio.sleep(10)
    during_outage = len(stack.deliveries)
    await stack.proxy.open()

    async def reconciled() -> bool:
        return await stack.rows() == 2

    await until(reconciled, 70)
    assert during_outage <= 4, f"signal redelivered {during_outage} times in a 10 s outage"
    assert await stack.dead_letter_reason() is None


async def test_an_unknown_exception_is_dead_lettered_at_once(stack: Stack) -> None:
    """Not a database failure, so it fails the same way every time: retried, it hid from the veto."""

    async def boom(_connection: Any, _data: dict[str, Any]) -> None:
        raise RuntimeError("not a database failure")

    with patch.dict(service.PROCESSORS, {"artists": boom}):
        await stack.publish({"id": str(uuid.uuid4()), "name": "poison"})
        assert await stack.dead_letter_reason() == "rejected"
    assert len(stack.deliveries) == 1


async def test_records_that_can_never_be_written_are_dead_lettered_at_once(stack: Stack) -> None:
    """F4: the judge's nine poison shapes through the real artist processor and PostgreSQL.

    Four of them (`[]`, `null`, a string `relations`, a `null` relation) used to loop for 500
    requeues, each holding a delivery slot and logged as a database outage. Every one is now
    dead-lettered on its first delivery, nothing waits out an outage backoff, and a good record
    published behind them is written.
    """

    def artist(**fields: Any) -> bytes:
        return json.dumps({"sha256": "fixture-hash", "id": str(uuid.uuid4()), "name": "poison", **fields}).encode()

    poison = [
        b"not json",
        json.dumps({"name": "no id"}).encode(),
        json.dumps({"sha256": "fixture-hash", "id": "not-a-uuid", "name": "bad id"}).encode(),
        json.dumps({"id": str(uuid.uuid4()), "name": "no hash"}).encode(),
        artist(name="nul\u0000byte"),
        artist(discogs_artist_id="abc"),
        b"[]",
        b"null",
        artist(relations="oops"),
        artist(relations=[None]),
    ]
    good = str(uuid.uuid4())
    wait = AsyncMock()
    with patch.object(service.outage_backoff, "wait", wait):
        for body in poison:
            await stack.publish_raw(body)

        async def all_dead() -> bool:
            return await _DEAD_LETTERS_WAITING("artists") == len(poison)

        await until(all_dead, 20)
        await stack.publish({"id": good, "name": "Good"})

        async def written() -> bool:
            async with await psycopg.AsyncConnection.connect(stack.dsn) as connection:
                cursor = await connection.execute("SELECT name FROM musicbrainz.artists WHERE mbid = %s", (good,))
                return await cursor.fetchone() == ("Good",)

        await until(written, 10)
    wait.assert_not_awaited()
    assert len(stack.deliveries) == len(poison) + 1, "a poison record was delivered more than once"
    await stack.queue.declare()
    assert stack.queue.declaration_result.message_count == 0
    purge = service.stale_row_purge
    assert purge is not None
    assert purge.retrying == frozenset()


async def test_a_record_the_validator_rejects_vetoes_the_run(stack: Stack) -> None:
    """F2, first half: the shared validator's verdict dead-letters the record, so the purge holds."""

    async def reject(_connection: Any, _data: dict[str, Any]) -> None:
        raise IdentifierValidationError("identifiers_version", "must be '1'")

    with patch.dict(service.PROCESSORS, {"artists": reject}):
        await stack.publish({"id": str(uuid.uuid4()), "name": "R1"})

        async def dead() -> bool:
            return await _DEAD_LETTERS_WAITING("artists") == 1

        await until(dead, 10)
        await stack.signal()
        await _settled(stack)
    assert len(stack.deliveries) == 2
    assert await stack.rows() == 3
    assert await stack.vetoed() == ["artists"]


async def test_a_record_still_retrying_when_the_signal_lands_vetoes_the_run(stack: Stack) -> None:
    """F2, second half: a requeued record waits out its backoff unacked while the signal latches."""
    attempts: list[str] = []

    async def fail_once(_connection: Any, data: dict[str, Any]) -> None:
        attempts.append(data["id"])
        if len(attempts) == 1:
            raise psycopg.OperationalError("server closed the connection unexpectedly")

    with patch.dict(service.PROCESSORS, {"artists": fail_once}):
        await stack.publish({"id": str(uuid.uuid4()), "name": "R1"})
        await stack.signal()
        await _settled(stack)
        assert len(attempts) == 1, "the signal must settle while R1 is still in its backoff"
        assert await stack.rows() == 3
        assert await stack.vetoed() == ["artists"]

        async def recovered() -> bool:
            return len(attempts) == 2

        await until(recovered, 30)
    purge = service.stale_row_purge
    assert purge is not None
    assert purge.retrying == frozenset()
    assert await stack.dead_letter_reason() is None


async def test_a_persistent_failure_dead_letters_at_the_budget(stack: Stack) -> None:
    """The real broker's x-acquired-count ends it: exactly budget + 1 deliveries, then the DLQ."""
    await stack.proxy.cut()
    with patch.object(service, "MAX_REQUEUES", 2):
        await stack.signal()

        async def dead() -> bool:
            return await _DEAD_LETTERS_WAITING("artists") == 1

        await until(dead, 60)
    assert len(stack.deliveries) == 3
    assert await stack.dead_letter_reason() == "rejected"
    assert await stack.rows() == 3


async def _dead_letter_the_signal(stack: Stack) -> None:
    """Run the signal through a persistent failure, so the DLQ holds it."""
    await stack.proxy.cut()
    with patch.object(service, "MAX_REQUEUES", 1):
        await stack.signal()

        async def dead() -> bool:
            return await _DEAD_LETTERS_WAITING("artists") == 1

        await until(dead, 60)
    await stack.proxy.open()


async def test_replaying_a_dead_lettered_signal_recovers_the_run(stack: Stack) -> None:
    await _dead_letter_the_signal(stack)
    message = await stack.dlq.get(fail=True, timeout=5)
    assert message is not None
    await message.ack()
    await stack.channel.default_exchange.publish(
        aio_pika.Message(message.body, delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key=stack.queue.name
    )

    async def reconciled() -> bool:
        return await stack.rows() == 2

    await until(reconciled, 70)


async def _next_extraction(stack: Stack, version: str) -> None:
    """A later dump: every live row refreshed, the stale one still not."""
    stack.boundary += timedelta(hours=1)
    async with await psycopg.AsyncConnection.connect(stack.dsn) as connection:
        statement = sql.SQL("UPDATE {}.purge_rows SET updated_at = %s WHERE id > 1").format(sql.Identifier(stack.schema))
        await connection.execute(statement, (stack.boundary,))
    await stack.signal(version)


async def _settled(stack: Stack) -> None:
    async def done() -> bool:
        purge = service.stale_row_purge
        assert purge is not None
        return purge.settled_boundary == stack.boundary

    await until(done, 30)


async def test_a_dead_lettered_signal_vetoes_until_it_is_cleared(stack: Stack) -> None:
    """Deliberate, and the same as discogs-sql-loader: a dead letter of any kind holds the purge."""
    await _dead_letter_the_signal(stack)

    await _next_extraction(stack, "20261205")
    await _settled(stack)
    assert await stack.rows() == 3
    assert await stack.vetoed("20261205") == ["artists"]

    await stack.dlq.purge()
    await _next_extraction(stack, "20270105")
    await _settled(stack)
    assert await stack.rows() == 2
    assert await stack.vetoed("20270105") == []


async def _one_rejected_record(stack: Stack) -> None:
    """A real rejection through the real handler, left in the DLQ."""
    await stack.publish({"id": "not-a-uuid", "name": "poison"})

    async def dead() -> bool:
        return await _DEAD_LETTERS_WAITING("artists") == 1

    await until(dead, 30)


async def test_a_restart_between_the_dead_letter_and_the_signal_still_vetoes(stack: Stack) -> None:
    await _one_rejected_record(stack)
    original = service.stale_row_purge
    assert original is not None
    assert original.dead_lettered == {"artists"}
    restarted = StaleChildRowPurge(
        service.connection_pool, service.logger, tables=original._tables, expected_data_types=("artists",), admission=service.write_admission
    )
    with patch.object(service, "stale_row_purge", restarted):
        await stack.signal()
        await _settled(stack)
    assert await stack.rows() == 3
    assert await stack.vetoed() == ["artists"]


def _gauge_is(gauge: Any, value: int) -> Any:
    async def check() -> bool:
        return bool(gauge.call_args) and gauge.call_args.args == (value,)

    return check


async def test_two_vetoed_extractions_alert_and_a_clean_one_ends_the_run(stack: Stack) -> None:
    await _one_rejected_record(stack)
    with patch.object(service, "_record_purge_consecutive_vetoes") as gauge, patch.object(service, "logger", wraps=service.logger) as logger:
        await stack.signal("20261105")
        await until(_gauge_is(gauge, 1), 10)
        assert not [call for call in logger.error.call_args_list if "consecutive" in call.args[0]]

        await _next_extraction(stack, "20261205")
        await until(_gauge_is(gauge, 2), 10)
        assert len([call for call in logger.error.call_args_list if "consecutive" in call.args[0]]) == 1
        assert await stack.rows() == 3

        await stack.dlq.purge()
        await _next_extraction(stack, "20270105")
        await until(_gauge_is(gauge, 0), 10)
        assert await stack.rows() == 2


async def test_a_rejected_record_still_vetoes_the_run(stack: Stack) -> None:
    """A record at its budget never refreshed its row, so purging would delete a live record."""

    async def boom(_connection: Any, _data: dict[str, Any]) -> None:
        raise RuntimeError("not a database failure")

    with patch.dict(service.PROCESSORS, {"artists": boom}), patch.object(service, "MAX_REQUEUES", 0):
        await stack.publish({"id": str(uuid.uuid4()), "name": "poison"})
        assert await stack.dead_letter_reason() == "rejected"
    await stack.signal()

    async def settled() -> bool:
        return service.stale_row_purge.settled_boundary is not None

    await until(settled, 30)
    assert await stack.rows() == 3


async def test_the_grace_timer_cannot_strand_a_signal_in_backoff(stack: Stack) -> None:
    """file_complete arms the timer, the signal waits out a failure past it, the consumer stays.

    The purge commit is not the end of the signal's handling: the derived refresh and the veto
    report run after it, and only then is the timer re-armed. The report is held open here so the
    test always sees that gap, rather than only when the machine is busy enough to widen it.
    """
    report = service._report_purge_vetoes
    reporting = asyncio.Event()
    release = asyncio.Event()

    async def held_report() -> None:
        reporting.set()
        await release.wait()
        await report()

    await stack.proxy.cut()
    with (
        patch.object(service, "CONSUMER_CANCEL_DELAY", 3),
        patch.object(service, "_report_purge_vetoes", held_report),
        patch.dict(service.queues, {"artists": stack.queue}),
        patch.dict(service.consumer_tags, {"artists": stack.tag}),
    ):
        await stack.publish({"type": "file_complete", "total_processed": 0})

        async def armed() -> bool:
            return "artists" in service.consumer_cancel_tasks

        await until(armed, 10)
        await stack.signal()
        await asyncio.sleep(8)
        assert "artists" in service.consumer_tags, "the grace timer cancelled the consumer while the signal was in backoff"
        await stack.proxy.open()

        async def reconciled() -> bool:
            return await stack.rows() == 2

        await until(reconciled, 70)
        await asyncio.wait_for(reporting.wait(), 10)
        assert "artists" not in service.consumer_cancel_tasks, "the timer was re-armed before the signal finished landing"
        release.set()
        try:
            # The handler re-arms the timer on its way out; ``until`` polls on this loop, so it sees
            # the 3 s timer before that timer can fire and remove itself.
            await until(armed, 10)
        except TimeoutError:
            pytest.fail("landing the signal did not re-arm the grace timer")


async def _rename_artists(dsn: str, old: str, new: str) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as admin:
        await admin.execute(sql.SQL("ALTER TABLE musicbrainz.{} RENAME TO {}").format(sql.Identifier(old), sql.Identifier(new)))


async def test_a_missing_table_holds_every_record_and_loses_none(stack: Stack) -> None:
    """F2: more deliveries than the broker's limit meet a missing table; none dead-letters, all are written.

    The queue's `x-delivery-limit` is 20 and 30 records are published while `musicbrainz.artists` is
    gone. Requeued, they would be dead-lettered by the broker. Held unacked behind the schema
    re-probe, they wait, `/health` names the table, and once it returns every record is written once.
    """
    ids = [str(uuid.uuid4()) for _ in range(30)]
    with (
        patch.object(service, "SCHEMA_REPROBE_START", 0.2),
        patch.object(service, "SCHEMA_REPROBE_CAP", 0.5),
        patch.object(service, "schema_missing", None),
        patch.object(service, "queues", {"artists": stack.queue}),
        patch.object(service, "consumer_tags", {"artists": stack.tag}),
        patch.object(service, "_schema_paused_types", []),
    ):
        await _rename_artists(stack.dsn, "artists", "artists_gone")
        try:
            assert "musicbrainz.artists" in await service.schema_problems(service.connection_pool)
            for mbid in ids:
                await stack.publish({"id": mbid, "name": f"Held {mbid[:6]}"})

            async def held() -> bool:
                return service.schema_missing is not None

            await until(held, 20)
            await asyncio.sleep(3)
            # Paused: no consumer, every message back in the queue, and no redelivery churn while held.
            await stack.queue.declare()
            assert stack.queue.declaration_result.consumer_count == 0
            assert stack.queue.declaration_result.message_count == 30
            settled = len(stack.deliveries)
            await asyncio.sleep(4)
            assert len(stack.deliveries) == settled
            health = service.get_health_data()
            assert health["status"] == "unhealthy"
            assert "musicbrainz.artists" in (health["schema_missing"] or [])
            assert "musicbrainz.artists" in health["current_task"]
            assert await _DEAD_LETTERS_WAITING("artists") == 0
        finally:
            await _rename_artists(stack.dsn, "artists_gone", "artists")

        async def all_written() -> bool:
            async with await psycopg.AsyncConnection.connect(stack.dsn) as connection:
                cursor = await connection.execute("SELECT count(*) FROM musicbrainz.artists WHERE mbid = ANY(%s::uuid[])", (ids,))
                row = await cursor.fetchone()
            return row == (30,)

        await until(all_written, 60)
        assert await _DEAD_LETTERS_WAITING("artists") == 0
        assert service.schema_missing is None
        # (Other streams have no consumer in this fixture, so the overall status is not asserted.)
        assert service.get_health_data()["schema_missing"] is None
        assert "artists" in service.consumer_tags
        await stack.queue.declare()
        assert stack.queue.declaration_result.message_count == 0


async def test_a_column_error_from_one_record_isolates_only_that_record(stack: Stack) -> None:
    """The schema is whole, so an UndefinedColumn raised for one record is that record's own: it alone is dead-lettered."""

    async def boom(_connection: Any, _data: dict[str, Any]) -> None:
        raise UndefinedColumn('column "x" does not exist')

    good = str(uuid.uuid4())
    with patch.dict(service.PROCESSORS, {"artists": boom}):
        await stack.publish({"id": str(uuid.uuid4()), "name": "one bad"})
        assert await stack.dead_letter_reason() == "rejected"
    assert service.schema_missing is None
    await stack.publish({"id": good, "name": "Good"})

    async def written() -> bool:
        async with await psycopg.AsyncConnection.connect(stack.dsn) as connection:
            cursor = await connection.execute("SELECT name FROM musicbrainz.artists WHERE mbid = %s", (good,))
            return await cursor.fetchone() == ("Good",)

    await until(written, 10)


async def test_a_channel_lost_during_the_hold_still_resumes_after_the_schema_returns(stack: Stack) -> None:
    """The way back from a hold: the channel the consumers were cancelled on dies, then the schema returns.

    Resubscribing on the dead channel's queue objects fails, so the watcher hands over to
    `_recover_consumers` (a stand-in here that subscribes on a fresh channel, as the real one
    reconnects). Every record is then written once and nothing is dead-lettered.
    """
    ids = [str(uuid.uuid4()) for _ in range(30)]
    connection = service.active_connection
    assert connection is not None
    await stack.queue.cancel(stack.tag)
    doomed = await connection.channel()
    await doomed.set_qos(prefetch_count=4)
    doomed_queue = await doomed.get_queue(stack.queue.name, ensure=True)
    doomed_tag = await doomed_queue.consume(service.make_data_handler("artists"))
    recovered: list[str] = []

    async def recover(*, from_schema_watch: bool = False) -> None:
        assert from_schema_watch
        fresh = await connection.channel()
        await fresh.set_qos(prefetch_count=4)
        queue = await fresh.get_queue(stack.queue.name, ensure=True)
        recovered.append(await queue.consume(service.make_data_handler("artists")))

    with (
        patch.object(service, "SCHEMA_REPROBE_START", 0.2),
        patch.object(service, "SCHEMA_REPROBE_CAP", 0.5),
        patch.object(service, "schema_missing", None),
        patch.object(service, "queues", {"artists": doomed_queue}),
        patch.object(service, "consumer_tags", {"artists": doomed_tag}),
        patch.object(service, "_schema_paused_types", []),
        patch.object(service, "_recover_consumers", recover),
    ):
        await _rename_artists(stack.dsn, "artists", "artists_gone")
        try:
            for mbid in ids:
                await stack.publish({"id": mbid, "name": f"Lost {mbid[:6]}"})

            async def paused() -> bool:
                await stack.queue.declare()
                return service.schema_missing is not None and stack.queue.declaration_result.consumer_count == 0 and service._schema_paused.is_set()

            await until(paused, 30)
            await doomed.close()
            await asyncio.sleep(1)
            assert not recovered, "consumption resumed while the schema was still missing"
            assert await _DEAD_LETTERS_WAITING("artists") == 0
        finally:
            await _rename_artists(stack.dsn, "artists_gone", "artists")

        async def all_written() -> bool:
            async with await psycopg.AsyncConnection.connect(stack.dsn) as pg:
                cursor = await pg.execute("SELECT count(*) FROM musicbrainz.artists WHERE mbid = ANY(%s::uuid[])", (ids,))
                row = await cursor.fetchone()
            return row == (30,)

        await until(all_written, 60)
        assert len(recovered) == 1
        assert service.schema_missing is None
        assert await _DEAD_LETTERS_WAITING("artists") == 0
        await stack.queue.declare()
        assert stack.queue.declaration_result.message_count == 0
