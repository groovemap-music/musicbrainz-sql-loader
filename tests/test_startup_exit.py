"""The cli entry point exits 1 when startup gives up and 0 on a signal-driven shutdown."""

import os
import subprocess
import sys
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import brainztableinator.brainztableinator as service
from brainztableinator.config import MusicBrainzSQLLoaderConfig


if TYPE_CHECKING:
    from collections.abc import Iterator


MODULE = "brainztableinator.brainztableinator"


@pytest.fixture(autouse=True)
def _no_cli_arguments() -> Iterator[None]:
    """cli() reads sys.argv; under pytest that is pytest's own command line, not the service's."""
    with patch.object(sys, "argv", ["musicbrainz-sql-loader"]):
        yield


@pytest.fixture
def started() -> Iterator[dict[str, Any]]:
    """Patch everything main() touches before the AMQP loop; expose the doubles."""
    health = MagicMock()
    pool = MagicMock()
    pool.initialize = AsyncMock()
    pool.close = AsyncMock()
    manager = AsyncMock()
    with (
        patch.dict(os.environ, {"STARTUP_DELAY": "0"}),
        patch(f"{MODULE}.setup_logging"),
        patch(f"{MODULE}.setup_telemetry"),
        patch(f"{MODULE}.start_event_loop_monitor"),
        patch(f"{MODULE}.shutdown_telemetry") as shutdown_telemetry,
        patch(f"{MODULE}.HealthServer", return_value=health),
        patch(f"{MODULE}.AsyncPostgreSQLPool", return_value=pool),
        patch(f"{MODULE}.AsyncResilientRabbitMQ", return_value=manager),
        patch(f"{MODULE}.MusicBrainzSQLLoaderConfig") as config_class,
        patch(f"{MODULE}.schema_problems", AsyncMock(return_value=[])),
        patch(f"{MODULE}.reconciliation_columns_present", AsyncMock(return_value=False)),
        patch(f"{MODULE}.dump_version_columns_present", AsyncMock(return_value=False)),
        patch(f"{MODULE}.shutdown_requested", False),
        patch("asyncio.sleep", AsyncMock()),
    ):
        config_class.from_env.return_value = MagicMock(
            health_port=8000,
            postgres_host="localhost:5432",
            postgres_pool_max_size=4,
            postgres_pool_min_size=1,
        )
        yield {
            "health": health,
            "pool": pool,
            "manager": manager,
            "shutdown_telemetry": shutdown_telemetry,
            "config_class": config_class,
        }


def _assert_exit_1(started: dict[str, Any]) -> None:
    with pytest.raises(SystemExit) as exc:
        service.cli()
    assert exc.value.code == 1
    started["shutdown_telemetry"].assert_called_once()


def test_cli_exits_1_on_configuration_error(started: dict[str, Any]) -> None:
    started["config_class"].from_env.side_effect = ValueError("Missing env vars")
    _assert_exit_1(started)


REQUIRED_ENV = {
    "RABBITMQ_USERNAME": "user",
    "RABBITMQ_PASSWORD": "secret-not-logged",
    "POSTGRES_HOST": "db.example.test",
    "POSTGRES_USERNAME": "user",
    "POSTGRES_PASSWORD": "secret-not-logged",
    "POSTGRES_DATABASE": "musicbrainz",
}


@pytest.mark.parametrize("port", ["abc", "99999", "-5", "0"])
def test_cli_exits_1_at_startup_on_a_bad_postgres_port(started: dict[str, Any], port: str) -> None:
    """groovemap-runtime 0.3.x rejects a bad POSTGRES_PORT; 0.1.0 fell back to 5432 and started."""
    started["config_class"].from_env.side_effect = MusicBrainzSQLLoaderConfig.from_env
    with patch.dict(os.environ, {**REQUIRED_ENV, "POSTGRES_PORT": port}):
        _assert_exit_1(started)
    started["pool"].initialize.assert_not_awaited()


def test_a_good_postgres_port_and_a_host_with_a_port_still_start_up() -> None:
    with patch.dict(os.environ, {**REQUIRED_ENV, "POSTGRES_PORT": "6432"}):
        assert MusicBrainzSQLLoaderConfig.from_env().postgres_host.endswith(":6432")
    with patch.dict(os.environ, {**REQUIRED_ENV, "POSTGRES_HOST": "db.example.test:6433"}):
        assert MusicBrainzSQLLoaderConfig.from_env().postgres_host.endswith(":6433")


def test_cli_exits_1_when_pool_initialization_fails(started: dict[str, Any]) -> None:
    started["pool"].initialize.side_effect = Exception("Cannot create pool")
    _assert_exit_1(started)
    started["health"].stop.assert_called_once()


def test_cli_exits_1_naming_the_schema_step_when_tables_are_missing(started: dict[str, Any]) -> None:
    """F2: a database with no schema stops the loader before any consumer, rather than dead-lettering the dump."""
    with patch(f"{MODULE}.schema_problems", AsyncMock(return_value=["public.provider_aliases"])), patch(f"{MODULE}.logger") as log:
        _assert_exit_1(started)
    assert "public.provider_aliases" in str(log.critical.call_args)
    assert "apply-schema.py" in str(log.critical.call_args)
    started["manager"].connect.assert_not_called()
    started["health"].stop.assert_called_once()


def test_cli_retries_the_schema_check_then_exits_1(started: dict[str, Any]) -> None:
    probe = AsyncMock(side_effect=OSError("pool timeout"))
    with patch(f"{MODULE}.schema_problems", probe):
        _assert_exit_1(started)
    assert probe.await_count == service.PROBE_ATTEMPTS
    started["manager"].connect.assert_not_called()


def test_cli_retries_a_failed_guard_probe_and_goes_on_when_it_answers(started: dict[str, Any]) -> None:
    """F3: one dropped connection does not switch the guard off for the run."""
    probe = AsyncMock(side_effect=[OSError("dropped"), True])
    started["manager"].connect.return_value = None
    with patch(f"{MODULE}.dump_version_columns_present", probe):
        _assert_exit_1(started)  # stops later, at the AMQP step
    assert probe.await_count == 2
    started["manager"].connect.assert_called()


def test_cli_exits_1_without_consuming_when_the_guard_probe_keeps_failing(started: dict[str, Any]) -> None:
    probe = AsyncMock(side_effect=OSError("dropped"))
    with patch(f"{MODULE}.dump_version_columns_present", probe):
        _assert_exit_1(started)
    assert probe.await_count == service.PROBE_ATTEMPTS
    started["manager"].connect.assert_not_called()
    started["health"].stop.assert_called_once()


def test_cli_exits_1_when_amqp_broker_unreachable(started: dict[str, Any]) -> None:
    started["manager"].connect.side_effect = Exception("Cannot connect")
    _assert_exit_1(started)
    started["health"].stop.assert_called_once()
    started["pool"].close.assert_awaited_once()


def test_cli_exits_1_when_no_amqp_connection_is_returned(started: dict[str, Any]) -> None:
    started["manager"].connect.return_value = None
    _assert_exit_1(started)
    started["pool"].close.assert_awaited_once()


def test_cli_exits_0_when_signalled_before_amqp_connects(started: dict[str, Any]) -> None:
    async def signalled(*_args: Any, **_kwargs: Any) -> None:
        service.shutdown_requested = True
        raise Exception("interrupted")

    started["manager"].connect.side_effect = signalled
    try:
        service.cli()
    finally:
        service.shutdown_requested = False
    started["shutdown_telemetry"].assert_called_once()


def test_cli_exits_0_on_signal_driven_shutdown(started: dict[str, Any]) -> None:
    connection = MagicMock()
    connection.__aenter__ = AsyncMock(return_value=connection)
    connection.__aexit__ = AsyncMock(return_value=None)
    channel = AsyncMock()
    connection.channel = AsyncMock(return_value=channel)
    queue = AsyncMock()
    channel.declare_queue.return_value = queue
    started["manager"].connect.return_value = connection

    async def stop_after_first_wait(coro: Any, timeout: float) -> None:  # noqa: ARG001
        coro.close()
        service.shutdown_requested = True
        raise TimeoutError

    try:
        with (
            patch("asyncio.wait_for", stop_after_first_wait),
            patch(f"{MODULE}.progress_reporter", AsyncMock()),
            patch(f"{MODULE}.periodic_queue_checker", AsyncMock()),
        ):
            service.cli()  # returns normally: exit status 0
    finally:
        service.shutdown_requested = False
    started["shutdown_telemetry"].assert_called_once()


def _run_cli_process(env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    base = {k: v for k, v in os.environ.items() if k.startswith(("PATH", "PYTHON", "HOME", "VIRTUAL_ENV"))}
    return subprocess.run(
        [sys.executable, "-c", "from brainztableinator.brainztableinator import cli; cli()"],
        env={**base, "STARTUP_DELAY": "0", **env},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_process_exits_1_with_missing_required_environment() -> None:
    result = _run_cli_process({})
    assert result.returncode == 1, result.stderr + result.stdout


def test_process_exits_1_with_invalid_health_port() -> None:
    result = _run_cli_process({"HEALTH_PORT": "abc"})
    assert result.returncode == 1, result.stderr + result.stdout
