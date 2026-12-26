"""MusicBrainz SQL loader configuration owned by this service."""

from dataclasses import dataclass, field
from os import getenv
from typing import cast

from common.config import (
    _build_amqp_url,
    _build_postgres_connstr,
    get_secret,
    resolve_postgres_pool_sizes,
)

from brainztableinator._seen_lists import (
    DEFAULT_KEEPER_INTERVAL_S,
    DEFAULT_RELOAD_MODE,
    DEFAULT_SEEN_MIN_FRACTION,
    ReloadMode,
    parse_keeper_interval,
    parse_reload_mode,
    parse_seen_min_fraction,
)


DEFAULT_HEALTH_PORT = 8002


def _resolve_health_port() -> int:
    """Read HEALTH_PORT, defaulting to the SQL loader role port; reject invalid values."""
    raw = getenv("HEALTH_PORT")
    if raw is None:
        return DEFAULT_HEALTH_PORT
    try:
        port = int(raw.strip())
    except ValueError:
        raise ValueError(f"HEALTH_PORT must be an integer between 1 and 65535, got {raw!r}") from None
    if not 1 <= port <= 65535:
        raise ValueError(f"HEALTH_PORT must be an integer between 1 and 65535, got {raw!r}")
    return port


@dataclass(frozen=True)
class MusicBrainzSQLLoaderConfig:
    """Configuration for the MusicBrainz SQL loader."""

    amqp_connection: str = field(repr=False)
    postgres_host: str
    postgres_username: str
    postgres_password: str = field(repr=False)
    postgres_database: str
    postgres_pool_min_size: int = 2
    postgres_pool_max_size: int = 12
    health_port: int = DEFAULT_HEALTH_PORT
    # How a reload proves a child row is still upstream: `touch`, `shadow` (the default) or `seen`.
    # The startup probe narrows it to `touch` while the schema has no `loader_seen` lists. See
    # `_seen_lists` and docs/configuration.md.
    reload_mode: ReloadMode = DEFAULT_RELOAD_MODE
    # Seconds between the loader's checks for a seen list whose registry row a PostgreSQL reset took.
    seen_list_check_interval: float = DEFAULT_KEEPER_INTERVAL_S
    # The share of an extraction's `record_counts` each entity list must hold before a seen-mode
    # purge runs; below it the whole purge is vetoed. See `_seen_lists.DEFAULT_SEEN_MIN_FRACTION`.
    seen_min_fraction: float = DEFAULT_SEEN_MIN_FRACTION

    @classmethod
    def from_env(cls) -> MusicBrainzSQLLoaderConfig:
        """Create configuration from environment variables."""
        rabbitmq_username = get_secret("RABBITMQ_USERNAME")
        rabbitmq_password = get_secret("RABBITMQ_PASSWORD")
        postgres_username = get_secret("POSTGRES_USERNAME")
        postgres_password = get_secret("POSTGRES_PASSWORD")
        postgres_database = getenv("POSTGRES_DATABASE")
        missing_vars = [
            name
            for name, value in (
                ("RABBITMQ_USERNAME", rabbitmq_username),
                ("RABBITMQ_PASSWORD", rabbitmq_password),
                ("POSTGRES_HOST", getenv("POSTGRES_HOST")),
                ("POSTGRES_USERNAME", postgres_username),
                ("POSTGRES_PASSWORD", postgres_password),
                ("POSTGRES_DATABASE", postgres_database),
            )
            if not value
        ]
        if missing_vars:
            raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")
        health_port = _resolve_health_port()
        reload_mode = parse_reload_mode(getenv("RELOAD_MODE"))
        seen_list_check_interval = parse_keeper_interval(getenv("SEEN_LIST_CHECK_INTERVAL"))
        seen_min_fraction = parse_seen_min_fraction(getenv("SEEN_MIN_FRACTION"))
        pool_min, pool_max = resolve_postgres_pool_sizes(default_min=2, default_max=12)
        return cls(
            amqp_connection=_build_amqp_url(),
            postgres_host=_build_postgres_connstr(),
            postgres_username=cast("str", postgres_username),
            postgres_password=cast("str", postgres_password),
            postgres_database=cast("str", postgres_database),
            postgres_pool_min_size=pool_min,
            postgres_pool_max_size=pool_max,
            health_port=health_port,
            reload_mode=reload_mode,
            seen_list_check_interval=seen_list_check_interval,
            seen_min_fraction=seen_min_fraction,
        )


# Compatibility alias for callers that imported the pre-extraction class name.
BrainztableinatorConfig = MusicBrainzSQLLoaderConfig
