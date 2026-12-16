"""Apply the pinned PostgreSQL schema to the database named by the loader's POSTGRES_* variables.

The loader issues no DDL. This is the "schema step" of README "Run it locally": it runs the same
``create_postgres_schema`` the integration tests use, from the ``groovemap-database-schema``
revision this repository pins, against a disposable database. It never touches Neo4j.
"""

import asyncio
import os
import sys

from common import AsyncPostgreSQLPool
from groovemap_schema.postgres import create_postgres_schema


def _connection_params() -> dict[str, str | int]:
    host, _, port = os.environ["POSTGRES_HOST"].partition(":")
    return {
        "host": host,
        "port": int(port or os.environ.get("POSTGRES_PORT", "5432")),
        "dbname": os.environ["POSTGRES_DATABASE"],
        "user": os.environ["POSTGRES_USERNAME"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


async def _apply() -> int:
    pool = AsyncPostgreSQLPool(connection_params=_connection_params(), max_retries=3)
    await pool.initialize()
    try:
        return await create_postgres_schema(pool)
    finally:
        await pool.close()


def main() -> int:
    """Return the number of schema statements that failed (0 on success)."""
    try:
        failures = asyncio.run(_apply())
    except KeyError as missing:
        print(f"missing environment variable {missing}; see README 'Run it locally'", file=sys.stderr)
        return 2
    print(f"schema applied, {failures} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
