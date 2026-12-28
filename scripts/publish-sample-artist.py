"""Publish one sample artist event to the local RabbitMQ named by the loader's RABBITMQ_* variables.

Used by README "Run it locally". The message goes to the contract's artists fanout exchange, the
same path the producer uses, so it reaches the loader's own queue only once the loader has started
and declared it. A fixed MBID makes the load idempotent: publishing twice leaves one row.
"""

import asyncio
import json
import os
import sys

import aio_pika


EXCHANGE = f"{os.environ.get('MUSICBRAINZ_EXCHANGE_PREFIX', 'groovemap-musicbrainz')}-artists"
SAMPLE_ARTIST = {
    "id": "5b11f4ce-a62d-471e-81fc-a69a8278c7da",
    "name": "Nirvana",
    "sort_name": "Nirvana",
    "mb_type": "Group",
    "area": "United States",
    "begin_date": "1987",
    "end_date": "1994-04-05",
    "ended": True,
    # What the producer stamps on every record: the dump it came from and a content hash (required;
    # the loader dead-letters a record without one), so the first load exercises the ordering guard.
    "dump_version": "20261201",
    "sha256": "0f5d2a3c4b1e6a7988c0d1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2",
    # One relationship and one external link, written to their own tables.
    "relations": [{"target_mbid": "a3cb23fc-acd3-4ce0-8f36-1e5aa6a18432", "target_type": "artist", "type": "member of band"}],
    "external_links": [{"url": "https://www.nirvana.com/", "service": "official homepage"}],
}


async def _publish() -> None:
    connection = await aio_pika.connect_robust(
        host=os.environ.get("RABBITMQ_HOST", "rabbitmq"),
        port=int(os.environ.get("RABBITMQ_PORT", "5672")),
        login=os.environ["RABBITMQ_USERNAME"],
        password=os.environ["RABBITMQ_PASSWORD"],
    )
    async with connection:
        channel = await connection.channel()
        exchange = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.FANOUT, durable=True)
        await exchange.publish(aio_pika.Message(body=json.dumps(SAMPLE_ARTIST).encode()), routing_key="")


def main() -> int:
    """Publish the sample artist; return 0 on success."""
    try:
        asyncio.run(_publish())
    except KeyError as missing:
        print(f"missing environment variable {missing}; see README 'Run it locally'", file=sys.stderr)
        return 2
    print(f"published {SAMPLE_ARTIST['name']} to {EXCHANGE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
