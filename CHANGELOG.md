# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## v0.11.0 (2027-01-01)

### Release notes

#### Before you upgrade

Do these in order. The detail is under "Breaking changes" and "Other changes" below.

1. **Producer: `musicbrainz-ingestion` v0.4.0 or later** (v0.7.0 is the latest). From v0.2.0 (`b5aebc2`, "compute the content hash for every MusicBrainz event") the parsers for artists, labels, release groups and releases all set `sha256` to the SHA-256 of the record's data, where they had written an empty string. From v0.4.0 (`0fcace8`, "stamp dump_version on every MusicBrainz data message") every record carries a `dump_version`, and a record without one never replaces a row that has one, so updates from a v0.2.0 to v0.3.x producer are acknowledged and skipped without an error once a row holds a version. A message already queued, or in a dead-letter queue, from an older producer has none and is dead-lettered on its first delivery. Replaying it fails again, so purge it and publish the extraction again from a current producer.
2. **Schema: `groovemap-database-schema` v0.19.0**, the version this loader pins and is tested against. Apply it with the loaders stopped: `uv run python scripts/apply-schema.py` with the `POSTGRES_*` variables of the target database set (README, "Run it locally"). The loader now checks every table and column it writes at start-up, and exits 1 naming what is missing when the schema lacks any.
3. **Ports:** `POSTGRES_PORT`, or the port in `POSTGRES_HOST` (`host:port`), must be a whole number from 1 to 65535, or blank (5432). Anything else, such as `abc`, `0` or `99999`, stops the service at start-up. Before, `abc` silently became 5432.
4. **Plan the first load.** The loader writes every entity row once, because each row's `data` gains `_children_sha256`. An update in PostgreSQL writes a new row version and leaves the old one until vacuum, so the four entity tables (`musicbrainz.artists`, `labels`, `releases`, `release_groups`) can take up to about their current size again on disk, and the rewrite is written to the WAL, until autovacuum reclaims it. Vacuum makes that space reusable but does not return it to the operating system. Check free disk against the current size of those four tables before the first load.
5. **Coming from before v0.10.0,** do what the v0.10.0 section below still asks: apply database-schema v0.19.0 (step 2), and if you run `RELOAD_MODE=seen`, do one full reload in `shadow` first and check every `Seen-list shadow for musicbrainz.<kind>` line. Also purge dead letters instead of replaying them, update any health probe that reads `current_task`, and remove unknown command-line arguments.

#### Breaking changes

- **A database without the loader's tables now stops the loader at start-up, and holds consumption at run time.** Before, a missing table, column or schema dead-lettered records. Now start-up checks the entity tables, `musicbrainz.relationships`, `musicbrainz.external_links`, `public.provider_aliases`, `public.identity_link_events` and every entity column a write names. A gap is retried, then the loader exits 1 naming what is missing and `uv run python scripts/apply-schema.py`, before any consumer starts. Check `POSTGRES_DATABASE` and apply the schema before you deploy. At run time a confirmed gap cancels the consumers, leaves every message in its queue and re-probes with backoff (2 s doubling to 60 s) until the schema is whole; `/health` answers 503 `unhealthy` with `schema_missing` meanwhile. A start-up probe of the `dump_version` ordering guard that errors is retried four times, then stops the loader, instead of disabling the guard. See `docs/database-resilience.md`.
- **A record without `sha256` is dead-lettered.** The producer's event schema requires it on every record, and `musicbrainz-ingestion` v0.2.0 and later always sends it. A record without one, or with one that is not a non-empty string, is refused on its first delivery with `ValidationError`, before a database connection is taken. Fix the producer, not the loader.

#### Other changes

- **urllib3 moves from 2.8.0 to 2.8.1,** which fixes four security problems of 2.8.0.
- **Moves `groovemap-runtime` from 0.1.0 to 0.3.3.** A long database outage no longer leaves deliveries unsettled. The shared requeue delay doubled on every transient failure in a row, and at the 1025th failure in a row the calculation overflowed and raised. `run_delivery` then sent neither ack nor nack, so the message sat unacknowledged until the channel closed. With a few deliveries in flight at the 60 s cap that is hours, not days, away. Now the delay stays at 60 s however long the outage lasts, and a wait that raises still requeues the message. The bad-port check is in "Before you upgrade". No schema change and no other configuration change.
- **A change in a record's relationships or external links alone now advances the stored `dump_version`.** Before, only a changed entity field or a changed producer `sha256` did, so an older record replayed after such a change brought back the relationships and links the newer dump dropped. The loader now stores a digest of the two lists in `data._children_sha256`, independent of the producer's hash. The digest is order-independent, so a reload with the same relations in another order changes nothing. **One-time cost:** the first load after upgrading rewrites every entity row once, because each row's `data` gains the key. Expect a longer first load and table bloat until autovacuum catches up. No link event is written for it. Later loads skip unchanged rows as before.
- The README sample message carries `dump_version`, `sha256`, one relation and one external link, and step 4 prints those rows.

### Fix

- **deps**: update urllib3 to 2.8.1
- **deps**: update groovemap-runtime to 0.3.3 so a long outage no longer leaves deliveries unsettled
- **loader**: advance the stored version when only relations or links change, and require sha256
- **loader**: hold consumption when the schema is missing and stop when the ordering-guard probe fails

## v0.10.0 (2026-12-25)

### Release notes

#### Breaking changes

These changes need action from existing deployments. Each item says what to do.

- **Entities deleted or merged upstream are now removed, and that needs database-schema v0.19.0.** An artist, label, release group or release a new MusicBrainz dump no longer carries used to stay in PostgreSQL for good. In `RELOAD_MODE=seen` the loader now deletes it when an extraction completes, writes a `link_removed` event for each Discogs link it held, and drops a removed release's MusicBrainz `graph.issued_on` range. The purge keeps its existing guards and its 90% delete cap, and an entity list that holds fewer distinct MBIDs than `SEEN_MIN_FRACTION` (default 1.0) of the extraction's `record_counts` vetoes the whole purge, child tables included. Apply database-schema v0.19.0 first, with the loaders stopped. Without it the loader still starts and runs as before: the startup probe for `loader_seen.musicbrainz_artists`, `_labels`, `_release_groups` and `_releases` fails, the loader logs that entities deleted upstream are not purged this run, and it purges no entity. The child-table lists keep the mode they had. The default `shadow` mode never deletes an entity. It only logs `Seen-list shadow for musicbrainz.<kind>`.
- **If you run `RELOAD_MODE=seen`, do one full reload in `shadow` after upgrading, then go back to `seen`.** The entity lists are new and empty, and an entity purge is a delete, so the first one must not be the first time anyone sees what it would remove. `shadow` fills the four lists and logs, per kind, whether the seen purge would match: each `Seen-list shadow for musicbrainz.<kind>` line needs `matches = true` (`intact`, `refreshed_not_seen = 0` and `guard_passes`), and `seen_purge` is how many entities the first `seen` purge would remove. `docs/configuration.md` already says never to set `seen` without a matching shadow reload, and before this release that evidence did not exist for entities. Set `RELOAD_MODE=shadow`, let one full MusicBrainz extraction settle, check each line and compare `seen_purge` with what you expect upstream to have deleted or merged, then set `RELOAD_MODE=seen` again. A list that was not opened before an extraction began is not intact, so upgrading in the middle of an extraction purges nothing until the next one.
- **A record older than the stored row is refused, and that needs database-schema v0.19.0 too.** An older message delivered after a newer one for the same MBID (a dead letter replayed after the next dump loaded, or a redelivery) is now acknowledged and writes nothing: no row, event, relationship, link, medium or alias. Before, it overwrote the row, brought back child rows the newer dump dropped, and wrote a false `link_changed` event into `public.identity_link_events`. Versions are compared as strings, and only `YYYYMMDD` or `YYYYMMDD-HHMMSS` versions order a record. An unversioned record never replaces a versioned row, and a row with no version takes any record. Without v0.19.0, which adds a text `dump_version` to the four entity tables, the loader logs `Out-of-order guard disabled` and writes as before, so purge a dead letter, do not replay it, once a newer dump has loaded. With the guard on, replaying old dead letters to restore older values no longer works.
- **A message that can never be written is dead-lettered on its first delivery.** A body that is valid JSON but not an object (`[]`, `null`, a string), or a record whose `relations` or `external_links` is not an array of objects, is refused by name before a database connection is taken. An explicit `null` list is refused too, since reading it as no rows would let the purge delete the record's stored relationships. Before, these were requeued up to 500 times behind the outage backoff, each holding a delivery slot, and logged as "backend unavailable". Expect them in the dead-letter queue, where each vetoes the purge for its extraction, and fix the producer, not the loader. A record that omits `relations` or `external_links` is still accepted.
- **Any error that is not a database outage is dead-lettered, not retried.** Only a lost connection, an `OperationalError` outside SQLSTATE class 54, an unavailable pool or write slot, and a failed reconciliation are requeued. A record the shared validator rejected used to sit unacknowledged in its queue forever and never reached the dead-letter count that vetoes the purge, so the purge could delete a record that is still upstream. If you alert on a queue that never drains, expect it to drain into the dead-letter queue now. A record that is retrying or dead-lettered vetoes the purge and is recorded in `purge_vetoed`.
- **The health endpoint reports messages in retry.** The body gains `retrying_messages` (a count per stream) and `last_error_type` (the exception class name only, `null` when nothing retries). While a message waits out a requeue and no record was written in the last ten seconds, `current_task` reads `Retrying N messages` instead of `Idle - waiting for messages`. `status` stays `healthy` on purpose: the endpoint answers 503 for any other status, and a restart does not help a database outage. Update any probe or dashboard that matches `current_task` text or rejects unknown keys, and alert on `retrying_messages` to see an outage.
- **The command line rejects unknown arguments.** An argument other than `--help` or `--version` exits with status 2 before the service starts, so a launcher or container command that passes extra arguments no longer runs. Remove them. `--help` and `--version` print and exit 0 without waiting out `STARTUP_DELAY` or reading configuration, and the README gains "Run it locally".

#### Other changes

- A write for one MBID takes a per-record advisory lock, and the delivery transaction states `READ COMMITTED`. Two overlapping messages for one MBID used to give the identity ledger `1 -> 3` beside `1 -> 2`, a change that never happened. Now it records `1 -> 2` then `2 -> 3`.
- External links are written with the canonical entity type, so the legacy spelling `release_group` becomes `release-group`, the spelling relationships use. Every record processor in the current tree already passed `release-group`, so no stored row changes and none is rewritten. Only a caller of the module-level `_insert_external_links` helper that passes the old spelling is affected. No action is needed.
- JSON bodies are decoded with `meteorjson`, Trail of Bits' API-compatible fork, because orjson 3.13.0 has unpatched critical advisories (PYSEC-2026-4403 to 4406), including in `loads()`. Golden tests pin the stored JSON to what orjson produced. Upstream orjson is no longer locked or shipped. A test-only shim, `meteorjson-orjson`, serves the pinned parity reference that still imports it.
- The source distribution ships only an explicit allow list of files. The empty `.gitleaks.toml` and `.cz.toml`, which switched the secret scan off, are removed, and a test plants a secret to prove the scan finds it.
- Development dependencies and CI actions are updated, including `jdx/mise-action` 5.6.0. The database-schema pin moves to v0.19.0.

### Fix

- **test**: retain patched JSON compatibility for pinned parity reference
- **security**: use patched JSON codec and retain dependency contracts
- **deps**: replace the vulnerable orjson with meteorjson
- **reconciliation**: purge entities deleted or merged upstream from their seen lists
- **ci**: drop empty .gitleaks.toml and .cz.toml; test the secret scan detects a planted secret
- **persistence**: write external links with the canonical entity type
- **health**: report messages in retry instead of idle
- **cli**: print help and version before starting, and document a local run
- **persistence**: serialize messages for one MBID with a record lock
- **build**: allowlist sdist contents so local tracker state is never packed
- **delivery**: reject a message that can never be written before the write
- **reconcile**: veto the purge for a record that failed or is still retrying
- **persistence**: refuse a record older than the stored row

## v0.9.1 (2026-12-07)

### Release notes

Extraction latches that a newer refresh supersedes now close. Before this, a latch the derived refresh never claimed (written by the purge-veto record before a refresh existed, or before one claimed it), or one whose job a newer generation superseded, was never stamped, so it read as an extraction stuck open forever. The refresh now closes every older open latch of this loader that is older by both version and creation time. The newest in-progress extraction is never closed. At startup the same close runs once the cursor's extraction has been refreshed, so rows an earlier release left open close on deploy without waiting for a dump. No schema change is needed.

Development dependencies are updated (commitizen moves to 4.20.1), and the CI setup action moves to jdx/mise-action v5.5.0. No runtime dependency pin in `pyproject.toml` changed.

This release publishes a multi-platform image index holding native `linux/amd64` and `linux/arm64` images. Operators should pin the index digest, not a per-platform digest, so both platforms resolve to the same release.

### Fix

- **refresh**: close extraction latches a newer refresh supersedes

## v0.9.0 (2026-12-06)

### Release notes

The loader now re-opens a MusicBrainz seen list whose registry row is gone at startup and every `SEEN_LIST_CHECK_INTERVAL` seconds (default 300) in `shadow` and `seen` mode, instead of waiting for the purge's own restart at the next `extraction_complete`. `loader_seen` is unlogged, so a PostgreSQL crash recovery, immediate shutdown, restore or major upgrade empties the registry. Before this, the reload after such a reset could never be proven intact. That is what happened on the reference deployment after the 2026-11-30 PostgreSQL 19 upgrade. The re-opened list is stamped with the database's `now()`, so an extraction already running still finds it not intact: the guard is unchanged. The shadow comparison and the not-intact veto log now carry `opened_at`, where null means the registry row is gone. `SEEN_LIST_CHECK_INTERVAL` must be a positive number of seconds, any other value fails startup, and `touch` mode does not use it. No schema change is needed.

### Feat

- **seen-lists**: re-open lists whose registry row a PostgreSQL reset took

### Fix

- **shutdown**: keep the signal handler free of I/O

## v0.8.1 (2026-12-01)

### Release notes

Moves `groovemap-runtime` from `87c0d75` to `c440b6f`. The `db.client.operation.duration`, `db.client.connection.wait_time`, `messaging.client.operation.duration`, `groovemap.pipeline.message.duration` and `groovemap.pipeline.batch.flush.duration` histograms now use seconds-scale bucket boundaries (0.1 ms to 60 s). Before this, the SDK's millisecond-scale defaults put nearly every observation in the first bucket, so percentiles from earlier data are not meaningful. Metric names and units are unchanged. Update any query that hard-codes an old `le` value, and do not read percentiles over a window that spans the upgrade. No configuration or schema change. The runtime's other changes in this range (`AsyncBatchEngine` hold and write bounds, Person name stripping) are in code this loader does not use.

This release publishes a multi-platform image index holding native `linux/amd64` and `linux/arm64` images, so arm64 hosts no longer need emulation. Operators should pin the index digest, not a per-platform digest, so both platforms resolve to the same release.

### Fix

- **image**: keep buildx plugin visible to the isolated build config
- **test**: remove admission-lane anonymous volumes on exit
- **telemetry**: give the loader's duration histograms seconds-scale buckets

## v0.8.0 (2026-11-10)

### Release notes

Needs database-schema 0.14.0: apply it first, with the loaders stopped. When a MusicBrainz extraction completes, the loader now runs `graph.refresh_artist_member_of()` and then `graph.refresh_vertex_degree()` in one transaction, right after the delete reconciliation. It records the job in `loader_derived_refresh_job` with `loader='musicbrainz'`. On an older schema, a Discogs refresh and a MusicBrainz refresh could interleave their `TRUNCATE`s, because those schemas lack the refresh lock. A failed refresh is marked retry and its `extraction_complete` is requeued. An unchanged release reload no longer rewrites its `issued_on` edges: in 20,000 unchanged reloads, WAL fell from 17.4 MB to 120 B and dead tuples from 27,826 to 0. A record with a duplicate medium is now dead-lettered, not requeued forever. Seen-mode behavior is unchanged (shadow by default).

### Feat

- **graph**: refresh artist_member_of and vertex_degree when a MusicBrainz extraction completes

### Fix

- **graph**: dead-letter a duplicate-medium record like the unique violation it replaced

### Perf

- **graph**: write only the changed media edges of a release

## v0.7.0 (2026-11-09)

### Release notes

The loader starts in shadow mode when `loader_seen` exists (a startup probe; otherwise it falls back to touch mode, so restart it after the schema is applied). Shadow keeps today's touch and purge and logs the seen-list comparison at each purge. Seen mode needs operator approval after a matching shadow run. Needs database-schema 0.13.0 for shadow and seen; on older schemas it runs in touch mode.

### Feat

- **reconciliation**: stop rewriting unchanged rows on a reload, with seen lists

### Fix

- **telemetry**: count release alias conflicts instead of warning on each one
- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.6.1 (2026-11-07)

### Release notes

Concurrent messages for one release no longer race on `graph.issued_on`: the prune and insert run under a transaction-scoped advisory lock, so neither message dead-letters. Replaying messages parked by the older race is safe. No schema change.

### Fix

- **persistence**: serialize concurrent writers of one release's issued_on range

## v0.6.0 (2026-11-06)

### Release notes

Needs the database-schema release that carries `purge_vetoed`: deploy the schema first. Relations and external links are no longer stored in `data`, and each record's writes are pipelined into one round trip.

### Feat

- **purge**: keep the veto durable and alert on consecutive vetoes
- **bench**: add a repeatable write-path benchmark

### Fix

- **persistence**: target the hashed relationships key in ON CONFLICT
- **delivery**: let a replayed signal recover the run and run the proof in CI
- **delivery**: pace every requeue and bound a message that keeps failing
- **bench**: compose the emptiness check with psycopg.sql identifiers
- **musicbrainz**: quarantine SQLSTATE class 54 instead of requeueing forever

### Perf

- **musicbrainz**: stop storing relations and external_links in data
- **musicbrainz**: pipeline each record's writes into one round trip

## v0.5.0 (2026-10-31)

### Feat

- **health**: serve /health on role port 8002 with HEALTH_PORT override
- **persistence**: record Discogs link changes at upsert time

### Fix

- **logging**: pin runtime with LOG_FILE override and console fallback
- **ingestion**: share pool admission and drain MusicBrainz callbacks (#17)
- **consumer**: bound writes with shared admission
- **reconciliation**: requeue without admission
- **ingestion**: reconcile MusicBrainz write admission lifecycle
- **deps**: upgrade msgpack past CVE-2026-114613
- **ingestion**: bound MusicBrainz writers with shared admission
- **runtime**: exit 1 when brainztableinator startup gives up
- **deps**: upgrade filelock to 4.2.1 past CVE-2026-112940
- **deps**: update certifi to 2026.10.19 and opentelemetry-api to 1.45.1
- **deps**: update multidict to 6.9.1 (#10)

## v0.4.0 (2026-10-04)

### Feat

- **identifiers**: consume producer-owned MusicBrainz release aliases
- **graph**: write the MusicBrainz half of graph.issued_on
- **reconcile**: latch the purge on extraction_complete and dead letters
- **reconcile**: add the stale child-row purge for the MusicBrainz tables

### Fix

- **deps**: update urllib3 to 2.8.0
- **consumers**: bound confirmed cancellation and preserve recovery state
- **consumers**: detect silent stream starvation
- **reconcile**: veto the purge before the rejected delivery is settled
- **reconcile**: settle a vetoed boundary and require an aware column type
- **persistence**: refresh updated_at on every child-row conflict

### Refactor

- **reconcile**: probe for the column and take the boundary from the message

## v0.3.0 (2026-09-15)

### Feat

- **loader**: attach barcode and catalogue-number aliases per release message
- **loader**: attach or mint native catalog ids per message and write gm_item_id
- **telemetry**: trace deliveries and batch flushes, and sample event-loop lag

### Fix

- **contracts**: enforce persistence provenance
- **ci**: accept commitizen's no-eligible-commits bump-preview state
- **deps**: bump python to 3.14.7-slim and dockerfile frontend to 1.27 (#1)

### Refactor

- **delivery**: centralize MusicBrainz SQL settlement
- **sql**: extract MusicBrainz persistence seams

## v0.2.0 (2026-09-04)

### Feat

- **loader**: write the canonical media block on release upsert
- **telemetry**: adopt common.telemetry and record pipeline metrics

### Fix

- **ci**: use public python libraries

## v0.1.1 (2026-08-31)

### Fix

- **ci**: accept release-boundary bump states and use Commitizen's supported files-only option

## v0.1.0 (2026-08-31)

The v0.1.0 workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
