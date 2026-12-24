# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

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
