# MusicBrainz import and restart behavior

The import starts in
[`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion), which
reads MusicBrainz JSONL dumps and publishes catalog events. `musicbrainz-sql-loader` is the
PostgreSQL consumer for MusicBrainz artists, labels, release groups and releases, with their relationships and external links. `musicbrainz-graph-enricher`
consumes the same fanout exchanges for graph enrichment; neither consumer is upstream of
the other.

```mermaid
flowchart TD
    Dumps[MusicBrainz dumps] --> Producer[musicbrainz-ingestion]
    Producer --> Artists[groovemap-musicbrainz-artists]
    Producer --> Labels[groovemap-musicbrainz-labels]
    Producer --> Groups[groovemap-musicbrainz-release-groups]
    Producer --> Releases[groovemap-musicbrainz-releases]
    Artists & Labels & Groups & Releases --> SQL[musicbrainz-sql-loader]
    Artists & Labels & Groups & Releases --> Graph[musicbrainz-graph-enricher]
    SQL --> PG[(PostgreSQL)]
    Graph --> Neo4j[(Neo4j)]
```

## Import lifecycle

1. The producer publishes records for artists, labels, release groups, and releases.
2. The loader acknowledges a record only after its PostgreSQL transaction succeeds.
3. A `file_complete` event marks its receiving stream complete and starts or replaces that
   stream's cancellation grace-period task.
4. After all four files finish, the producer publishes `extraction_complete` to all four
   exchanges. Each delivered marker reasserts completion for its receiving stream and also
   starts or replaces its cancellation timer. Once all four streams have delivered it for
   the same extraction, the loader runs the guarded delete-reconciliation of the child rows and,
   in `seen` mode, of the entities the extraction no longer carries,
   described in [File and extraction completion](file-completion-tracking.md#extraction_complete).
5. When all four streams are marked complete and all four consumers have canceled, the
   loader closes its broker connection. The periodic queue checker later reconnects and
   restarts all stream consumers if any durable queue has work.

The producer owns event generation and restart markers; see its
[state-marker system](https://github.com/groovemap-music/musicbrainz-ingestion/blob/main/docs/state-marker-system.md)
and [catalog-event contract](https://github.com/groovemap-music/musicbrainz-ingestion/blob/main/contracts/catalog-events/README.md).

The `musicbrainz` schema and its tables are initialized by the separately released
`database-schema` image. This loader performs upserts only; it does not run migrations or
embed a competing schema definition.

| Loader-owned write path | Schema-owned table |
| --- | --- |
| Artist upsert | `musicbrainz.artists` |
| Label upsert | `musicbrainz.labels` |
| Release-group upsert | `musicbrainz.release_groups` |
| Release upsert | `musicbrainz.releases` |
| Relationship batch | `musicbrainz.relationships` |
| External-link batch | `musicbrainz.external_links` |
| Release media projection | `graph.issued_on`, `graph.medium`, `graph.media_family` |
| Discogs link change | `public.identity_link_events` |

The authoritative table and index inventory remains in the
[`database-schema` architecture](https://github.com/groovemap-music/database-schema/blob/main/docs/architecture.md#postgresql-media-schema).

## Native catalog identity

Every entity row this loader writes carries `gm_item_id`, the native catalog identifier from
[ADR 0009](https://github.com/groovemap-music/design/blob/main/docs/adr/0009-native-identity-and-provider-aliases.md).
A provider's own identifier is evidence, not identity: `provider_aliases` maps a
`(provider, entity_kind, external_id)` triple onto one GrooveMap-minted UUID, and the four
upserts write the id that mapping yields.

The entity kind is the vocabulary's, not the provider's spelling. An artist is `artist`, a
label is `label`, a release is `release`, and a **release group is `master`** — both names
describe the abstract work a release is an edition of.

Each `process_*` method resolves the id on the message's own connection, inside the message's
transaction, before it calls the writer:

- **Attach.** When the record carries the matching Discogs identifier
  (`discogs_artist_id`, `discogs_label_id`, `discogs_release_id`, or `discogs_master_id`) and
  a Discogs alias already resolves, the MusicBrainz alias is attached to *that* item's native
  id. The row shares the identifier the Discogs loader already minted instead of opening a
  parallel item for the same record. The existing alias always wins, so an attach that races
  another writer returns the id the winning alias names and nothing is ever overwritten.
- **Mint.** A record with no Discogs identifier, or one whose Discogs identifier no alias has
  claimed yet, resolves its own MusicBrainz alias, which mints a catalog item on a miss.

Resolution costs one to three short queries per message on the connection the upsert already
holds, so a failure rolls the alias back with the row it was minted for.

Ordering is not guaranteed between the two loaders. A MusicBrainz record that names a Discogs
release the Discogs loader has not yet ingested mints its own item, and the pair is then two
items for one record. Repairing those pairs is a **follow-on reconciliation job** that walks
the `discogs_*` columns after both catalogs have loaded and merges the duplicates; it is
deliberately not this loader's work, because blocking a message on a counterpart that may
never arrive would stall the import.

A row whose alias could not be resolved is still written, with `gm_item_id` left NULL for that
same job to fill. Identity is additive here: it never dead-letters a record.

## Discogs link events

The Identity Ledger dates every change of a MusicBrainz row's Discogs link. The one-time
backfill dates the history up to the first load; from then on this loader dates each change as
it happens, in `public.identity_link_events` (owned by `database-schema`).

Each of the four upserts is one statement that reads the id the row held, writes the new row
as before, and inserts one event when the two ids differ:

| Stored id | Message id | Event |
| --- | --- | --- |
| none | an id | `link_added` |
| an id | a different id | `link_changed` |
| an id | none | `link_removed` |
| equal, or the row is new | | no event |

The event carries `provider = 'musicbrainz'`, the entity kind `provider_aliases` uses (`artist`,
`label`, `release`, and `master` for a release group), the MBID as `external_id`, both ids,
`dated_from = 'groovemap_load'`, and `event_at` as the load transaction's own timestamp. Because
the event is part of the upsert statement, it commits or rolls back with the row, and costs no
extra round trip. A redelivered message finds its own id already stored, so reprocessing it
writes nothing; the table's `identity_link_events_idempotence_key` is a backstop behind that.

`source_ref` is the dump version. The producer stamps `dump_version` on every record message;
a message published before it did (one still sitting in a dead-letter queue, say) carries none
and is filed under `unversioned`.

The loader's database role needs `INSERT` on `public.identity_link_events`.

## One message per MBID at a time

A consumer runs up to `POSTGRES_POOL_MAX_SIZE` deliveries at once, each in its own transaction,
so two messages for one MBID (a replay, a re-run of the producer, a redelivery) can overlap. The
first statement of every message is therefore a transaction-scoped advisory lock on its MBID,
`pg_advisory_xact_lock(hashtextextended('mb:' || mbid, 0))`. A second message for the same MBID
waits for the first to commit or roll back. The load runs at `READ COMMITTED`, where every
statement reads what has committed when it starts, so everything the second message reads after
the wait (the stored version, the aliases, the stored Discogs id its event compares against) is
what the first one wrote.

Without the lock, both messages read the row as it was before either wrote. Two versions published
back to back then left the ledger with `1 -> 2` and `1 -> 3`, where the second event's `before` was
an id the row no longer held. With it, the ledger records `1 -> 2` then `2 -> 3`. Messages for
different MBIDs take different locks and never wait on each other.

A release that names a Discogs release takes its `graph.issued_on` range lock right after the
record lock. Every message takes the two in that order, so they cannot deadlock.

The lock decides which message writes first, not which is newer. That is the ordering guard's job
(below): with it on, an older message that waited on a newer one finds the newer version stored
and writes nothing. With it off, the message that takes the lock last wins.

## Out-of-order records

A record can reach the loader after a newer one for the same MBID: a dead letter replayed after
the next dump has loaded, or a redelivery. The no-op check compares values, not versions, so on
its own it would write the older record back over the newer row, re-add the relationships and
links the newer dump dropped, and record a link change MusicBrainz never made.

The ordering guard stops that. Each entity row stores the `dump_version` of the dump that last
changed it, and:

- Before writing anything, the processor reads the stored version. If it is newer than the
  record's, the record is acknowledged and nothing is written: not the row, its event, its
  relationships, external links, media edges or aliases. The log line is `Skipped a record older
  than the stored row`.
- That read runs after the record lock (above), so a newer message for the same MBID that was
  still in flight has committed by then and the older record writes none of its child rows.
- The upsert's `UPDATE` repeats the test, as a backstop for the row and its event.
- A record with the same or a newer version is written as before. The version is not part of the
  no-op comparison, so an unchanged reload still writes nothing and the row keeps the version of
  its last change. Every dump since then carried the same content, so this is enough.
- A change in a record's relationships or external links alone counts as a change to the row.
  Those are written to their own tables, not to `data`, so the loader stores a digest of them in
  `data._children_sha256` and the upsert fires when it differs. The digest sorts the entries and
  their keys, so the same record with its relations in another order is not a change, and it is
  always stored (a record with no children has a fixed one), so a row written before the key
  existed differs from the first record after the upgrade whatever that record carries. This does
  not rest on the producer's `sha256`, which the validator still requires: a record without one
  is dead-lettered on its first delivery with `ValidationError` and the log line `Nacking record
  with no sha256`. The cost is one rewrite of every entity row on the first load after upgrading
  (a longer first load, and dead tuples that autovacuum reclaims). No link event is written for
  it, since the Discogs id did not change. Nothing in this repository or its contracts reads a
  key of `musicbrainz.*.data`, so the extra key is invisible to readers. Advancing `dump_version`
  from the child rows written in the same transaction would avoid the rewrite, but the child
  writers only insert, so a record that drops a relation would not be seen; the digest is.
- Only versions shaped `YYYYMMDD` or `YYYYMMDD-HHMMSS` order a record. They are compared as bytes
  (`COLLATE "C"`), which for these shapes is dump order. A record with no version, or another
  shape, never replaces a row that has one: it predates the producer stamping versions. A row
  with no version (written before the column existed) takes any record.

The column belongs to `groovemap-database-schema`, and this loader issues no DDL. At startup it
probes `information_schema` for a `text` `dump_version` on `musicbrainz.artists`, `labels`,
`releases` and `release_groups`. If any table lacks it, the loader logs `Out-of-order guard
disabled` and writes as before, without naming the column. Until then, purge rather than replay a
dead letter once a newer dump has loaded (see
[database resilience](database-resilience.md#purge-vetoes)).

## Catalogue identifier aliases

A release also publishes identifiers that are not MusicBrainz's own: the printed `barcode`,
and the catalogue numbers inside `catalog_numbers`, each an entry of the release's label
information. Both are alias namespaces the
[ADR 0009](https://github.com/groovemap-music/design/blob/main/docs/adr/0009-native-identity-and-provider-aliases.md)
provider vocabulary reserves, and
[ADR 0011](https://github.com/groovemap-music/design/blob/main/docs/adr/0011-catalog-identifiers-and-manufacturing-credits.md)
decides what fills them. `process_release` attaches both to the release's native id, right
after the row itself is written and on the same connection inside the same transaction.

The point is cross-catalog lookup: a barcode learned here and the same barcode learned from
Discogs must name one item, not two. That only holds if both sides compare the value the same
way, so the loader does not normalize anything itself. New events supply the producer-owned
`record.identifiers` block, including `source.provider: musicbrainz`. The loader passes that
block unchanged to `common.identifiers.alias_refs_for_release` in the shared runtime,
which is the single implementation of the comparison: a barcode compares as its ASCII digits,
so printed grouping spaces and hyphens do not change identity, and a catalogue number compares
trimmed, whitespace-collapsed, and upper-cased, which is how one label prints the same number
two ways. Two values that normalize alike are one alias. A value that normalizes away to
nothing mints none.

- **Legacy events are explicit.** Only when the `identifiers` key is absent does the loader
  build a compatibility block from `barcode` and `catalog_numbers`, using MusicBrainz source
  fields and provenance. A legacy event with neither value attaches nothing. A present but
  malformed block is rejected by the shared validator; it is never silently rebuilt from raw
  fields. The message follows the loader's existing failure/rollback path.
- **A conflict is counted, not raised.** `attach_aliases` never overwrites, so a barcode
  another catalog has already claimed comes back naming *that* item. The two catalogs disagree
  about which release a printed number belongs to; the loader counts the conflict in its log
  line, keeps the id the release's own alias resolved, and lets the message succeed. Resolving
  the disagreement is the same reconciliation job's work as the duplicate pairs above.

The loader's active runtime pin is recorded in `contracts/runtime/compatibility.json` and
checked against the lockfile. The older `contracts/persistence/v1/compatibility.json` remains
byte-for-byte pinned to the database-schema producer: its `tested_commit` is historical
schema-owner provenance, not this loader's active runtime pin.

The release's `country` and `release_events` fields need no such handling. They are carried
verbatim inside the `data` column the upsert already writes, and the schema adds no column for
either.

## Canonical media block

`musicbrainz.releases.media` holds the canonical media block from
[ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md).
The schema owner supplies its GIN family index, and `process_release` writes the column on
every upsert:

- A release event that already carries the precomputed `media` object (a producer at or
  after the media rollout) writes that block verbatim.
- A release event carrying only the raw `media_raw` medium list (a producer that predates
  the field) derives a best-effort block from it through the shared `common.media` mapper,
  along with `status`/`packaging`/`release_group` when present.
- A release with neither field still writes a schema-valid empty block, so the column is
  never NULL for a row this loader writes.

The raw medium list (`media_raw`, when the event carries it) is untouched and stored as
received inside the `data` column, alongside every other raw field.

## Restart guarantees

The loader first cancels its subscriptions and then closes the broker connection. A
delivery that reaches the handler after the shutdown flag is set remains unsettled so
RabbitMQ can redeliver it once when the service restarts; a handler already inside its
transaction may still finish normally. Idempotent upserts make redelivery safe.

Completion and active-consumer sets are process memory. On process start they begin empty;
the loader declares the same durable exchanges, quorum live queues, classic dead-letter
queues, and all four consumers. Periodic recovery is the later idle/stuck-state path. Durable queue
names intentionally retain the `brainztableinator` consumer suffix for compatibility:
`groovemap-musicbrainz-brainztableinator-{entity}`, with `.dlx` and `.dlq` suffixes for
dead-letter routing.

Every successful subscription logs its data type, durable queue name, broker consumer tag,
and whether it was created during recovery. Connection teardown logs both the full tag set
registered on that connection and the subset still active at close. Those two records make
"never registered" distinguishable from "registered and later dropped" without relying on
the health endpoint.

## Release-group starvation incident

**What is fixed and proven (defect 1 — the detector's blind spot).** The stall/stuck detector
used to require `has_processed_messages`: at least one message processed *anywhere* before it
would report anything. A stream whose consumer never registered, or registered but never
received a single delivery while its siblings finished, was invisible under that gate — the
health endpoint stayed healthy and recovery never fired. `_consumer_alarm_types()` replaces the
gate: once `STARTUP_IDLE_TIMEOUT` has elapsed since `consumer_watch_started_at`, an incomplete
stream missing from the active tag set is reported in `consumer_alarm_types`, marks health
unhealthy, and triggers recovery; a stream that still holds its local tag but has received zero
messages is reported once every sibling stream has completed. Both are covered by tests (see
`tests/test_brainztableinator.py`). Every successful `queue.consume()` also logs
`"Registered RabbitMQ consumer"` with the data type, durable queue name, broker consumer tag,
and whether the registration happened during recovery, and `close_rabbitmq_connection` /
`_recover_consumers` log the full registered-tag set alongside the still-active subset before
clearing it — see [Restart guarantees](#restart-guarantees) above.

**Established cause (defect 2 — an unconfirmed cancellation holds the channel RPC lock).**
A deliberate local reproduction on 2026-09-28 established it.
The loader used `await queue.cancel(consumer_tag, nowait=True)` on completion and shutdown.
In the affected aiormq implementation, a nowait `Basic.Cancel` waits for a `CancelOk`
that RabbitMQ never sends, holding the channel RPC lock without a timeout. The first
cancel reaches the broker and removes that stream's subscriber; later cancellation RPCs
wait behind the lock. Its local tag remains, health reports a subscriber the broker has
lost, recovery stays gated off, and shutdown hangs. Whichever stream is canceled first
can therefore starve on the next extraction.

The earlier connection-close, alias/binding-mismatch, and delivery-limit-exhaustion
hypotheses are ruled out as the root cause by that reproduction. The older passive-declare
recovery defect fixed by `f9ef40d` on 2026-07-20 also predates the 2026-08-17 incident and
is not its cause. The never-started detector remains valuable diagnostic instrumentation;
it does not replace fixing the cancellation RPC.

The cancellation fix changes both cancellation paths to wait for `cancel-ok`
with bounded RPC/task deadlines. It retains uncertain tags, reports cancellation failure
in health, and requests confirmed channel closure before recovery. The next extraction's
first record clears that type's completion marker and old grace timer. Regression tests
exercise consecutive cancels on one channel, timeout recovery, next-run delivery, timer
races, truthful registration history, and actual SIGTERM teardown. See
[Consumer cancellation and draining](consumer-cancellation.md).

**Live incident closeout remains an operator action.** The code change does not certify
production recovery or decide the fate of parked messages:

1. Integrate and deploy the SQL-loader and graph-enricher cancellation fixes. Retain the
   registration and connection-close logs as non-secret evidence.
2. **Decide and record** whether to discard the parked `20260815-001001` live/DLQ messages
   and re-extract, or re-drive them. The capped live queues previously head-dropped records
   arbitrarily; the DLQ set is not an authoritative complete import. No disposal or replay
   is performed by this code change.
3. Verify through RabbitMQ's management API that
   `groovemap-musicbrainz-brainztableinator-release-groups` and
   `groovemap-musicbrainz-brainzgraphinator-release-groups` each have `consumers > 0` and depths decrease across
   successive samples. A registration log or green application healthcheck alone is not
   proof that the broker subscriptions are alive and draining.
4. Record broker samples, final message disposition, and the recovery outcome with the
   incident. DLQ bounding remains the separate deployment policy work below.

DLQ bounding itself belongs to [the deployment repository](https://github.com/groovemap-music/deployment): a
broker policy that bounds the classic DLQs directly (`.dlq` queues stay `x-queue-type: classic`
here, matching every sibling catalog service — RabbitMQ cannot change an existing queue's type
in place, and redeclaring an existing classic DLQ as quorum fails `PRECONDITION_FAILED` at
startup). A bounded DLQ needs its own explicit decision about behaviour at its limit, which
that policy bead owns.

The graph-enricher owns its own declaration and detector implementation, so its matching code
change and live verification must be delivered in that repository; this loader does not reach
across repository boundaries.

## Observe an import

The
[`deployment`](https://github.com/groovemap-music/deployment/blob/main/docs/quick-start.md)
repository exposes the loader health endpoint on port `8002` (override with `HEALTH_PORT`):

```bash
curl --fail http://localhost:8002/health
```

Use `message_counts`, `active_consumers`, `completed_files`, `retrying_messages`, and `current_task` in the
response to distinguish active, draining, idle, and stuck states. The deployment
repository owns the exact Compose commands and service wiring.
