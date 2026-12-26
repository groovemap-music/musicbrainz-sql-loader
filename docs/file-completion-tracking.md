# File and extraction completion

`musicbrainz-sql-loader` recognizes two control events alongside catalog records.

```mermaid
stateDiagram-v2
    [*] --> Consuming
    Consuming --> MarkedComplete: file_complete or extraction_complete
    MarkedComplete --> GracePeriod: cancellation delay is positive
    MarkedComplete --> CompleteSubscribed: cancellation disabled
    GracePeriod --> GracePeriod: another completion marker
    GracePeriod --> ConsumerCanceled: timer expires
    ConsumerCanceled --> BrokerClosed: all four streams marked and canceled
    BrokerClosed --> Consuming: durable queue work triggers recovery
```

## `file_complete`

The event marks one of `artists`, `labels`, `release-groups`, or `releases` complete. The
loader schedules that stream's consumer cancellation, records the stream in
`completed_files`, and acknowledges the event. A configurable grace period allows
deliveries already in flight to finish.

## `extraction_complete`

The producer publishes this version-level terminal event to every stream. Each delivery
reasserts completion for its receiving stream even when the process restarted after
acknowledging `file_complete`, preventing a false stuck state. Once all four streams are
marked complete and their consumers have canceled, the loader closes the active broker
connection and enters periodic queue-check mode.

The signal also drives delete-reconciliation. Because all four kinds share the two child-row
tables, `musicbrainz.relationships` and `musicbrainz.external_links`, the purge waits until every
stream has delivered `extraction_complete` for the same `started_at`, then runs once, in one
transaction, for every reconciled table.

- **Child rows.** In `touch` and `shadow` mode it deletes the rows whose `updated_at` predates
  that boundary. In `seen` mode it deletes the rows `loader_seen.<list>_stale` returns: older than
  the boundary and absent from the extraction's seen list. See
  [Reload mode](configuration.md#reload-mode).
- **Entity rows.** In `seen` mode, and once the schema carries the entity seen lists
  (`loader_seen.musicbrainz_artists`, `_labels`, `_release_groups` and `_releases`), it also
  deletes the artists, labels, release groups and releases the extraction did not send: rows
  older than the boundary whose MBID is not in their kind's list. MusicBrainz merges and removes
  entities every month, and this is what removes them. In the same statement each removed row
  that had a Discogs link writes a `link_removed` event to `public.identity_link_events`
  (`dated_from = 'groovemap_load'`, `source_ref` = the extraction's version), and a removed
  release drops its `source = 'musicbrainz'` rows from `graph.issued_on`, unless another live
  MusicBrainz release names the same Discogs release. In `touch` and `shadow` mode, or against a
  schema without the entity lists, entity rows are not purged: an unchanged entity row is never
  rewritten, so `updated_at` cannot say an entity is still upstream, and an entity removed
  upstream stays until `seen` mode runs.

The purge, children and entities alike, is skipped when a record was dead-lettered during
the extraction, when a record is still being retried, when the producer reported no records
for some entity kind, or, in `seen` mode, when a seen list is not intact for the extraction or
an entity list holds fewer distinct MBIDs than `SEEN_MIN_FRACTION` (default 1.0) of the
producer's `record_counts` for its kind. Every record the loader accepts appends its MBID, so a
shortfall means the loader did not see the whole extraction: a resumed one, a queue emptied
part-way, or a database clock behind the extractor's. A single table is left alone when the
delete would remove 90% or more of it. A settled extraction is never purged twice, so a
replayed or out-of-order `extraction_complete` deletes nothing, and a signal older than the
extraction being collected is ignored. A failed purge requeues the signal and withdraws that
stream's completion. When the pinned schema does not provide `updated_at` on the child tables,
reconciliation stays off and loading continues. Schema constraints and migrations remain owned
by `database-schema`.

## Recovery and monitoring

Completion state is intentionally not persisted locally. RabbitMQ is the durable source
of pending work, and PostgreSQL upserts are idempotent. The health response exposes:

- `message_counts` for successfully acknowledged records;
- `active_consumers` for streams currently subscribed;
- `completed_files` for terminal streams;
- `retrying_messages` for messages waiting out a requeue, per stream, and `last_error_type` for the exception class name of the latest retry;
- `current_task` and `status`, including stuck-state detection.

The test suite covers duplicate completion events, restart recovery, cancellation timing,
and shutdown delivery churn without connecting to RabbitMQ or PostgreSQL.

This page describes only consumer state. The producer's durable download/processing state
and rules for emitting both markers are owned by
[`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion/blob/main/docs/state-marker-system.md).
