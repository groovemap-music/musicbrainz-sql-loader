# GrooveMap musicbrainz-sql-loader

`musicbrainz-sql-loader` consumes versioned MusicBrainz catalog events and loads MusicBrainz
artists, labels, release groups and releases, with their relationships and external links,
into PostgreSQL. It owns the SQL write path for those tables; it does not create or migrate
the database schema.

```mermaid
flowchart LR
    Dumps[MusicBrainz JSONL dumps] --> Ingestion[musicbrainz-ingestion]
    Ingestion -->|four fanout exchanges| RabbitMQ[(RabbitMQ)]
    RabbitMQ --> Loader[musicbrainz-sql-loader]
    Loader -->|idempotent upserts| PostgreSQL[(PostgreSQL musicbrainz schema)]
    Schema[database-schema image] -. initializes .-> PostgreSQL
```

## Behavior

The loader subscribes to the `artists`, `labels`, `release-groups`, and `releases`
streams produced by
[`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion). The
promoted contract names exchanges `groovemap-musicbrainz-{entity}`. This loader's durable
queues are `groovemap-musicbrainz-brainztableinator-{entity}` with `.dlx` and `.dlq`
dead-letter suffixes; the `brainztableinator` segment is a compatibility identifier.

Each record is written in a single transaction with idempotent `ON CONFLICT` behavior to
`musicbrainz.artists`, `musicbrainz.labels`, `musicbrainz.release_groups`,
`musicbrainz.releases`, `musicbrainz.relationships`, and
`musicbrainz.external_links`. The separately versioned
[`database-schema`](https://github.com/groovemap-music/database-schema) repository owns
the `musicbrainz` schema definition and initialization image.

A release also writes the MusicBrainz half of `graph.issued_on` and the shared
`graph.medium` and `graph.media_family` vocabulary rows (see
[Graph media](docs/graph-media.md)), and each entity upsert records a change of its Discogs
link in `public.identity_link_events` (see
[Discogs link events](docs/musicbrainz-sync.md#discogs-link-events)). Both commit in the
same transaction as the record.

Each of the four entity upserts also writes `gm_item_id`, the native catalog identifier. A
record naming its Discogs counterpart attaches to that item's existing id rather than minting
a parallel one; everything else mints its own. See
[Native catalog identity](docs/musicbrainz-sync.md#native-catalog-identity).

A release additionally attaches its barcode and every catalogue number it carries as aliases of
that native id, normalized through the shared runtime so the same value learned from Discogs
resolves to the same item. See
[Catalogue identifier aliases](docs/musicbrainz-sync.md#catalogue-identifier-aliases).

Both `file_complete` and `extraction_complete` mark the receiving stream complete and
schedule its consumer for cancellation after a configurable grace period. The producer
publishes the version-level `extraction_complete` signal to all four exchanges. Once all
four streams have delivered it for the same extraction, the loader removes the
`musicbrainz.relationships` and `musicbrainz.external_links` rows that extraction did not
refresh, behind dead-letter, record-count, and delete-fraction guards. Right after
that purge it rebuilds `graph.artist_member_of` and then `graph.vertex_degree` in one transaction and
records the job in `public.loader_derived_refresh_job` (`loader = 'musicbrainz'`), once per extraction;
a failed pass is marked `retry` and the signal is requeued. The refresh functions take an advisory lock,
so a concurrent Discogs refresh queues instead of interleaving. A graceful
shutdown cancels subscriptions before closing the connection; a delivery that reaches the
shutdown guard is left unsettled so RabbitMQ can redeliver it once after restart. Completion
state is intentionally in memory, while records and queues remain durable.

**Entities deleted or merged upstream.** MusicBrainz removes and merges artists, labels, release
groups and releases every month. The loader removes them, with a `link_removed` identity event
for each Discogs link they held and, for a release, its `graph.issued_on` edges, only in
`RELOAD_MODE=seen` against database-schema 0.19.0 or later, which carries the entity seen lists
(`loader_seen.musicbrainz_<kind>`). Until then, which includes the default `shadow` mode, such
an entity stays in PostgreSQL with its Discogs link, and readers see it as live. The purge is
skipped whenever the extraction was not seen whole. See
[completion tracking](docs/file-completion-tracking.md#extraction_complete) and
[Reload mode](docs/configuration.md#reload-mode).

See [Import and restart behavior](docs/musicbrainz-sync.md),
[consumer draining](docs/consumer-cancellation.md), and
[completion tracking](docs/file-completion-tracking.md) for operational detail.

## Run it locally

This loads one artist end to end on your machine: a throwaway PostgreSQL, a throwaway
RabbitMQ, the schema, the loader, and one sample message. It needs Docker and
[uv](https://docs.astral.sh/uv/), and runs from a checkout of this repository. The images are
the pinned ones the integration tests use. The passwords are throwaway values for these
containers only.

`musicbrainz-sql-loader --help` and `--version` print and exit without starting anything.

1. Start PostgreSQL and RabbitMQ, and wait for both to accept connections:

```bash services
docker run --detach --rm --name msl-postgres --env POSTGRES_PASSWORD=local-only --publish 127.0.0.1:5432:5432 postgres:19-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f
docker run --detach --rm --name msl-rabbitmq --env RABBITMQ_DEFAULT_USER=loader --env RABBITMQ_DEFAULT_PASS=local-only --publish 127.0.0.1:5672:5672 rabbitmq:4-management@sha256:c200fd496482cda18c412be4e6f244830e1e75949b8cf5f0e887cea9ea456109
until docker exec msl-postgres pg_isready -q -U postgres; do sleep 1; done
until docker exec --user rabbitmq msl-rabbitmq rabbitmq-diagnostics -q check_port_listener 5672; do sleep 1; done
```

2. Set the six required variables, then create the schema. The loader issues no DDL, so this
   runs the pinned `groovemap-database-schema` initializer for PostgreSQL only:

```bash schema
uv sync --dev --frozen
export POSTGRES_HOST=127.0.0.1 POSTGRES_USERNAME=postgres POSTGRES_PASSWORD=local-only POSTGRES_DATABASE=postgres
export RABBITMQ_HOST=127.0.0.1 RABBITMQ_USERNAME=loader RABBITMQ_PASSWORD=local-only
uv run python scripts/apply-schema.py
```

3. Start the loader in this shell, or in a second one with the same variables exported. It
   declares its queues on the broker, so start it before publishing. `STARTUP_DELAY=0` skips
   the five-second wait meant for Compose:

```bash loader
STARTUP_DELAY=0 uv run musicbrainz-sql-loader
```

4. Publish one sample artist to the `groovemap-musicbrainz-artists` exchange and read it back:

```bash publish
uv run python scripts/publish-sample-artist.py
docker exec msl-postgres psql -U postgres -c "SELECT mbid, name, type, area, dump_version FROM musicbrainz.artists"
docker exec msl-postgres psql -U postgres -c "SELECT relationship_type, target_entity_type, target_mbid FROM musicbrainz.relationships"
docker exec msl-postgres psql -U postgres -c "SELECT service_name, url FROM musicbrainz.external_links"
```

   After a moment the first query returns one row, `Nirvana`, `Group`, `United States`, with
   `dump_version` `20261201`. The second returns its one `member of band` relationship and the
   third its one `official homepage` link. The message is the artist record
   `scripts/publish-sample-artist.py` builds: `id` (the MBID), `name`, `sort_name`, `mb_type`,
   `area`, `begin_date`, `end_date`, `ended`, `dump_version`, `sha256`, `relations` and
   `external_links`. A record without `sha256` is dead-lettered. Publishing it again changes
   nothing.

5. Stop the loader with Ctrl+C, then remove both containers and their volumes:

```bash cleanup
docker rm --force --volumes msl-postgres msl-rabbitmq
```

## Configuration

PostgreSQL and RabbitMQ credentials are required. Credentials support the Docker
`VAR_FILE=/run/secrets/...` convention; no legacy default credentials are used. The
health endpoint listens on port `8002` (the SQL loader role port; override with `HEALTH_PORT`) and identifies the service as
`musicbrainz-sql-loader`.

See the [configuration reference](docs/configuration.md) for every variable and default.

## Telemetry

The loader pushes OpenTelemetry metrics **and traces** over **OTLP/HTTP-protobuf** to the
collector. There is no gRPC transport and no Prometheus scrape endpoint; the JSON `/health`
endpoint on port `8002` is unchanged. Only standard OTEL environment variables are read,
and there are no GrooveMap-specific telemetry variables.

| Variable | Effect |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector base URL, e.g. `http://otel-collector:4318`. **Unset disables both signals.** |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Per-signal override of the base URL for metrics. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Per-signal override of the base URL for spans. |
| `OTEL_METRICS_EXPORTER` | `otlp` (default) or `none` to disable metric export. |
| `OTEL_TRACES_EXPORTER` | `otlp` (default) or `none` to disable span export. |
| `OTEL_TRACES_SAMPLER` | Sampler name; defaults to `parentbased_traceidratio`. |
| `OTEL_TRACES_SAMPLER_ARG` | Sampling ratio, 0.0–1.0. Compose sets 1.0 in dev and 0.1 in the prod overlay. |
| `OTEL_METRIC_EXPORT_INTERVAL` | Export period in milliseconds; the SDK default is 60000. |
| `OTEL_SERVICE_NAME` | `service.name`; defaults to the AMQP consumer identity `brainztableinator`. |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, e.g. `service.namespace=groovemap,deployment.environment.name=dev`. |

The two signals are independent: a deployment can keep the process view while turning span
volume off with `OTEL_TRACES_EXPORTER=none`. Telemetry never fails startup — with no endpoint
configured the bootstrap logs once and installs no-op providers, and the loader behaves
exactly as it did before telemetry existed. Both providers are force-flushed and shut down on
exit so the last export lands.

The `source` attribute on every domain metric is the constant `musicbrainz`, and `entity` is
the singular canonical entity type (`artist`, `label`, `release-group`, `release`).

| Instrument | Kind | Attributes |
| --- | --- | --- |
| `groovemap.pipeline.messages` | counter | `source`, `entity`, `outcome` |
| `groovemap.pipeline.message.duration` | histogram (`s`) | `source`, `entity` |
| `groovemap.pipeline.batch.size` | histogram (`{items}`) | `store`, `entity`, `outcome` |
| `groovemap.pipeline.batch.flush.duration` | histogram (`s`) | `store`, `entity`, `outcome` |
| `groovemap.pipeline.consumers.active` | up-down counter | `source` |
| `messaging.client.consumed.messages` | counter | `messaging.system`, `messaging.destination.name`, `messaging.operation.name`, `error.type` on failure |
| `messaging.client.operation.duration` | histogram (`s`) | same as above |
| `db.client.operation.duration` | histogram (`s`) | `db.system.name`, `db.operation.name`, `error.type` on failure |
| `groovemap.pipeline.reconnects` | counter | `system` |
| `groovemap.pipeline.circuit_breaker.state` | observable gauge | `system` |

The `s` histograms use the bucket boundaries in `groovemap-runtime`'s
`SECONDS_DURATION_BUCKETS` (0.1 ms to 60 s), because the SDK defaults suit milliseconds.

`db.client.operation.duration`, `groovemap.pipeline.reconnects`, and
`groovemap.pipeline.circuit_breaker.state` come from the `groovemap-runtime` adapters rather
than this repository. The shared package also owns the `process.*`, `cpython.gc.*`, and
`groovemap.runtime.event_loop.lag` definitions and their platform availability; see its
[telemetry boundary](https://github.com/groovemap-music/python-libraries/blob/main/docs/runtime.md#telemetry-boundary)
for the authoritative inventory. This loader starts the event-loop monitor after telemetry
setup and stops it through `shutdown_telemetry`.

Spans use low-cardinality names built only from the closed sets the metric attributes already
use. No mbid, statement, file name, or free text reaches a span name or attribute, and a
failure sets status `ERROR` with `error.type` only — never a message, a stack trace, or a
span event carrying a payload.

| Span | Kind | Attributes |
| --- | --- | --- |
| `process {queue}` | consumer | `messaging.system`, `messaging.destination.name`, `messaging.operation.name`, `outcome`, `error.type` on failure |
| `session postgresql` | client | `db.system.name`, `db.operation.name`, `error.type` on failure |
| `flush postgresql {entity}` | internal | `db.system.name`, `groovemap.entity`, `outcome`, `error.type` on failure |

`process {queue}` is opened from the `traceparent` header that `musicbrainz-ingestion` left
on the published message, so a record's whole path — dump file, publish, this loader,
PostgreSQL — is one trace. A delivery whose headers carry no readable trace context starts a
new trace rather than failing. Terminal delivery settlement and cancellation semantics come
from `common.delivery.run_delivery`; fixes to that shared contract must be applied there for
all consumers. This loader keeps only its MusicBrainz transaction, classification, and
telemetry adapters local.

`flush postgresql {entity}` covers one `executemany` of relationship or external-link rows
and carries a span link to each delivery whose rows it writes; `common.flush_span` caps that
at 64 links. One delivery drives one flush here, so in practice there is a single link. The
flush runs inside `session postgresql` rather than around it, because the handler checks a
connection out of the pool before the per-entity write — the tree reads
`process {queue}` → `session postgresql` → `flush postgresql {entity}`.

Span metrics (call counts and durations per span name) are derived by the collector's
`spanmetrics` connector, never emitted here.

## Develop and validate

The project uses Python 3.14 and a pinned `groovemap-runtime` revision from
[`python-libraries`](https://github.com/groovemap-music/python-libraries).

```bash
mise install
just setup
just check
just test-integration
```

`just test-integration` runs two scripts: the delivery/transaction boundary against a pinned
disposable PostgreSQL container, then the shared write admission lane (the same lane as
`just test-admission-integration`), which also starts a disposable RabbitMQ container. Set
`TEST_DATABASE_URL` to use an already provisioned disposable test database for the first script
instead; the admission script always starts its own containers.

`just test-parity` is the one lane that needs a second engine. It feeds the same fixture
events to this loader's PostgreSQL and to a pinned `musicbrainz-graph-enricher`'s Neo4j,
then compares the two graphs per edge label against a registry of the differences that
remain and why. It starts and removes both containers itself, and is outside `just check`;
CI runs it as its own `parity` job on every pull request and push to `main`. See [Cross-store parity with the graph enricher](docs/store-parity.md).

`just test-admission-integration` runs only the second of those scripts, so it is already part of
`just test-integration`. It starts disposable RabbitMQ and PostgreSQL containers itself and checks that shared write admission stays bounded across
cancellation, redelivery, and consumer recovery. See [Database resilience](docs/database-resilience.md#postgresql).

`just check` is credential-free: PostgreSQL and RabbitMQ boundaries are mocked. It runs
`source-check`, `typecheck`, `coverage`, `secret-scan`, `build`, `install-check`, `license-check`
and `bump-preview`, and nothing else. `just test-integration`, `just test-admission-integration`,
`just test-parity` and `just bench-write` are opt-in lanes outside it. The operator-facing recipe surface is:

| Recipe | Contract |
| --- | --- |
| `just setup` | Install the frozen development environment. |
| `just format-check` / `just lint` / `just contract-check` / `just docs-check` | Run the four source checks independently. `docs-check` fails when the README, changelog, `docs/` or the package source name a private host, tracker id or repository. |
| `just source-check` | Run format, lint, promoted-contract and public-docs checks together. |
| `just format` | Apply Ruff formatting and safe lint fixes to the worktree. |
| `just typecheck` | Type-check the `brainztableinator` package. |
| `just test` / `just coverage` | Run the same unit and regression suite with coverage; CI uses `coverage`. |
| `just test-integration` | Exercise delivery settlement and transactions against disposable PostgreSQL. |
| `just test-admission-integration` | Exercise shared write admission and consumer recovery against disposable RabbitMQ and PostgreSQL. |
| `just test-parity` | Compare this loader's edges with the graph enricher's, in disposable PostgreSQL and Neo4j. |
| `just bench-write` | Measure write throughput and storage against disposable PostgreSQL; see [the benchmark guide](docs/write-benchmark.md). |
| `just secret-scan` | Scan Git history and the working tree with Gitleaks. |
| `just hygiene --base origin/main` | Run CI's publication-hygiene scan (committed bytecode and local home paths) on the worktree and unpushed commits. `just setup` fetches the script it runs, at the commit `reusable-ci.yml` is pinned to; see [Publication hygiene](docs/release-compliance.md#publication-hygiene). |
| `just automation-pin` | Check, over the network, that each `groovemap-music/automation` pin is the commit its `# vX.Y.Z` tag names (CI's **Automation pin** job). `just automation-pin-shape` is the offline half and runs in `just check`; see [Automation pins](docs/release-compliance.md#automation-pins). |
| `just build` | Build the wheel and source distribution. |
| `just install-check` | Build, then verify the wheel in an isolated environment. |
| `just license-check` | Verify package metadata and dependency licenses. |
| `just bump-preview` | Verify the Commitizen version-bump preview. |
| `just check` | Run `source-check`, `typecheck`, `coverage`, `secret-scan`, `build`, `install-check`, `license-check` and `bump-preview`; not the opt-in lanes above. |
| `just audit` | Run the separate network-backed vulnerability audit. |
| `just prepare-runtime-wheel` | Stage the hash-pinned requirements and first-party wheels for an image build. |
| `just image` | Stage the locked dependencies, build the local image, and check its installed set against `uv.lock`. |
| `just bump` | Update local version files, changelog, and lock data without committing, tagging, or publishing. |
| `just release-dry-run` | Run `check`, then assemble local release evidence without publishing. |

The regression suite preserves shutdown-delivery, drain, completion, and transient-failure
behavior.

Build the repository-named local image separately when Docker is available:

```bash
just image
# produces musicbrainz-sql-loader:local
```

The [`deployment`](https://github.com/groovemap-music/deployment) repository owns the
multi-service Compose stack. This repository owns only the service image and its
credential-free checks.

## Compatibility identifiers

The public service, executable, health identity, log identity, and container image all
use `musicbrainz-sql-loader`. Two older identifiers remain deliberately:

- `brainztableinator` is the Python import package. Renaming it would break installed
  callers and serialized import paths.
- `brainztableinator` is also the durable AMQP consumer suffix. Changing it would create
  a new queue set and could strand messages in existing queues.

New integrations should use the `musicbrainz-sql-loader` executable and service name;
the compatibility identifiers are implementation details.

## Contracts, release, and license

- [Catalog-event contract v1](contracts/catalog-events/v1/contract.json) is promoted
  byte-for-byte from
  [`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion), with
  the producer revision and digests recorded in its
  [source file](contracts/catalog-events/v1/source.json).
- [Persistence compatibility v1](contracts/persistence/v1/compatibility.json) is promoted
  from [`database-schema`](https://github.com/groovemap-music/database-schema), with its
  provenance recorded separately in
  [`source.json`](contracts/persistence/v1/source.json).
- `just source-check` verifies promoted files and the generated binding by SHA-256.
- `just release-dry-run` validates release artifacts without tagging, pushing,
  publishing, or releasing.
- [Release compliance](docs/release-compliance.md) describes the security, dependency,
  history, and remote-approval boundaries for publication.

The current tree is MIT licensed. Historical revisions retain their then-applicable
license.

Start with the [documentation index](docs/README.md) for additional local detail.
