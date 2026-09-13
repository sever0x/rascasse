# F1 telemetry replay platform

Historical Formula 1 sessions are downloaded once from [OpenF1](https://openf1.org) into a local
archive, then replayed as if they were live: through Kafka, into a Kafka Streams processor, into a
Redis read model, and out to a browser leaderboard over server-sent events. There is no live data
source - the archive drives everything.

Built as a learning project for event-driven systems. Java 25, Spring Boot 4.1.1, Maven multi-module.

![The leaderboard during a replay of the 2023 Monaco race](assets/leaderboard.png)

## How it works

Two planes, joined only by the archive.

```mermaid
flowchart LR
    api[OpenF1 API] -->|batch, once| loader
    loader --> archive[(Archive<br/>gzipped JSONL)]
    archive --> replay
    replay -->|"one topic per stream"| kafka[(Kafka)]
    kafka --> processor
    processor -->|leaderboard.enriched| kafka
    kafka --> serving
    serving <--> redis[(Redis)]
    serving -->|REST snapshot + SSE deltas| frontend[Browser]
    frontend -.->|"opens a session"| serving
    serving -.->|"starts the broadcast"| replay
```

**Batch.** `loader` walks OpenF1 meeting by meeting and session by session and writes gzipped JSONL
into the archive. A `_manifest.json` is written last and marks the session complete; reruns resume
from it rather than starting over.

**Stream.** `replay` reads a session's manifest, opens each stream as a lazy sorted tape, merges them
by event time, paces the merged stream against the wall clock, and produces each record into
`<stream>.raw`.

**Enrich.** `processor` merges the driver-keyed `position`, `intervals`, `laps` and `stints` streams
with a re-keyed `drivers` roster, folds each record into a state store, and writes one row per change
into `leaderboard.enriched`. Every derived field is computed here: places gained, gap to the leader,
lap in progress, previous lap time, tyre and tyre age.

**Read.** `serving` consumes `leaderboard.enriched`, keeps the read model in Redis, and serves the
REST snapshot and the SSE stream. Opening a session that is not on air triggers the broadcast.

## Modules

| Module | What it is | Port |
| --- | --- | --- |
| `common` | the shared contracts: `StreamType`, `SessionManifest`, `RawEvent`, `EnrichedRow`, `BlobStore` | - |
| `loader` | batch ingest from OpenF1 into the archive, driven by `CommandLineRunner` | - |
| `replay` | k-way merge of a session's streams, paced and produced into Kafka | 8081 |
| `processor` | Kafka Streams topology and the driver-state store | 8082 |
| `serving` | Redis read model, REST and SSE | 8080 |
| `frontend` | React dashboard (Vite, not a Maven module) | 5173 |

## Requirements

- JDK 25 (the build fails on anything older, by design)
- Docker Desktop
- Node 22 for the dashboard

## Running it

Run everything from the repository root: `blob-store.local.root-directory` and `logging.file.name`
are relative paths.

```bash
./mvnw clean install                       # mvnw.cmd from PowerShell
docker compose up -d                       # Kafka, kafka-ui, Redis, Prometheus, Grafana

./mvnw -pl replay spring-boot:run          # waits for a REST trigger
./mvnw -pl processor spring-boot:run       # starts its topology on boot
./mvnw -pl serving spring-boot:run

cd frontend && npm install && npm run dev
```

Open `localhost:5173`, pick a session. Opening one that is not on air starts the broadcast; the table
paints from the REST snapshot and then follows the SSE stream.

The archive shipped with the repository does not include the data itself - see below.

## Ports

| Address | What |
| --- | --- |
| `localhost:5173` | the dashboard |
| `localhost:8080` | `serving` - `/api/sessions`, `/api/sessions/{key}/leaderboard`, `/api/sessions/{key}/stream` |
| `localhost:8081` | `replay` - `POST /replay/{key}`, `DELETE /replay/{key}`, `GET /replay/{key}` |
| `localhost:8082` | `processor` |
| `localhost:9090` | kafka-ui |
| `localhost:9091` | Prometheus |
| `localhost:3000` | Grafana, no login |

Every service serves `/actuator/health` and `/actuator/prometheus`.

## The archive

`blob-store/` is not in git. To fill it, run the loader:

```bash
./mvnw -pl loader spring-boot:run
```

It is gated by `loader.autorun` (default `true`) and restricted by `ingestion.meeting-key`, which
ships set to `1210` - the 2023 Monaco Grand Prix, five sessions. Unset it to ingest the whole 2023
season, and expect it to take hours: all API traffic goes through a single client capped at 30
requests a minute, and `car_data` and `location` are paged by slicing the timeline into two-minute
windows.

Layout:

```
blob-store/f1-telemetry-raw/
  index/sessions.json                          # derived, rebuildable
  year=2023/meeting=1210_monaco_grand_prix/
    .lock                                      # this meeting is fully ingested
    session=9094_race/
      _manifest.json                           # written last, marks the session complete
      drivers.jsonl.gz  position.jsonl.gz  ...
      car_data/part-000.jsonl.gz  ...          # chunked, non-overlapping time windows
```

What one race holds, taking session 9094 as the example: `car_data` 531 120 records, `location`
542 720, `intervals` 30 074, `laps` 1 516, `race_control` 244, `team_radio` 195, `weather` 176,
`overtakes` 146, `position` 300. Only `position`, `intervals`, `laps`, `stints` and `drivers` reach
the leaderboard today. OpenF1 returned nothing for `pit` and `starting_grid` in 2023, so those two
files are empty.

## Configuration worth knowing

| Override | Effect |
| --- | --- |
| `--replay.speed=25` | 25x real time. A 2h56m race takes about six minutes |
| `--replay.session-key=9094` | the session `replay.autorun` would play |
| `--replay.autorun=true` | broadcast on boot instead of waiting for the REST trigger |
| `--replay.sink=console` | print records instead of producing them |
| `--ingestion.meeting-key=1210` | which Grand Prix weekend the loader ingests |
| `--blob-store.local.root-directory=<path>` | run from somewhere other than the repository root |
| `--processor.store-type=rocksdb` | state on disk instead of in memory |

## Tests

```bash
./mvnw test                                # all modules
./mvnw -pl replay -am test                 # one module, -am also builds common
./mvnw -pl replay test -Dtest=KWayMergerTest
cd frontend && npm test
```

Tests named `*IT` use Testcontainers and skip themselves when Docker is down. CI runs `./mvnw verify`,
which also runs SpotBugs and PMD, plus lint, test and build for the dashboard.

## Observability

Prometheus scrapes all three services every five seconds. Grafana opens without a login on
`localhost:3000` and provisions two dashboards from files: **F1 replay - pipeline** (are the records
moving?) and **F1 replay - services** (is a service in trouble?).

Both are documented, panel by panel, in [`config/grafana/README.md`](config/grafana/README.md).

![The pipeline dashboard during a broadcast](assets/grafana-pipeline.png)

## State of the project

Built and working: the ingest, the replay, the processor, the read model, the SSE stream, the
dashboard, and the metrics. One `replay` instance, one `processor`, one `serving`, all on the host.

Not built: containers for the services, an S3-backed `BlobStore` (the interface is there, only the
local implementation exists), liveness and readiness probe groups, a distributed broadcast lock,
OpenTelemetry tracing, Kubernetes, AWS. A second `serving` replica is not supported: the SSE fan-out
happens in process while all replicas share one consumer group.

`car_data`, `location`, `race_control`, `team_radio`, `weather` and `overtakes` are in the archive
and read by nothing yet.
