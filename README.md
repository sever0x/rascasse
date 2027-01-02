# Rascasse

Past F1 sessions, replayed as if live.

Historical Formula 1 sessions are downloaded once from [OpenF1](https://openf1.org) into a local
archive, then replayed as if they were live: through Kafka, into a Kafka Streams processor, into a
Redis read model, and out to a browser dashboard over server-sent events. There is no live data
source - the archive drives everything.

Built as a learning project for event-driven systems. Java 25, Spring Boot 4.2, Maven multi-module.

The name comes from La Rascasse, a corner of the Monaco circuit. Unofficial project, not associated with
Formula 1.

![The dashboard on lap 38 of the 2023 Monaco race](assets/dashboard-race.png)

## The dashboard

A session header and five blocks: the timing tower, the track map, race control, team radio and
results.

- **Session header** - the track flag, the qualifying part and its clock, weather.
- **Timing tower** - position, places gained, gap and interval, the last lap with its sectors and
  mini-sectors, the sectors of the lap in progress, tyre, tyre age, pit stops and penalties. Purple
  is the best of the session, green the driver's own best.
- **Race control** - flags, penalties, overtakes and pit stops in one feed, with a filter.
- **Team radio** - the clips of the session, playable in the browser.
- **Results** - the standings before the session, then the classification after the chequered flag.
- **Track map** - a placeholder. The map is not built yet.

Drag a title bar to move a block, drag a gap to resize two neighbours. The browser keeps the layout.
Below 1100 px the blocks stack, below 760 px they go under tabs.

Qualifying shows the part and its clock, and greys out the cars knocked out:

![Q2 of the 2023 Monaco qualifying](assets/dashboard-qualifying.png)

After the chequered flag the results block shows the classification:

![The 2023 Monaco race after the chequered flag](assets/dashboard-finished.png)

## How it works

Two planes, joined only by the archive.

```mermaid
flowchart LR
    api[OpenF1 API] -->|batch, once| loader
    loader --> archive[(Archive<br/>gzipped JSONL)]
    archive --> replay
    replay -->|"*.raw, broadcast.clock"| kafka[(Kafka)]
    kafka --> processor
    processor -->|"leaderboard.enriched, session.*"| kafka
    kafka --> serving
    serving <--> redis[(Redis)]
    serving -->|REST snapshot + SSE deltas| frontend[Browser]
    frontend -.->|"opens a session"| serving
    serving -.->|"starts the broadcast"| replay
```

**Batch.** `loader` walks OpenF1 meeting by meeting and session by session and writes gzipped JSONL
into the archive. A `_manifest.json` is written last and marks the session complete; reruns resume
from it rather than starting over.

**Stream.** `replay` sends a session in three parts. First the roster and the championship standings
before the session. Then the timeline: it opens each stream as a lazy sorted tape, merges them by
event time, paces the merged stream against the wall clock, and produces each record into
`<stream>.raw`. While the timeline plays, a tick goes to `broadcast.clock` every 250 ms. Last, only
after a timeline that ran to its end, the results, the grid and the standings after the session.

**Enrich.** `processor` has two branches.

- The row branch merges the driver-keyed `position`, `intervals`, `laps` and `stints` with a
  re-keyed `drivers` roster, folds each record into a state store, and writes one row per change into
  `leaderboard.enriched`. Every derived field of a row is computed here: places gained, gap to the
  leader, lap in progress, last lap with its sectors and mini-sectors, tyre and tyre age, pit stops.
- The session branch writes `session.state` (flags, qualifying part and clock, weather, best laps and
  sectors, penalties, standings before), `session.feed` (race control, overtakes, team radio, pit
  stops), `session.results` and `session.laps` (the sectors of each open lap, opened on the ticks of
  `broadcast.clock`).

**Read.** `serving` consumes `leaderboard.enriched` and the four `session.*` topics, keeps the read
model in Redis, and serves the REST snapshot and the SSE stream. Opening a session that is not on air
triggers the broadcast. The browser computes no race fact: it shows the fields the frames carry.

## Modules

| Module | What it is | Port |
| --- | --- | --- |
| `common` | the shared contracts: `StreamType`, `SessionManifest`, `RawEvent`, `EnrichedRow`, `SessionState`, `FeedEvent`, `SessionResults`, `BlobStore` | - |
| `loader` | batch ingest from OpenF1 into the archive, driven by `CommandLineRunner` | - |
| `replay` | k-way merge of a session's streams, paced and produced into Kafka | 8081 |
| `processor` | Kafka Streams topology: the row branch and the session branch | 8082 |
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

Start `replay` before `processor`: `replay` creates the topics, and the processor fails on a broker
that has none.

Open `localhost:5173`, pick a session. Opening one that is not on air starts the broadcast; the
dashboard paints from the REST snapshot and then follows the SSE stream. **Restart** plays the
session again from the start.

The archive shipped with the repository does not include the data itself - see below.

## Ports

| Address | What |
| --- | --- |
| `localhost:5173` | the dashboard |
| `localhost:8080` | `serving` - `GET /api/sessions`, `GET /api/sessions/{key}/leaderboard`, `GET /api/sessions/{key}/stream`, `POST /api/sessions/{key}/restart` |
| `localhost:8081` | `replay` - `POST /replay/{key}`, `GET /replay/{key}`, `DELETE /replay/{key}`, `DELETE /replay/{key}/lock` (force release of a stuck run) |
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

It is gated by `loader.autorun` (default `true`) and restricted by `ingestion.year` and
`ingestion.meeting-keys`, which ship set to `2023` and `1210` - the 2023 Monaco Grand Prix, five
sessions. OpenF1 has data from 2023 on. An empty `--ingestion.meeting-keys=` asks for the whole
season. Expect that to take hours: all API traffic goes through a single client capped at 30 requests
a minute, and `car_data` and `location` are paged by slicing the timeline into two-minute windows.

The loader leaves out cancelled sessions, testing days and a session that ended less than six hours
ago (`ingestion.settle-time`). Run it again later for that one.

The championship standings before a session are derived, not downloaded. A separate run writes them
into an archive already on disk:

```bash
./mvnw -pl loader spring-boot:run -Dspring-boot.run.arguments="--loader.derive.championship-before=true --loader.autorun=false"
```

`loader.autorun=false` keeps the run off the API.

Two more runs bring an archive of an older loader up to date. They start no download of their own:
`--loader.backfill.sessions=true` adds the `sessions` stream, one request per session, and
`--loader.backfill.race-grid=true` copies the starting grid of each race and sprint from its
qualifying.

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
542 720, `intervals` 30 074, `laps` 1 516, `position` 300, `race_control` 244, `team_radio` 195,
`weather` 176, `overtakes` 146, `stints` 57. OpenF1 returned nothing for `pit`, so the manifest
lists it with no records and no file. Pit stops come from `stints` instead. The starting grid of a
race comes from its qualifying: OpenF1 has none under the key of the race.

## Configuration worth knowing

| Override | Effect |
| --- | --- |
| `--replay.speed=25` | 25x real time. A 2h56m race takes about six minutes |
| `--replay.session-key=9094` | the session `replay.autorun` would play |
| `--replay.autorun=true` | broadcast on boot instead of waiting for the REST trigger |
| `--replay.sink=console` | print records instead of producing them |
| `--replay.telemetry=true` | also send `car_data` and `location`. Kafka keeps them for 6 hours |
| `--ingestion.year=2026` `--ingestion.meeting-keys=1308` | the season and the Grand Prix weekends the loader ingests |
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

Built and working: the ingest, the replay, the processor with both branches, the read model, the SSE
stream, the dashboard with its movable blocks, and the metrics. One `replay` instance, one
`processor`, one `serving`, all on the host.

Not built: the track map, telemetry charts, the 2026 season, containers for the services, an
S3-backed `BlobStore` (the interface is there, only the local implementation exists), liveness and
readiness probe groups, a distributed broadcast lock, OpenTelemetry tracing, Kubernetes, AWS. A
second `serving` replica is not supported: the SSE fan-out happens in process while all replicas share
one consumer group.

`car_data` and `location` are in the archive and read by nothing yet.
