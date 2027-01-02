# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Working rules

### 1. Write short, factual answers

Write all user-facing text in ASD-STE100 Simplified Technical English, with Orwell's six rules and
the GOV.UK house style.

- Short sentences, one idea in each. STE caps a procedure sentence at 20 words, a descriptive one
  at 25.
- Active voice. Say who does the thing. "`ManifestReader` resolves the path", not "the path is
  resolved".
- One word, one meaning. Several words are overloaded here — name which sense you mean:
  - *stream* — an OpenF1 stream (`StreamType`), a `java.util.stream.Stream`, or the stream plane.
  - *key* — `session_key`, a Kafka message key, or a blob key.
  - *chunk* / *part* — a manifest `Chunk` entry, or the `part-NNN.jsonl.gz` file it points to.
  - *session* — an F1 session, never an HTTP or Spring session.
  - *feed* — the list of session events (`FeedEvent`, `session.feed`, `lb:{key}:feed`).
  - *state* — the contract `SessionState`, not a state store (say "store" for that).
  - *result* — the results of a session (`SessionResults`), not `ApplyResult` of a store write.
  - *pit* — the OpenF1 stream `pit` (empty in the archive), or the feed event `PIT_STOP` derived
    from `stints`. Name which.
  - *gap* — `gapToLeader` (race, a row field) or `gapToFastest` (practice and qualifying, a
    `SessionState` driver fact).
- Cut every word that can go. Short word over long.
- No stock metaphor. No figure of speech seen in print.
- Banned and worth obeying: leverage, robust, seamless, utilise, tackle, combat, key as an
  adjective, deliver (except records to Kafka, where delivery is the Kafka term), drive (except
  cars).
- Keep the project's own nouns: manifest, index, bucket, meeting, session, stream, tape, chunk,
  part, broadcast, sink, stint, lock, tally, feed, playhead, tick. Each has one meaning here, so
  each is a name, not jargon.
- No preamble, no summary of what you are about to do, no restating the request.

This is a style rule, not a scope rule. It shortens the prose, not the work. A report you asked for
stays complete.

### 2. Check the current docs before analysis or implementation

This stack is newer than any model's memory: Java 25, Spring Boot 4.2.0, Jackson 3.1.8
(`tools.jackson.*`), kafka-clients 4.4.0. Package names, starter names and defaults moved between
the last major versions, so recall is unreliable here. Boot 4.1 also moved classes between
artifacts - `WebMvcAutoConfiguration` now lives in `spring-boot-webmvc`, not in
`spring-boot-autoconfigure` - so read the jar you actually resolve, not the one you remember.

Before you assert how a Java, Spring, Kafka or Jackson API behaves, read the current documentation
(WebSearch / WebFetch on the official site, or the source in the local Maven repository). Name the
version you checked. If you cannot check it, say so instead of guessing.

### 3. Spawn subagents when the task warrants one

You may use the Agent tool without being asked, for work that fits it: broad searches across many
files (`Explore`), a design pass on a large change (`Plan`), or an independent task that needs its
own context. Prefer doing small, direct work yourself. Relay what the subagent found — the user
does not see its report.

## What this is

Rascasse is an F1 telemetry streaming platform built as a learning project: historical OpenF1
sessions are downloaded once into a local archive, then *replayed* as if live through Kafka into a
stream processor and a browser dashboard. Everything is driven from the archive — there is no live
data source.

Maven multi-module, Java 25, Spring Boot 4.2.0. Modules: `common`, `loader`, `replay`, `processor`,
`serving`, plus `frontend` (Vite + React, not a Maven module).

## Build & run

```bash
./mvnw clean install                       # build all modules (mvnw.cmd from PowerShell)
./mvnw test                                # all tests
./mvnw -pl replay -am test                 # one module (-am also builds common)
./mvnw -pl replay test -Dtest=KWayMergerTest
./mvnw -pl replay test -Dtest=KWayMergerTest#methodName

docker compose up -d                       # Kafka (:9092), kafka-ui (:9090), Redis (:6379),
                                           # Prometheus (:9091), Grafana (:3000)

./mvnw -pl loader spring-boot:run          # batch ingest: OpenF1 -> ./blob-store
./mvnw -pl replay spring-boot:run          # replay on :8081, waits for POST /replay/{sessionKey}
./mvnw -pl processor spring-boot:run       # Kafka Streams on :8082, *.raw -> leaderboard.enriched
./mvnw -pl serving spring-boot:run         # read-model + REST + SSE on :8080
cd frontend && npm install && npm run dev  # dashboard on :5173, /api proxied to :8080
cd frontend && npm test && npm run lint    # Vitest + jsdom, ESLint
```

Every service serves `/actuator/health` and `/actuator/prometheus`; the Grafana dashboard at
`localhost:3000` is provisioned from `config/grafana/` and shows consumer lag per service.

`loader` is a `CommandLineRunner`-driven batch job, gated by `loader.autorun` (default `true`):
every `@SpringBootTest` **must** set `loader.autorun=false`, or merely loading the context hits the
network. `replay` has the same gate but `replay.autorun` is **off** by default since phase 3 - the
broadcast is triggered over REST by a viewer opening a cold session; set it to `true` to broadcast
the configured session on boot instead. `serving` is a plain server and starts no work on its own,
but its Kafka listeners do: tests set `spring.kafka.listener.auto-startup=false`, and a test that
drives the SSE tick itself also sets `serving.stream.scheduler-enabled=false`. `processor` starts its
topology on boot, so every `@SpringBootTest` there **must** set
`spring.kafka.streams.auto-startup=false` unless the test wants a live stream.

Surefire's default includes stop at `*Test.java`. `processor` and `serving` add `**/*IT.java` to the
includes in their own pom, so an integration test named `...IT` actually runs.

Working directory matters: `blob-store.local.root-directory` and `logging.file.name` are relative,
and the archive lives at the repo root's `./blob-store`. Launch from the repo root, or override
`--blob-store.local.root-directory=<path>`.

Useful overrides: `--replay.sink=console` (print instead of producing), `--replay.speed=25`
(25x real time), `--replay.session-key=9094`,
`--ingestion.year=2026 --ingestion.meeting-keys=1308` (an empty `--ingestion.meeting-keys=` asks for the
whole season).

## Architecture

Two planes, joined only by the archive:

**Batch — `loader`.** Walks OpenF1 (`api.openf1.org/v1`) meeting by meeting, session by session,
and writes gzipped JSONL into `BlobStore`. Ordering is fixed (ADR-0012): catalogue → `sessions` →
`drivers` → light streams → results → heavy streams (`car_data`, `location`) → `_manifest.json` last.

A separate loader run, `loader.derive.championship-before=true`, writes the two derived streams
`championship_drivers_before` and `championship_teams_before` (the standings before the session) into
an archive already downloaded. It bypasses `.lock` and rewrites the manifest idempotently. Two repair
runs do the same for an archive of an older loader. `loader.backfill.sessions=true` adds the `sessions`
stream, one request per session. `loader.backfill.race-grid=true` gives each race and sprint without a
grid the grid of its qualifying, from the archive or else from the API. Either flag keeps the load off.

The web server of `spring-boot-starter-webmvc` keeps `loader` alive on :8080, the port of `serving`, after
its work is done. With `--spring.main.web-application-type=none` a one-off run ends by itself.

**Stream — `replay`.** Reads a session's manifest and sends it in three parts, as `StreamType.release`
says: the roster and the standings before the session, then the timeline, then the results, the grid
and the standings after it. The timeline opens each stream as a lazy sorted tape, k-way-merges them by
event time, paces the merged stream against the wall clock, and produces each record into
`<stream>.raw` in Kafka. While the timeline plays, a `BroadcastTick` goes to `broadcast.clock` every
250 ms. `car_data` and `location` stay off the air unless `replay.telemetry=true`.

**Enrich — `processor`.** Two branches on one set of sources (`RawSources`, one source node per
topic). The row branch merges the driver-keyed `position`, `intervals`, `laps` and `stints` with a
re-keyed `drivers` roster, folds each record into the `driver-state` store and writes one
`EnrichedRow` per change into `leaderboard.enriched`. Every derived field of a row lives here:
places gained, the gap to the leader, the lap in progress, the previous lap's time, its sectors and
mini-sectors, the tyre and its age, the pit stops. The session branch has three outputs, each on a
one-partition topic: `session.state` (`SessionProcessor`: flags, the qualifying part and its clock,
weather, best laps and sectors, penalties, the standings before), `session.feed` (`FeedMapper`: race
control, overtakes, team radio, pit stops) and `session.results` (`ResultsProcessor`).
`LapProgressProcessor` opens the sectors of each open lap on the ticks of `broadcast.clock` and
writes `session.laps`.

**Read — `serving`.** Consumes `leaderboard.enriched` with `EnrichedListener` and the four `session.*`
topics with `SessionListener` (group `serving`), keeps the read-model in Redis behind
`LeaderboardStore` and `SessionStore`, and serves `/api/sessions[/{key}/leaderboard|/stream|/restart]`.
Opening a cold session triggers the broadcast over `POST /replay/{key}`. The dashboard paints the REST
snapshot once, then follows the SSE stream: a snapshot frame per connection, merged frames four times
a second, a status frame with the playhead. The browser derives no race fact: it picks among the
fields the frames carry, and runs only the clocks between two frames. The session header is fixed;
the other blocks tile the screen in columns (`layoutModel.js`): a drag swaps two blocks, inserts one
above or below another, or opens a column, and a splitter resizes two neighbours, so no move leaves
a hole or an overlap. The layout is saved in `localStorage` under `f1.layout.v2`. Below 1100 px the
blocks stack, below 760 px they go under tabs. Every block stays mounted in every arrangement, so a
block that costs something while seen (an SSE of its own) reads `useBlockVisible()`, not its mount.
Each block renders inside its own `BlockBoundary`. The `status` frame carries the run's `telemetry`.

Downstream (designed, not built): a distributed broadcast lock for more than one replay instance,
telemetry charts off `car_data`, Kubernetes and AWS.

### The core contracts

1. **`StreamType`** (`common`) — the catalog of every OpenF1 stream: its id (= file/dir name and
   Kafka topic prefix), partition key (`driver_number` vs `session_key`), timestamp field, whether
   it is chunked, its `Role` and its `Release`. Loader and replay both read this instead of
   hard-coding endpoint names; adding a stream starts here.

   `Role` encodes the central finding about OpenF1 timestamps and drives replay's whole strategy:
   - `TIMESERIES` — record carries its own time in `timestampField`; merged straight by time.
   - `DERIVED_TIME` — no timestamp, but reconstructable. Only `stints` (`StintTimeResolver`): the
     start of the first lap on the stint's tyre, found by `laps.is_pit_out_lap`;
     materialized into an `InMemoryTape` and merged alongside the timeseries.
   - `STATIC` — roster/aggregate data with no event time; emitted once, off the timeline.

   `Release` says where a stream goes relative to the timeline. `BEFORE_TIMELINE` (`sessions`,
   `drivers`, the standings before) is stamped with the session start. `AFTER_TIMELINE` (`session_result`,
   `starting_grid`, `championship_*`) gives the outcome away, goes only from a run that played its
   timeline to the end, and is stamped with the playhead. It is a separate property, not a fourth
   role, because the manifest carries the role as text.

2. **`SessionManifest`** (`_manifest.json`, v1) — per-session descriptor written **last** with
   `ingest.complete=true`; it is the source of truth for one session and the resume checkpoint.
   Per-stream entries carry record/byte counts plus either a single `file` or a `chunks` list, all
   **relative to the session directory**. `SessionIndex` (`index/sessions.json`) is a derived,
   rebuildable cache mapping `sessionKey` → archive path for listing and resolution.

3. **`RawEvent`** (`common`) — the Kafka envelope: `sessionKey`, `runId` (the broadcast that produced
   it, never null), `driverNumber` (null for session-keyed streams), `type` (= `StreamType.id()`),
   `eventTime`, the untouched OpenF1 record as `payload`, and `stintFirstLap` and `stintPitStop` (on
   `stints` only). The processor branches on `type`, not on the topic.

4. **`EnrichedRow`** (`common`) — one row of the leaderboard, and the only contract between
   `processor`, `serving` and the browser: the value on `leaderboard.enriched`, the body of the REST
   snapshot and the payload of an SSE frame. Rows are ordered by the pair `(runId, version)`;
   `eventTime` is the moment of the record that produced the row and is **not** an ordering (the
   roster snapshot is stamped with the session start, which in the 2023 Monaco race is an hour after
   the first position record).

5. **The session contracts** (`common`), keyed by the session, each on its own one-partition topic:
   - `SessionState` on `session.state` — one value per session: phase, qualifying part and
     `PartClock`, track flag, yellow sectors, DRS, weather, best lap and sectors of the session, the
     per-driver facts (`best`, `bestByPart`, `gapToFastest`, penalties) and `StandingsBefore`.
     Ordered by `(runId, version)`; its `eventTime` can go down between versions.
   - `FeedEvent` on `session.feed` — one event of the feed, never changed after it appears. `id` is
     `FeedEvent.idOf(type, eventTime, payloadJson)`: SHA-256 of the raw record, so a record read twice
     gives the same event.
   - `SessionResults` on `session.results` — classification, grid and standings after the session.
   - `LapProgress` on `session.laps` — the sectors of a driver's open lap that the broadcast has
     passed.
   - `BroadcastTick` on `broadcast.clock` — where the run stands on the timeline, written by replay.

### Archive layout

```
blob-store/f1-telemetry-raw/
  index/sessions.json
  year=2023/
    .lock                                      # every meeting of the year ingested
    meeting=1210_monaco_grand_prix/
      .lock                                    # this meeting ingested
      session=9094_race/
        _manifest.json
        sessions.jsonl.gz  drivers.jsonl.gz  position.jsonl.gz  ...
        car_data/part-000.jsonl.gz  ...        # chunked, non-overlapping time windows
```

All keys are built by `StorageKeyBuilder` — never assemble a path by hand. `BlobStore` is
deliberately shaped like S3 (bucket + key) so `LocalBlobStore` can be swapped for an S3 impl later.

### Ingestion invariants

- OpenF1 has **no offset/limit pagination**; `car_data` / `location` (~3.7 Hz per car) are paged by
  slicing the timeline into `date>=`/`date<` windows (`ingestion.window-duration-minutes`, ~2 min —
  response time grows super-linearly with window size). One part file spans
  `ingestion.part-duration-minutes`, which is also the resume granularity.
- All API traffic goes through `RateLimitedApiClient` (single entry point, 30 req/min sliding
  window, 429 backoff). Do not call the API from anywhere else.
- Reruns are idempotent: `.lock` markers short-circuit completed years and meetings, and the
  manifest checkpoints per-stream progress within a session. Failure resumes rather than restarts.
- OpenF1 returns **404 "No results found" instead of an empty array** when a session has no data
  for an endpoint (e.g. `intervals` in practice); `ApiRetriever` maps that to `List.of()`.
- Streams are written sorted by event time — that is replay's Stage 0 precondition. OpenF1 does not
  always answer in that order, so `loader` sorts: records with no time first, equal times in the order
  of the answer. A record is archived as OpenF1 sent it, not through a model.
- `loader` skips a cancelled session and one whose name is not in `ingestion.session-names` (testing days).
  It also skips one that ended less than `ingestion.settle-time` (6 h) ago. A race, sprint or qualifying
  with no result yet stays incomplete. A meeting with a session skipped as too recent or left incomplete gets no `.lock`,
  so the next run asks again.
- OpenF1 keeps no starting grid under the `session_key` of a race or a sprint. It comes from the qualifying that
  `ingestion.grid-source` pairs with it: `Race` with `Qualifying`, `Sprint` with `Sprint Qualifying`.

### Replay invariants

- `Orchestrator.start(sessionKey)` takes the key as an argument (not from config) because phase 3
  triggers it over REST. One broadcast per session, enforced by a `ConcurrentHashMap` future lock.
- The key is validated against the archive index **before** the lock is taken, never after. A key
  the index does not carry answers `NOT_FOUND` (`404`) and locks nothing; taking the lock first
  would leave one FAILED entry per key that reached the port, each refusing the session it names.
  The lock becomes a distributed one later, and this order travels with it.
- `stop()` answers `STOPPED` only while the lock still holds the run it stopped; otherwise
  `SUPERSEDED` (`409`). Between the map read and the answer, the run can end by itself and a second
  start can take its place, and `STOPPED` would then call an on-air session free. The entry is
  compared, never removed - it outlives the run, and a reader that saw an empty lock would read the
  session as never played and start it again.
- Every record leaves through `Orchestrator.emit`, which reads the run's own cancellation flag. The
  interrupt flag cannot carry this: `LocalBlobStore` opens blobs with `Files.newInputStream`, which
  is uninterruptible on this platform, so a thread stalled in a read comes back holding a record and
  sends it long after the stop was answered; `drainSink` clears the flag; and a second `cancel`
  delivers no interrupt. The flag on the `Broadcast` is set once and never cleared. The check is
  before the send, so a thread already inside the sink finishes that one record; every record after
  it is refused.
- `DELETE /replay/{key}/lock` is the operator's force release for a run that answered `504`. It is
  the only path that frees the lock without the broadcast thread, and nothing calls it
  automatically. It marks the entry `RELEASED` rather than removing it: `RELEASED` is not `RUNNING`,
  so the session starts again, and the entry still says the session was played — an empty lock reads
  as never played, and serving starts a broadcast on that reading. The released run is unreachable,
  not gone: it sends at most the record already in the sink, but it still holds a thread and shares
  the sink with whatever starts next.
- Memory is O(streams), not O(records): `StreamReader` holds only the current head record, and
  `KWayMerger`'s heap holds sources (bookmarks), never data. Keep it that way — `car_data` is
  hundreds of MB.
- Chunk files of one stream are concatenated into a single logical tape, relying on their
  monotonically increasing windows.
- `EventSink` is the boundary between the merge pipeline and the outside world; `replay.sink` selects
  `kafka` or `console` via `@ConditionalOnProperty` (validated by a `@Pattern` on `ReplayProperties`
  because a typo would otherwise yield *no* sink bean and an unrelated startup failure).
- Sends are async and at-least-once. `flush()` is what confirms a broadcast delivered anything; the
  delivery tally is a `ThreadLocal` because the sink is a singleton shared by concurrent broadcasts.
- Topics `<stream>.raw` are auto-created from `StreamType` by `KafkaTopicsConfig` (driver-keyed: 20
  partitions, session-keyed: 1), and `broadcast.clock` with one partition. The processor fails with
  `MissingSourceTopicException` on a broker that has none of them, so start replay before it.
- The `AFTER_TIMELINE` streams go out only when the timeline ran to its end. Two checks decide it:
  the cancellation flag (`stop`, `forceRelease`) and the interrupt flag (`shutdownNow` on context
  close sets no cancellation flag, and `replay` swallows the interrupt and returns as if the timeline
  were over). A run that ends with either flag set is `CANCELLED`, not `FINISHED`. The results go
  through `emit` like any record, stamped with the playhead, or with the session start on an empty
  timeline.
- A stint is placed at the start of the first lap on its tyre (`RawEvent.stintFirstLap`), so the new
  tyre appears as the car leaves the pit lane. `lap_start` names that lap in most sessions, but the
  in-lap before it in Monaco 2023 and 2026, so `StintTimeResolver` picks the one of `lap_start` and
  `lap_start + 1` that `laps.is_pit_out_lap` flags. After stops on two laps in a row both are flagged,
  and one out-lap goes to one stint. Where `lap_start` names the out-lap in most stints of the session, an
  out-lap that the next stint names belongs to that one, unless the lap after it is an out-lap too. The stint
  before then had no stop (Sepang 2026). Two stints of one driver with the same `lap_start` still give one
  `PIT_STOP` too many (cars 11 and 81 there). Read `stintFirstLap`, never `lap_start`, downstream.
- `stintPitStop` is `false` when neither `lap_start` nor the lap after it is an out-lap, or when the
  out-lap after `lap_start` belongs to the next stint. `FeedMapper` writes no `PIT_STOP` in either case. In
  the first case OpenF1 split a stint where no car went through the pit lane (the suspended starts of Spa
  2025 and the Miami sprint 2025). A red flag is not this case: OpenF1 flags the laps out of the pit lane
  after it as out-laps. `null` (no laps on record, or an older record) still gives a `PIT_STOP`.
- `replay.telemetry` (`boolean`, default `false`) keeps `car_data` and `location` out of the merge.
  A run keeps the value it started with. Kafka keeps the two topics for `replay.telemetry-retention`
  (`6h`) only; `spring.kafka.admin.modify-topic-configs=true` applies it to topics that already exist,
  so a hand-set `retention.ms` on them is overwritten when replay starts.
- `playhead` is the greatest `eventTime` among the timeline records the sink took, set after `emit`
  returned: a record the stop refused does not move it. A greatest, not a latest: a lap with no
  `date_start` is stamped with the session start and must not pull the clock back. The tick on
  `broadcast.clock` is continuous instead: anchor plus scaled wall time, never past the next record.
  Ticks stop with the timeline, so the last tick comes before the last record.
- `runId` is minted inside `sessionLock.compute`, truncated to milliseconds and never equal to or
  older than the previous run of that session (`nextRunId`). Two starts in one millisecond, or a clock
  stepped back, would otherwise let an older run's records pass as the newer one's. The previous id
  lives in memory only: after replay restarts, a clock stepped back can still mint an older id.

### Processor invariants

- The roster is re-keyed to the **driver number alone**, not to the composite key. `position.raw` is
  keyed that way, so any other key puts the two on different partitions, in different tasks, with
  different store shards - and the row never gets a name. `TopologyTestDriver` cannot see this
  (single partition); `ProcessorTopologyIT` drives all twenty on a real broker.
- The store key and the key of a `leaderboard.enriched` record are `"<sessionKey>:<driverNumber>"`,
  built only by `DriverKey`. Two sessions can be on air at once, and a driver number alone would
  collapse them into one row.
- One record is handled in a fixed order: the run epoch first (older is dropped, newer resets the
  key's state), then the per-type watermark, then the fields. A record refused by a watermark, or one
  that changes nothing, re-forwards the row already held at the same `version`, so a row lost between
  the changelog and the topic recovers on the next record for that driver.
- Every record read forwards **at most one** row, so the topic cannot outgrow its own input in a run
  with no processor restart. `version` grows only when a field of the row changes.
- No custom `TimestampExtractor`. On event time the roster snapshot sits an hour after the first
  position records, and the merged task would hold it back by exactly that.
- Nothing in the topology throws on a record that deserialized but carries a field this build cannot
  read: `Payloads` returns `null` instead, and the record is logged and dropped. An exception in a
  processing node goes to `processing.exception.handler`, whose default kills the stream thread. The
  dead-letter topic `processor.dlt` covers deserialization only.
- The store is in memory with a changelog (`processor.store-type` switches to RocksDB). Every restart
  therefore restores from the changelog, which is what `ProcessorRestoreIT` exercises.
- `lastLap` is the duration of lap `N-1`, published only when the held lap really is the one before:
  a `laps` record is stamped with the start of the lap it opens and carries that lap's own time.
  The sectors, mini-sectors and speed traps of lap `N-1` come out with it, all at once (`LapReveal`).
  `stints.lap_end` says when a driver will pit and is read nowhere.
- The session branch runs in one task. `laps` is re-keyed by session onto `session-laps` (one
  partition), because the best lap of a session needs the laps of every driver. The `session-state`
  store holds two kinds of value (`SessionStoreValue`): the session under `"<sessionKey>"` and a
  driver's lap history under `"<sessionKey>:<driverNumber>"`.
- Watermarks of the session branch: `weather` strictly newer; `race_control` no older, because it
  stamps to the second and one second can hold several records; `laps` a later lap number. Every
  record read forwards at most one `SessionState`, and `version` grows only when a contract field
  changes.
- A session is a race when its `race_control` records carry `lap_number`; practice and qualifying
  carry none. The qualifying part is the union of the windows `STARTED -> ABORTED | FINISHED`; the part
  lengths and knock-outs come from `processor.qualifying.regulations`. The `sessions` record gives the year
  and the name; the entry with the greatest `from-year` not after that year applies.
  Until that record arrives the newest `Qualifying` rules apply, and a late one recounts the clock. A
  session name with no rules has no clock and no knock-out.
- Race control deletes a lap by its time. A deletion names the lap of that driver whose time matches
  within a millisecond, and waits in `pendingDeletions` until that lap opens. A deleted lap and an
  out-lap never count towards a best.
- `broadcast.clock` is opened by `SessionTopology`, not by `RawSources`: it is not a `StreamType` and
  is read once. `processor` reads it with its own serde and ignores the `__TypeId__` header replay
  sets. Sector 3 of a lap never opens on a tick: the next lap starts about 0.45 s before sector 3
  ends, so the lap record opens it.
- After an upgrade the old `driver-state` changelog still reads, because the serde ignores unknown
  fields. A field the old state does not carry comes back `null`: `heldLap` costs one lap with no
  `lastLap`, and `stintFirstLap` (old name `stintLapStart`) holds the tyre age at the age it was fitted
  at until the next stint. A `stints` record written before `stintFirstLap` gives the same frozen age
  and a `PIT_STOP` with no lap.

### Read-model and stream invariants

- Redis holds eight keys per session: `lb:{key}` (row per driver), `lb:{key}:ver` (its version),
  `lb:{key}:run` (the run marker), `lb:{key}:state`, `lb:{key}:results`, `lb:{key}:feed`,
  `lb:{key}:laps` and `lb:{key}:laps:ver`. One marker guards all of them: `marker.lua` is prepended
  to every apply script and asserts it got all eight keys. Each script answers `NEW_RUN`, `APPLIED`
  or `REFUSED`: a newer `runId` wipes every data key of the session first, an older one is refused,
  an equal `version` is written only when the body differs. `SET` drops a key's TTL, so the marker is
  raised with `KEEPTTL` and the expiry is set again after a write. The keys of one session are not
  in one hash slot, so Redis Cluster is not supported.
- The feed is a sorted set scored by `eventTime`, the member is the JSON of the event, capped at the
  latest 1000; `ZADD NX` is the whole deduplication. It holds only because `FeedEvent` is
  deterministic: the same record after a processor restart gives the same JSON. A snapshot carries the
  latest `serving.stream.feed-snapshot-size` (100) events.
- `resetSession` raises the run marker rather than deleting it: the unread tail of the old run would
  otherwise put its rows back. The raised marker is the old run plus 1 ms, so a new run exactly 1 ms
  newer than the old one is refused.
- `LeaderboardStream` fans rows out under one lock per session. A subscriber is registered **before**
  the store is read, so a row applied in that window can be duplicated but never lost; until its own
  snapshot goes out it collects rows in its own backlog rather than receiving a delta first. A
  session's entry is never removed from the map - `subscribe` takes the entry before the lock, and a
  removal in between would leave a viewer in an entry no fan-out reaches.
- One fan-out carries every frame: `snapshot` (rows, state, feed, results, laps), `delta`, `session`,
  `feed`, `results`, `laps` and `status`. A `NEW_RUN` from any listener, and `POST .../restart`,
  send one composite `snapshot`, so everything of the old run leaves the screen in one frame. The
  client keeps a `session` or `results` only if its `(runId, version)` is not older, and drops a
  `feed` frame of an older run.
- `status` carries `playhead` and `speed`. It goes when the phase or the playhead changed (read at
  most once per `serving.stream.status-interval`, and replay's answer is cached for half of it), and
  once right after each subscriber's snapshot, or a viewer of a finished session would never get a
  playhead. On a sparse timeline (before the start, between qualifying parts) the playhead stands
  still and no `status` goes for several seconds.
- The stream never starts a broadcast. Only `GET /api/sessions/{key}/leaderboard` does. In a stream
  frame `IDLE` reads as `stopped`, and an unreachable replay as `unavailable`.
- `serving.sessions.scheduled-laps` gives the race distance: `by-session` by session key, else
  `by-circuit` by circuit and session name (Monte Carlo `Race`: 78). The data cannot: lap 79 is the
  leader's lap after the chequered flag, so the counter shows `min(leaderLap, scheduledLaps)`.
- `SseEmitter` gets an explicit timeout (`serving.stream.emitter-timeout`) because the container's
  own async timeout is 30 s, and a comment-ping goes out every 15 s.

## Conventions

- **Jackson 3** — imports are `tools.jackson.databind.*`, not `com.fasterxml.jackson.*`. Its
  methods do not declare checked `IOException`.
- Spring Boot 4 starter names: `spring-boot-starter-webmvc`, `spring-boot-starter-kafka`.
- `common` exposes its beans through `StorageAutoConfiguration` (registered in
  `META-INF/spring/...AutoConfiguration.imports`), so modules get `BlobStore`, `StorageKeyBuilder`,
  `TelemetrySerializer` and `SessionIndexReader` from the dependency alone — no component scan of
  `common`'s packages, and every bean is `@ConditionalOnMissingBean`.
- Records for data/DTOs, constructor injection, tabs for indentation.
- Javadoc explains **why** — see the Javadoc section below.
- Errors that would corrupt the archive (a half-written blob, a truncated stream) are rethrown, not
  logged, so the session fails and resumes cleanly instead of being checkpointed as complete.

## Frontend style

The dashboard has one visual language, set in `frontend/src/styles.css`. A new block follows it; it
does not bring its own.

- **Colours come from the tokens on `:root`** (`--red`, `--panel`, `--panel-2`, `--panel-3`, `--line`,
  `--text`, `--muted`, `--faint`, `--purple`, `--green`, `--yellow`, `--orange`, `--blue`, `--loss`).
  No new hex value in a component or a rule. Red is the one loud colour. Timing colours mean what the
  broadcast means: purple the best of the session, green the driver's own best, yellow slower. Team
  colours come from the row (`teamColour`), never from a table of their own. Dark only.
- **Corners are cut, not rounded.** Buttons, chips and badges take `clip-path: var(--chamfer)` or
  `var(--chamfer-small)`; panels cut their top right corner. No `border-radius`, except on a thing
  that is round in life (the tyre mark). A clip cuts an outline, so focus on a clipped control is an
  inset ring (`box-shadow: inset 0 0 0 2px var(--text)`).
- **Type:** `--font` (Titillium Web) for words, `--mono` (JetBrains Mono, tabular figures) for every
  time, gap, lap and number that changes on air. Headings are upper case, heavy italic, letter-spaced.
- **Reuse the classes:** `.btn` (`.btn-primary`, `.btn-ghost`, `.btn-small`, `.btn-icon`), `.chip`
  with `aria-pressed` for a filter, `.badge-*`, `.type-tag`, `.empty-note` for "nothing yet",
  `.block-failed` is `BlockBoundary`'s. A new class is named after its block (`.track-map-*`).
- **A block draws no title of its own.** `DashboardLayout` draws the panel head from `BLOCK_TITLES`,
  and the head is the drag handle: a button there would start a drag. A block's own controls go in
  its body (a corner toolbar, a filter row).
- **Nothing on air moves the layout.** A value that changes during a broadcast sits in a box of fixed
  width with `white-space: nowrap`; a table that grows sideways scrolls inside its block, with the
  key columns sticky. Motion is a transition or the Web Animations API and stops under
  `prefers-reduced-motion`.
- **Every width works.** A block is drawn from about 300 px wide to a full screen, side by side,
  stacked and under phone tabs; size it with `ResizeObserver` on the block, not with the window.
- **Text:** English, short; a status reads like the broadcast (`ON AIR`, `TRACK MAP NOT AVAILABLE YET`).

## Javadoc

Write for the next person who opens the file.

- Start with the responsibility of the class or the method. One or two sentences. Then add only
  what the signature does not say: ordering, failure handling, thread safety, and the OpenF1 quirk
  that forced the design.
- Do not restate the signature in prose. A field or a getter with an obvious name needs no Javadoc.
- No poems. History, rejected options and phase plans belong in `docs/`, not in the source.
- **Cite no internal document.** `docs/` is gitignored, so ADR numbers, `DESIGN-*` and
  `ARCHITECTURE` names and `§` references point at nothing for a reader of the repository. State
  the rule itself: write "one broadcast per session", not "one broadcast per session (ADR-0010)".
- Describe what the code does today. Promise nothing the class cannot do: no future phase, no
  planned replacement, no guarantee the method does not hold. Name the limit — "at-least-once", not
  "delivered once".
- A seam is described by its present job ("the read-model behind an interface"), not by the plan
  for it.

## Commit messages

`.github/git-commit-instructions.md` governs, and it is strict. Single line,
`<type>: <concrete action>`, describing only what the diff literally changed. Effect/marketing words
("optimized", "improved readability", "for performance") are forbidden unless the diff itself backs
them (a cache with a TTL, an index, a benchmark). Behavior-neutral changes must say so, e.g.
`chore: reformatted OrderService, no behavior change`.

## Docs

`docs/` is gitignored, so it is local only, but it holds the design record: ADRs (*why*), the
architecture spec (*how*), a design document per phase, and guides.
Read the relevant document before non-trivial work. Do not cite it from the code.

A task handed to agents has one package, `docs/plans/<task>/`: `README.md` (start here: state of the
code, what to read per task, open questions), `BRIEF.md` (rules for every agent), `DESIGN.md`,
`PLAN.md`, `reports/`. The track map is `docs/plans/track-map/`. Worktrees have no `docs/`: read it
by the absolute path of the main tree.
