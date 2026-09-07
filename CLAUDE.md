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
- Cut every word that can go. Short word over long.
- No stock metaphor. No figure of speech seen in print.
- Banned and worth obeying: leverage, robust, seamless, utilise, tackle, combat, key as an
  adjective, deliver (except records to Kafka, where delivery is the Kafka term), drive (except
  cars).
- Keep the project's own nouns: manifest, index, bucket, meeting, session, stream, tape, chunk,
  part, broadcast, sink, stint, lock, tally. Each has one meaning here, so each is a name, not
  jargon.
- No preamble, no summary of what you are about to do, no restating the request.

This is a style rule, not a scope rule. It shortens the prose, not the work. A report you asked for
stays complete.

### 2. Check the current docs before analysis or implementation

This stack is newer than any model's memory: Java 25, Spring Boot 4.1.1, Jackson 3.1.5
(`tools.jackson.*`), kafka-clients 4.2.1. Package names, starter names and defaults moved between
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

An F1 telemetry streaming platform built as a learning project: historical OpenF1 sessions are
downloaded once into a local archive, then *replayed* as if live through Kafka into a stream
processor and a browser dashboard. Everything is driven from the archive — there is no live data
source.

Maven multi-module, Java 25, Spring Boot 4.1.1. Modules today: `common`, `loader`, `replay`,
`serving`, plus `frontend` (Vite + React, not a Maven module). `processor` is designed but not yet
created.

## Build & run

```bash
./mvnw clean install                       # build all modules (mvnw.cmd from PowerShell)
./mvnw test                                # all tests
./mvnw -pl replay -am test                 # one module (-am also builds common)
./mvnw -pl replay test -Dtest=KWayMergerTest
./mvnw -pl replay test -Dtest=KWayMergerTest#methodName

docker compose up -d                       # Kafka (:9092) + kafka-ui (:9090) + Postgres (:5432)

./mvnw -pl loader spring-boot:run          # batch ingest: OpenF1 -> ./blob-store
./mvnw -pl replay spring-boot:run          # replay on :8081, waits for POST /replay/{sessionKey}
./mvnw -pl serving spring-boot:run         # read-model + REST on :8080
cd frontend && npm install && npm run dev  # dashboard on :5173, /api proxied to :8080
```

`loader` is a `CommandLineRunner`-driven batch job, gated by `loader.autorun` (default `true`):
every `@SpringBootTest` **must** set `loader.autorun=false`, or merely loading the context hits the
network. `replay` has the same gate but `replay.autorun` is **off** by default since phase 3 - the
broadcast is triggered over REST by a viewer opening a cold session; set it to `true` to broadcast
the configured session on boot instead. `serving` is a plain server and starts no work on its own,
but its Kafka listeners do: tests set `spring.kafka.listener.auto-startup=false`.

Working directory matters: `blob-store.local.root-directory` and `logging.file.name` are relative,
and the archive lives at the repo root's `./blob-store`. Launch from the repo root, or override
`--blob-store.local.root-directory=<path>`.

Useful overrides: `--replay.sink=console` (print instead of producing), `--replay.speed=25`
(25x real time), `--replay.session-key=9094`, `--ingestion.meeting-key=1210`.

## Architecture

Two planes, joined only by the archive:

**Batch — `loader`.** Walks OpenF1 (`api.openf1.org/v1`) meeting by meeting, session by session,
and writes gzipped JSONL into `BlobStore`. Ordering is fixed (ADR-0012): catalogue → `drivers` →
light streams → results → heavy streams (`car_data`, `location`) → `_manifest.json` last.

**Stream — `replay`.** Reads a session's manifest, opens each stream as a lazy sorted tape,
k-way-merges them by event time, paces the merged stream against the wall clock, and produces each
record into `<stream>.raw` in Kafka.

**Read — `serving`.** Consumes `position.raw` and `drivers.raw` with two plain `@KafkaListener`s
(group `serving`), keeps the read-model in Postgres behind `LeaderboardStore`, and serves
`/api/sessions[/{key}/leaderboard]`. Opening a cold session resets its read-model and triggers the
broadcast over `POST /replay/{key}`. The dashboard polls once a second - `position` carries 300
records per race, so that matches the source.

Downstream (designed, not built): `processor` (Kafka Streams + state store → `leaderboard.enriched`),
after which serving's two listeners collapse into one, the read join disappears, polling becomes
WebSocket deltas and Redis replaces Postgres in the hot path.

### The three core contracts

1. **`StreamType`** (`common`) — the catalog of every OpenF1 stream: its id (= file/dir name and
   Kafka topic prefix), partition key (`driver_number` vs `session_key`), timestamp field, whether
   it is chunked, and its `Role`. Loader and replay both read this instead of hard-coding endpoint
   names; adding a stream starts here.

   `Role` encodes the central finding about OpenF1 timestamps and drives replay's whole strategy:
   - `TIMESERIES` — record carries its own time in `timestampField`; merged straight by time.
   - `DERIVED_TIME` — no timestamp, but reconstructable. Only `stints`, whose moment is
     `laps[lap_number == lap_start].date_start` (`StintTimeResolver`); materialized into an
     `InMemoryTape` and merged alongside the timeseries.
   - `STATIC` — roster/aggregate data with no event time; emitted once as a snapshot stamped with
     the session start *before* the broadcast begins.

2. **`SessionManifest`** (`_manifest.json`, v1) — per-session descriptor written **last** with
   `ingest.complete=true`; it is the source of truth for one session and the resume checkpoint.
   Per-stream entries carry record/byte counts plus either a single `file` or a `chunks` list, all
   **relative to the session directory**. `SessionIndex` (`index/sessions.json`) is a derived,
   rebuildable cache mapping `sessionKey` → archive path for listing and resolution.

3. **`RawEvent`** (`common`) — the Kafka envelope: `sessionKey`, `driverNumber` (null for
   session-keyed streams), `type` (= `StreamType.id()`), `eventTime`, and the untouched OpenF1
   record as `payload`. The processor branches on `type`, not on the topic.

### Archive layout

```
blob-store/f1-telemetry-raw/
  .lock                                        # whole year ingested
  index/sessions.json
  year=2023/meeting=1210_monaco_grand_prix/
    .lock                                      # this meeting ingested
    session=9094_race/
      _manifest.json
      drivers.jsonl.gz  position.jsonl.gz  ...
      car_data/part-000.jsonl.gz  ...          # chunked, non-overlapping time windows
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
- Reruns are idempotent: `.lock` markers short-circuit completed buckets/meetings, and the
  manifest checkpoints per-stream progress within a session. Failure resumes rather than restarts.
- OpenF1 returns **404 "No results found" instead of an empty array** when a session has no data
  for an endpoint (e.g. `intervals` in practice); `ApiRetriever` maps that to `List.of()`.
- Streams are written sorted by event time — that is replay's Stage 0 precondition.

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
  partitions, session-keyed: 1).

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
