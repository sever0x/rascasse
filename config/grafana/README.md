# Grafana

Two dashboards, both provisioned from files. Grafana stores nothing of its own that matters here:
delete the container, bring it back, and both dashboards return.

## Layout

```
config/grafana/
  provisioning/datasources/prometheus.yml   # the Prometheus data source, uid "prometheus"
  provisioning/dashboards/dashboards.yml    # points the provider at the folder below
  dashboards/pipeline.json                  # uid f1-pipeline
  dashboards/services.json                  # uid f1-services
```

The provider watches the folder, not a list of files. Any `.json` dropped in `dashboards/` becomes a
dashboard; it needs its own `uid` and `title`. A file removed from the folder removes the dashboard.

`docker-compose.yml` mounts both paths read-only, so Grafana cannot write back over them.

## Editing

Edit the JSON file, not the dashboard in the browser. A dashboard saved through the UI lives only in
Grafana's own database and is overwritten the next time the provider reads the folder.

Changes are picked up on a restart:

```bash
docker compose restart grafana
```

The provider also polls the folder on its own, but the restart is the only way to be sure a change
has landed.

## Where the numbers come from

Each service exposes Micrometer meters on `/actuator/prometheus`. Prometheus scrapes all three every
five seconds. The services run on the host rather than in compose, so `config/prometheus/prometheus.yml`
reaches them at `host.docker.internal:8080`, `:8081` and `:8082`.

Every meter carries an `application` tag - `opentelemetry-replay`, `opentelemetry-processor`,
`opentelemetry-serving`. The tag is added by a `MeterRegistryCustomizer` in each service, and both
dashboards select on it.

## F1 replay - pipeline (`f1-pipeline`)

Answers one question: are the records moving?

![The pipeline dashboard during a broadcast](../../assets/grafana-pipeline.png)

| Panel | Query | Reads as |
| --- | --- | --- |
| Consumer lag per service | `sum by (application) (kafka_consumer_fetch_manager_records_lag{topic!~".+_(raw\|enriched)"})` | zero means the consumer keeps up; a hump means it fell behind and caught up |
| Processor lag per input topic | the same gauge, split by topic, `.raw` topics only | which of the five input streams is behind |
| Rows a second reaching serving | `rate(kafka_consumer_fetch_manager_records_consumed_total{application="opentelemetry-serving"}[1m])` | rows of `leaderboard.enriched` the read model takes in |
| Records a second the processor writes | `rate(kafka_producer_record_send_total{application="opentelemetry-processor"}[1m])` | rows the processor produces |
| Stream threads alive | `kafka_stream_alive_stream_threads{application="opentelemetry-processor"}` | 2 while healthy - the value of `num.stream.threads` |
| Records a second replay sends | `rate(kafka_producer_record_send_total{application="opentelemetry-replay"}[1m])` | the pace of the broadcast |

The lag gauge is the per-partition one, not `records_lag_max`: the max reads NaN while a consumer is
idle, and a gap in a graph is not the same as a lag of zero.

The lag sum includes the processor's restore consumer, which is what the pause right after a
processor restart looks like. The panel beside it counts input topics only.

## F1 replay - services (`f1-services`)

Answers a different question: is a service in trouble?

![The services dashboard, a broadcast and the quiet after it](../../assets/grafana-services.png)

A `Service` variable sits at the top, filled by `label_values(process_uptime_seconds, application)`.
Every panel matches `application=~"$service"`, so one page covers all three services or any one of
them.

| Panel | Query | Reads as |
| --- | --- | --- |
| Heap in use | `sum by (application) (jvm_memory_used_bytes{area="heap"})` | a sawtooth is the collector working; the floor of the sawtooth is the number to watch |
| Time spent in GC pauses | `sum by (application) (rate(jvm_gc_pause_seconds_sum[1m]))` | seconds of pause per second of wall clock, shown as a percentage |
| CPU per service | `process_cpu_usage` | share of one machine, 0 to 1 |
| Uptime | `process_uptime_seconds` | a straight climb; a drop to zero is a restart |
| Kafka send failures and retries | `rate(kafka_producer_record_error_total[5m])`, `rate(kafka_producer_record_retry_total[5m])` | both belong on zero |
| Redis commands a second | `sum by (db_operation) (rate(lettuce_seconds_count[1m]))` | `EVALSHA` is the apply script: one call per row written to the read model |
| Redis command latency | `rate(lettuce_seconds_sum[5m]) / rate(lettuce_seconds_count[5m])` | the average, not a percentile |
| HTTP requests a second | `rate(http_server_requests_seconds_count{uri!~"/actuator.*"}[1m])` | request rate by service, mapping template and status |

## Traps

**A dot in a PromQL string needs a character class, not a backslash.** PromQL reads `\.` inside a
quoted string as an escape sequence, does not know it, and refuses the whole query with
`unknown escape sequence U+002E '.'` before it ever looks at the regex. Both dashboards use `[.]`.

**Every Kafka topic label arrives twice.** `/actuator/prometheus` exports the same measurement under
`topic="position.raw"` and `topic="position_raw"`, with the same `client_id` and the same partition.
A query that sums without filtering reads double. The pipeline dashboard drops the underscored
copies with `topic!~".+_(raw|enriched)"`; the per-topic panel keeps only `topic=~".+[.]raw"`.

**`http_server_requests_seconds` and `lettuce_seconds` are summaries, not histograms.** They carry no
buckets, so `histogram_quantile` has nothing to work with. Use `rate(_sum) / rate(_count)` for an
average and the `_max` gauge for the peak.

**Dividing two rates gives NaN when nothing happened.** Zero over zero. The Redis latency panel ends
with `> 0`, which drops those series, because a comparison against NaN is false.

**The actuator paths are excluded from the HTTP panel.** Prometheus scrapes them every five seconds
and would outweigh the real traffic on every service.

**`No data` is not zero.** A panel says `No data` when the metric does not exist at all. Replay's
producer meters appear only after its first broadcast, because Spring Kafka creates the producer on
the first send, so that panel is empty on a freshly started replay that has not been asked to play
anything.

## What a broadcast looks like

Measured on session 9094 (2023 Monaco race) at `replay.speed=25`, three services on the host:

| | |
| --- | --- |
| Broadcast length | ~6 minutes for a 2h56m timeline |
| Records a second replay sends | ~2900 |
| Redis `EVALSHA` a second | ~135 |
| Heap peak, any service | ~100 MiB |
| Time in GC pauses, replay | below 0.3% |
| CPU, any service | below 5% |
| Kafka send errors and retries | 0 |
| `EVALSHA` latency | ~0.5 ms |
| `HGETALL` latency | ~1.5 ms |

The gap between 2900 records a second going in and 135 rows a second coming out is the processor
dropping records that change no field of a row.

After the broadcast ends the processor's heap goes flat - nothing is allocated, so nothing is
collected - while replay and serving keep a small sawtooth. That sawtooth is the status poll on the
HTTP panel.

The HTTP panel holds a constant rate against replay's `/replay/{sessionKey}` even with no broadcast
running. `LeaderboardStream.tick()` walks every session entry it holds and reads replay's phase once
a second per entry, without checking whether that session has a subscriber, and an entry is never
removed from the map. The floor of that line is therefore the number of distinct sessions opened
since serving started, not the number of viewers.
