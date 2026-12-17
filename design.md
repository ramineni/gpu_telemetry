# Elastic GPU Telemetry Pipeline: Design

## Context

Interview assignment. The folder holds only the brief (PDF) and a sample CSV, so this is a greenfield Go project. The result must be a Git repository with source, unit tests, Dockerfiles, Helm charts, a generated OpenAPI spec, a README and a record of AI use.

**What the CSV shows**
- 2,470 rows: 247 GPUs on 31 hosts, with 10 metrics per GPU.
- `gpu_id` is only 0-7 and repeats on every host, so **`uuid` is the GPU identifier** in the API.
- `container`, `pod` and `namespace` are always empty, so they must be optional.
- At about 1.1 MB, the file exceeds the Kubernetes ConfigMap limit (1 MiB), so it ships inside the streamer image.

## Problem

An AI cluster's GPUs emit a continuous stream of readings (utilisation, temperature, power, memory). Operators need them stored reliably and queryable per GPU and time window.

Writing straight to a database ties streamers to its speed and uptime. A queue between them lets each side scale, slow down or fail independently. The brief requires that queue to be custom-built.

## Goals

1. **Custom message queue** as a service, with no existing MQ product underneath.
2. **Elastic:** scale streamers and collectors between 1 and 10 at runtime, without restarting other components.
3. **No loss of acknowledged messages on a process or pod crash.** Delivery is at-least-once, and the database discards duplicates.
4. **Stable under pressure:** bounded memory and disk; a slow database causes backpressure, not crashes.
5. **REST API:** list GPUs; query a GPU's telemetry in time order with inclusive `start_time` / `end_time`.
6. **Deployable** with one Helm command.
7. **Verifiable:** unit tests, coverage and OpenAPI generation through the Makefile.
8. **Observable:** structured logs, health checks and Prometheus metrics.
9. **AI use documented** as we go, including prompts and where they fell short.

### Not in scope
Broker replication, exactly-once delivery, global message ordering, authentication, a UI, and multiple topics or consumer groups.

## Future Goals

- **Flush interval setting** for the broker log: flush every second instead of every batch, trading about a second of messages on a machine crash for lower latency. See [Performance](#performance).
- **Drop the oldest messages when every broker is full**, instead of backpressure, so the latest readings are kept. A broker would delete its oldest segment (16 MiB, about 35,000 messages) and count the loss in a metric.
- **Broker replication**, so messages survive permanent loss of a broker's disk.
- **Autoscaling on queue backlog** (for example KEDA) instead of CPU.
- **Highly available PostgreSQL**, or TimescaleDB / ClickHouse at larger volumes.
- **Multiple topics and consumer groups**, for example a separate alerting consumer.
- **Security:** TLS between services, API authentication and rate limits.
- **Aggregations:** averages, maximums and downsampled history.
- **Live GPU source** (DCGM exporter) in place of the CSV.

## High-level architecture

```
 CSV (in image)
      |
 +-----------+  publish   +--------------------+  fetch / ack  +------------+
 | Streamers | ---------> | Brokers (3)        | <------------ | Collectors |
 |   1-10    |   gRPC     | each: disk log+PVC |     gRPC      |    1-10    |
 +-----------+            +--------------------+               +-----+------+
                                                                     | batch insert
                                                                     v
                         Client --REST--> API Gateway (2) ---> PostgreSQL
```

| Component | Kubernetes kind | Responsibility |
|---|---|---|
| Streamer | Deployment, 1-10 | Read CSV, stamp current time, publish batches in a loop |
| Broker | StatefulSet, 3, one volume each | Accept, store, lease and redeliver messages |
| Collector | Deployment, 1-10 | Fetch, validate, save, then acknowledge |
| API Gateway | Deployment, 2 | Serve REST and the OpenAPI spec |
| PostgreSQL | StatefulSet, 1 | Store GPUs and telemetry |

### Message flow
1. The streamer gives each reading a unique message ID and a timestamp.
2. It publishes a batch to one broker. On failure it retries on another broker **with the same IDs**.
3. The broker writes the batch to its log, flushes to disk, then acknowledges.
4. A collector fetches a batch under a time-limited lease.
5. The collector commits the batch to PostgreSQL, **then** acknowledges it.
6. If the collector dies first, the lease expires and the broker redelivers.

### Key design decisions

**Message queue**
- gRPC API: `Publish`, `Fetch` (long poll), `Ack`.
- Brokers are independent. Collectors fetch from **all** of them, so scaling needs no partition rebalancing.
- The log is split into segment files with checksums. A segment is deleted once fully acknowledged; a torn final record is truncated on restart.
- Concurrent publishes share one disk flush to keep throughput up.
- Acknowledgement progress is checkpointed. A restart may redeliver some messages, which the database ignores.
- At its disk limit a broker rejects publishes; streamers back off and try another.
- Storage sits behind a Go interface, leaving room for replication.

**Splitting work between streamers**
- Streamers discover each other through a headless Service and assign each GPU by consistent (rendezvous) hashing. The hash decides which **streamer** sends a GPU; which **broker** receives a batch is decided separately, by rotation. Details: [docs/streamer.md](docs/streamer.md).
- **A Deployment is enough; no StatefulSet needed.** Hashing needs only a unique ID per live pod (its IP, from the Downward API) and the current peer list (DNS). Streamers keep no disk state, so a replacement pod can have a new identity. Brokers differ: each must get its own disk back, so they are a StatefulSet.
- A streamer starts sending once its own IP appears in the peer list. If a DNS lookup fails, it keeps the last known list.
- `kubectl scale` therefore works without restarts. Until every streamer sees the new peer list (DNS caching can take roughly 30 seconds or more), a GPU may be sent twice or skipped. This is simulated data, and the README will say so.

**Storage** (tables, keys and queries: [docs/database.md](docs/database.md))
- `gpus`: one row per UUID, upserted by collectors.
- `telemetry`: primary key `(gpu_uuid, ts, metric_name)`, which both removes duplicates and serves the time-ordered query.
- Invalid messages are logged, counted and acknowledged, so one bad message never blocks the queue.
- An hourly scheduled job deletes readings past a configurable retention (default 24 hours).
- Default rate is one full CSV pass every 10 seconds, about 21 million rows a day. The interval is configurable.

**API**
- `GET /api/v1/gpus`
- `GET /api/v1/gpus/{uuid}/telemetry?start_time=&end_time=&limit=&cursor=`
- Times are RFC 3339. Bad input returns 400, an unknown GPU 404, an unreachable database 503.
- Both lists are paged so one request cannot exhaust memory; following `next_cursor` returns every entry. Details, errors and settings: [docs/api.md](docs/api.md).
- Built with Huma, which generates OpenAPI 3.1 from the Go types, so the spec cannot drift from the code.

### Behaviour under failure

| Failure | Result |
|---|---|
| Streamer dies | Others take over its GPUs |
| Collector dies | Its leased messages are redelivered |
| Broker pod dies | Publishing continues elsewhere; its unread messages wait for restart |
| Broker disk is lost | **Its unread messages are lost** (accepted; see Future Goals) |
| PostgreSQL is down | Brokers buffer up to their disk limit, then apply backpressure; the API returns 503 |

## Design Considerations

These apply to the message queue. The data is telemetry: one late or missing reading matters little, because the next one follows. We therefore favour **availability over consistency** and **latency over durability**. Where the simpler choice is good enough for now, the faster one is listed under Future Goals.

### Scalability

- **Brokers scale by adding instances.** They are independent and share no state, so there is no data to rebalance. Clients find a new broker through DNS (checked every 5 s, plus DNS caching).
- **Collectors scale at any time.** They lease messages from every broker, so nothing is reassigned when one joins or leaves.
- **Headroom:** the peak target is 25,000 messages/s (11 MB/s), about 8,000 per broker across three.
- **Tradeoffs:**
  - No ordering per GPU; the API sorts by timestamp.
  - Before removing a broker, let collectors empty it. Messages it has confirmed but nobody has read exist only on its disk. (A publish that *fails* is not affected: the streamer retries it on another broker.)

### Performance

- **Batching:** messages travel in batches, and publishes that arrive together share one disk flush.
- **A publish is confirmed after the disk flush.** A typical append takes about 4 ms, which is small next to a reading every 10 s.
- **Faster option, for later:** confirm first and flush every second. This measured 0.12 ms.
- **Tradeoff:** we accept about 4 ms per publish for now, and in return a machine crash loses no confirmed messages. The faster option could lose about the last second on that broker.

*Measured on the disk log only: Apple M5, 100-message batches, about 8,000 messages/s. Cloud disks will differ.*

### Availability

- **Any live broker accepts any message.** If one fails, streamers retry on another with the same message IDs. There is no leader election or quorum to wait for.
- **A failed collector's messages are redelivered** when its 30 s lease expires.
- **The disk log absorbs database outages:** about 8 hours of backlog at the default rate, but only about 5 minutes at peak.
- **When every broker is full, backpressure slows the streamers.** Real GPUs do not slow down, so the newest readings are missed until space frees up. Dropping the oldest instead would suit live monitoring better, and is a future goal because it only matters in very long outages.
- **Tradeoffs:**
  - Delivery is at-least-once, so duplicates occur; the database key discards them.
  - Without replication, a failed broker's unread messages wait for its return, and are lost if its disk is lost.
  - PostgreSQL is a single instance and remains the main single point of failure.

## Repository layout (in `/Users/vellanki/Documents/code`)

```
cmd/{streamer,broker,collector,gateway}/   entry points (gateway also prints the OpenAPI document)
cmd/{migrate,retention}/                    database setup and the hourly delete
test/system/                               streamers, brokers, collectors and PostgreSQL together
proto/mq/v1/                               queue API definition
proto/telemetry/v1/                        the Reading message that streamers send
internal/mq/{wal,broker,client}/           custom queue
internal/{streamer,collector,api,store}/   component logic, DB access, migrations
internal/{config,observability}/           shared config, logs, metrics
data/                                      sample CSV
deploy/docker/  deploy/helm/  deploy/kind/   Dockerfile, chart, local cluster (docs/deployment.md)
api/openapi.yaml                           generated spec
test/system/  test/chart/                end-to-end tests; checks of the chart
design.md  docs/AI_USAGE.md  README.md  Makefile
```

## Build order

0. **First, then stop for review:** run `git init` in `/Users/vellanki/Documents/code`, save this document there as `design.md`, and add a `.gitignore` covering `.DS_Store` and the assignment PDF. No commit and no application code until you say to continue.
1. **Bootstrap:** Go module, Makefile, linting, and `AI_USAGE.md` (starting with this conversation's prompts).
2. **Queue:** disk log, then broker leasing, then gRPC server and client. Built first because it carries the most risk.
3. **Storage and collector.**
4. **Streamer**, including peer discovery.
5. **API Gateway** and OpenAPI generation.
6. **Docker and Helm.**
7. **System tests, benchmark, README.**

Each step lands with its unit tests and an `AI_USAGE.md` entry. Commits happen only with your go-ahead.

**Prerequisite:** Go 1.27.5. From step 6 on: a container runtime (Colima), kind, kubectl and Helm, installed with Homebrew after approval.

## Verification

- **`make test` / `make coverage`:** unit tests with the race detector, plus a coverage report. Focus on log recovery after a torn write, lease expiry, duplicate handling and inclusive time bounds.
- **`make openapi`:** regenerates the spec; a check fails if the committed copy is stale.
- **`make bench`:** measures broker throughput against about 25,000 messages/s (11 MB/s), which is 10 streamers each sending the full file every second.
- **`make kind-up deploy`:** installs the stack on a local cluster. Then:
  1. `GET /api/v1/gpus` returns 247 GPUs.
  2. Telemetry is time-ordered, and the filters include both boundaries.
  3. Scale streamers and collectors 1 → 10 → 2 while data keeps flowing.
  4. Delete a collector and a broker pod under load; every acknowledged reading is in the database exactly once, matched by GPU, time and metric.
  5. Stop PostgreSQL briefly; the backlog grows, then drains on recovery.
