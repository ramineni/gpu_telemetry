# Database: tables, keys and queries

**Status: implemented: the writing side (tables, migration, collector, clean-up job) and the reading side (`ListGPUs` and `ReadReadings` in `internal/store`, served by the API gateway, see [api.md](api.md)).** The SQL has been run against PostgreSQL 17.12 by the tests in `internal/store` and `internal/collector`, and its size and speed were measured on an hour of generated data (see [Measured](#measured)). The tests that need a server run when `TELEMETRY_TEST_DATABASE_URL` is set and are skipped otherwise; `make test-db` runs them.

| Part | Where |
|---|---|
| Tables | `internal/store/migrations/`, applied by `cmd/migrate` |
| Saving readings, deleting expired ones | `internal/store` (`SaveReadings`, `DeleteReadingsBefore`) |
| Turning messages into rows | `internal/collector`, run by `cmd/collector` |
| Hourly delete | `cmd/retention`, run as a CronJob (chart comes with the Helm milestone) |
| Reading for the API | `internal/store/read.go`, served by `cmd/gateway` |

PostgreSQL has one writer (the collectors) and one reader (the API gateway, which queries it directly). The keys are chosen from the API's queries.

## What the API needs

| Request | Query | Served by |
|---|---|---|
| `GET /api/v1/gpus` | All GPUs, ordered by UUID | `gpus` primary key |
| `GET /api/v1/gpus/{uuid}/telemetry` | Does this GPU exist? (404 if not) | `gpus` primary key |
| Same request, with `start_time`, `end_time`, `limit`, `cursor` | One GPU, a time range, in time order, one page | `telemetry` primary key |

## What the sample data shows

- 247 GPUs on 31 hosts. Each `uuid` always has the same host, slot and model, so these belong in a GPU table and are not repeated on every reading.
- Each GPU reports 10 metrics, once each per pass.
- `container`, `pod` and `namespace` are always empty here. They describe the workload at that moment, so they belong to the reading.
- `labels_raw` repeats the other columns. Only the driver version, `instance` and `job` are new.

## Tables

```mermaid
erDiagram
    gpus ||--o{ telemetry : "has readings"
    gpus {
        text uuid PK "identifier in the API"
        smallint gpu_index
        text device
        text model_name
        text hostname
        text driver_version
        timestamptz first_seen
        timestamptz last_seen
    }
    telemetry {
        text gpu_uuid PK,FK
        timestamptz ts PK
        text metric_name PK
        float8 value
        text namespace
        text pod
        text container
    }
```

### `gpus`: one row per GPU

```sql
CREATE TABLE gpus (
    uuid           text        PRIMARY KEY,
    gpu_index      smallint    NOT NULL,   -- "gpu_id" in the CSV, 0-7 on each host
    device         text        NOT NULL,
    model_name     text        NOT NULL,
    hostname       text        NOT NULL,
    driver_version text,
    first_seen     timestamptz NOT NULL,
    last_seen      timestamptz NOT NULL    -- accurate to about a minute
);
```

- **`uuid` is the key everywhere:** in the API, in `gpus` and in every reading. There is no separate internal ID to look up.
- **Why not `hostname` + `gpu_index`?** The pair is unique in the sample, but it names a slot, not a GPU. After a hardware swap, two GPUs' histories would mix.
- **No unique key on `(hostname, gpu_index)`.** A replacement GPU takes the same slot with a new UUID, and must not be rejected.

### `telemetry`: one row per reading

```sql
CREATE TABLE telemetry (
    gpu_uuid    text             NOT NULL REFERENCES gpus (uuid),
    ts          timestamptz      NOT NULL,   -- set by the streamer, same on every retry
    metric_name text             NOT NULL,
    value       double precision NOT NULL,
    namespace   text,
    pod         text,
    container   text,
    PRIMARY KEY (gpu_uuid, ts, metric_name)
);
```

One GPU has one value per metric at any moment, so these three columns together form **one** primary key. **Their order matters**:

| Column | Job |
|---|---|
| `gpu_uuid` first | Jumps straight to one GPU |
| `ts` second | Range filter, with rows already in time order, so no sort |
| `metric_name` last | Tells apart the 10 metrics that can share a timestamp, and gives them a fixed order, which paging needs |

- **It also discards redelivered messages.** A retry carries the same GPU, time and metric, so the second insert does nothing.
- **The queue's message ID is not stored.** Two readings of one metric at the same microsecond would count as one, which is effectively a duplicate anyway.
- **No other index.** Each one would slow every insert, and neither the API nor the clean-up job needs one.
- **One row per metric,** like the CSV and the queue messages. A new metric needs no schema change.
- **`labels_raw` is not stored.** It would add up to 268 bytes per reading, mostly repeats. The driver version is kept in `gpus`; `instance` and `job` are dropped.

## How the API reads

**List GPUs**

```sql
SELECT uuid, gpu_index, device, model_name, hostname, driver_version, first_seen, last_seen
FROM gpus ORDER BY uuid;
```

**Telemetry for one GPU,** one page at a time. Each optional condition is added only when that parameter is present:

```sql
SELECT ts, metric_name, value, namespace, pod, container
FROM telemetry
WHERE gpu_uuid = $1
  AND ts >= $2                            -- start_time, inclusive; left out when there is a cursor
  AND ts <= $3                            -- end_time, inclusive
  AND (ts, metric_name) > ($4, $5)        -- cursor: last row of the previous page; only with a cursor
ORDER BY ts, metric_name
LIMIT $6;                                 -- limit + 1; the extra row means there is another page
```

- **Cursor, not `OFFSET`.** `OFFSET` rereads every skipped row, so later pages get slower. The cursor continues from the last row. **With a cursor, the `start_time` condition is left out.** The cursor row is already inside the range, so the row comparison alone gives the same rows (checked), and it lets PostgreSQL walk the index straight from the cursor. Repeating the time bound made it slower (0.9 ms against 0.14 ms for a one-hour range), and at times made it read the whole remaining range and sort it.
- **Page size:** default 1,000, at most 10,000. A GPU produces about 86,400 readings a day, so a full day is 87 pages at the default.
- **404 check:** needed only when the page is empty, because a reading cannot exist without its GPU. Then `SELECT 1 FROM gpus WHERE uuid = $1` decides: no row means 404, otherwise 200 with an empty list.
- **Paging during live inserts:** a reading that arrives late, with a timestamp before the cursor, is not seen by that run of pages.
- **Timestamps:** PostgreSQL keeps microseconds. The streamer truncates to microseconds, so inclusive boundaries match exactly.

## How collectors write

One transaction per batch, then the acknowledgement to the broker:

```mermaid
sequenceDiagram
    participant B as Broker
    participant C as Collector
    participant P as PostgreSQL

    B-->>C: Batch of messages
    Note over C: Logs and counts invalid messages, keeps the valid ones
    C->>P: BEGIN
    C->>P: Upsert GPUs, one row each, sorted by UUID
    C->>P: Insert readings, ignoring duplicates
    C->>P: COMMIT
    C->>B: Ack
```

```sql
INSERT INTO telemetry (gpu_uuid, ts, metric_name, value, namespace, pod, container)
SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::text[], $4::float8[],
                     $5::text[], $6::text[], $7::text[])
ON CONFLICT DO NOTHING;
```

- **GPUs are upserted in UUID order**, so two collectors cannot deadlock on each other's rows.
- **A GPU row is updated only with newer data,** and only if its details changed or `last_seen` is over a minute old. This avoids rewriting the same rows constantly, and stops a delayed message from restoring an old hostname.
- **Commit must wait for PostgreSQL's disk** (`synchronous_commit` stays on), because the broker may delete a message once it is acknowledged.
- **Rejected messages:** unreadable, missing fields, a value that is not a finite number, or a timestamp more than an hour ahead. The collector logs the message ID, the reason and a shortened payload, counts it in a metric, and acknowledges it with the rest of the batch.
- **A reading the database refuses by value** (SQLSTATE class 22, data exception, or 23, constraint violation) fails the batch's transaction. The collector then saves the batch one reading at a time, drops only the refused readings (counted as `db_refused` in `collector_messages_rejected_total`) and saves the rest. Other errors are not split: the whole batch is retried.
- **Why not leave a bad message unacknowledged?** The batch is acknowledged as a whole, so the good messages would be retried with it, up to 10 times, and end up in the broker's dead-letter log too.
- **Older than the retention period:** saved like any other, then removed by the next clean-up.

## Retention: scheduled deletes

Default retention is 24 hours: about 21 million rows, roughly **6.6 GB** including the index (measured: 323 bytes a row). A Kubernetes CronJob runs hourly and deletes expired readings, **one GPU at a time**:

```sql
DELETE FROM telemetry WHERE gpu_uuid = $1 AND ts < $2;   -- $2 = now minus retention
```

- **Why per GPU:** it uses the existing primary key, so no extra index on `ts` is needed. It also keeps each transaction small, about 3,600 rows per GPU each hour.
- **Safe to interrupt or repeat.** The next run picks up whatever is left. Runs never overlap (`concurrencyPolicy: Forbid`).
- **Space is reused, not returned.** PostgreSQL's autovacuum clears deleted rows so new ones can use the space. It is set to run more often on this table (at 5% changed rows instead of 20%).
- **`gpus` rows are kept,** so a GPU stays in the list after its readings expire. `last_seen` shows how old it is.
- **Tradeoff:** simpler than partitions, but more clean-up work for the database. If the job stops, the table keeps growing until the disk fills, so failed runs need an alert.

Switch to time partitions if the data volume grows well beyond the default rate.

## What a message holds

A streamer packs each reading into a `telemetry.v1.Reading` (`proto/telemetry/v1/telemetry.proto`) and sends it as the payload of a queue message. It carries the value, the time, and the GPU's details, so collectors keep the `gpus` table up to date from the data itself. The message ID is a separate field of the queue message and is not saved in the database.

**What the collector rejects.** One row the database refuses would fail the whole batch, on every retry. So the collector checks first, and a message that fails is logged, counted by reason in `collector_messages_rejected_total`, and acknowledged:

| Reason | Check |
|---|---|
| `unreadable` | The payload is not a `Reading` |
| `missing_field` | `gpu_uuid`, `metric_name`, `hostname`, `model_name` or `device` is empty |
| `bad_value` | The value is NaN or infinite, or `gpu_index` does not fit a `smallint` |
| `bad_timestamp` | The time is missing, invalid, or more than an hour ahead of the collector's clock |
| `bad_text` | A field is over 256 bytes or contains a NUL byte, which PostgreSQL refuses |

## Measured

PostgreSQL 17.12 on a laptop (Apple M5), with one hour of data at the default rate: 889,200 readings from 247 GPUs, random values. Real values are mostly whole numbers and a little smaller, and cloud disks are slower, so treat these as an order of magnitude.

| What | Result |
|---|---|
| Size | 323 bytes a reading: 118 for the table and 196 for the primary key. A day is about 21 million readings, **6.6 GB** |
| First page of one GPU, 1,000 rows, time range | 0.1 ms, index scan, no sort |
| Next page by cursor | 0.14 ms, index scan, no sort |
| Delete one GPU's expired hour (3,600 rows) | 1.7 ms, so the hourly run over 247 GPUs takes about half a second |
| Collectors saving the same 4 GPUs at once, 8 at a time | No deadlock (test) |

The key is about two thirds of the size, because the 40-character UUID is in every key entry. A shorter internal GPU ID would save roughly 1.4 GB a day (decision 1 below).

## Access

| Role | Rights | Connections |
|---|---|---|
| Migration | Owns the tables | 1, at install or upgrade |
| Collector | Read, insert and update data | Up to 4 each, 40 at 10 collectors |
| Clean-up job | Read `gpus`; read and delete `telemetry` | 1 |
| Gateway | **Read-only**, with a 5 s query timeout | Up to 10 each, 20 for both |

That is about 60 connections, under PostgreSQL's default limit of 100.

**How the rights are given.** Migration `00002_grant_access.sql` grants each role its rights on the two tables, for the roles `telemetry_collector`, `telemetry_gateway` and `telemetry_retention`. It skips a role that does not exist, so a development database with one user still migrates. Whoever sets up the server creates the roles with a login: the Helm chart does it when PostgreSQL first starts ([deployment.md](deployment.md#database-users)), and the rights were checked on a real cluster. A test (`TestAccessRolesGetOnlyTheRightsTheyNeed`) acts as each role and checks what it may and may not do. A new table needs its grants in the migration that creates it.

## Decisions

| # | Question | Decision | Cost we accept |
|---|---|---|---|
| 1 | How does a reading refer to its GPU? | By UUID | Roughly 1.4 GB a day more than a short internal ID |
| 2 | One row per metric, or 10 metric columns? | One row per metric | About 10 times more rows |
| 3 | How is old data removed? | Hourly scheduled deletes | More database clean-up than dropping partitions |
| 4 | Keep `labels_raw`? | No, only the driver version | `instance` and `job` are not stored |
| 5 | What makes a reading unique? | GPU, time and metric, not the message ID | A row cannot be traced back to its queue message |
| 6 | Where do invalid messages go? | Logs and a metric, not a table | They cannot be replayed |
| 7 | How are the tables created? | A separate `migrate` command, run once per install | One more step to run; in exchange the collectors need no right to create tables |
| 8 | What does a save failure do? | The batch is left unacknowledged and redelivered | A batch the database always refuses would be retried 10 times, then moved to the broker's dead-letter log; the checks above, and saving one reading at a time when the database refuses a value, are what prevent this |
| 9 | When does a collector fetch? | Only while the database answers (checked at most once a second) | A short outage can delay a fetch by up to a second after recovery |
