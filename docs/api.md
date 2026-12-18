# API gateway

The gateway answers REST requests about GPUs and their readings. It reads PostgreSQL directly and keeps no state of its own, so run two or more behind a Service. The queries behind it are in [database.md](database.md#how-the-api-reads).

The machine-readable description is [api/openapi.yaml](../api/openapi.yaml). It is **generated from the Go types** (`make openapi`), and a unit test fails if the committed file differs from the code. The gateway also serves it at `/openapi.yaml` and `/openapi.json`.

## Routes

| Route | Returns |
|---|---|
| `GET /api/v1/gpus` | The GPUs, in order of `uuid`, one page at a time |
| `GET /api/v1/gpus/{uuid}/telemetry` | One GPU's readings in time order, one page at a time |

### List GPUs

| Parameter | Meaning |
|---|---|
| `limit` | Most GPUs in the page. Default 1000, from 1 to 10000 |
| `cursor` | The `next_cursor` of the previous page |

```json
{
  "gpus": [
    {
      "uuid": "GPU-5fd4f087-86f3-7a43-b711-4771313afc50",
      "gpu_index": 0,
      "device": "nvidia0",
      "model_name": "NVIDIA H100 80GB HBM3",
      "hostname": "mtv5-dgx1-hgpu-031",
      "driver_version": "535.129.03",
      "first_seen": "2025-07-18T20:42:00Z",
      "last_seen": "2025-07-18T20:43:00Z"
    }
  ],
  "next_cursor": "R1BVLTVmZDRmMDg3LTg2ZjMtN2E0My1iNzExLTQ3NzEzMTNhZmM1MA"
}
```

`driver_version` is left out when unknown. `last_seen` is accurate to about a minute, because the collector does not rewrite a GPU's row for every reading.

### GPU telemetry

| Parameter | Meaning |
|---|---|
| `start_time` | Earliest reading, **inclusive**, RFC 3339 (`2025-07-18T20:42:00Z`, or with an offset such as `+02:00`). Without it, from the beginning |
| `end_time` | Latest reading, **inclusive**, RFC 3339. Without it there is no upper limit, so readings stamped ahead of the clock (the collector accepts up to an hour) are included |
| `limit` | Most readings in the page. Default 1000, from 1 to 10000 |
| `cursor` | The `next_cursor` of the previous page. Send the same `end_time` again |

```json
{
  "gpu_uuid": "GPU-5fd4f087-86f3-7a43-b711-4771313afc50",
  "readings": [
    {"timestamp": "2025-07-18T20:42:00Z", "metric_name": "DCGM_FI_DEV_GPU_TEMP", "value": 64},
    {"timestamp": "2025-07-18T20:42:00Z", "metric_name": "DCGM_FI_DEV_GPU_UTIL", "value": 97}
  ],
  "next_cursor": "MTc1MjgyNjkyMDAwMDAwMHxEQ0dNX0ZJX0RFVl9HUFVfVVRJTA"
}
```

- **Order:** by `timestamp`, then `metric_name`. Readings at one time come out in metric-name order, so a page boundary can fall between two metrics of one time, and the cursor still continues exactly after the last one.
- **Time precision** is microseconds, the same as the database.
- **`namespace`, `pod` and `container`** appear in a reading only when known (the sample data never has them).
- **A known GPU with nothing in the range** returns `200` with `"readings": []`. An unknown `uuid` returns `404`. The two are told apart only when a page is empty.

## Paging

A client reads everything by following `next_cursor` until it is absent.

- **Why cursors, not page numbers.** A page number makes the database read and skip every earlier row, so later pages get slower. A cursor continues from the last row, so every page costs the same (0.14 ms in the measurements of `database.md`).
- **What a cursor is.** The key of the last row of the page, in URL-safe base64: for GPUs the `uuid`, for readings the time in microseconds and the metric name. Clients must treat it as opaque. It holds nothing secret and does not expire.
- **With a cursor, `start_time` is not used.** The cursor is already inside the range. Repeat `end_time`, which still applies.
- **Live data.** A reading that arrives late, with a time before the cursor, is not seen by that run of pages. New readings after the end are seen if `end_time` is not set.
- **A full page with nothing after it** has no `next_cursor`: the server reads one row more than the page to know.

## Errors

Errors are `application/problem+json` ([RFC 9457](https://www.rfc-editor.org/rfc/rfc9457)), with a `detail` that says what to change.

| Status | When | Retry? |
|---|---|---|
| `400` | A time that is not RFC 3339 or has no offset, `start_time` after `end_time`, `limit` outside 1 to 10000 or not a number, a cursor that was not issued by the API (or is of the other list), or a `uuid` or cursor holding a NUL byte, invalid UTF-8 or more than 256 bytes | No: fix the request |
| `404` | `GET /api/v1/gpus/{uuid}/telemetry` for a `uuid` that is not in the database | No |
| `503` | The database cannot be reached, or did not answer within the query timeout (default 5 s) | Yes, shortly. The cause is in the gateway's log and is not sent to the client |
| `503` with `Retry-After: 1` | The gateway is already working on `-max-requests` requests (default 32) | Yes, after a second. Not a database failure: it is counted in `gateway_requests_shed_total`, not in the 503s of `gateway_requests_total` |
| `500` | A bug. The request is logged | |

A client that went away needs no answer, so a cancelled request is not logged as a failure.

**Why `400` and not `422`.** Huma, the library that generates the OpenAPI document, answers `422` by default for a request it refuses. `design.md` says bad input gets `400`, so the gateway changes that one mapping once at start-up (it is a package-wide setting of the library) and removes `422` from the document. A test checks both.

## Behaviour under failure

| Failure | Result |
|---|---|
| PostgreSQL is down | Requests get `503`. The gateway stays **ready**: a Service with no ready pods would refuse connections, which tells a client less than a clear `503`. It shows in `gateway_requests_total{code="503"}` |
| PostgreSQL is slow | The request is cancelled after `-query-timeout` (the query is cancelled on the server too) and gets `503`. At most `-database-conns` queries run at once; others wait inside the same time limit |
| A gateway pod dies | The Service sends requests to the other. Requests in progress on it fail and can be repeated, as every request only reads |
| Shutdown (SIGTERM) | The API stops taking connections, requests in progress finish (up to `-shutdown-grace`), then the admin server stops, then the database pool closes |

Connections are opened **read-only** (`default_transaction_read_only`), whatever the database user may do, so a bug in the gateway cannot change data. The database user should also be read-only (`database.md`, Access).

## Settings

Each is a flag, and can also be an environment variable: `GATEWAY_` plus the flag name in capitals with underscores.

| Flag | Default | Meaning |
|---|---|---|
| `-database-url` | required | PostgreSQL URL, for a read-only user. Holds the password, so prefer `GATEWAY_DATABASE_URL`. Never logged |
| `-listen-addr` | `:8080` | The REST API |
| `-admin-addr` | `:9100` | `/healthz`, `/readyz`, `/metrics` |
| `-database-conns` | 10 | Most connections one gateway opens. Two gateways use 20 of the 60 planned for the whole pipeline |
| `-query-timeout` | 5 s | Time one request may spend on the database |
| `-max-requests` | 32 | Requests worked on at once. Each can hold a few megabytes of rows and JSON, and a slow client holds them for up to 30 s, so without a limit a burst could use the pod's memory. More are refused at once with `503`, not queued |
| `-shutdown-grace` | 10 s | Time for requests in progress on shutdown |
| `-log-level`, `-log-format` | `info`, `json` | |

`gateway openapi` prints the OpenAPI document and exits; it needs no database. `make openapi` uses it.

## Limits

The server reads a request's headers within 5 s and the whole request within 10 s, writes the answer within 30 s, closes idle connections after 60 s and refuses headers over 16 KiB. A page is at most 10,000 readings, which measured 1.0 MB of JSON and 5.6 ms to build and encode from memory (database time not included), so one request cannot use unbounded memory.

## Not included

Authentication, TLS and rate limits (Future Goals in `design.md`), aggregations, filtering by metric, and the interactive documentation page, which loads scripts from a CDN that a cluster may not reach.

## Metrics

| Metric | Meaning |
|---|---|
| `gateway_requests_shed_total` | Requests refused because the gateway was at its `-max-requests` limit. An increase means too many or too slow clients for the pods running |
| `gateway_requests_total{route,code}` | Requests by route pattern (`GET /api/v1/gpus/{uuid}/telemetry`) and status. A path that matches no route is `unmatched`, so made-up URLs cannot create endless labels |
| `gateway_request_duration_seconds{route}` | Time to answer |

## Where the code is

| Part | Where |
|---|---|
| Routes, types, errors | `internal/api` |
| Cursors | `internal/api/cursor.go` |
| Queries | `internal/store/read.go` (`ListGPUs`, `ReadReadings`) |
| Flags, wiring, shutdown | `cmd/gateway` |
| Whole pipeline, with the API | `test/system` |
