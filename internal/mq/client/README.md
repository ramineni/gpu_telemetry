# Queue client: StreamerClient and CollectorClient

Implemented in this package (`streamer_client.go`, `collector_client.go`, `resolver.go`, `backoff.go`, `metrics.go`). Streamers use the **StreamerClient** and collectors use the **CollectorClient**. Both hide the fact that there are several brokers.

## What the client must do

The brokers are independent shards: they never talk to each other, and any broker can take any message. All the coordination therefore lives in the client:

| Need | How |
|---|---|
| Find the brokers, and notice when they change | A `Resolver`, re-checked every 5 seconds |
| Survive a broker dying | StreamerClient retries on another broker with the **same message IDs**. CollectorClient has one fetch loop per broker, so one dead broker does not stall the rest |
| Never lose a message the broker accepted | StreamerClient returns success only after a broker confirmed a durable write. CollectorClient acknowledges only after the handler succeeded |
| Not hammer a struggling system | Jittered exponential backoff everywhere, and brokers that just failed are tried last |
| Stop cleanly | StreamerClient and CollectorClient both stop on a context. In-flight work gets a grace period |

## Types

```go
type Message  struct{ ID string; Payload []byte }
type Delivery struct{ Offset uint64; Message Message; Attempt uint32 }
```

The client defines its own types instead of importing `broker`, so that streamers and collectors do not pull in the disk log.

## Finding brokers: `Resolver`

```go
type Resolver interface {
    Addresses(ctx context.Context) ([]string, error) // host:port of every broker
}
```

| Implementation | Use |
|---|---|
| `Static(addrs...)` | Local runs and tests |
| `DNS(host, port)` | Kubernetes. `host` is the broker's **headless Service**, which returns one A record per ready broker pod |

- A lookup that **fails or returns nothing keeps the last known list**. A DNS blip must not make a healthy streamer believe there are no brokers.
- A broker that is not ready (starting, shutting down, failed disk) is absent from DNS, so it receives no traffic. A **full** broker stays ready, so collectors keep draining it.
- Pod IPs change when a broker pod restarts. The 5-second refresh picks up the new address.

## StreamerClient

```go
func NewStreamerClient(r Resolver, opts StreamerClientOptions) (*StreamerClient, error)
func (p *StreamerClient) Publish(ctx context.Context, msgs []Message) error
func (p *StreamerClient) Close() error
```

`Publish` is safe to call from many goroutines. It **blocks until the messages are durably stored, or ctx ends**. That is deliberate backpressure: if every broker is full or down, the streamer slows down instead of growing memory. The caller chooses the policy by choosing ctx, for example a timeout after which it drops the batch and counts it.

### Algorithm

```mermaid
sequenceDiagram
    participant S as Streamer
    participant P as Streamer
    participant A as Broker A (down)
    participant B as Broker B

    S->>P: Publish(batch)
    Note over P: Splits into chunks within the broker limits, then handles each chunk
    P->>A: Publish(chunk), 1 s limit
    A-->>P: UNAVAILABLE
    Note over P: A is marked failed for 2 s
    P->>B: Publish(chunk), same message IDs
    B-->>P: OK, flushed to disk
    P-->>S: nil
```

For each chunk:

1. **Order the brokers.** Healthy brokers first, starting at a rotating position so load spreads evenly. The position starts at a **random** broker, so ten streamers starting together do not all hit the same one first. Brokers marked failed in the last 2 seconds go last.
2. **Try each in turn**, each attempt limited to 1 second, using the same message IDs every time.
3. **Classify the result:**

| Result from broker | Streamer does |
|---|---|
| OK | Done with this chunk |
| `INVALID_ARGUMENT`, `UNIMPLEMENTED`, `UNAUTHENTICATED`, `PERMISSION_DENIED` | Return an error wrapping `ErrInvalid` at once. Retrying cannot help, and `UNIMPLEMENTED` usually means the address is not a broker |
| `RESOURCE_EXHAUSTED` (full or busy), `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, connection error | Mark that broker failed for 2 seconds, try the next |
| Caller's ctx cancelled or expired | Return ctx's error |

4. **If every broker failed**, wait with jittered exponential backoff (100 ms doubling to 5 s, each wait varied by up to 50 % either way) and go around again, until ctx ends.

### Why retrying is safe

A timeout does not tell the streamer whether the broker stored the batch. Retrying elsewhere may therefore store it twice. That is accepted: the messages are unchanged, and the collector's database key `(gpu_uuid, ts, metric_name)` discards the repeat.

### Details

- **Chunking.** A batch over 1,000 messages or 1 MiB is split into chunks. Chunks are published one after another. If ctx ends part way, earlier chunks are stored and `Publish` returns an error naming how many messages were stored. Retrying the whole batch is safe for the same reason as above.
- **Connections.** One long-lived gRPC connection per broker address, created when the address appears and closed when it disappears. gRPC's reconnect delay is capped at 5 seconds, instead of its default of two minutes, so a restarted broker is used again quickly. HTTP/2 keepalive pings every 30 seconds detect dead connections. A call on a connection that is down fails at once, which is what makes failover fast.
- **Validation.** Empty batches and empty or oversized IDs are rejected locally, without a network call.
- **No ordering.** Two `Publish` calls may land on different brokers, in any order.

## CollectorClient

```go
type Handler func(ctx context.Context, batch []Delivery) error

func NewCollectorClient(r Resolver, opts CollectorClientOptions) (*CollectorClient, error)
func (c *CollectorClient) Run(ctx context.Context, h Handler) error
```

`Run` blocks until ctx ends, then returns nil. The handler **returns nil to acknowledge the whole batch**, or an error to leave it for redelivery.

### One fetch loop per broker

```mermaid
sequenceDiagram
    participant C as Collector loop for broker A
    participant G as CanFetch check
    participant A as Broker A
    participant H as Handler

    loop until stopped
        C->>G: Is downstream healthy?
        G-->>C: nil
        C->>A: Fetch(max 100, wait 20 s)
        A-->>C: log_id, deliveries, lease_ttl
        C->>H: handle(batch), deadline just before the lease ends
        alt handler returns nil
            H-->>C: nil
            C->>A: Ack(log_id, offsets)
        else handler returns an error
            H-->>C: error
            Note over C: No Ack. Backs off, and the lease expiry redelivers the batch
        end
    end
```

A **manager** keeps the set of loops equal to the set of brokers the resolver reports:

```mermaid
sequenceDiagram
    participant R as Resolver
    participant M as Manager
    participant L1 as Loop for broker 1
    participant L2 as Loop for broker 2

    Note over M: Every 5 seconds
    M->>R: Addresses
    R-->>M: broker 1, broker 2, broker 3
    M->>M: Broker 3 is new
    M-->>M: Start loop for broker 3
    R-->>M: broker 1, broker 3
    Note over M: Broker 2 is gone
    M->>L2: Stop fetching, let its handler finish
```

Why a loop per broker, and not one loop over all of them: a slow or dead broker blocks only its own loop. The others keep consuming.

### Rules

- **Acknowledge to the broker that delivered.** Offsets belong to one broker's log, so a loop acknowledges only to its own broker, and always with the `log_id` from that fetch.
- **Handler deadline.** The handler's context expires just before the lease does: the lease length from the fetch response, minus 10 %. A handler that outruns its lease would hand the batch to someone else while it is still working.
- **Handlers can run concurrently**, one per broker at most. The handler must be safe for that.
- **Panics.** A panic in the handler is caught, logged with a stack trace, and treated as an error. It does not take down the collector.
- **Acknowledgement failures.** Retried up to 3 times with a short backoff on `UNAVAILABLE`. After that the batch is left to be redelivered, which the database tolerates. `FAILED_PRECONDITION` (the broker's log was replaced) drops the acknowledgement at once, because the offsets no longer mean anything.
- **Handler errors.** The loop waits before its next fetch: 1 second, doubling to 30 seconds while errors continue, with jitter. This stops a failing database from being hit by a tight retry loop.
- **Empty fetches.** The broker waits up to 20 seconds before answering an empty fetch, so there is no busy loop. If an empty answer arrives in under 100 ms, the loop pauses for the rest of those 100 ms.
- **Fetch errors.** The same backoff as handler errors.
- **Log replaced.** If a broker's `log_id` changes (its disk was wiped), the loop logs it. Nothing else is needed, since every acknowledgement carries the `log_id` of its own fetch.

### Protecting against database outages: `CanFetch`

```go
CollectorClientOptions{ CanFetch: database.check } // see cmd/collector
```

Called before every fetch. If it returns an error, the loop waits and does not fetch. This matters because a fetched batch uses up one delivery attempt, and after 10 attempts the broker moves a message to its dead-letter log. Without this check, a database outage of a few minutes would dead-letter the backlog the queue exists to hold. The check stops collectors from fetching during an outage, so no attempts are used. In the collector it asks whether the database can take writes (a read-only standby fails it) and closes for a cooldown of 1 s, doubling to 30 s, after each batch that fails to save, to spread out the attempts that failures it cannot see (a full disk, a missing grant) would use up.

### Shutdown

```mermaid
sequenceDiagram
    participant Main as Collector main
    participant C as Collector
    participant H as Handler in flight
    participant B as Broker

    Main->>C: Cancel ctx
    Note over C: Stops fetching new batches
    C->>H: Lets it finish, up to 10 s
    H-->>C: nil
    C->>B: Ack, using a context that is not cancelled
    C-->>Main: Run returns nil
```

If the handler is still running after the 10-second grace period, its context is cancelled. Its batch is not acknowledged and is redelivered later.

### Memory

At most one batch is held per broker: 100 messages by default, about 45 KB. With 3 brokers that is a few hundred KB per collector.

## Load distribution and overload protection

### Spreading load

| Side | How | Limit |
|---|---|---|
| **Streamers** | Each `Publish` starts at the next broker in rotation, beginning at a random one | Even by number of batches, not by bytes or broker speed |
| **Collectors** | Every collector fetches from every broker, so each backlog is drained by all collectors at similar rates | A broker with a bigger backlog is not drained faster |

What this does not do: pick brokers by measured load or latency. A consistently slower broker keeps its full share until it times out or fails. Picking the better of two random brokers would fix that, but three brokers do not need it.

### Protecting a broker

| Mechanism | Where | Effect |
|---|---|---|
| **In-flight publish limit (new)** | Broker | At most 64 `Publish` calls are handled at once. Beyond that the broker answers `RESOURCE_EXHAUSTED` ("busy") at once and the streamer tries another. Each call holds up to 1 MiB while it waits for the single write loop, so this caps that memory at about 64 MiB |
| Disk limit | Broker | A full broker answers `RESOURCE_EXHAUSTED`. Streamers use another and rest it for 2 s |
| Attempt timeout (1 s) | Streamer | A slow broker causes `DEADLINE_EXCEEDED`, so streamers fail over and rest it |
| Batch limits | Both | 1,000 messages or 1 MiB per batch, 4 MiB per gRPC message |
| Group commit | Broker | Concurrent publishes share one disk flush. Under load, latency rises but throughput holds |
| Lease cap (50,000) | Broker | Bounds memory however many messages are leased |
| Pull-based fetching and long polling | Collector | Collectors cannot push more than a broker allows, and never busy-loop |
| Jittered backoff | Both | Retries from many clients do not arrive together |

### How much load there really is

The worst case is 25,000 messages/s, about 8,000 per broker across three. The disk log alone benchmarked at about 215,000 messages/s, so each broker would run at roughly 4% of capacity. These mechanisms are safety nets, not something normal operation should rely on.

## Metrics (optional)

Pass a Prometheus registry to register these, or pass nil to skip them:

| Metric | Meaning |
|---|---|
| `mq_client_publish_total{result}` | Publish calls by result: ok, invalid, cancelled |
| `mq_client_publish_attempts_total{result}` | Per-broker attempts, so retries and failovers are visible |
| `mq_client_publish_duration_seconds` | Time until a publish succeeded, including retries |
| `mq_client_brokers` | Brokers currently known |
| `mq_client_batches_total{result}` | Collector batches: acked, handler_error, ack_failed |
| `mq_client_messages_total` | Messages handed to the handler |
| `mq_client_fetch_errors_total` | Failed fetches |
| `mq_client_handler_duration_seconds` | Handler time per batch |

Logs: warnings for repeated failures, never one line per message.

## Defaults

| Option | Default |
|---|---|
| Broker list refresh | 5 s |
| Streamer attempt timeout | 1 s |
| Streamer backoff | 100 ms to 5 s, jittered |
| Failed-broker rest time | 2 s |
| Streamer chunk limit | 1,000 messages or 1 MiB (matches the broker) |
| Broker in-flight publish limit | 64 |
| Collector batch size | 100 |
| Fetch wait | 20 s |
| Handler error backoff | 1 s to 30 s, jittered |
| Ack timeout, retries | 5 s, 3 (a negative number means no retries) |
| Shutdown grace period | 10 s |
| Lease safety margin | 10 % |
| Keepalive ping | every 30 s |

## Changes needed in the broker first

Three small changes to milestone 3, so that the client can be correct and the broker protected:

1. **Send the lease length in `FetchResponse`** (`google.protobuf.Duration lease_ttl = 3`). Without it, the client has to guess the handler deadline and could outrun the broker's lease. It is one proto field, one line in the server and a test.
2. **Allow client keepalive pings in the broker.** The client pings every 30 seconds, but gRPC servers reject pings that arrive more often than every 5 minutes, closing the connection with "too many pings". The broker needs an enforcement policy that allows pings every 10 seconds or more, including when no call is running.
3. **Limit in-flight publishes** (flag `-max-inflight-publishes`, default 64). Over the limit, the broker answers `RESOURCE_EXHAUSTED` immediately instead of queueing the request, and counts it in a metric (`mq_broker_busy_rejections_total`). The check is a non-blocking semaphore in front of the existing publish path.

## Tests planned

Tests use stub brokers that return scripted gRPC codes, plus real in-process brokers on localhost.

**StreamerClient**
- Failover: a broker returning `UNAVAILABLE` or `RESOURCE_EXHAUSTED` is skipped, and the retry carries the same IDs
- `INVALID_ARGUMENT` is returned at once, with no retry
- A failed broker rests for 2 seconds, then is tried again
- All brokers down: it backs off, retries, and returns when ctx ends
- Load spreads across brokers, and the starting broker differs between streamers
- A broker answering "busy" is skipped like a full one
- Oversized batches are split, and a partial failure reports how many were stored
- A DNS failure keeps the last known brokers, and new brokers are picked up

**CollectorClient**
- Handler success acknowledges, with the right `log_id` and offsets
- Handler error or panic does not acknowledge, and backs off
- Handler deadline is shorter than the lease
- `CanFetch` failing means no fetch is made
- A dead broker does not block consumption from the others
- Brokers added and removed at runtime start and stop loops
- A loop that could not connect to a broker is started again on the next lookup
- While `CanFetch` fails it is asked again every `GateRecheck` (1 s), not after the growing wait that follows a failed fetch, so fetching resumes within a second of the downstream recovering
- A removed broker's handler is still waited for at shutdown, so the caller can close its database safely after `Run` returns
- `FAILED_PRECONDITION` on acknowledge drops it, and `UNAVAILABLE` is retried
- Shutdown lets the handler finish, acknowledges, and returns nil

**Together**
- Three real brokers, several streamers and collectors, one broker stopped and restarted part way: every published ID is consumed at least once, and none is lost
- Each message goes to one collector at a time under normal operation

## Questions for your review

1. **Blocking publish.** `Publish` blocks until stored or ctx ends. The alternative is a fixed number of retries and then an error. I recommend blocking: it gives backpressure for free, and the caller sets the limit through ctx.
2. **Whole-batch acknowledgement.** The handler succeeds or fails for the whole batch. A handler that wants to acknowledge only part of a batch is not supported. The collector inserts a batch in one transaction, so this fits. A `PartialError` type could be added later.
3. **The three broker changes** (lease length in `FetchResponse`, keepalive policy, in-flight publish limit). They are small. The first two are needed for the client to work correctly, and the third protects the broker from piling up memory.
4. **`CanFetch` as the protection against dead-lettering during a database outage,** instead of a `Release` call on the broker, which we agreed to leave out for now.
