# Message Queue: Design and Implementation Plan

## Context

`design.md` chose sharded, independent brokers with a disk log, at-least-once delivery, and no replication. This plan turns that into code-level decisions for review. The queue comes first because it carries the most risk and every other component depends on it.

**Outcome:** a runnable `broker` binary and a Go client library that streamers and collectors will use. The streamer, collector, database, Docker and Helm are separate later steps.

## What the queue guarantees

| Guarantee | Meaning |
|---|---|
| Durable | `Publish` succeeds only after the batch is flushed to the broker's disk |
| At-least-once | A message is redelivered until acknowledged; collectors must tolerate repeats |
| Bounded | Memory, disk and request sizes all have limits |
| **Not guaranteed** | Ordering, exactly-once, or survival of a lost broker disk |

**Why disk and not memory:** a broker pod restart is routine in Kubernetes, and a memory-only queue would lose every unread message each time.

## Structure

```
client.StreamerClient --Publish--> +--------------- broker ----------------+
                                   | gRPC server -> Queue  -> WAL -> disk   |
client.CollectorClient <--Fetch--- |               (leases)  (segments,     |
                       --Ack-----> |                          acks)         |
                                   +----------------------------------------+
```

| Package | Responsibility |
|---|---|
| `proto/mq/v1` | API definition and generated code |
| `internal/mq/wal` | Segment files, flushing, recovery, acknowledgement state |
| `internal/mq/broker` | Leasing, redelivery, limits, gRPC server |
| `internal/mq/client` | StreamerClient, CollectorClient, broker discovery |
| `cmd/broker` | Configuration, startup, graceful shutdown |

`wal` replaces the empty `internal/mq/log` folder, because a package named `log` would clash with Go's standard library.

## 1. API

```proto
service MessageQueue {
  rpc Publish(PublishRequest) returns (PublishResponse);
  rpc Fetch(FetchRequest) returns (FetchResponse);   // long poll
  rpc Ack(AckRequest) returns (AckResponse);
}
message Message  { string id = 1; bytes payload = 2; }
message Delivery { uint64 offset = 1; Message message = 2; uint32 attempt = 3; }

message PublishRequest { repeated Message messages = 1; }
message FetchRequest   { uint32 max_messages = 1; google.protobuf.Duration max_wait = 2; }
message FetchResponse  { string log_id = 1; repeated Delivery deliveries = 2; }
message AckRequest     { string log_id = 1; repeated uint64 offsets = 2; }
```

- **Why gRPC (decided):** typed contract, compact binary messages, and built-in deadlines and error codes. HTTP + JSON would be easier to debug, but has larger messages and more hand-written client code. Streaming adds flow control and reconnect handling that long polling avoids.
- Clients reach brokers through a headless Service. With a normal Service, gRPC's long-lived connections would tie each client to one broker.
- The payload is opaque bytes, so the queue knows nothing about telemetry.
- `log_id` is a random ID created with each new log. If a broker comes back with an empty disk, its offsets restart at 0. Without `log_id`, a late `Ack` could then remove the wrong message.

| Situation | gRPC code | Client reaction |
|---|---|---|
| Empty or oversized batch | `INVALID_ARGUMENT` | Return the error, no retry |
| Disk limit reached | `RESOURCE_EXHAUSTED` | Try another broker, then back off |
| Shutting down or disk failed | `UNAVAILABLE` | Try another broker |
| Wrong `log_id` on `Ack` | `FAILED_PRECONDITION` | Drop the ack |

## 2. Disk log (`wal`)

**Record:** `length (4 bytes) | CRC-32C (4) | offset (8) | payload`
**Files:** `<first offset>.seg` (16 MiB each), `acks.ckpt`, and `meta` (holds `log_id`)

- **Writing:** one goroutine collects waiting batches, writes them together, flushes once, then replies to all callers. This "group commit" is what makes durable writes fast.
- **Reading:** an in-memory position for each message (4 bytes), then a direct file read. Payloads are not cached in our process.
- **Acknowledgements:** one bit per message per segment. Even 1 GiB of small messages needs only a few MB.
- **Cleanup:** a full segment is deleted once all its messages are acknowledged.
- **Checkpoint:** acknowledgement bits are saved every second and on shutdown, by writing a temporary file and renaming it. A crash redelivers at most roughly the last second of acknowledged messages, plus any that were in flight.

**Recovery on startup**
- **Damaged record in the newest segment:** truncate there and log how many bytes were dropped. This is the normal result of a crash mid-write. A crash can tear only the group commit being flushed, which is at most 8 MiB (a 4 MiB group plus the request that crossed the line, which `Append` limits to 4 MiB). If more than that would be dropped, the damage is in the middle of confirmed data, and the log refuses to start, as for an older segment.
- **Damage in an older segment:** refuse to start, with a clear error. Those records were already confirmed, so dropping them silently would hide data loss.
- **Missing or damaged checkpoint:** treat everything as unacknowledged and redeliver. This is safe because the database removes duplicates.

**Disk errors**
- **Failed flush:** stop accepting work and exit, then recover on restart. Retrying is unsafe because the operating system may already have discarded the data.
- **Failed write (such as a full disk):** truncate back to the last good record and reject the batch. If that fails too, exit.

## 3. Leasing (`broker.Queue`)

```
 ready --Fetch--> leased --Ack--> done
   ^                |
   +-- lease expires+
```

- `Fetch` returns expired messages first, then new ones. If there are none, it waits up to `max_wait`.
- Leases live in memory only. After a restart, every unacknowledged message is ready again.
- A late `Ack` (after its lease expired) is **accepted**: the collector did finish the work, and this avoids another redelivery.
- Total leased messages are capped, so a stalled database cannot grow broker memory.
- A message is handed out at most 10 times. After that it moves to the broker's dead-letter log instead of being retried again; see [message-queue-leasing.md](message-queue-leasing.md). The collector handles invalid messages itself: it logs, counts and acknowledges them.

### Why leases instead of Kafka-style partitions

Classic Kafka consumer groups assign each partition to one consumer, and track progress as one offset per partition. We lease individual messages instead.

- **Fits the workload:** readings are independent and the API sorts by timestamp, so we don't need the per-partition ordering that Kafka provides.
- **Simpler scaling:** collectors come and go without partition reassignment or a group coordinator.
- **What we give up:** replication, replay of consumed messages, multiple consumer groups, ordering, and Kafka's much higher throughput and maturity.

Outside this exercise, an established queue would normally be the better choice.

## 4. Client library

```go
func (p *StreamerClient) Publish(ctx context.Context, msgs []Message) error

// Handler returns nil to acknowledge the batch, or an error to leave it for redelivery.
type Handler func(ctx context.Context, batch []Delivery) error
func (c *CollectorClient) Run(ctx context.Context, h Handler) error
```

- **StreamerClient:** rotates across brokers. On a retryable failure it sends **the same message IDs** to the next one, with randomised backoff once all have failed, until `ctx` ends.
- **CollectorClient:** one fetch loop per broker, so a slow or dead broker does not block the rest. The handler's context expires with the lease. After a handler error it backs off before fetching again.
- **Discovery:** a small `Resolver` interface with a fixed list (local, tests) and DNS (Kubernetes), refreshed every 5 seconds.

## 5. Broker process

- **Shutdown (SIGTERM):** stop being ready, reject new publishes, end waiting fetches, let running requests finish, then finish the current flush, save the checkpoint, close. **`Ack` is still accepted** while requests finish: a collector that saved a batch just before shutdown must be able to say so, or the batch is saved again after the restart.
- **Startup:** the admin port (`/healthz`, `/readyz`, `/metrics`) starts **before** the logs are opened. Opening a log reads and checks every segment, which can take longer than the chart's liveness probe allows on a full log and a slow volume; with the admin port down, Kubernetes would kill the pod in the middle of recovery and it would never finish.
- **Memory:** a Publish is refused with `RESOURCE_EXHAUSTED` when its headers arrive if `-max-inflight-publishes` (64) are already running. gRPC reads and decodes a whole request (up to 4 MiB) before the queue sees it, so a limit inside the queue alone would not bound that memory.
- **Readiness:** not ready only while recovering, shutting down or after a disk failure. A **full** broker stays ready; otherwise it would leave DNS, collectors could not find it, and it would never drain.
- **Metrics:** backlog, leased count, age of the oldest message, disk use, flush time, and publish / ack / redelivery counts.
  The ones to alert on, besides the backlog (`mq_broker_pending_messages`) and disk use: `mq_broker_dead_lettered_messages_total` and `mq_broker_dead_letter_dropped_messages_total` (messages that gave up, and ones lost because the dead-letter log was full), `mq_broker_lost_messages_total` and `mq_broker_quarantined_messages` (unreadable messages), `mq_broker_checkpoint_failures_total` (acknowledgements that could not be saved, so a crash would redeliver them), `mq_broker_recovered_dropped_bytes` (a crash interrupted a write; above zero after a start), and `mq_broker_waiting_fetches` (idle collectors).
- **Exit:** a failed message log or dead-letter log also makes the broker exit, so that the restart recovers it.
- **Logs:** structured JSON (`slog`), never one line per message.

| Setting | Default |
|---|---|
| Disk limit per broker | 1 GiB (use a 2 GiB volume) |
| Lease time | 30 s |
| Maximum fetch wait | 20 s |
| Maximum leased messages | 50,000 |
| Maximum delivery attempts | 10 |
| Dead-letter log limit | 64 MiB |
| Maximum batch | 1,000 messages or 1 MiB |

At the default streaming rate (about 247 messages/s, 110 KB/s), three brokers can buffer roughly 8 hours of database downtime.

**Known limit:** removing a broker permanently strands its unread messages. Drain it first; this will be documented, not automated.

## Dependencies

- `google.golang.org/grpc` v1.86.0, `google.golang.org/protobuf` v1.36.12, and `github.com/prometheus/client_golang` v1.25.0.
- **Code generation:** `buf` v1.76.0, run through Go and pinned in a separate `tools/go.mod`. This avoids installing `protoc` and keeps build tools out of the main module. Generated code is committed, and `make proto` refreshes it.

## Build order

Each milestone includes its tests and an `AI_USAGE.md` entry. It is reviewed, then committed locally, before the next one starts.

| # | Milestone | Done when |
|---|---|---|
| 0 | Save this plan as `docs/message-queue.md`; replace the summarised prompts in `AI_USAGE.md` with exact wording, as the brief asks | Both are committed |
| 1 | `wal` | Recovery tests pass, including a cut at every byte of the last record |
| 2 | `broker.Queue` | Lease, redelivery and limit tests pass |
| 3 | Protobuf, gRPC server, `cmd/broker` | The binary starts, serves and shuts down cleanly |
| 4 | `client` | Failover and redelivery tests pass |
| 5 | Crash test and benchmark | **Partly done.** The disk-log benchmark is recorded in [TESTING.md](../TESTING.md#benchmark). The `kill -9` crash test and the end-to-end benchmark were not built (future goals) |

## Verification

- **`make test`:** everything runs with the race detector. Lease timing uses Go's `testing/synctest` fake clock, so tests don't sleep.
- **`make coverage`:** target of at least 80% for the hand-written queue packages.
- **Key cases:** torn writes, damaged older segments, lost checkpoints, failed flushes, late acks, wrong `log_id`, full disk, and draining after full.
- **Crash test (planned, not built):** run 3 real broker processes with streamers and collectors, `kill -9` one repeatedly and restart it. Every successfully published ID must be consumed at least once. This covers process crashes, not power loss.
- **End-to-end benchmark (planned, not built; there is no `make bench`):** target of 25,000 messages/s at 450 bytes on one broker. Only the disk log is benchmarked today (`BenchmarkAppend`). macOS flushes are slower than on typical Linux servers, so results will state the machine used.

## Future goals for the queue

- **Flush interval setting:** flush the log every second instead of every batch. It would keep protection against a process crash, and risk about a second of messages on a whole-machine crash, in return for lower latency. Defaults to every batch.
- **Lease renewal:** let a slow collector extend its lease.
- **Release call:** return fetched messages to the queue without using an attempt, for example when the database is down.
- **Key-group leasing:** lease a group of keys at a time to keep per-GPU order.
- **Replication:** see `design.md`.
