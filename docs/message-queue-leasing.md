# Leasing (`broker.Queue`)

How the broker hands messages to collectors and takes them back. This was the design for milestone 2 and `broker.Queue` implements it; where the code differs from the first plan, this page says what the code does.

## What leasing does

The disk log stores messages. The queue sits on top of it and decides **which collector gets which message, and when a message is handed out again**. It never copies payloads into memory; it tracks offsets only.

A **lease** is a temporary claim: "this collector has message 7 for the next 30 seconds". While a lease is active, no other collector receives that message. If the collector acknowledges it, the message is done. If the lease runs out first, the message becomes available again.

## What the queue remembers

| State | Contents | Lost on restart? |
|---|---|---|
| **Cursor** | The next offset to look at when handing out new messages | Yes. It restarts at 0 and skips acknowledged messages |
| **Leased** | Offset → expiry time and number of attempts so far | Yes |
| **Expiry list** | Leases in the order they will expire | Yes |
| **Redelivery list** | Offsets whose lease expired and are waiting to be handed out again | Yes |
| **Acknowledged bits** | Which messages are done | No (the log's checkpoint, saved every second) |

Because the lease time is the same for every lease, the expiry list is a plain first-in, first-out queue. No sorting or heap is needed.

After a restart every unacknowledged message is simply "new" again, and its attempt count starts from zero. The attempt limit therefore applies per broker run, which is acceptable: a message that keeps failing is caught again within one run.

## Message states

```mermaid
stateDiagram-v2
    [*] --> Ready: Publish stored on disk
    Ready --> Leased: Fetch hands it to a collector
    Leased --> Done: Ack
    Leased --> Ready: Lease expires, attempts below the limit
    Leased --> Done: Lease expires, attempt limit reached, moved to dead-letter log
    Ready --> Done: Late Ack
    Done --> [*]: Segment deleted when all its messages are done
```

The "late ack" path is deliberate. If a collector finishes after its lease expired but before anyone else took the message, the ack is accepted. The work is done, so there is no reason to deliver it again.

## Flow 1: Fetch

```mermaid
sequenceDiagram
    participant C as Collector
    participant Q as Queue
    participant L as Log

    C->>Q: Fetch(max 100, wait up to 20 s)
    Note over Q: Takes the queue lock
    Q->>Q: Move expired leases to the redelivery list
    loop Until max reached or nothing is left
        alt Redelivery list has an entry
            Q->>Q: Take the oldest entry
        else Leased count is at its cap
            Note over Q: Stops, nothing more is handed out
        else
            Q->>L: NextPending(cursor)
            L-->>Q: Next unacknowledged offset
        end
        Q->>Q: Record lease expiring in 30 s and count the attempt
    end
    Note over Q: Releases the lock before reading from disk
    loop For each leased offset
        Q->>L: Read(offset)
        L-->>Q: Payload, or not found if acknowledged meanwhile
    end
    alt At least one message
        Q-->>C: Log ID and deliveries
    else Nothing available
        Note over Q: Waits for a publish, an ack, a lease expiry or the wait time
        Q-->>C: Empty response, the client simply asks again
    end
```

Selecting offsets and recording leases happens under one lock. That is what guarantees two collectors can never be given the same message at the same time. Reading from disk happens after the lock is released, so slow reads don't block other collectors.

## Flow 2: Two collectors fetching at once

```mermaid
sequenceDiagram
    participant A as Collector A
    participant B as Collector B
    participant Q as Queue

    A->>Q: Fetch(3)
    B->>Q: Fetch(3)
    Note over Q: Handles one request at a time
    Q-->>A: Messages 0, 1, 2 (leased to A)
    Q-->>B: Messages 3, 4, 5 (leased to B)
    A->>Q: Ack 0, 1, 2
    Note over Q: Messages 0 to 2 are done
```

## Flow 3: A collector fails and its messages are redelivered

```mermaid
sequenceDiagram
    participant A as Collector A
    participant B as Collector B
    participant Q as Queue

    A->>Q: Fetch(3)
    Q-->>A: Messages 0, 1, 2 (lease until T+30 s)
    Note over A: Crashes before saving or acknowledging
    Note over Q: At T+30 s the leases expire
    B->>Q: Fetch(3)
    Q->>Q: Expired messages go to the redelivery list
    Q-->>B: Messages 0, 1, 2 (attempt 2, new lease)
    B->>Q: Ack 0, 1, 2
```

Redelivered messages are handed out before new ones, so old messages don't pile up.

## Flow 4: A late acknowledgement

```mermaid
sequenceDiagram
    participant A as Collector A
    participant B as Collector B
    participant Q as Queue

    A->>Q: Fetch(1)
    Q-->>A: Message 0 (lease until T+30 s)
    Note over A: Database is slow, finishes at T+35 s
    Note over Q: Lease expired at T+30 s, message 0 is ready again
    A->>Q: Ack 0
    Note over Q: Accepted, message 0 is done
    B->>Q: Fetch(1)
    Q-->>B: Message 1, not message 0
```

If B had fetched message 0 before A's late ack arrived, both collectors would save it. The database's primary key makes the second save a no-op, and the later ack from B changes nothing.

## Flow 5: Broker restarts

```mermaid
sequenceDiagram
    participant C as Collector
    participant Q as Queue
    participant L as Log

    Note over Q: Broker stops and restarts
    Q->>L: Open (recovers from disk)
    Note over Q: No leases remain, cursor starts at 0
    C->>Q: Ack 7 (sent before the restart, with the old log ID)
    Note over Q: Log ID matches, offset 7 is acknowledged if still pending
    C->>Q: Fetch(100)
    Q->>L: NextPending(0)
    L-->>Q: First unacknowledged offset
    Q-->>C: All unacknowledged messages, attempt 1
```

If the broker's disk was wiped, the log has a new ID, so an old `Ack` is refused with `FAILED_PRECONDITION` and the collector drops it.

## Behaviour in the unusual cases

| Case | What happens |
|---|---|
| Nothing to hand out | `Fetch` waits up to `max_wait`, then returns empty. New publishes, acks and lease expiries wake it early |
| Leased messages reach the cap (50,000) | No new messages are handed out until acks or expiries free room. Waiting `Fetch` calls continue waiting |
| `Fetch` response size | Capped at the requested count and 1 MiB, whichever comes first. A single message always fits |
| Ack for an unknown or already done offset | Ignored, not an error |
| Ack with the wrong log ID | Refused with `FAILED_PRECONDITION` |
| A message is acknowledged while `Fetch` is reading it | The read returns not found and that message is left out of the response |
| A message fails its checksum on read | Logged and counted in a metric, then skipped so the rest keep flowing. It stays on disk, so its segment is not deleted. Needs your decision, see below |
| Collector disconnects mid-`Fetch` | The request's context ends, the wait stops, and any messages already leased expire normally |
| Broker shuts down | Waiting fetches and new publishes return `UNAVAILABLE`. `Ack` is still accepted until running requests have finished, then the log is closed |

## How the queue wakes waiting fetches

The queue keeps a "something changed" signal. Publishes, acks and lease expiries trigger it, and every waiting `Fetch` wakes and checks again. A timer set for the oldest lease's expiry makes sure expiry is noticed even if nothing else happens.

## Testing without waiting

The queue takes a clock as a dependency. Tests use Go's `testing/synctest` fake clock, so a 30-second lease expires instantly and no test sleeps. Planned tests:

- Two collectors never receive the same offset (run with `-race`, many goroutines)
- Expired messages are redelivered first, with the attempt count increased
- A message whose lease expires for the 10th time goes to the dead-letter log, is acknowledged in the main log, and is never handed out again
- A full dead-letter log drops the message and counts it
- The attempt count restarts after a broker restart
- Late ack accepted, and the message is not delivered again
- Ack with the wrong log ID refused
- Lease cap respected, and resumes after acks
- `Fetch` waits, and wakes on publish, ack, expiry and shutdown
- Restart makes all unacknowledged messages ready again
- Acked-during-read race leaves the message out
- Messages that are published together come out in order when nothing expires

## Leasing compared with key-based assignment to collectors

The alternative is the Kafka model. Each message has a key (here the GPU's UUID). The key is hashed to a **partition**, and each partition is owned by exactly one collector at a time.

```
Leasing:    any message --> whichever collector asks next
Key-based:  GPU UUID --hash--> partition 0..9 --owned by--> one collector
```

### What changes when collectors scale

Collectors can be scaled up and down at any moment, including abruptly. That is the deciding factor, so here is what each approach needs to do.

```mermaid
sequenceDiagram
    participant A as Collector A
    participant B as New collector B
    participant X as Coordinator (key-based only)
    participant Q as Broker

    Note over A,Q: Key-based: B joins
    B->>X: Join the group
    X->>A: Stop, partitions are being reassigned
    A->>A: Finish or abandon in-flight work
    X->>A: You now own partitions 0 to 4
    X->>B: You now own partitions 5 to 9
    Note over A,B: Partitions 5 to 9 were paused during the handover

    Note over A,Q: Leasing: B joins
    B->>Q: Fetch
    Q-->>B: Next unleased messages
    Note over A,B: A was never interrupted
```

| Scenario | Key-based assignment | Leasing |
|---|---|---|
| **Scale up 1 → 10** | Needs a coordinator to move partitions to the new collectors. Their partitions pause during the handover | The new collector fetches and gets work immediately. Nothing else is touched |
| **Scale down 10 → 2** | Departing collectors' partitions must be reassigned. Their unacknowledged work is redone, and the partitions wait for the handover | A departing collector stops fetching. Anything it still holds returns after its lease expires |
| **A collector crashes** | Its partitions stall until the coordinator notices, usually a session timeout of 10 to 45 seconds, then reassigns them | Its leased messages return after the lease (30 s). Every other message keeps flowing |
| **A collector is slow** | Everything in its partitions waits behind it | Only its leased batch is affected. Others take the rest |
| **Sudden burst of scale events** | Repeated handovers, each pausing some partitions | No effect, because there is nothing to reassign |
| **More collectors than partitions** | Extra collectors sit idle | No such limit |
| **Even load** | Needs a good partition count. With 10 partitions and 3 collectors, the split is 4, 3 and 3. One busy GPU overloads its partition's owner | Even by construction, because a busy collector simply fetches less often |
| **What must be built** | A coordinator, membership tracking, partition assignment, and a way to stop a collector from writing to a partition it no longer owns | The lease table, which is already in this design |

### The coordination problem is bigger here than in Kafka

Our brokers are independent. Nothing connects them. Key-based assignment needs one agreed answer to "who owns partition 5?", across all brokers and all collectors. We would have to add one of these:

- a separate coordination service such as etcd, which is a new component to deploy and keep available
- one broker acting as coordinator, which brings back the single point of failure that sharding avoided
- Kubernetes lease objects, which couple the queue to the cluster

Leasing needs none of these. Each broker decides for itself, from its own state alone.

### What key-based assignment does better

These are real advantages, and the answer changes if any of them matter:

- **Ordering per GPU.** All readings of one GPU arrive in order at one collector.
- **Locality.** One collector sees all of a GPU's data. That helps if collectors compute rolling averages, detect anomalies or downsample before saving.
- **Database writes.** A batch contains fewer distinct GPUs, which touches fewer index pages. With 247 GPUs and a low insert rate this is a very small gain.
- **Fewer duplicate-processing races.** A GPU is rarely handled by two collectors at once.

### Why leasing still fits better here

- **We need none of those benefits.** Collectors are stateless and only insert. The API sorts by timestamp in the database, so arrival order doesn't matter. Streamers already spread GPUs across themselves by hashing, so there's no need to repeat it on the consuming side.
- **Scaling is the main requirement.** The brief asks for scaling up and down at any time. Key-based assignment turns every scale event into a handover. Leasing turns it into nothing.
- **Both approaches need the same duplicate protection.** Key-based assignment is also at-least-once: after a handover, in-flight work is redone. The database's primary key is needed either way, so key-based assignment doesn't remove that.
- **It's simpler to build and to get right.** The coordinator and handover logic are the hardest parts of a Kafka-style system.

### What leasing costs

- **No ordering.** Two readings of one GPU can be saved in either order. Harmless because of the timestamp sort, but not suitable for anything that depends on arrival order.
- **No locality.** A collector can't keep per-GPU state.
- **Broker bookkeeping.** The broker tracks each leased message in memory (capped at 50,000) instead of one position per partition. The list of lease deadlines also holds acknowledged messages that sit behind an older lease; it is compacted when they outnumber the live ones, so it stays within twice the cap plus about a thousand entries. An `Ack` may name at most as many offsets as a `Fetch` can return (1,000 by default), because each one is handled while the queue is locked.
- **Timeout tuning.** A lease that is too short causes duplicates, and one that is too long delays redelivery after a crash.

### If ordering is needed later

The design can grow into key-based leasing: the broker leases a whole key group at a time, so a group has one holder at a time and keeps its order, with no coordinator and no fixed owner. It is listed under Future Goals, not built now.

## Attempt limit and dead-letter log

A message that is handed out and not acknowledged before its lease expires has used one **attempt**. When it has used 10 attempts (the default, configurable), the broker stops retrying it.

```mermaid
sequenceDiagram
    participant C as Collector
    participant Q as Queue
    participant L as Main log
    participant D as Dead-letter log

    C->>Q: Fetch
    Q-->>C: Message 7 (attempt 10, lease until T+30 s)
    Note over C: Crashes or times out again
    Note over Q: Lease expires, attempts are used up
    Q->>D: Append message 7
    D-->>Q: Stored and flushed
    Q->>L: Ack 7
    Note over Q: Message 7 is never handed out again
```

- **Order matters:** the message is stored in the dead-letter log and flushed before it is acknowledged in the main log. A crash in between leaves it in both, never in neither.
- **Where it goes:** a second disk log (the same `wal` package) in a `dead/` folder beside the main one, with its own limit of 64 MiB. Operators can inspect or replay it by hand. It never delivers to collectors.
- **If it is full:** the message is dropped, an error is logged and a metric is counted. Letting the dead-letter log block the main queue would be worse.
- **Batched:** messages that give up together are written in chunks of up to 1 MiB, one fsync per chunk, not one per message, so a large backlog giving up at once does not hold a `Fetch` call for minutes.
- **Unreadable messages** (a damaged record, or one that cannot be written to the dead-letter log) are **quarantined**: skipped and kept on disk for an operator, up to `-max-quarantined` (16) of them, because each pins its segment. Beyond that an unreadable message is acknowledged, which lets its segment go, and counted in `mq_broker_lost_messages_total`.
- **Visible:** metrics count dead-lettered messages and the log's size. A warning is logged for each chunk.
- **Different from messages the collector rejects:** the collector logs, counts and acknowledges a message it cannot use, so it never reaches this log. The broker's log holds messages that never got acknowledged, for whatever reason.

**Risk to watch: a database outage must not cause dead-lettering.** If the database is down, a collector that keeps fetching would let leases expire, and every message would reach 10 attempts in about 5 minutes (10 leases of 30 s). That would throw away the buffering the queue exists for. The plan is:

1. The collector stops fetching while the database cannot take writes, so no leases are taken during an outage. It checks that the database is reachable, not read-only, and that the tables exist and its user may write to them (one query: `transaction_read_only` and `has_table_privilege`), and remembers the answer, a failure too, for 1 s, so that the loops of several brokers do not each ping a database that is down. After a batch fails to save it also stays closed for 1 s, doubling to 30 s with each further failure. The cooldown covers failures that the check cannot see, such as a full disk or a schema mismatch: ten attempts then take minutes, which is time to notice `collector_save_errors_total`. The gauge `collector_fetching_paused` is 1 while the collector is not fetching for either reason, and is the one to alert on.
2. Messages already fetched when the outage starts each use one attempt, which the 10-attempt limit tolerates.
3. A `Release` call, which would return messages to the queue without using an attempt, is not included. It is listed under Future Goals, and the API stays at three calls.

## Decisions

| # | Question | Decision |
|---|---|---|
| 1 | A message fails its checksum on read | Skip it, log it, count it, and keep it on disk |
| 2 | Lease renewal | None for now. Listed under Future Goals |
| 3 | Attempt limit | **The broker enforces one:** 10 attempts, then the dead-letter log |
| 4 | Where the message ID is stored | Each record is stored as `ID length \| ID \| payload` |
