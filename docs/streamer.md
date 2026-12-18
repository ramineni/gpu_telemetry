# Streamer

A streamer replays a recording of GPU readings into the message queue. It stands in for the live feed (DCGM) of a real cluster. Run 1 to 10 of them; they share the GPUs between them, and can be added or removed at any time.

## What one pass does

Every interval (default 10 s) a streamer runs a **pass**:

1. **Ask who else is running.** Look up the streamers' headless Service in DNS. If the lookup fails or finds nobody, keep the last list.
2. **Work out which GPUs are mine.** For each GPU, every streamer in the list gets a score from a hash of the two IDs; the highest score owns the GPU. Only if the list changed is this redone.
3. **Build the readings.** For each owned GPU and each of its 10 metrics: a `telemetry.v1.Reading` carrying the value, the GPU's details and the time the pass started (cut to microseconds).
4. **Publish in batches** (default 100) to the brokers through the `StreamerClient`. Each batch has a time limit (default 5 s).
5. **Wait for the next interval.**

## Two separate choices

| Question | How it is decided |
|---|---|
| Which **streamer** sends this GPU? | The hash above. Streamers do not talk to each other: they run the same calculation on the same list, so they agree. |
| Which **broker** receives a batch? | The client rotates through the brokers, and tries another if one fails. A GPU is not tied to a broker. |

Without the first choice every streamer would send the whole recording, giving as many copies of each reading as there are streamers. The copies would not be recognised as repeats, because each streamer stamps its own time.

When a streamer joins or leaves, only the GPUs it wins or loses change hands. The rest stay with their streamer. For the 247 GPUs of the sample file, the split is not perfectly even (with three streamers the shares are about 75 to 90), but no streamer has been left without work.

## Message IDs

The ID of a message is `<gpu_uuid>/<metric_name>/<time in microseconds>`. It is the same every time a reading is sent, so a retry on another broker carries the same ID, and it is different for every pass. It is readable in logs, and unique without needing a random number.

## When things go wrong

| Situation | What happens |
|---|---|
| A broker fails | The client tries another with the same IDs. Nothing is dropped. |
| Every broker fails, or is slow, for longer than the publish time limit | The batch is **dropped** and counted in `streamer_readings_dropped_total`. The next pass carries fresher readings. One warning is logged when it starts, and one line when it ends. |
| A pass reaches one interval before it has sent everything (for example every batch times out in turn) | The pass is **cut off**. Its readings all carry the time the pass started, so sending on would label old readings as current. What was not sent is dropped with `reason="pass_deadline"` and the next pass starts on time. |
| A streamer crashes | Its pod leaves the Service. The others recalculate on their next pass and take its GPUs, which takes up to one pass plus the few seconds that DNS holds the old list. On a kind cluster with a 10 s interval, after one streamer was deleted the rest and its replacement agreed again, owning all 247 GPUs, after about 11 s (one run, see [deployment.md](deployment.md#measured)). Four forced kills on kind (08:42 to 08:46 UTC, at different points of the pass) left no GPU more than 15 s without a reading, so no readings were missing there either. |
| DNS fails | The last list is kept. A streamer that has never had a list sends nothing. |
| DNS does not list this streamer yet | It counts itself in and sends its share. A pod that has just started appears in DNS after a delay. |
| A streamer is removed (scale down, rolling update) | It keeps sending its GPUs during a 40 s drain (preStop sleep) while the others see it gone, then stops. No GPU goes unsent ([below](#no-gaps-during-planned-scaling)). |
| Shutdown (SIGTERM) | The pass stops. The batch in flight is not counted as dropped. Nothing is kept on disk, so there is nothing to save. |
| The recording is wrong | The streamer refuses to start and names the line. The file is part of the image, so this is a mistake in the build. "Wrong" includes anything the collector would reject: an empty hostname, model or device, text over 256 bytes or with a NUL byte, a value that is not a finite number, a GPU index over 32767, or a message ID over 256 bytes. The streamer and the collector apply the same rules (`internal/readingrules`), so a recording that starts is one the collector accepts. |

**Why drop and not queue up.** The data is live. A streamer that was blocked for a minute would send a minute of old readings later, on top of the new ones. Dropping keeps the database current. It matches the choice of availability and latency over completeness in `design.md`.

**During a change in the number of streamers** no GPU is skipped, but for about a minute some are sent by two streamers, because streamers see the new list at different times ([below](#no-gaps-during-planned-scaling)).

**Addresses.** On a dual-stack cluster the headless Service lists each pod twice, once per address family. The streamer counts one address per pod: the IPv4 ones if there are any, otherwise all of them. IPv4 must therefore be the primary family of the pods, since a streamer's identity is its pod IP.

**Readiness.** A streamer is ready as soon as the recording is loaded, not when it appears in the peer list. The headless Service lists only ready pods, so a streamer that waited for the list would never get into it.

## Settings

Each is a flag, and can also be an environment variable: `STREAMER_` plus the flag name in capitals with underscores.

| Flag | Default | Meaning |
|---|---|---|
| `-recording` | required | CSV file to replay |
| `-self-id` | | This streamer's ID: its pod IP, from the Downward API (`status.podIP`) |
| `-peer-dns` | | Headless Service of the streamers. With `-peers` for local runs. With neither, the streamer is alone and sends everything |
| `-broker-dns`, `-broker-port` | `9000` | Headless Service of the brokers. `-broker-addrs` replaces it for local runs |
| `-interval` | 10 s | Time between passes |
| `-batch-size` | 100 | Readings per publish |
| `-publish-timeout` | 5 s | Give up on a batch after this long |
| `-handoff-passes` | 1 | Passes to keep sending the GPUs given away after the list changes. 0 turns the overlap off |
| `-admin-addr` | `:9100` | `/healthz`, `/readyz`, `/metrics` |

## Metrics

| Metric | Meaning |
|---|---|
| `streamer_readings_sent_total` | Readings a broker stored |
| `streamer_readings_dropped_total{reason}` | Readings skipped: `timeout`, `rejected`, `error`, `encode`, `pass_deadline`. Any increase means readings are missing |
| `streamer_pass_duration_seconds` | Time to send one pass |
| `streamer_pass_overruns_total` | Passes that ended later than the interval (one that reaches the limit counts too) |
| `streamer_peers` | Streamers in the last list |
| `streamer_handoff_gpus` | GPUs still sent only because they were given away at the last change. 0 when nothing is changing |
| `streamer_owned_gpus`, `streamer_recorded_gpus` | GPUs this streamer sends, and all GPUs. The owned counts of all streamers should add up to the recorded count: more means duplicates, fewer means skipped GPUs |

## Where the code is

| Part | Where |
|---|---|
| Reading the CSV | `internal/streamer/recording.go` |
| Who owns which GPU | `internal/streamer/ownership.go` |
| Who is running | `internal/streamer/peers.go` |
| The pass | `internal/streamer/streamer.go` |
| Flags and wiring | `cmd/streamer` |
| Streamers, brokers, collectors and PostgreSQL together | `test/system` |

## No gaps during planned scaling

When streamers are added or removed, no GPU went unsent in the measured runs; for a short time some GPUs are sent by two streamers instead. **Evidence.** The first scaling test showed a minute with 13,230 readings instead of 14,820, which looked like skipped GPUs; a per-GPU check showed it was not (a scale-up, and the minute count moves with the start phase of the streamers). The old code was then run through the full sequence 3 → 6 → 1 → 10 → 3 on kind, and it did lose readings when streamers were removed: 85 GPUs missed one pass going from 6 streamers to 1, and 53 going from 10 to 3 (1,380 readings; no loss going up). The same sequence with these changes had no GPU wait more than 15 s at any overlap from 0 to 3 ([testing_results.md](testing_results.md#9-handoff-and-drain-measured)). One run per setting, and the old code lost nothing in an earlier, shorter run, so the loss depends on timing; a streamer that crashes (no drain) is not covered.

### Why there was a gap

Streamers learn the peer list from DNS, each on its own pass, and CoreDNS caches answers for up to 30 s (`cache 30` in the cluster's Corefile). So for a while they disagree about the list. On scale up, an existing streamer let go of GPUs before the new streamer sent them, and a new streamer sent nothing until DNS listed it. On scale down, Kubernetes takes the leaving pod out of the Service and sends it SIGTERM at once, so it stopped before the others took its GPUs.

### What the streamer does now

1. **A streamer DNS has never listed counts itself in.** A new pod sends its share from its first pass, while DNS still leaves it out.
2. **A streamer DNS has listed and then leaves out keeps its last list.** It is being stopped and is draining (point 4). It keeps sending the GPUs it had, as it does when a lookup fails. It must not recalculate: as other leaving streamers drop out of DNS too, it would count itself in with fewer and fewer peers and take their GPUs and the survivors'. The first run on kind, without this rule, showed exactly that (five leaving streamers owned 870 GPUs between them).
3. **Overlap after a change of list.** When the list changes, the GPUs a streamer gives away are still sent for `-handoff-passes` passes (default 1). Measured on kind, no GPU went more than 15 s without a reading at 0, 1, 2 or 3 passes (so the drain and the frozen list do the work, and the overlap is a precaution) ([testing_results.md](testing_results.md#9-handoff-and-drain-measured)), so one pass is kept and more only adds duplicates. A change during an overlap starts a new overlap from everything being sent, so a GPU is never let go before a full overlap. The code is `refreshPeers`, `setHandoff` and `endHandoffPass` in [streamer.go](../internal/streamer/streamer.go).
4. **Drain before stopping.** The chart gives the streamer a `preStop` hook with the built-in sleep action (no shell needed; the images have none), so Kubernetes waits before sending SIGTERM:

```yaml
lifecycle:
  preStop:
    sleep: { seconds: 40 }        # streamer.drainSeconds: 30 s DNS cache + one pass
terminationGracePeriodSeconds: 50 # drain + 10 s to finish
```

### Duplicates, and why they are accepted

Every point above turns a gap into a stretch where two streamers send the same GPU.

- **In production** the reading's time comes from the GPU (the DCGM sample time), so both copies have the same `(gpu_uuid, ts, metric_name)` and message ID. The table's primary key keeps one.
- **In this simulation** each streamer stamps its own pass time, so both copies are stored. On kind, a scaling sequence of 3 → 6 → 1 → 10 → 3 stored about 1.3 to 1.5 times the readings of the old code, depending on the overlap (table in [testing_results.md](testing_results.md#9-handoff-and-drain-measured)). Most of it comes from a new streamer counting itself in and a leaving streamer draining, not from the overlap. Times are not rounded to make the copies match, because production does not need it.

### What is not covered

- **A crash** has no drain. Four forced kills on kind left no gap, but one run per kill is not a guarantee: a GPU can still wait until the others' DNS answer changes and their next pass runs (about 11 s measured, up to about 40 s), and a node failure keeps a pod in the Service longer than a forced delete does (not tested). Faster detection would need something like watching Kubernetes EndpointSlices instead of DNS, which adds a client-go dependency and RBAC rules. It is a future goal.
- **Fewer duplicates.** A shorter overlap, or a new streamer that waits for DNS before claiming GPUs, would send fewer copies but brings back short gaps. Telemetry favours the copies.

### Costs

- Removing a streamer takes 40 s longer, and so does each pod of a rolling update.
- Extra readings in the simulation after each change (above): about 30 to 50% more than one send per GPU per pass during a scaling sequence.

### Tests

- **Unit** (`internal/streamer`, table-driven, no sleeping): a streamer DNS leaves out still sends its share (new and leaving); a GPU given away is sent for exactly `handoff-passes` passes, then stops, and 0 turns it off; a change during an overlap starts a new one; a GPU won back during an overlap is sent once; a streamer left with no GPUs still sends its handoff; a leaving streamer keeps its GPUs and takes no others. Each was checked by breaking the code on purpose; the two that survived at first led to removing a redundant check and to the "left with no GPUs" test.
- **Chart** (`test/chart`): the streamer has the preStop sleep, of at least 40 s, a grace period of drain plus 10 s, and `-handoff-passes`.
- **On kind:** [testing_results.md](testing_results.md#9-handoff-and-drain-measured).
