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
| A streamer dies | Its pod leaves the Service. The others recalculate on their next pass and take its GPUs, which takes up to one pass plus the few seconds that DNS holds the old list. On a kind cluster with a 10 s interval, after one streamer was deleted the rest and its replacement agreed again, owning all 247 GPUs, after about 11 s (one run, see [deployment.md](deployment.md#measured)). Readings due from its GPUs in that time are not sent. |
| DNS fails | The last list is kept. A streamer that has never had a list sends nothing. |
| This streamer is not in the list yet | It sends nothing, and says so once. A pod that has just started appears in DNS after a delay. |
| Shutdown (SIGTERM) | The pass stops. The batch in flight is not counted as dropped. Nothing is kept on disk, so there is nothing to save. |
| The recording is wrong | The streamer refuses to start and names the line. The file is part of the image, so this is a mistake in the build. |

**Why drop and not queue up.** The data is live. A streamer that was blocked for a minute would send a minute of old readings later, on top of the new ones. Dropping keeps the database current. It matches the choice of availability and latency over completeness in `design.md`.

**During a change in the number of streamers** a GPU may be sent twice or skipped for up to the DNS delay, because streamers see the new list at different times. This is simulated data.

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
| `-admin-addr` | `:9100` | `/healthz`, `/readyz`, `/metrics` |

## Metrics

| Metric | Meaning |
|---|---|
| `streamer_readings_sent_total` | Readings a broker stored |
| `streamer_readings_dropped_total{reason}` | Readings skipped: `timeout`, `rejected`, `error`, `encode`. Any increase means readings are missing |
| `streamer_pass_duration_seconds` | Time to send one pass |
| `streamer_pass_overruns_total` | Passes longer than the interval |
| `streamer_peers` | Streamers in the last list |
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
