# Testing results

The results of the final checks, run on 2026-12-18 from the committed code. What each test is and how to run it is in [TESTING.md](../TESTING.md). Everything below was measured in this run unless it says otherwise.

**Machine:** MacBook (Apple silicon, on battery), Go 1.27.5, Colima with Docker 29.5.2 (4 CPUs, 6 GiB), kind v0.33.0 (one control-plane node and two workers), Helm v4.3.3, golangci-lint 2.16.0.

## Summary

| Check | Result |
|---|---|
| `make test` (unit tests, `-race`) | Pass, all packages |
| `make coverage` | **83.7%** of statements, no PostgreSQL (see below) |
| `make vet`, `gofmt -l .` | Clean |
| `make lint` (golangci-lint) | **0 issues** (57 found and fixed earlier today) |
| `make helm-lint` | Pass (1 advice: no chart icon) |
| `make openapi` | `api/openapi.yaml` unchanged; the gateway's `/openapi.yaml` is identical to the committed file |
| `make kind-up` and `make deploy` from nothing | Cluster in 19 s; images built, loaded and chart installed in 73 s; all pods ready |
| API: 247 GPUs, paging, time windows, errors | As specified (details below) |
| Kill a collector and a broker together | No reading lost, no duplicates |
| Scale streamers and collectors (1, 3, 6, 10) | All 247 GPUs owned at every size |
| Scaling after the handoff change (section 9) | No minute below 14,820 and no GPU waited over 15 s; extra readings for about a minute after each change. The old code, on the same sequence, lost one pass of 117 GPUs when streamers were removed |

## 1. Unit tests, coverage and static checks

`make coverage` ran **without** a PostgreSQL server, so the database tests skipped themselves.

| Package | Coverage | Package | Coverage |
|---|---|---|---|
| `internal/api` | 97.0% | `internal/mq/wal` | 91.7% |
| `internal/collector` | 97.3% | `internal/observability` | 97.9% |
| `internal/config` | 100.0% | `internal/streamer` | 96.3% |
| `internal/mq/broker` | 95.4% | `internal/version` | 100.0% |
| `internal/mq/client` | 97.0% | `internal/store` | 48.5% (without PostgreSQL) |
| `cmd/streamer` | 77.8% | `cmd/collector` | 77.1% |
| `cmd/broker` | 76.8% | `cmd/gateway` | 68.5% |
| `cmd/retention` | 59.1% | `cmd/migrate` | 46.9% |

**Total: 83.7%.** With a PostgreSQL server, `internal/store` rises and the total was **86.9%** in the earlier run documented in [TESTING.md](../TESTING.md#coverage) (238 tests); that run was not repeated today. The lower `cmd/*` numbers are the real `main` functions and what only a deployed process does. Generated code under `proto/` is left out.

The six lint fixes that changed production code (`stop()` before `os.Exit` in each `main`, `%w` for the last broker error, renamed backoff defaults, builtins no longer shadowed, explicit ignored `Close` and `pause` results) left every test passing.

## 2. Installation on kind

| Step | Result |
|---|---|
| `make kind-up` | 19 s |
| `make deploy` (builds six images, loads them, `helm upgrade --install`, waits) | 73 s |
| Pods after 48 s | 3 brokers, 2 collectors, 2 gateways, PostgreSQL and 3 streamers `Running`; `migrate` `Completed` after 3 restarts (it retries until PostgreSQL accepts connections, as documented) |
| Image sizes | broker 25.3 MB, collector 30.7 MB, gateway 31.3 MB, migrate 29.1 MB, retention 29 MB, streamer 26.3 MB |

## 3. The API, through a port-forward

| Check | Result |
|---|---|
| GPUs in the database after the first minute | **247** |
| Paging through `GET /api/v1/gpus?limit=100` by cursor | **247** GPUs in total |
| `GET /api/v1/gpus/{uuid}/telemetry?start_time=…&limit=3` | Readings in time order, metrics in name order |
| Inclusive bounds: `start_time` = `end_time` = one reading's time | **10** readings (all 10 metrics of that pass) |
| Unknown GPU | `404` |
| `start_time=yesterday` | `400` |
| `start_time` after `end_time` | `400` |
| `limit=0` | `400` |
| `cursor=garbage` | `400` |
| Known GPU, range in 2099 | `200`, empty list |
| `GET /openapi.yaml` | Served; identical to `api/openapi.yaml` |

## 4. Steady state

Every full minute holds **14,820** readings (6 passes of 2,470: 247 GPUs × 10 metrics) with 3 streamers and 2 collectors. The count in the database reached 195,130 readings for 247 GPUs by the end of the run. `streamer_readings_dropped_total` and `streamer_pass_overruns_total` were **0** on every streamer, and a query for repeated `(gpu_uuid, ts, metric_name)` keys returned **0**.

## 5. Failure: kill a collector and a broker together

At 05:25:25 UTC one collector pod and `telemetry-broker-1` were deleted at the same moment.

| Minute (UTC) | Readings |
|---|---|
| 05:25 (the kill happened in it) | **14,820** |
| 05:26 | **14,820** |
| 05:27 (checked at 05:27:55) | **14,820** |

Both pods were replaced within the wait (`broker-1` and the new collector were `Running` at the check). No streamer dropped a reading, and there were no duplicate keys. This run shows the result, not the mechanism: by design, the messages the dead collector held go to the other collector when their leases run out, and the broker comes back with its disk.

## 6. Scaling streamers and collectors

Each step waited for the new pods, then 45 to 60 seconds. "Owned GPUs" is the sum of `streamer_owned_gpus` over all streamers; it must be 247.

| Streamers | Collectors | Owned GPUs (sum) |
|---|---|---|
| 6 | 10 (all 10 `Running`) | **247** |
| 1 | 1 | **247** |
| 10 | 10 | **247** |
| 3 | 2 | **247** |

Readings per minute around the changes: 05:44 **14,820** (1 streamer, 1 collector), 05:45 **13,230** (the minute in which streamers went from 1 to 10), 05:46 **14,820**. The dip in 05:45 looked like skipped GPUs. **Section 9 later showed it was not**: checked per GPU, no GPU went more than 15 s without a reading in that window (the longest gap was 13.1 s, a shift in when streamers start their passes). A per-minute count moves when passes shift, so it cannot show a gap. (That window was a scale-up. Section 9 shows the old code does lose readings, but when streamers are removed.)

## 7. Not tested

- A node failure, a PostgreSQL restart under load, a cloud cluster, and the peak rate of 25,000 messages/s over gRPC (only the disk log is benchmarked: about 234,000 messages/s, [TESTING.md](../TESTING.md#benchmark)).
- A hard `kill -9` of a broker process with a count of every message after it. Today's test deletes pods, which sends SIGTERM first.
- Load on the API, and more GPUs than the 247 in the sample recording.
- The scaling check ran for about a minute per size, not for hours.

## 9. Handoff and drain, measured

Section 6 found a minute short by 1,590 readings while streamers went from 1 to 10, which looked like skipped GPUs. The streamer was changed to close that apparent gap ([docs/streamer.md](streamer.md#no-gaps-during-planned-scaling)): a new streamer counts itself in before DNS lists it, a leaving streamer keeps its last list, GPUs given away are still sent for 3 passes, and a removed streamer drains for 40 s (preStop sleep) before SIGTERM. Then the same scaling was run again on kind, after `make deploy` (`make test`, `make lint` and the chart tests passed first).

**First run (06:15 to 06:23 UTC).** No minute fell below 14,820, but during 6 → 1 the five leaving streamers owned 870 GPUs between them, instead of about 206: as the others dropped out of DNS, each leaving streamer counted itself in with fewer peers and took their GPUs. Minutes reached 33,510 and 40,880. The streamer was fixed so that a streamer DNS has listed before keeps its last list once it drops out, with a test that fails without the fix, and redeployed.

**Second run (06:24 to 06:32 UTC),** with that fix. Each step waited 20 s, sampled, then 70 s and sampled again. "Owned" is the sum of `streamer_owned_gpus` over the running streamers, "handoff" the sum of `streamer_handoff_gpus`.

| Step (UTC) | After 20 s | After 90 s |
|---|---|---|
| 3 → 6 (06:26:10) | owned 247, handoff 184 | owned 247, handoff 0 |
| 6 → 1 (06:27:40) | 6 running (5 draining), owned 615 | 1 running, owned 247 |
| 1 → 10 (06:29:11) | owned 247, handoff 692 | owned 247, handoff 0 |
| 10 → 3 (06:30:42) | 10 running (7 draining), owned 419 | 3 running, owned 247 |

| Minute (UTC) | Readings | |
|---|---|---|
| 06:23 to 06:25 | 14,820 each | steady, 3 streamers |
| 06:26 | 21,290 | 3 → 6 |
| 06:27 | 21,400 | overlap ends; 6 → 1 starts |
| 06:28 | 24,610 | five streamers draining |
| 06:29 | 40,240 | 1 → 10 |
| 06:30 | 17,150 | overlap ends; 10 → 3 starts |
| 06:31 | 19,980 | seven streamers draining |

- **No minute below 14,820**, so no GPU went unsent during any change. Dropped readings and pass overruns were 0 on every streamer, and the laptop did not sleep (macOS power log).
- **Extra readings** are the copies sent by two streamers: 1.4 to 2.7 times the usual count for about a minute after each change. They are largest when going from 1 to 10, because each new streamer first sees only part of the list and claims a large share. In production, copies of a reading carry the GPU's own time and the database keeps one; in this simulation each streamer stamps its own time, so both are stored.
- **Removed streamers** stayed `Terminating` for the 40 s drain, as designed.
- **Not run:** a rolling update under load, and a node failure. A crash of a streamer was run afterwards (below).

### Are readings dropped, and does the overlap matter?

Dropped readings (`streamer_readings_dropped_total`) and pass overruns were **0** in every run. That counter cannot see a GPU that no streamer owns, so each run was also checked per GPU: the most one GPU waited between two readings of the same metric (a pass comes every 10 s, so more than 15 s means a skipped pass), and how many readings came less than 5 s after the previous one for the same GPU (a GPU sent twice).

| Setting (same sequence: 3 → 6 → 1 → 10 → 3) | Gaps over 15 s | Longest gap | Readings sent twice | Sends per GPU per pass |
|---|---|---|---|---|
| Old code, full sequence (08:12:41 to 08:19:13 UTC) | **1,380** | **19.6 s** | 0 | 0.98 |
| Old code, earlier run (1 → 10 → 3 only, 05:44 to 05:47) | 0 | 13.1 s | 0 | 0.96 |
| Overlap 0 | 0 | 10.0 s | 2,531 | 1.32 |
| Overlap 1 (**default**) | 0 | 10.0 s | 3,286 | 1.40 |
| Overlap 2 | 0 | 10.0 s | 4,574 | 1.41 |
| Overlap 3 | 0 | 10.0 s | 5,765 | 1.50 |

- **The old code does lose readings, on scale-down.** Run through the same 3 → 6 → 1 → 10 → 3 sequence (images built from the last commit in a separate worktree, deployed with its own chart, then the current code redeployed), it left 1,380 readings missing: 85 GPUs went 19.6 s between readings when 6 streamers became 1 (08:14:02 to 08:14:22), and 53 GPUs went 18.7 s when 10 became 3 (08:17:03 to 08:17:22). Each of those GPUs missed exactly one pass (10 metrics each, so 850 + 530 readings), 117 different GPUs in all. The per-minute counts show the same: 13,970 in 08:14 and 14,290 in 08:17, against 14,820. Going up lost nothing. The cause is a removed streamer stopping at once, so its GPUs wait for the others to see the new list. Dropped readings and overruns were not read for this run, because the streamers had been removed.
- **The changes close it, in these runs.** Every run with the new code (overlap 0, 1, 2 and 3) had no GPU over 15 s. Overlap 0 also had none, so the part that matters here is the drain (a removed streamer keeps sending for 40 s) and the leaving streamer keeping its list; the overlap pass itself is not shown to be needed. It is kept at 1 as a precaution for a streamer that gives up a GPU a moment before the new owner sends it.
- **Limits of this evidence.** One run per setting. The earlier old-code run (1 → 10 → 3 only) had no gap at all, so the loss depends on when each streamer happens to refresh its list (DNS is cached for 30 s) and will not happen every time. A crash is covered in the next section, also with one run per kill.
- **The cost is duplicates**, 1.3 to 1.5 sends per GPU per pass during the sequence, against 0.98 for the old code. Most of them come from a new streamer counting itself in and from draining streamers, not from the overlap itself: overlap 0 already has 2,531. Each extra pass of overlap adds about 700 to 1,200 more.
- **Default set to 1 pass.** One pass is the cheapest setting that still covers a streamer that gives up a GPU a moment before the new owner sends it.

### A streamer that crashes

The drain does not help a streamer that dies at once, so one was force-deleted (`kubectl delete pod --grace-period=0 --force`, so no drain) with 3 streamers running: four times, at 08:42:07, 08:44:14, 08:44:57 and 08:45:44 UTC, at different points of the 10 s pass, the Deployment starting a replacement each time. Checked per GPU, as above: **no gap over 15 s**, no missing readings, and no minute below 14,820 (08:42 had 15,940, 08:44 16,140 and 08:45 15,660, copies sent by two streamers while the replacement joined). So a crash left no gap here, contrary to the one pass that was expected. Limits: four kills of one streamer out of three, a replacement that started within seconds, and a forced delete removes the pod from the Service at once, which a node failure would not (not tested).
