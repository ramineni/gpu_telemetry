# Testing

Two parts. **Part 1** is the automated tests: what exists, how to run each kind, what it checks, and what was measured. **Part 2** is a hand-run guide for installing the whole pipeline on a kind cluster and breaking it on purpose.

- [Part 1: automated tests](#part-1-automated-tests)
  - [What there is](#what-there-is)
  - [How to run them](#how-to-run-them)
  - [Unit tests](#unit-tests)
  - [Integration tests (PostgreSQL)](#integration-tests-postgresql)
  - [System tests](#system-tests)
  - [Chart tests](#chart-tests)
  - [Static checks](#static-checks)
  - [Coverage](#coverage)
  - [Benchmark](#benchmark)
  - [Not tested yet](#not-tested-yet)
  - [How the tests are written](#how-the-tests-are-written)
- [Part 2: installing and testing on a kind cluster (by hand)](#part-2-installing-and-testing-on-a-kind-cluster-by-hand)

# Part 1: automated tests

All of it is Go (`go test`, with [testify](https://github.com/stretchr/testify)), run with the race detector. The numbers below were measured on 17 December 2026 on an Apple M5 (10 cores) with Go 1.27.5 and a local PostgreSQL: **238 tests, all passing**.

## What there is

| Kind | Tests | Where | Needs | Checks |
|---|---|---|---|---|
| Unit and in-process component | 192 | `internal/...`, `cmd/...` | nothing | Each part alone, with fakes or in-process servers and real files on disk |
| Integration | 31 | `internal/store`, `internal/collector`, `internal/api`, `cmd/...` | PostgreSQL | A part against a real database |
| System | 3 | `test/system` | PostgreSQL | Streamers, brokers, collectors, database and API together |
| Chart | 12 | `test/chart` | `helm` | The Helm chart against the real binaries and the security rules |

Without PostgreSQL, 204 tests run and the 34 that need it (31 integration and 3 system) **skip themselves**, so plain `go test` always works.

| Package | Tests | Coverage | Package | Tests | Coverage |
|---|---|---|---|---|---|
| `internal/mq/wal` | 19 | 91.7% | `internal/streamer` | 29 | 96.3% |
| `internal/mq/broker` | 29 | 95.4% | `internal/api` | 28 | 97.0% |
| `internal/mq/client` | 32 | 96.9% | `internal/observability` | 5 | 97.9% |
| `internal/store` | 25 | 89.1% | `internal/config`, `internal/version` | 4 | 100% |
| `internal/collector` | 15 | 97.3% | `cmd/*` (6 binaries) | 37 | 48% to 78% |
| `test/system` | 3 | | `test/chart` | 12 | |

Coverage is measured with PostgreSQL available, so the integration tests count.

## How to run them

From the project folder (Go 1.27.5 is the only requirement for the first line):

```
make test            # everything that needs no server: the 204 tests, with -race
make vet             # go vet
gofmt -l .           # must print nothing
make coverage        # all tests with -race and coverage; prints the total (86.9%)
make coverage-html   # the same, plus coverage/coverage.html
make helm-lint       # lints the chart
```

Run one package or one test:

```
go test -race -count=1 ./internal/mq/wal/
go test -race -count=1 -run TestTornWriteAtEveryByte ./internal/mq/wal/
```

To run the PostgreSQL tests too, give the tests a server they may create schemas in:

```
export TELEMETRY_TEST_DATABASE_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
go test -race -count=1 ./...        # all 238
```

`make test-db` does the same for only the store, collector, `cmd` and `test` packages. It **leaves out `internal/api`**, whose 7 database tests then do not run at all; use the `go test ./...` line above to run everything.

No PostgreSQL on the machine? A throwaway one, with Homebrew's PostgreSQL (the numbers above came from this):

```
initdb -D /tmp/pgtest -U postgres --auth=trust
pg_ctl -D /tmp/pgtest -o "-p 54329 -c listen_addresses=127.0.0.1 -c fsync=off" -l /tmp/pgtest.log -w start
export TELEMETRY_TEST_DATABASE_URL='postgres://postgres@127.0.0.1:54329/postgres?sslmode=disable'
# ... run the tests ...
pg_ctl -D /tmp/pgtest stop && rm -rf /tmp/pgtest
```

Each test makes a schema of its own (`storetest`) and removes it when done, so tests can run in parallel and leave the database as they found it.

## Unit tests

192 tests. They need no server, and they are fast: each package takes 1 to 9 seconds.

- **Disk log (`internal/mq/wal`, 19).** Append, read and reopen; acknowledgements surviving a restart; a **torn write at every byte** of the last record (the log must reopen and keep what was complete); a damaged older segment refusing to open; leftover temp files removed; a second open of the same folder refused; a full log draining and recovering; a failed write undone; concurrent appends sharing one flush; the acknowledgement bitmap at its 64-bit word edges.
- **Broker (`internal/mq/broker`, 29).** Leases handed out in order and never to two collectors; expired leases redelivered first; a late acknowledgement accepted; unknown or repeated acknowledgements ignored; the in-flight cap and the byte limit; fetch waiting and waking; the attempt limit moving a message to the dead-letter log (and what happens when that log is full or unwritable); damaged messages skipped but kept; restart making unacknowledged messages ready again; publish validation and limits; gRPC error codes and the full-disk answer.
- **Clients (`internal/mq/client`, 32).** The streamer's client: failover keeping message IDs, retry of retryable failures only, no retry of permanent ones, a failed broker rested, large batches split, load spread, a changed broker list followed. The collector's client: acknowledges only after the handler succeeds, leaves failed batches alone, handler deadline shorter than the lease, fetches only when downstream is ready, a dead broker not blocking the others, shutdown letting the handler finish and then cancelling it. One test publishes through a broker restart and checks every message is consumed.
- **Streamer (`internal/streamer`, 29).** Every GPU has exactly one owner, whatever the order of peers; when a streamer leaves, only its GPUs change hands; the recording is read and checked; a pass sends batches with the right time; failures are dropped, counted and logged once per outage; shutdown mid-pass counts no false drops; a hanging batch is given up on.
- **Collector (`internal/collector`, 11 unit).** A batch saves every valid reading; repeats are counted apart from new ones; a message the database cannot take is rejected and counted without blocking the rest; a database failure leaves the whole batch for redelivery; metrics start at zero for every reason.
- **Store, API, config (`internal/store` 8 unit, `internal/api` 21 unit, `internal/config`, `internal/observability`, `internal/version`).** Options checked without leaking the password; the SQL adds only the conditions asked for; page size checked before the database is used; **cursors survive a round trip and bad ones are refused**; empty lists are `[]` not `null`; bad requests get 400 and never reach the database; an unknown GPU gets 404; a database failure or a wait that is too long gets 503 without leaking the cause; metrics count requests by route and status; graceful shutdown lets a request finish. **`TestCommittedOpenAPIDocumentIsUpToDate` fails if `api/openapi.yaml` is stale**: fix with `make openapi`.
- **Binaries (`cmd/*`, 34 unit).** For each of the six: flags, environment and defaults, bad input refused, secrets taken from the environment, start-up failures reported (an address in use, a missing recording, an unusable database URL), and a start, answer and clean stop. These run the real `run` function in the test process; they are not the deployed images.

## Integration tests (PostgreSQL)

31 tests, skipped without `TELEMETRY_TEST_DATABASE_URL`.

- **Store (17).** Migrations can run again; saving stores the GPU and its readings, ignores repeats, and is all-or-nothing; two collectors saving the same GPUs together **do not deadlock**; deleting old readings keeps the cutoff itself and the GPUs; **time bounds are inclusive**; reading page by page with a cursor returns every reading once, in time order; unknown GPU and empty range told apart; read-only connections refuse writes; **each database role gets only the rights it needs** (the gateway cannot insert, the collector cannot delete, the retention job cannot update).
- **Collector (4).** Messages saved to PostgreSQL and redelivery tolerated; one bad message does not block the batch; an error while the database is closed; several collectors saving overlapping batches together.
- **API (7).** Against real data: paging through GPUs and readings returns each once; bounds inclusive; one GPU's readings never include another's; a known GPU with nothing in range is `200` with `[]`, an unknown one `404`; a database outage gets `503`.
- **`cmd` (3).** The gateway connects read-only; `retention` deletes only readings older than the period; `migrate` succeeds on an up-to-date database.

## System tests

3 tests in `test/system/pipeline_test.go`, 6 to 10 seconds in all. They start real brokers (on disk), streamers, collectors and the API inside the test process, over real gRPC, with PostgreSQL, and feed in the real recording (`data/*.csv`, 247 GPUs):

1. **Every reading of one pass of the recording reaches PostgreSQL exactly once**: three streamers split the GPUs, two collectors save them, every GPU ends with all ten metrics, and values arrive unchanged.
2. **No confirmed reading is lost when a broker restarts and a collector stops** during a run of several passes: every reading a broker confirmed must be in the database once the brokers are drained.
3. **The API serves what the streamers sent**, readings and GPUs, through the real HTTP handler.

```
go test -race -count=1 ./test/system/        # with TELEMETRY_TEST_DATABASE_URL set
```

They show how the parts work together, not how they are deployed: for that, see Part 2.

## Chart tests

12 tests in `test/chart`, about 8 seconds. They render the Helm chart with `helm template` and build the real binaries, then check that: every part is there; every flag and environment variable the chart sets exists in the binary; each component gets the settings it requires; service names in arguments exist and Services select the pods of their component; **every pod follows the security rules** in `docs/deployment.md`; long-running pods have probes; **passwords are only in the Secret**; the broker volume is larger than its disk limit; the broker is given longer than its shutdown to stop; the collector waits for the tables; replica counts come from the values. Skipped when `helm` is not installed.

```
go test -race -count=1 ./test/chart/
```

## Static checks

`make vet` and `gofmt -l .` pass. `make helm-lint` passes (one advice: the chart has no icon). `make lint` (golangci-lint 2.16.0, with the linters in `.golangci.yml`: errcheck, govet, staticcheck, revive, gocritic, bodyclose, errorlint, misspell, unconvert, and the gofmt and goimports formatters) reports **0 issues**. The first run found 57 (golangci-lint shows only 43 until told otherwise); all are fixed, and `golangci-lint` has to be installed to run it (`brew install golangci-lint`).

## Coverage

**86.9%** of statements (`make coverage`, generated code under `proto/` left out, PostgreSQL available). The pipeline packages are at 89% to 100%. The `cmd/*` packages are lower (48% to 78%), `cmd/migrate` lowest at 48.4%; the part not covered is the real `main` function and what only a deployed process does.

## Benchmark

One benchmark exists: `BenchmarkAppend` in `internal/mq/wal/wal_test.go`. It measures **the broker's disk log alone** (no network, no leasing): 20 goroutines each append batches of 100 messages of 450 bytes, a size like the real readings, with every batch flushed to disk (group commit lets concurrent appends share a flush).

```
go test -run '^$' -bench BenchmarkAppend -benchtime 3s -count 3 ./internal/mq/wal/
```

| Run | Time per batch of 100 | Messages per second |
|---|---|---|
| 1 | 425,857 ns | 234,836 |
| 2 | 433,945 ns | 230,461 |
| 3 | 423,098 ns | 236,365 |

About **234,000 messages/s (roughly 105 MB/s)** on an Apple M5 with its internal SSD, Go 1.27.5. The requirement is 25,000 messages/s for a broker (10 streamers sending the whole file every second), so the disk log has about nine times that to spare; spread over three brokers each needs about 8,000/s. An earlier run, quoted in `internal/mq/client/README.md`, gave about 215,000; flush speed varies with the machine and the state of the disk, so treat these as an order of magnitude, not a promise. On the cluster, the whole pipeline held 14,820 readings per minute with nothing lost (Part 2).

## Not tested yet

Said plainly, so nobody assumes otherwise:

- **No end-to-end throughput benchmark.** `docs/design.md` and `docs/message-queue.md` planned a `make bench` that measures a broker at 25,000 messages/s over gRPC. It was not built and the Makefile has no such target; it is a future goal. Only the disk log is benchmarked.
- **No crash test with real processes.** `docs/message-queue.md` plans one (`kill -9` of broker processes, then every confirmed message must be consumed). Today the system test restarts an in-process broker, and `cmd/broker` tests restart and stop the real `run`; neither is a hard kill or a power loss.
- **No load test of the API**, and no test with more than the 247 GPUs of the sample recording.
- **The cluster checks are manual** (Part 2): there is no CI configuration in the repository that runs them.

## How the tests are written

- Table-driven where there are many cases; names say what must happen (`TestTornWriteAtEveryByte`).
- **Little sleeping.** Time-dependent unit tests (leases, intervals, timeouts in the streamer, API and broker queue) use `testing/synctest`, so they are fast and do not flake. The system test, which uses real brokers and a real clock, does wait for short periods and polls with `require.Eventually`.
- Always with `-race` (`make test` does it).
- A new test is checked by **breaking the code on purpose** and seeing it fail.
- Tests that need PostgreSQL or `helm` skip themselves when it is missing.
- Brokers in tests are real (`internal/mq/mqtest`: a real disk log and a real gRPC server on a free port), not mocks, so the tests exercise the same paths as the deployed broker.

# Part 2: installing and testing on a kind cluster (by hand)

A step-by-step guide to run the whole pipeline on a laptop and try it by hand. Every command here was run on macOS with Colima, and the results quoted are what that run showed. Why the chart is built as it is: [docs/deployment.md](docs/deployment.md).

**You need** macOS with [Homebrew](https://brew.sh), about 6 GB of free memory and 10 GB of disk. Go is not needed to run the pipeline (the images are built inside Docker); it is needed only for `make test`.

- [1. Install the tools](#1-install-the-tools)
- [2. Create the cluster and install the pipeline](#2-create-the-cluster-and-install-the-pipeline)
- [3. Check that it works](#3-check-that-it-works)
- [4. Try the API](#4-try-the-api)
- [5. Look inside](#5-look-inside)
- [6. Break things](#6-break-things)
- [7. Clean up](#7-clean-up)
- [Problems](#problems)

## 1. Install the tools

```
brew install docker colima kind kubectl helm
colima start --vm-type vz --cpu 4 --memory 6 --disk 40
docker info | grep -E "Server Version|CPUs|Total Memory"      # the server answers: 4 CPUs, about 5.8 GiB
```

Colima runs a small Linux VM that holds Docker. kind makes Kubernetes nodes as containers inside it. If you use Docker Desktop instead, skip `colima`; give it at least 4 CPUs and 6 GB.

## 2. Create the cluster and install the pipeline

From the project folder:

```
make kind-up       # a cluster named "gpu-telemetry": one control-plane node and two workers
make deploy        # builds six images, loads them into the cluster, installs the chart, waits until all is ready
```

From nothing (`make kind-down kind-up deploy`, with the Docker base images already downloaded) this took **1 minute 38 seconds** on the test machine. The first time it takes longer, while Docker downloads the base images and kind its node image.

`make deploy` stops with an error if something does not become ready within 6 minutes. Run it again after a fix: it installs or upgrades. Run it also after any code or chart change: it rebuilds the images, loads them and upgrades.

`make kind-up` and `make deploy` use these settings, which you can change on the command line:

| Variable | Default | Meaning |
|---|---|---|
| `KIND_CLUSTER` | `gpu-telemetry` | Cluster name |
| `RELEASE` | `telemetry` | Helm release name; pods are named `telemetry-…` |
| `IMAGE_REPO`, `IMAGE_TAG` | `gpu-telemetry`, `dev` | Image names, as `IMAGE_REPO/<component>:IMAGE_TAG` |

The chart's own settings (replica counts, the streamer interval, volume sizes, how long readings are kept) are in [deploy/helm/gpu-telemetry/values.yaml](deploy/helm/gpu-telemetry/values.yaml); `values-kind.yaml` makes them smaller for a laptop. To deploy to another cluster, build and push the images to a registry it can read, then `helm upgrade --install telemetry deploy/helm/gpu-telemetry --set image.repository=REGISTRY/gpu-telemetry --set image.tag=TAG`. Only the kind setup has been run; see [docs/deployment.md](docs/deployment.md).

## 3. Check that it works

```
kubectl get pods
```

You should see, all `Running` (the `migrate` pod says `Completed`, and may show a few restarts: it tries again until PostgreSQL accepts connections):

```
telemetry-broker-0 / -1 / -2                1/1   Running
telemetry-collector-...  (2 of them)        1/1   Running
telemetry-gateway-...    (2 of them)        1/1   Running
telemetry-postgres-0                        1/1   Running
telemetry-streamer-...   (3 of them)        1/1   Running
telemetry-migrate-1-...                     0/1   Completed
```

Open **a second terminal** and leave this running while you test. It makes the API available at `localhost:8080`:

```
kubectl port-forward svc/telemetry-gateway 8080:80
```

Back in the first terminal, put these helpers in your shell. They are used below:

```
db()     { kubectl exec telemetry-postgres-0 -- psql -U postgres -d telemetry -c "$1"; }
metric() { kubectl get --raw "/api/v1/namespaces/default/pods/$1:9100/proxy/metrics" | grep -E "$2"; }
```

`db` runs SQL as the database's administrator. `metric POD REGEX` reads a pod's Prometheus metrics through the Kubernetes API, because the images have no shell or `curl`.

**The first check.** After a minute of running:

```
db "SELECT (SELECT count(*) FROM gpus) AS gpus, (SELECT count(*) FROM telemetry) AS readings, (SELECT max(ts) FROM telemetry) AS newest"
```

Expect `gpus = 247`, and `readings` growing by 2,470 every 10 seconds (the whole recording, shared between the three streamers).

**A steady rate to compare against.** Readings per minute:

```
db "SELECT date_trunc('minute', ts) AS minute, count(*) AS readings FROM telemetry GROUP BY 1 ORDER BY 1 DESC LIMIT 6"
```

Every full minute has **14,820** readings: 6 passes of 2,470 (247 GPUs × 10 metrics). The newest minute is partly done, and the oldest may be too. This number does not depend on how many streamers run, only on `streamer.interval`. It is the best single check in this guide: if it stays 14,820 through a failure, nothing was lost.

## 4. Try the API

With the port-forward running. `jq` is optional; it only makes the output readable.

```
curl -s 'localhost:8080/api/v1/gpus?limit=2' | jq
```

Expect two GPUs and a `next_cursor`. Take the cursor from the answer and get the next page:

```
curl -s 'localhost:8080/api/v1/gpus?limit=2&cursor=PASTE_NEXT_CURSOR_HERE' | jq '.gpus[].uuid'
```

Follow the cursors until `next_cursor` is missing: you reach 247 GPUs in all.

**One GPU's readings.** Take a GPU and read its newest minute:

```
UUID=$(curl -s 'localhost:8080/api/v1/gpus?limit=1' | jq -r '.gpus[0].uuid')
START=$(date -u -v-1M +%Y-%m-%dT%H:%M:%SZ)             # one minute ago (macOS date; on Linux: date -u -d '1 minute ago' +%Y-%m-%dT%H:%M:%SZ)
curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?start_time=$START&limit=12" | jq -c '.readings[]'
```

Expect readings in time order: at each time, the metrics in name order. With no `start_time` you get the oldest readings still kept (the kind setup keeps 2 hours).

**Inclusive bounds.** Both ends are included. Using one reading's time as both ends returns all 10 metrics of that pass:

```
T=$(curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?start_time=$START&limit=1" | jq -r '.readings[0].timestamp')
curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?start_time=$T&end_time=$T" | jq '.readings | length'    # 10
```

**Paging through a range.** Read a range three readings at a time. The first page has `start_time`; each later page has the `cursor` and the same `end_time`, and no `start_time`:

```
END=$(date -u -v-30S +%Y-%m-%dT%H:%M:%SZ)
curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?start_time=$START&end_time=$END&limit=3" | jq -c '{n: (.readings|length), next_cursor}'
curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?end_time=$END&limit=3&cursor=PASTE_NEXT_CURSOR_HERE" | jq -c '.readings[] | [.timestamp, .metric_name]'
```

The second page continues exactly after the third reading of the first: no reading is repeated or skipped, even when a page ends in the middle of one time's metrics.

**Mistakes the API should refuse.**

| Request | Expect |
|---|---|
| `curl -s -w ' [%{http_code}]\n' localhost:8080/api/v1/gpus/GPU-nope/telemetry` | `404`, "no GPU with this uuid" |
| `…/telemetry?start_time=yesterday` | `400`, with "expected string to be RFC 3339 date-time" in `errors` |
| `…/telemetry?start_time=2025-01-02T00:00:00Z&end_time=2025-01-01T00:00:00Z` | `400`, "start_time is after end_time" |
| `…/gpus?limit=0` or `limit=10001` | `400` |
| `…/telemetry?cursor=garbage` | `400`, "cursor is not valid" |
| A known GPU with a range far in the future: `…/telemetry?start_time=2099-01-01T00:00:00Z` | `200` with `"readings": []` |

**The OpenAPI document** is served by the gateway, and committed as [api/openapi.yaml](api/openapi.yaml):

```
curl -s localhost:8080/openapi.yaml | head
```

## 5. Look inside

**Where each part stands:**

```
metric telemetry-broker-0 '^mq_broker_(published|acked|pending)'    # pending should be 0 or small
kubectl logs deploy/telemetry-collector --tail=5                    # JSON log lines, no passwords
kubectl logs deploy/telemetry-streamer --tail=5
```

`published` and `acked` count messages through that broker. `pending` is what a collector has not yet saved.

**How the GPUs are shared between streamers.** The three numbers add up to 247, and each streamer lists 3 peers:

```
for p in $(kubectl get pods -l app.kubernetes.io/component=streamer -o name | sed 's|pod/||'); do
  metric $p '^streamer_(owned_gpus|peers|readings_sent_total)'
done
```

**Dropped readings** (any increase means readings were skipped because no broker took them in time):

```
for p in $(kubectl get pods -l app.kubernetes.io/component=streamer -o name | sed 's|pod/||'); do
  metric $p 'readings_dropped_total'
done
```

**The database users and what they may do.** Each of these must fail with "permission denied":

```
db "SET ROLE telemetry_gateway;   INSERT INTO telemetry VALUES ('x', now(), 'M', 1)"
db "SET ROLE telemetry_collector; DELETE FROM telemetry"
db "SET ROLE telemetry_retention; UPDATE gpus SET hostname = 'x'"
```

**The hourly clean-up** runs at 5 minutes past each hour. Run it now (it deletes readings older than 2 hours, so it may delete nothing at first):

```
kubectl create job --from=cronjob/telemetry-retention retention-now
kubectl wait --for=condition=complete job/retention-now --timeout=90s
kubectl logs -l job-name=retention-now
kubectl delete job retention-now
```

## 6. Break things

Run `db "… GROUP BY 1 ORDER BY 1 DESC LIMIT 6"` from step 3 afterwards. The goal in every case is that full minutes stay at **14,820**.

### Scale streamers and collectors

```
kubectl scale deployment/telemetry-streamer --replicas=6
```

After about 15 seconds each streamer lists 6 peers, and the `owned_gpus` of all six add up to 247 (use the loop from step 5). Then back down: `--replicas=1` (one streamer owns all 247), then `--replicas=10`. Collectors the same: `kubectl scale deployment/telemetry-collector --replicas=1` and `--replicas=10`. `make deploy` sets the counts back to the chart's values; to scale for good, use `--set streamer.replicas=6` with `helm upgrade`.

**Expect:** no minute below 14,820. In the minute or two around a streamer change the count is higher, because some GPUs are sent by two streamers for a short time (`docs/streamer.md`); removed streamers stay `Terminating` for 40 s while they drain.

### Kill a streamer

```
kubectl delete pod $(kubectl get pods -l app.kubernetes.io/component=streamer -o name | head -1)
```

**Expect:** the others and the new pod agree again within about 11 seconds, and `owned_gpus` adds up to 247. This is the drained path: the deleted pod keeps sending for 40 s, so no GPU should miss a pass. To test a crash with no drain, add `--grace-period=0 --force` to the command. On kind, four such kills at different points of the 10 s pass left no GPU more than 15 s without a reading.

### Kill a collector

```
kubectl delete pod $(kubectl get pods -l app.kubernetes.io/component=collector -o name | head -1)
```

**Expect:** nothing is lost. The messages it held come back to the other collector when their 30-second lease runs out, and the database discards repeats.

### Kill a broker

```
kubectl delete pod telemetry-broker-1
watch kubectl get pods -l app.kubernetes.io/component=broker      # Ctrl-C to leave
```

**Expect:** the pod returns with its disk (`kubectl get pvc`), streamers publish to the other two meanwhile, and the per-minute count stays at 14,820 and the dropped counters do not move. Run together with the collector kill above, this lost nothing.

### Stop PostgreSQL

```
kubectl scale statefulset/telemetry-postgres --replicas=0
```

Wait a minute. **Expect**, in this order:

| Check | Result |
|---|---|
| `curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/api/v1/gpus` | `503` |
| `kubectl get deploy telemetry-collector` | `0/2` ready: collectors stop fetching while the database is down, so that messages keep their delivery attempts |
| `metric telemetry-broker-0 mq_broker_pending_messages` | growing, in a 90-second test to about 8,000 on each broker |

Bring it back:

```
kubectl scale statefulset/telemetry-postgres --replicas=1
```

**Expect:** within about 15 seconds the API answers `200` again and `pending` falls to 0, and the collectors are all ready within about 30 seconds (on the test run: 200 and pending 0 at the first check, 15 seconds after, and 2 of 2 collectors ready at the second). Then the per-minute counts have no gap at all: the readings of the outage were waiting in the brokers and are saved with their original times. The disk of PostgreSQL stays, so no data is lost.

Check for repeats, which must be none:

```
db "SELECT count(*) AS duplicate_keys FROM (SELECT gpu_uuid, ts, metric_name FROM telemetry GROUP BY 1,2,3 HAVING count(*) > 1) d"
```

(The key is the table's primary key, so this cannot be anything but 0; it is here to show it.)

A longer outage fills the brokers' disks: each holds 1 GiB, which at the default rate is about 8 hours; after that publishes are refused and streamers drop and count readings (`docs/design.md`, Behaviour under failure).

### What a 90-second outage showed on the test run

Per-minute counts from 07:50 to 08:00, with a broker and a collector killed at 07:56 and PostgreSQL stopped from 07:58 to 07:59: **14,820 in every full minute, no duplicate keys, no change in the dropped counters**, and the backlog back at 0 within 15 seconds of PostgreSQL returning. One run on a laptop; not a proof for other loads.

## 7. Clean up

```
make undeploy      # removes the release; the volumes (and so the data) stay
make kind-down     # removes the whole cluster and all its data
colima stop        # stops the VM and frees its 6 GB (colima start brings it back)
```

To start again from nothing: `make kind-down kind-up deploy`.

## Problems

| Symptom | Likely cause and fix |
|---|---|
| `Cannot connect to the Docker daemon` | Colima is not running: `colima start …` as in step 1 |
| `make deploy` times out | `kubectl get pods`, then `kubectl describe pod NAME` and `kubectl logs NAME` for the one that is not ready. `kubectl logs NAME --previous` shows a crashed container's last output |
| A pod is in `ImagePullBackOff` | The images were not loaded into the cluster: `make kind-load` |
| `make deploy` fails with "conflict … `.spec.replicas`" | You scaled with `kubectl`. The Makefile already passes `--force-conflicts` and sets the counts back to the values; if you run `helm upgrade` yourself, add that flag |
| `curl` says "connection refused" on port 8080 | The `kubectl port-forward` terminal was closed, or restarted pods ended it. Start it again |
| A port is in use | Another program holds 8080: use `kubectl port-forward svc/telemetry-gateway 8081:80` and change the URLs |
| Everything is `Pending` | The VM is too small: `colima stop`, then `colima start --cpu 4 --memory 6` |
| After a laptop restart the cluster does not come back | Not tested here. The safe path: `make kind-down kind-up deploy` |
| The per-minute count is lower than 14,820 | Check the dropped counters (step 5): drops mean no broker took the readings in time. Check `kubectl get pods` for restarts. A minute right after a scale change may differ, as above |
