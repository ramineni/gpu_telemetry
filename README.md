# Elastic GPU Telemetry Pipeline

Streamers read a recording of GPU metrics and publish it to a message queue of brokers. Collectors take the readings from the queue and save them in PostgreSQL. An API gateway serves them over REST. See [design.md](docs/design.md) for the architecture and [docs/message-queue.md](docs/message-queue.md) for the queue design.

- [Architecture](#architecture)
- [Design considerations](#design-considerations)
- [Prerequisites](#prerequisites)
- [Build and packaging](#build-and-packaging)
- [Test](#test)
- [Installation workflow](#installation-workflow)
- [Sample user workflow](#sample-user-workflow)
- [API](#api)
- [Message queue broker](#message-queue-broker)
- [How AI assistance was used](#how-ai-assistance-was-used)
- [More documentation](#more-documentation)

## Architecture

GPUs emit a steady stream of readings (utilisation, temperature, power, memory). Operators need them stored reliably and queryable per GPU and time window. Writing straight to a database would tie the senders to its speed and uptime, so a **custom message queue** sits between them and each side can scale, slow down or fail on its own. The queue is built from scratch in this repository (no Kafka, RabbitMQ or other product underneath).

The input is a recording of 2,470 readings: 247 GPUs on 31 hosts with 10 metrics each. The streamers replay it in a loop, one pass every 10 seconds by default, stamped with the current time.

```
 recording (inside the image)
      |
 +-----------+  publish   +--------------------+  fetch / ack  +------------+
 | Streamers | ---------> | Brokers (3)        | <------------ | Collectors |
 |   1-10    |   gRPC     | each: disk log+PVC |     gRPC      |    1-10    |
 +-----------+            +--------------------+               +-----+------+
                                                                     | batch insert
                                                                     v
                         Client --REST--> API Gateway (2) ---> PostgreSQL
```

| Component | Runs as | Responsibility |
|---|---|---|
| Streamer | Deployment, 1 to 10 | Read the recording, stamp the current time, publish batches in a loop |
| Broker | StatefulSet, 3, one volume each | Accept, store on disk, lease and redeliver messages |
| Collector | Deployment, 1 to 10 | Fetch, validate, save to PostgreSQL, then acknowledge |
| API gateway | Deployment, 2 | Serve the REST API and the OpenAPI document (read-only database user) |
| PostgreSQL | StatefulSet, 1 | Store GPUs and readings |
| Migrate, retention | Job, hourly CronJob | Create the tables on each install; delete readings past `retention.keep` |

### High Level Workflow

1. The streamer gives every reading a unique message ID and publishes a batch to one broker. If that fails it retries on another broker **with the same IDs**.
2. The broker writes the batch to its log, flushes it to disk, then confirms.
3. A collector fetches a batch under a 30-second lease, checks each message, and saves the batch to PostgreSQL in one transaction.
4. Only then does the collector acknowledge. If it dies first, the lease runs out and the broker hands the batch to another collector.
5. Redelivery means a reading can arrive twice. The table's primary key `(gpu_uuid, ts, metric_name)` discards the repeat.

## Design considerations

The data is telemetry: one late or missing reading matters little because the next one follows. So the design favours **availability over consistency** and **latency over durability**, and takes the simpler option wherever it is good enough.

| Topic | What we chose | What it costs |
|---|---|---|
| **Delivery** | At-least-once; the database key removes repeats | Repeats occur; no exactly-once |
| **Ordering** | None in the queue; the API sorts by time | A collector may save newer readings before older ones |
| **Scaling** | Add or remove streamers and collectors (1 to 10) with `kubectl scale`, brokers by changing the replica count | No reading was skipped in the measured scaling runs; for a short time some GPUs are sent twice, which the database key absorbs when times come from the GPU. Removing a streamer takes 40 s (it drains first). Before removing a broker, let collectors empty it |
| **Durability** | A publish is confirmed only after the disk flush, so a process or machine crash loses no confirmed message | Each publish pays for a flush; group commit shares it between concurrent publishes |
| **Availability** | Any live broker accepts any message; no leader election, no quorum | No replication: a broker's unread messages wait for its return and are lost with its disk |
| **Backpressure** | Bounded memory everywhere: leased messages are capped, batches and queues have limits, a full broker refuses publishes | When every broker is full, newest readings are missed until space frees up. Dropping the oldest instead is a future goal |
| **Slow database** | Collectors stop fetching while PostgreSQL is down, so messages do not use up their delivery attempts | The backlog grows on the brokers' disks (1 GiB each by default) |
| **Bad messages** | A message the database cannot take is logged, counted and acknowledged | One bad message never blocks the queue |
| **Database** | One PostgreSQL, one table keyed for both de-duplication and the query; hourly retention job | Single point of failure; about 21 million rows a day at the default rate |
| **Security** | Non-root distroless images, read-only file systems, dropped capabilities, one database user per component with only the rights it needs, passwords only in a Secret | No TLS between components, no API authentication, no network policies |

**Not in scope:** broker replication, exactly-once delivery, global ordering, authentication, a UI, and multiple topics or consumer groups. For more details, check [docs/design.md](docs/design.md).

### Message Queue

- **Brokers are independent.** They share no state, and a streamer may publish to any of them. Collectors fetch from **all** of them. Adding a broker or a collector therefore needs no rebalancing.
- **Leases per message, not partitions.** Each message in a fetched batch has its own 30-second lease. The collector acknowledges the batch as a whole, but the broker tracks expiry, redelivery and attempts per message: a message that is not acknowledged is redelivered, up to 10 attempts, after which it moves to a dead-letter log. No consumer owns a partition, so any collector can take any message ([docs/message-queue-leasing.md](docs/message-queue-leasing.md)).
- **Disk log.** Segment files of 16 MiB with checksums; a segment is deleted once all its messages are acknowledged; a torn last record is cut off on restart, and damage in an older segment stops the broker rather than hiding lost data. Publishes that arrive together share one disk flush ([docs/message-queue.md](docs/message-queue.md)).
- **Brokers are a StatefulSet.** A broker needs its own disk back after a restart, so each one keeps a stable name and volume.

### Streamers

- **Streamers share the GPUs by hashing.** Streamers find each other through a headless Service and pick the owner of each GPU by rendezvous hashing, so when one leaves, only its GPUs change hands. Streamers keep no disk state, so they are a Deployment ([docs/streamer.md](docs/streamer.md)).

### Collectors

- **One fetch loop per broker.** A collector fetches from every broker it can find, so a slow or dead broker does not hold up the others. Collectors share no state and need no coordinator ([docs/message-queue.md](docs/message-queue.md)).
- **One batch, one transaction, one acknowledgement.** A fetched batch (up to 100 messages) is saved to PostgreSQL in a single transaction, and only then acknowledged. If the save fails, nothing is saved and nothing is acknowledged, so the whole batch is redelivered when its leases expire.
- **No fetching while the database is down.** A fetched batch uses up one of a message's 10 attempts, so collectors check the database (at most once a second) before each fetch. The backlog waits on the brokers' disks instead of running out of attempts.
- **Scales by adding collectors** (1 to 10). A collector that dies loses nothing: its leases expire and its messages go to the others.

### Database (PostgreSQL)

- **One table does two jobs.** The primary key of `telemetry` removes duplicates and serves the time-ordered query. Both API lists are paged by cursor, so one request cannot exhaust memory ([docs/database.md](docs/database.md), [docs/api.md](docs/api.md)).

### API

- **The OpenAPI document is generated** from the Go types (Huma), and a unit test fails if the committed `api/openapi.yaml` is stale.

### Observability

- **Observable.** Every component logs structured JSON with `slog`, serves `/healthz`, `/readyz` and Prometheus `/metrics` on its admin port, and counts what it drops or rejects.

### Fault tolerance of components

| Failure | Result |
|---|---|
| A streamer crashes | The others take over its GPUs within about 11 seconds. A streamer that is removed on purpose drains first and loses nothing |
| A collector dies | Its leased messages are redelivered to another collector; none are lost |
| A broker pod dies | Streamers publish to the other brokers meanwhile; the pod returns with its disk |
| A broker's disk is lost | **Its unread messages are lost.** There is no replication (a known limit) |
| PostgreSQL is down | Collectors stop fetching, brokers hold the backlog on disk (about 8 hours at the default rate), and the API answers 503. When it returns, the backlog drains with the original times |
| Every broker is full | Publishes are refused; streamers drop and count readings |

## Prerequisites

| For | You need |
|---|---|
| Building and unit tests | Go 1.27 or later (`go version`). `make` |
| Tests that use PostgreSQL (optional) | A PostgreSQL server you may create schemas in, for example a throwaway one (see [TESTING.md](TESTING.md#how-to-run-them)) |
| Deploying on a laptop | Docker (for example Colima), [kind](https://kind.sigs.k8s.io), `kubectl` and [Helm](https://helm.sh). About 6 GB of free memory and 10 GB of disk |
| The optional Helm chart tests | `helm` on the path (they skip themselves without it) |

On macOS, `brew install go` is enough to build and run the unit tests. The commands to install and start Docker (Colima), kind, `kubectl` and Helm are in [TESTING.md](TESTING.md#1-install-the-tools).

## Build and packaging

Three things are built from this repository: **binaries**, **container images** and a **Helm chart**. Generated code (gRPC from `proto/`, `api/openapi.yaml`) is committed, so a normal build needs neither `protoc` nor any generator.

```
cd gpu_telemetry        # the repository root: every command below runs from here
make help                # every make target
```

### 1. Binaries

```
make build               # six static binaries in bin/: broker, collector, gateway, migrate, retention, streamer
make vet fmt             # go vet, and gofmt -s -w .
```

Each is built with `CGO_ENABLED=0 go build -trimpath` and is about 14 to 19 MB. The version comes from `git describe --tags --always --dirty` and the commit from `git rev-parse`; override them with `make build VERSION=1.0.0 COMMIT=abc1234`. They are printed in the start-up log line. Each binary prints its flags with `-h`, and every flag can also be set by an environment variable. To run them by hand you need PostgreSQL and a broker; the kind cluster in [TESTING.md](TESTING.md#part-2-installing-and-testing-on-a-kind-cluster-by-hand) does all of that for you.

To regenerate what is committed:

```
make proto               # gRPC code from proto/ (the buf tool is pinned in tools/; no protoc needed)
make openapi             # api/openapi.yaml, from the Go types of the gateway
```

### 2. Container images

One Dockerfile ([deploy/docker/Dockerfile](deploy/docker/Dockerfile)) builds every component. All six programs are compiled once in a shared build stage, and each image takes just one of them, so the second to sixth images reuse the layers of the first.

```
make docker-build                                          # gpu-telemetry/<component>:dev, for all six
make docker-build IMAGE_REPO=registry.example.com/team/gpu-telemetry IMAGE_TAG=0.1.0
```

One image alone, for example the broker:

```
docker build -f deploy/docker/Dockerfile --build-arg COMPONENT=broker -t gpu-telemetry/broker:dev .
```

- **Small and plain.** Each image is a static binary on `gcr.io/distroless/static:nonroot`, with no shell or package manager, running as user 65532. Measured size: 25 to 31 MB each.
- **The streamer image carries the recording** (`--target streamer`, `data/*.csv` at `/data/recording.csv`). The file is 1.1 MB, over the 1 MiB limit of a ConfigMap, so it ships inside the image. Every other component uses the default target (the plain image). The base images are pinned by digest in the Dockerfile.
- **No BuildKit needed.** The Dockerfile avoids cache mounts, so a plain `docker build` works.
- `VERSION` and `COMMIT` are passed through as build arguments, as for the binaries.

To publish the images for a cluster that is not kind, push all six to a registry it can read:

```
for c in $(ls cmd); do docker push registry.example.com/team/gpu-telemetry/$c:0.1.0; done
```

### 3. Helm chart

The chart is [deploy/helm/gpu-telemetry](deploy/helm/gpu-telemetry) (version 0.1.0). It installs PostgreSQL, the tables, three brokers, collectors, streamers, the gateway and the retention job. `values.yaml` holds the defaults and `values-kind.yaml` makes them smaller for a laptop.

```
make helm-lint                                   # helm lint, with the kind values
make helm-template                               # print the Kubernetes objects the chart makes
helm package deploy/helm/gpu-telemetry           # writes gpu-telemetry-0.1.0.tgz
helm package deploy/helm/gpu-telemetry --version 0.2.0 --app-version 0.2.0
```

The chart's `appVersion` is the default image tag, so a packaged chart and its images are meant to share a version. To install the package, point it at your images:

```
helm install telemetry gpu-telemetry-0.1.0.tgz \
  --set image.repository=registry.example.com/team/gpu-telemetry --set image.tag=0.1.0
```

Chart settings and what each object is for: [docs/deployment.md](docs/deployment.md#settings). Only the kind setup has been run; nothing has been installed on a cloud cluster. The chart is also checked by `test/chart` ([TESTING.md](TESTING.md#chart-tests)).

### Everything at a glance

| You want | Command | Result |
|---|---|---|
| Binaries | `make build` | `bin/<component>` |
| Images | `make docker-build` | `IMAGE_REPO/<component>:IMAGE_TAG` |
| Chart package | `helm package deploy/helm/gpu-telemetry` | `gpu-telemetry-<version>.tgz` |
| Everything on a laptop | `make kind-up deploy` | a running pipeline ([TESTING.md](TESTING.md#2-create-the-cluster-and-install-the-pipeline)) |

## Test

`make test` runs the unit tests with the race detector; no database or cluster needed. All the kinds of test (unit, integration, system, chart), how to run each, what they check, coverage and the benchmark result (the disk log appends about 234,000 messages/s against a peak target of 25,000) are in [TESTING.md](TESTING.md#benchmark).

## Installation workflow

One Helm chart installs the whole pipeline. On a laptop, from the repository root, with the tools from [Prerequisites](#prerequisites) installed and Docker running:

```
make kind-up                                   # 1. a local cluster: one control-plane node and two workers
make deploy                                    # 2. build the six images, load them into the cluster, install the chart, wait until ready
kubectl get pods                               # 3. check: brokers, collectors, streamers, gateways and PostgreSQL Running; migrate Completed
kubectl port-forward svc/telemetry-gateway 8080:80    # 4. leave running in a second terminal: the API is now at localhost:8080
```

From nothing this took 1 minute 38 seconds with the Docker base images already downloaded. `make deploy` is also the upgrade command: run it again after any code or chart change. To remove everything:

```
make undeploy                                  # remove the pipeline; its volumes stay
make kind-down                                 # delete the cluster and everything in it
```

The installed pipeline starts working on its own: streamers replay the recording and, after about a minute, the API has data. Installing the tools, other clusters, the chart's settings, checks and fixes for common problems are in [TESTING.md](TESTING.md#part-2-installing-and-testing-on-a-kind-cluster-by-hand); what the chart installs and why is in [docs/deployment.md](docs/deployment.md).

## Sample user workflow

What an operator does once the pipeline runs and the port-forward above is open. Every command was run on the kind cluster; the full walk-through, with what to expect at each step and the failure checks, is in [TESTING.md](TESTING.md#4-try-the-api).

**1. See which GPUs have telemetry** (`GET /api/v1/gpus`, 247 in the sample recording, paged by cursor):

```
curl -s 'localhost:8080/api/v1/gpus?limit=2' | jq
curl -s 'localhost:8080/api/v1/gpus?limit=2&cursor=PASTE_NEXT_CURSOR_HERE' | jq '.gpus[].uuid'
```

**2. Read one GPU's telemetry for a time window** (`GET /api/v1/gpus/{uuid}/telemetry`, ordered by time, `start_time` and `end_time` both inclusive):

```
UUID=$(curl -s 'localhost:8080/api/v1/gpus?limit=1' | jq -r '.gpus[0].uuid')
START=$(date -u -v-1M +%Y-%m-%dT%H:%M:%SZ)        # one minute ago (macOS date; on Linux: date -u -d '1 minute ago' +%Y-%m-%dT%H:%M:%SZ)
curl -s "localhost:8080/api/v1/gpus/$UUID/telemetry?start_time=$START&limit=12" | jq -c '.readings[]'
```

```
{"timestamp":"2025-07-18T20:42:00Z","metric_name":"DCGM_FI_DEV_GPU_TEMP","value":64}
{"timestamp":"2025-07-18T20:42:00Z","metric_name":"DCGM_FI_DEV_GPU_UTIL","value":97}
...
```

(The values shown are the example in [docs/api.md](docs/api.md); the timestamps on your cluster are the time each reading was processed. A page with more readings than `limit` has a `next_cursor`: send it back as `cursor` with the same `end_time` to continue.)

**3. Scale streamers and collectors** (1 to 10 each) while it runs, and watch the data keep flowing:

```
kubectl scale deployment/telemetry-streamer --replicas=6
kubectl scale deployment/telemetry-collector --replicas=10
```

**4. Break something and see that nothing is lost**, for example a collector or a broker pod (`kubectl delete pod ...`): messages it held are redelivered, and the per-minute reading count stays at 14,820. The commands are in [TESTING.md](TESTING.md#6-break-things).

## API

```
make openapi                                      # regenerate api/openapi.yaml
GATEWAY_DATABASE_URL=postgres://... bin/gateway   # REST API on :8080, admin on :9100
curl 'localhost:8080/api/v1/gpus?limit=5'
```

Routes, paging, errors and settings: [docs/api.md](docs/api.md). The OpenAPI document is [api/openapi.yaml](api/openapi.yaml), and the gateway serves it at `/openapi.yaml`.

## Message queue broker

```
make build                      # binaries in bin/
make proto                      # regenerate gRPC code (no protoc needed)
bin/broker -data-dir ./data -grpc-addr :9000 -admin-addr :9100
```

Every flag can also be set with an environment variable, for example `MQ_BROKER_DATA_DIR`; `bin/broker -h` lists them all. The admin address serves `/healthz`, `/readyz` and `/metrics`. See [docs/message-queue.md](docs/message-queue.md) and [docs/message-queue-leasing.md](docs/message-queue-leasing.md) for the design. The client library that streamers and collectors use is described in [internal/mq/client/README.md](internal/mq/client/README.md).

## How AI assistance was used

The whole project was built with Claude Code (Claude Opus 5.5 and Sonnet 5.5), working as a pair: the AI proposed and wrote, the author reviewed, redirected and approved. The rule was **one milestone at a time**: a design document first (for the queue, the leasing, the client, the database), then the code with its tests, left uncommitted and summarised for review, committed only after approval. Nine milestones were built this way: disk log, broker leasing, gRPC server, client library, storage and collector, streamer, API gateway, Docker and Helm, and the documents. The design prompt, with a reference to each typed prompt behind it, is in [Consolidated prompts](docs/AI_USAGE.md#consolidated-author-prompts-by-ai); the table below says how each aspect went.

| Aspect | How AI was used | Prompts |
|---|---|---|
| **Repository bootstrap** | The AI read the brief, profiled the CSV and wrote the plan (problem, goals, architecture, future goals). Questions from the author (sharded or replicated brokers, whether streamers need a StatefulSet) changed it. Then `git init`, Go module, Makefile, lint config and folder skeleton | 1 to 5 |
| **Code bootstrap** | Design first, code second, per component. The conventions that every later change follows (existing libraries before hand-written helpers, names from the project) came from the author's review comments and are rules in [CLAUDE.md](CLAUDE.md) | 8 to 11 (queue design), 12, 21, 23, 27, 57, 62, 65, 70 (one milestone each), 28 to 31, 53 and 54 (libraries, names) |
| **Unit tests** | Written by the AI together with the code of each milestone, not by separate prompts. The author set the rules (table-driven, no sleeping, `-race`, every new test checked by breaking the code on purpose) and reviewed what the tests cover. | 12, 21, 23, 27, 57 to 58, 62, 65, 70; rules in prompt 57 |
| **Build environment** | Makefile and lint config at bootstrap; PostgreSQL 17 for the integration tests, and Colima, kind, kubectl and Helm for the cluster, each installed only after the author agreed; one Dockerfile for six images; the Helm chart and kind setup | 5, 58, 70, 72 |
| **Documentation** | Written from the code and the design by the AI, restructured at the author's direction | 72, 74, 80 to 84 |

**What stayed manual.** The author set the non-functional requirements first, before any queue code (prompt 32): this is only telemetry, so **availability over consistency**, horizontal scalability as the data grows, lower durability accepted in exchange for **latency**, and a fault-tolerant system. These were written into [docs/design.md](docs/design.md) as the Design Considerations (prompts 34 and 40), and every AI proposal after that was judged against them. Within those priorities the author made the design decisions: gRPC between components, an attempt limit with a dead-letter log instead of retrying forever, leasing instead of partitions (so collectors can scale up and down at any time), merging the lease and expiry records, and renaming the client types. The author also declined proposals that did not fit them or the scope: the `Release` call, one library swap, and an external disk for flush tuning (kept as a future goal).

## More documentation

| Document | What it holds |
|---|---|
| [docs/design.md](docs/design.md) | Problem, goals, architecture, behaviour under failure |
| [docs/deployment.md](docs/deployment.md) | What the chart installs, start-up order, database users, security, what was measured |
| [docs/testing_results.md](docs/testing_results.md) | The results of the final run: tests, coverage, lint, install on kind, the API, a collector and broker kill, and scaling |
| [TESTING.md](TESTING.md) | The automated tests (what they check, how to run them, coverage, benchmark) and a step-by-step manual test on a kind cluster |
| [docs/api.md](docs/api.md) | REST routes, paging, errors |
| [docs/database.md](docs/database.md) | Tables, indexes, access rights |
| [docs/streamer.md](docs/streamer.md) | How streamers share the GPUs |
| [docs/AI_USAGE.md](docs/AI_USAGE.md) | The prompts used and where the AI fell short |
