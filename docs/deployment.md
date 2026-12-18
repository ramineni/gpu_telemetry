# Deployment

One Helm chart installs the whole pipeline: `helm install` makes PostgreSQL, the tables, three brokers, collectors, streamers and the API gateway. It was run on a local kind cluster (three nodes) and measured there; see [Measured](#measured). Nothing here has run on a cloud cluster.

| Part | Where |
|---|---|
| Images | `deploy/docker/Dockerfile`, `make docker-build` |
| Chart | `deploy/helm/gpu-telemetry/` |
| Local cluster | `deploy/kind/kind-config.yaml`, `make kind-up` |
| Checks of the chart | `test/chart` (needs `helm`; skipped without it) |

## What is installed

```mermaid
flowchart LR
    S[Streamers<br/>Deployment, 3] -->|gRPC publish| B[Brokers<br/>StatefulSet, 3<br/>one volume each]
    C[Collectors<br/>Deployment, 2] -->|gRPC fetch, ack| B
    C -->|insert| P[(PostgreSQL<br/>StatefulSet, 1)]
    G[API gateway<br/>Deployment, 2] -->|read-only| P
    R[Retention<br/>CronJob, hourly] -->|delete| P
    M[Migrate<br/>Job, each install] -->|create tables| P
    U[Client] -->|REST| G
```

| Kind | Name (release `telemetry`) | Notes |
|---|---|---|
| StatefulSet | `telemetry-broker`, 3 | One 2 Gi volume each. Spread over nodes when there is more than one. At most one is taken down by a drain (PodDisruptionBudget) |
| StatefulSet | `telemetry-postgres`, 1 | `postgres:17-alpine`, one volume |
| Deployment | `telemetry-streamer`, 3 | The recording is inside the image. Scale between 1 and 10 |
| Deployment | `telemetry-collector`, 2 | Scale between 1 and 10 |
| Deployment | `telemetry-gateway`, 2 | One disruption at a time when there are two or more |
| CronJob | `telemetry-retention` | Hourly, at 5 minutes past. Deletes readings older than `retention.keep` |
| Job | `telemetry-migrate-<revision>` | Creates or upgrades the tables. A new one for each install or upgrade |
| Service | `telemetry-broker`, `telemetry-streamer` | **Headless**: the DNS name lists the ready pods. Collectors and streamers use it to find brokers, and streamers to find each other |
| Service | `telemetry-gateway` | Port 80 to the API |
| Service | `telemetry-postgres` | Port 5432 |
| Secret | `telemetry-database` | Passwords and URLs, see below |

## Images

One Dockerfile builds every component. All six programs are compiled once, in one stage, and each image takes one of them:

```
make docker-build        # gpu-telemetry/<component>:dev for broker, collector, gateway, migrate, retention, streamer
```

- **Small and plain:** a static binary on `gcr.io/distroless/static:nonroot`, with no shell or package manager. The six images are 25 to 31 MB each (measured).
- **Non-root:** user 65532, set in the image, so Kubernetes can check `runAsNonRoot`.
- **The streamer image alone holds the recording** (`/data/recording.csv`, 1.1 MB). It is over the 1 MiB limit of a ConfigMap, which is why it is in the image.
- **No BuildKit needed.** The Docker client here has no `buildx`, so the Dockerfile avoids cache mounts. The build stage is a layer, so the second to sixth images reuse it (about 28 s for all six).

## Start-up order

Everything is created at once. The order comes from who waits for whom:

1. **PostgreSQL starts** on an empty disk. It runs `10-roles.sh` once: this makes the five users and makes the migrator the owner of the database.
2. **The migrate Job** (`cmd/migrate`) waits for PostgreSQL, up to 5 minutes, then creates the tables (migration 1) and grants each user its rights (migration 2). Helm waits for it to finish.
3. **Collectors wait for the tables and their rights** in an init container, which asks PostgreSQL until the tables exist and the collector's user may insert into `telemetry` and insert into and update `gpus`. Migration `00002` skips a role that did not exist yet and never runs again, so tables alone do not prove the rights are there. A collector that started earlier would fetch messages it could not save. Each fetch counts as a delivery, a broker gives up on a message after ten, and an install could use them up.
4. **Brokers, streamers and the gateway need no waiting.** Streamers that publish before a broker is ready drop the readings and count them (`docs/streamer.md`). A gateway without tables answers 503.

**Why the migration is a plain Job and not a Helm hook.** A `pre-install` hook runs before the rest of the release is created, so it would wait for a database that is not there yet. A `post-install` hook runs only after Helm has waited for the Deployments to be ready, and a collector waiting for tables is not ready: that is a deadlock. A plain Job named for the revision avoids both. Helm waits for it (`--wait-for-jobs`).

## Database users

PostgreSQL creates five users when it first starts. Each has its own random password, made at the first install:

| User | Used by | May |
|---|---|---|
| `postgres` | the server itself | everything. No component uses it |
| `telemetry_migrator` | migrate Job | own the database and create tables |
| `telemetry_collector` | collectors | read, insert and update `gpus`; read and insert `telemetry` |
| `telemetry_gateway` | gateway | read `gpus` and `telemetry` |
| `telemetry_retention` | retention job | read `gpus`; read and delete `telemetry` |

The rights are given by migration `00002_grant_access.sql`, and a test checks them (`docs/database.md`, Access). On the cluster, the gateway's insert, the collector's delete and the retention job's update were each refused with "permission denied".

- **The Secret** `telemetry-database` has the five passwords and one URL per component. Components read their URL from it as an environment variable, so a password is in no argument list, ConfigMap or log. `test/chart` checks that no password appears outside the Secret.
- **Passwords stay on upgrade.** The chart looks up the existing Secret and keeps its values, because the users are made only at the first start of PostgreSQL. A new password in the Secret would no longer match its user. The `collector-url` was identical before and after an upgrade (measured).
- **Renders that cannot ask the cluster.** The lookup needs a cluster. `helm template`, `--dry-run` and GitOps tools that render first and apply later do not have one, and would make new passwords that match no user. For those, make the Secret yourself (the five `*-password` keys and the four `*-url` keys, see `values.yaml`) and name it in `database.existingSecret`; the chart then makes none.
- **The PostgreSQL pod gets its passwords as files,** mounted from the Secret, not as environment variables, so they are not in the environment of a server that runs for months. The first-start script passes them to `psql` as variables and lets `psql` quote them, so a password of any content cannot break the SQL.
- **Rotating a password** is therefore a manual job: change it in PostgreSQL and in the Secret, then restart the component.
- **No TLS** between components and PostgreSQL (`sslmode=disable`). TLS is a Future Goal in `design.md`.

## Security

Every pod, checked by `test/chart` on every render:

- runs as a non-root user, with the runtime's default syscall filter (`seccompProfile: RuntimeDefault`);
- allows no privilege escalation and drops every Linux capability;
- has a **read-only root file system** (PostgreSQL excepted: it writes its socket and pid files);
- has memory requests and limits. CPU has requests but no limit, because a limit throttles a busy process even when the node has idle CPU.

Broker volumes are made writable for the image's user by `fsGroup: 65532`, and PostgreSQL's by `fsGroup: 70`. A gateway being removed keeps serving for `gateway.drainSeconds` (5 s) in a `preStop` sleep, while the Service and load balancers stop sending it requests, so clients do not meet a closed port. The pod's grace period is that plus 25 s. The gateway also refuses requests beyond `gateway.maxRequests` (32) at once with `503`.

A broker is not ready, and exits so that it restarts and recovers, when either of its logs stops on a disk failure, the message log or the dead-letter log.

Every Go container gets `GOMEMLIMIT` at 90% of its memory limit, so that the runtime collects garbage before the kernel kills the pod.

The broker's gRPC port and PostgreSQL have no authentication, so `networkPolicy.enabled` (on by default) adds two NetworkPolicies: only streamers and collectors reach the brokers' port 9000, and only collectors, the gateway, the migrate Job and the retention Job reach PostgreSQL. Admin ports stay open for metrics. They have an effect only on a cluster whose network plugin enforces them. The PostgreSQL container does not have a read-only root file system yet (it needs volumes for its socket directory, and that has not been tried on a cluster). Not included: a service mesh, pod security admission labels on the namespace.

## Settings

`values.yaml` lists them all, with comments. The ones to change:

| Value | Default | Meaning |
|---|---|---|
| `image.repository`, `image.tag` | `gpu-telemetry`, chart `appVersion` | Where the images are |
| `streamer.replicas`, `collector.replicas` | 3, 2 | 1 to 10 |
| `streamer.interval` | `10s` | One pass over the recording. 21 million rows a day at the default |
| `streamer.handoffPasses` | 3 | Passes a streamer keeps sending the GPUs it gave away after the list of streamers changes ([streamer.md](streamer.md#no-gaps-during-planned-scaling)) |
| `streamer.drainSeconds` | 40 | preStop sleep before a removed streamer gets SIGTERM; its grace period is this plus 10 s |
| `broker.replicas` | 3 | |
| `broker.storage.size`, `broker.maxBytes` | 2 Gi, 1 GiB | The disk limit must leave room on the volume. A test checks that |
| `postgres.storage.size` | 20 Gi | A day of readings is about 6.6 GB. `values-kind.yaml` uses 5 Gi |
| `retention.keep`, `retention.schedule` | `24h`, hourly | `values-kind.yaml` keeps 2 h |

## Local cluster

A step-by-step guide with manual tests: [TESTING.md](../TESTING.md).

```
make kind-up      # a three-node cluster named gpu-telemetry (needs a running Docker, for example Colima)
make deploy       # builds the images, loads them into the cluster, installs the chart, waits until ready
kubectl port-forward svc/telemetry-gateway 8080:80
curl 'localhost:8080/api/v1/gpus?limit=3'
make undeploy     # removes the release; its volumes stay
make kind-down    # removes the cluster and everything in it
```

**Scaling.** `kubectl scale deployment/telemetry-streamer --replicas=6` takes effect at once and restarts nothing else. Helm uses server-side apply, so the next `helm upgrade` finds that `kubectl` owns the replica count and refuses. `make deploy` passes `--force-conflicts`, which sets the counts back to those in the values. To scale for good, use `--set streamer.replicas=6`. (We found this on the cluster.)

**Upgrades.** `helm upgrade` runs a new migrate Job and rolls the Deployments at the same time. New collectors do not wait for the new migration, because the tables already exist, and old collectors keep running during the rollout. A migration that changes a table must therefore work with both versions of the code: add, do not rename or drop. There is no migration of that kind yet.

## Monitoring

Brokers, streamers, collectors and the gateway serve `/metrics` on port 9100 and have the annotations `prometheus.io/scrape`, `port` and `path`, which a standard Prometheus configuration uses to find them. The migrate Job and the retention job are short-lived and have no metrics; their result is the Job status. The chart has no `ServiceMonitor`, because that needs the Prometheus Operator's definitions in the cluster, and nothing here installs them. PostgreSQL is not scraped.

## Measured

On kind, three nodes, in a Colima VM with 4 CPUs and 6 GB of memory, with data at the default rate. Each is one run.

| What | Result |
|---|---|
| Images | 25.3 to 31.3 MB each; all six built in about 28 s |
| Install | All pods ready, the migrate Job completed, `GET /api/v1/gpus` returned all 247 GPUs |
| Rows | 15,990 rows in `telemetry`: exactly the sum of what the three streamers reported as sent (5,750 + 4,390 + 5,850) |
| Sharing | Three streamers owned 85, 67 and 95 GPUs (247); each listed 3 peers |
| Scaling 3 to 6 streamers | All six listed six peers, and the owned GPUs added up to 247, after about 16 s |
| Deleting one streamer | The others and its replacement agreed again, with 247 GPUs owned, after about 11 s. Readings due from its GPUs in that time were not sent. The streamers re-read the peer list on every pass (10 s), so the wait is up to one pass plus DNS's few seconds |
| Brokers down | While the three brokers were crash-looping (see below), the streamers dropped 10,900 readings and counted them under `reason="timeout"`. Nothing queued up, and the brokers' backlog was 0 afterwards |
| Rights | The gateway could not insert, the collector could not delete, and the retention job could not update `gpus` |
| Retention job | Run once by hand, it deleted 0 rows (nothing was older than 2 h) and finished in 17 ms |
| Upgrade | `collector-url` of the Secret unchanged; a new migrate Job ran and changed nothing |

**Two mistakes the cluster found**, both fixed:
1. Helm printed the broker's byte limit as `1.073741824e+09`, which the broker refuses, so all three crash-looped. The chart now writes it as an integer, and `test/chart` rejects numbers in exponent form.
2. `helm upgrade` after `kubectl scale` failed with a field conflict (above).

Not measured: behaviour at the peak rate in a cluster, a node failure, a broker's volume being lost, a PostgreSQL restart under load. The failure scenarios of `design.md` (Verification, 3 to 5) are for the next milestone.

## Limits and choices

- **PostgreSQL is one pod.** If its node fails, the pipeline stops until it returns. The brokers buffer in the meantime. High availability is a Future Goal.
- **No external database.** The chart always makes PostgreSQL. Pointing it at a managed one would need the same five users, and a value for the URLs.
- **No Ingress, no autoscaling, no TLS, no authentication.** Use `kubectl port-forward` or add an Ingress outside the chart.
- **Container security in the cluster:** the policy is set on each pod, not on the namespace.
