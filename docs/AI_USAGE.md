# AI usage log

How AI assistance (Claude Code, using Claude Opus 5.5 and Sonnet 5.5) was used on this project. Prompts are quoted exactly as typed, including typos. Updated with each milestone.

## Consolidated Author prompts by AI

```
Read the PDF brief and profile the sample CSV in this folder. Write design.md for an elastic GPU telemetry pipeline in Go. Plan only: no  code until I approve.

SECTIONS
Problem, Goals, Not in scope, Future Goals, High-level architecture, Key decisions, Failure behaviour, Design Considerations (Scalability, Performance, Availability), Build order, Verification. [#1, #34]

PRIORITIES
- Availability over consistency, and latency over durability where the simple option allows it. [#32]
- Horizontally scalable and fault tolerant. [#32]
- Must run on a laptop with no external disk. [#36]

DECISIONS MADE
Queue:
- Custom-built, with independent sharded brokers and no replication. [#2, #3, #33]
- gRPC between services. [#9]
- Collectors lease messages from all brokers, so they can scale at any time without reassignment. [#10, #17]
- At-least-once delivery. Limit the attempts, then move the message to a dead-letter log. [#19]
- Flush to disk before confirming a publish. [#36, #39]
- When brokers are full, use backpressure to slow the streamers. [#33]

Streamers:
- Run as a Deployment. Assign each GPU to a streamer by rendezvous hashing; choose the broker separately, by rotation. [#4, #49]

Database (PostgreSQL):
- Use the GPU UUID as the identifier, with one row per metric. [#43, #44]
- Telemetry key: (gpu_uuid, ts, metric_name). Do not store message_id or labels_raw. [#43, #45, #47]
- No dead_letters table: log, count and acknowledge invalid messages. [#46, #47]
- Delete old readings with an hourly job. [#44]

Conventions:
- Use project names (streamer, collector, reading), and established libraries before hand-written helpers. [#28, #29, #53, #57]

FUTURE GOALS, NOT NOW
Broker replication, a configurable flush interval, dropping the oldest messages when full, and a Release call for leases. [#19, #20, #33, #35, #36]

EXPLAIN IN THE DESIGN
- How leasing compares with Kafka partitions, and what we give up. [#11, #17]
- Why a streamer does not need a StatefulSet. [#4]
- What happens when a streamer, collector, broker, broker disk or PostgreSQL fails, and who takes over. [#37, #51]
- What can be lost or duplicated, and when. [#10, #38]

Challenge any decision above that conflicts with the brief, the CSV or another decision, before writing the design. Label estimates as estimates. End with open questions and the riskiest assumptions, then stop for my review.
```

# Where AI fell short

**1. Designs that needed the author's questions to become right**
- It proposed a numeric GPU ID, hourly partitions, `message_id` in the key and a `dead_letters` table; all were dropped for simpler designs (prompts 43 to 46). Its rendezvous-hashing answer read as choosing the broker (prompt 49).

**2. Reinventing instead of reusing libraries**
- It hand-wrote commonly used functions (backoff, file lock, atomic writes, gRPC interceptor, test polling) that well-known libraries already provide (prompts 28 and 29).

**3. Failure paths that the first version did not cover (found by the code review, prompt 88)**
- The collector's "do not fetch" check only pinged the database, so a read-only or full database still used up delivery attempts until messages were dead-lettered and acknowledged; one value PostgreSQL refused failed a whole batch; recovery dropped any damage in the newest segment, however large; `migrate` was documented as waiting for the database but did not. The tests covered the happy path of each, not these.

**4. Tests and checks that looked finished and were not (found while fixing the review, prompts 91 and 92)**
- The system tests had passed only because they skipped: `TELEMETRY_TEST_DATABASE_URL` was never set in my runs, so "all tests pass" was true and said little. A scratch PostgreSQL showed it. Several tests waited with `time.Sleep`, and one new test passed even with the code it tests removed (it was rewritten and each fix was then broken on purpose). The first lint run, which I had not done before, found four more issues in code I wrote in the same session.


## All prompts, in order

The prompts as typed, with what each produced. Numbers match the references in the sections above and below.

| # | Prompt | What the AI produced |
|---|---|---|
| 1 | "Read the GPU telemetry Pipeline Message Queue.pdf and profiled the CSV generate a plan first which have the Problem, Goals, Future Goals , high level architecture.  It has to run on my laptop, and I prefer simple over clever. Ask me about anything that would change the architecture. No code yet." | Read the brief, profiled the CSV, and asked about queue availability, datastore and how streamers divide the data |
| 2 | "Compare sharded and replicated brokers on scale, performance and availability. The brief says we won't go past 10 streamers/collectors, so do we need replication at all? Recommend one and tell me what we lose." | Comparison and a recommendation for sharded brokers |
| 3 | "yes, go ahead" | First version of the design |
| 4 | Comment on the streamer discovery design: "wouldnt this require a streamer to be stateful set? explain why" | Explanation of why a Deployment is enough, and a corrected design |
| 5 | "Create a folder called gpu_telemetry inside code, init a git repo there, and save this as design.md. Then add the Go module, Makefile and folder skeleton. No code yet." | `git init`, `design.md`, `.gitignore` |
| 8 | "first generate the detail plan for review for implementing the message queue based on the design" | Detailed queue plan (The result is [message-queue.md](message-queue.md).) |
| 9 | "broker is deployed as stateful set , but the communication between other services happen via grpc? what other mechanisms we can use" | Protocol comparison; gRPC was then chosen by the author |
| 10 | "how different consumers consume the metrics, so that no 2 consumers (if scaled to 10) doesnt read the same data" | Explanation of leasing and of when redelivery happens |
| 11 | "how does this approach compares to kafka , why is this better in this scenario" | Comparison, added to the plan |
| 12 | Approval of the queue plan (no typed prompt) | The disk log and its unit tests The AI also wrote the tests: a crash at every byte of the last write, damaged files, failing disks and concurrent use. |
| 13 | "ask for review before each milestone" | Work now pauses for review at every milestone |
| 14 | "add a sequence diagram  for the flow in wal folder  , what is segment /checkpoint here , its the one data point in the csv file called a segement?" | `internal/mq/wal/README.md`, with a glossary and three sequence diagrams |
| 15 | "add the comments for each func to explain what it does" | A comment on every function in the `wal` source files |
| 16 | "yes.. and the sequence diagram and the flow for leasing changes tfirst for review" | Committed the disk log, then wrote the leasing design with diagrams for review (`docs/message-queue-leasing.md`) before any code |
| 17 | "add the comparision between leasing approach , and the topic/key based dividing to collector .. keep in mind the collector can scaled up and down at any given point of time" | New section in the leasing design comparing leasing with key-based partition assignment, with a scale-up diagram and a scenario table |
| 18 | "why each record needs to be stored on disk compared to in memory" | Explanation of the trade-offs |
| 19 | "not required, one line for in-memory vs disk .. add as future goal for flush interval setting .. regarding the questions, current approach sounds good, but for attempt limit , add a limit instead of forever retrying" | One line on disk vs memory, a flush-interval Future Goal, and a broker attempt limit with a dead-letter log While writing it the AI found a design problem: with an attempt limit, a database outage could dead-letter the whole backlog. The design now says collectors stop fetching while the database is down. |
| 20 | "no, dont include for now" | Declined the proposed `Release` call, which moved to Future Goals |
| 21 | "yes" (to starting milestone 2) | `queue.go`, `record.go` and `queue_test.go` The tests use Go's `testing/synctest` fake clock, so a 30-second lease expires instantly and no test sleeps. |
| 22 | "cant we combine these 2 ? deadline gives when the lease expires as well" | Merged the separate expiry record into the per-message entry. The expiry list now holds pointers to entries |
| 23 | "yes" (to committing milestone 2 and starting milestone 3) | The protobuf API, code generation setup, gRPC server, metrics, health endpoints, the `broker` binary and their tests |
| 24 | "first write a details in readme for producer and consumer with implementation details" | `internal/mq/client/README.md`: design of the Producer and Consumer, with diagrams, defaults, planned tests and open questions, before any client code |
| 25 | "how is it ensured broker is not overloaded and load distributed evenly" and then "yes" | Explanation, and a new README section on load distribution and overload protection. It exposed a gap: the broker had no limit on concurrent publishes, so a third broker change was added to the plan |
| 26 | "yes" (approving the client design and starting milestone 4) | The three broker changes: lease length in `FetchResponse`, an in-flight publish limit and a keepalive policy |
| 27 | "yes" (approving the client design, which started milestone 4) | The Producer, Consumer, resolvers, backoff, metrics and their tests |
| 28 | "why do we have these implemented , cant we use any library which already defines these , also kubernetes also have these implemneted in api machinery?" | A comparison of the hand-written backoff with `cenkalti/backoff` and the Kubernetes `wait` package. The Kubernetes one was rejected because it brings in several more modules |
| 29 | "yes, also explore if any of the handwritten functions can be replaced by library calls instead of reinventing the same logic" | A search of all hand-written helpers for library equivalents |
| 30 | "first let me review what replacements will be applied and where" | A list of eight replacements with locations, behaviour changes and a recommendation for each |
| 31 | "yes" (apply 1-7, skip 8) | Standard library `cmp.Or` and `slices`, `cenkalti/backoff`, `go-grpc-middleware`, `gofrs/flock`, `renameio` and `testify` in place of hand-written code. `peterbourgon/ff` was skipped: last released in 2023, and it would save about 14 lines |
| 32 | "in the gpc telemtry pipeline design , capture the tradeoffs with respect to message queue - as its only telemtry metrics data , we can prioritize the availability over consistency, should be scalable horizontally in case we have more data coming in, we can tolerate durability, but prioritze latency . Also we need to build a fault tolerant system. Act as a principle technical architect evaluate the key design choices for this message queue we have to build and identify tradeoffs" | A review of the design and code against these priorities, a latency measurement, and four questions: when to confirm a publish, what to do when brokers are full, replication, and scope |
| 33 | "isnt there a backpressure to slow the streamers to send data in this case?" (on full brokers) and "capture in design docs only and list the resulting code changes as a seperate milestone for my review. Add these as seeprate section for tradeoff for what prioritized" (on scope). The other two answers were the AI's recommended options: flush every second, and no replication | A documentation-only plan that keeps the existing backpressure |
| 34 | "Instead of table , can we add section Design Considerations - In that 3 points - Scalability, Performance, Availability - and add relvant data" | The tradeoffs table rewritten as three sections |
| 35 | "as its GPU data , should we prioritize latest data instead? what is the real time effect if we do that .." | A comparison of backpressure with dropping the oldest messages, which became a Future Goal |
| 36 | "for this assignment i dont have a external disk as of now, can it be tested ? ir should we add as a following goal and just keep in design, it will make things simpler?" | Advice to keep the current flush before confirming, and leave flushing every second as a Future Goal The latency figures came from a throwaway test of the disk log, run twice and kept outside the repository: about 4 ms per append when flushing first, 0.12 ms when flushing every second. |
| 37 | "what does this mean? streamer sent data , but it fails , so it will retry with other broker?" (on messages stranded by removing a broker) | Clearer wording that separates failed publishes from confirmed but unread messages |
| 38 | "that means disk or OS saving same in this case when saving on laptop" | An explanation of the difference between writing to the operating system and flushing to disk |
| 39 | "then lets keep the current disk save as well" | Confirmed the decision |
| 40 | "update these design considerations into design.md file" | The "Design Considerations" section and a new Future Goal in `design.md` |
| 41 | "yes" (to adding these prompts) | This section |
| 42 | "Also , next thing lets elaborate the tables , keys in postgresssql , keeping in mind the API which interacts with database directly" | `docs/database.md`: tables, keys, the API's queries, the collector's writes, retention, and four decisions for review At this point the AI had profiled the sample CSV but had not run the SQL (PostgreSQL was not installed, and its attempt to try the schema in a temporary in-process build was blocked by the tool's permission check), so the sizes in the document were estimates. |
| 43 | "How should readings refer to a GPU? we already have gpu_id + hostname which should be unique? or one row per GPU with 10 metric columns? If we keep one row per GPU , its easier to query for this API -Query Telemetry by GPU ? what is the cost in both cases , if storage is not an issue what is the ideal design Should we keep labels_raw - not required" | A cost comparison of both layouts, and a changed recommendation: use the UUID directly |
| 44 | "confirm 1 and 2 , keep simpler scheduled deletes for 3" | `docs/database.md` updated: UUID key, one row per metric, hourly deletes |
| 45 | "why do we need message_id as well we have 2 primary keys already?" | An explanation that GPU and time alone are not unique, and a proposal to use `metric_name` as the third key column |
| 46 | "do we need dead_letters table , any way if message corrupted it will be there in seg file already?" | An explanation that segment files are deleted once acknowledged, and a proposal to log and count bad messages instead |
| 47 | "yes, update the docs with both changes" | Both changes applied to the database, design and queue documents |
| 48 | "how much is batch default" | The defaults: 100 messages per fetch, limit 1,000 messages or 1 MiB; a suggested 100 for the streamer |
| 49 | "Streamers discover each other through a headless Service and assign each GPU by consistent (rendezvous) hashing. So streamer reads the csv file one row at a time , hash it and use it to decide to which broker to send to?" | A correction: the hash picks the streamer, and brokers are picked by rotation |
| 50 | "Which streamer sends this GPU's readings? Hash of the GPU's UUID and each streamer's ID; the highest score wins - With this is there a chance only one streamer processing the messages" | A simulation with the real UUIDs showing every streamer gets work |
| 51 | "when one streamer dies how the other take over?" | An explanation of how survivors recalculate without the dead streamer, with estimated timings |
| 52 | "ok, what is next milestone now" | The milestone list, with milestone 4 awaiting review |
| 53 | "instead of producer , consumer , can we use the names for the types , funcs from the project for readablity , like streamer, collector , metrics etc ." | A list of proposed renames for review |
| 54 | "yes, go ahead" | `Producer` became `StreamerClient` and `Consumer` became `CollectorClient`, with files, tests, metric labels and docs; the producer's attempt timeout default lowered to 1 s; an outdated comment fixed |
| 55 | "yes, approve and commit milestone 4" | Two commits: the client, and the design and database documents |
| 56 | "list the other tasks for completion of functionality" | The remaining milestones, with what each needs |
| 57 | "lets start with milestone 6 . Act as lead developer, follow the recent design for storage and collector, write clean, maintainable and well documented code and interfaces with clear logging and error handling , not to reinvent funcs which are widely used and availble in external libraries , handle error paths and memory management gracefully. Also naming conventions, use which are close/relavant to prject can be easily visualized for this project (like streamer, collector, metrics etc), not some generic names . Store this in claude.md as well , this needs to be followed across the project" | `CLAUDE.md` with the conventions, the `Reading` message, the shared `config` package, the `store` package and its migration, the `collector` package, and the `collector`, `migrate` and `retention` commands |
| 58 | "yes, go ahead" (to installing PostgreSQL 17 with Homebrew and running a temporary server for the tests) | The PostgreSQL tests ran and passed. Measurements of size, query plans and delete speed, and a shared `storetest` package for tests |
| 59 | "is this  admin server for prometheus" | An explanation of `/metrics`, `/healthz` and `/readyz`, and why the admin server has its own port |
| 60 | "why cant we use readiness check here? its a statefulset pod" | An explanation that a readiness probe controls traffic, not fetching, and a correction: the collector is a Deployment |
| 61 | "approve milestone 6 and commit it" | Milestone 6 committed as `1115bb0` |
| 62 | "start milestone 7, the streamer" | `internal/streamer` (recording, ownership, peers, the pass), `cmd/streamer`, `docs/streamer.md`, a shared `mqtest` broker for tests, and `test/system`, the first test of streamers, real brokers, collectors and PostgreSQL together |
| 63 | "isnt this redudant , we need it in collector + streamer?" (about `RecordedGPU`) | A comparison of the three GPU shapes (wire message, database row, recording) and a recommendation to keep all three, with the one change that would remove a copy and why it was not made |
| 64 | "approve milestone 7 as it is and commit it" | Milestone 7 committed as `e4ea81b` |
| 65 | "start milestone 8, the API gateway" | `internal/api` (routes, cursors, errors, metrics, server), `cmd/gateway`, the read side of `internal/store`, `api/openapi.yaml` generated from the code, `docs/api.md`, and the API added to the system test |
| 66 | "what does kubernetes uses to build REST API" | An explanation of the Kubernetes API server (`k8s.io/apiserver`, go-restful, generated OpenAPI) compared with Huma, and a recommendation not to change |
| 67 | "approve milestone 8 and commit it" | Milestone 8 committed |
| 68 | "why do we need cmd/migrate" | An explanation of separate database rights, one run per install, and rollout order, with the option to drop it |
| 69 | "so. its job is to create tables at the start in postgresssql stateful set" | A correction of two points: the Job is separate from the StatefulSet, and it also upgrades the tables |
| 70 | "start milestone 9, docker and helm" | Asked first, because Docker had only a client and no kind, kubectl or Helm. After the answers (Colima, kind, kubectl and Helm; one Dockerfile with six images): `deploy/docker`, `deploy/helm/gpu-telemetry`, `deploy/kind`, a grants migration, `test/chart`, `docs/deployment.md` |
| 71 | "approve milestone 9 and commit it" | Milestone 9 committed |
| 72 | "Now the functionality is in place , add the installation, deploy and test instructions in Readme.md file" | `README.md` rewritten with prerequisites, build, test (unit, PostgreSQL, chart, manual), deploy on kind, check, scale and remove, and a table of the other documents |
| 73 | "why do we need this - kubectl port-forward svc/telemetry-gateway 8080:80 we can use clusterIP of telemetry gateway API service?" | An explanation that a ClusterIP is reachable only inside the cluster, with the alternatives (NodePort, Ingress, LoadBalancer); no change made |
| 74 | "move this manual-testing.md to TESTING.md file in the root folder and add a link to this in README.md" | `docs/manual-testing.md` moved to `TESTING.md`; links in it, `README.md` and `docs/deployment.md` updated |
| 80 | "capture in TESTING.md file , what all tests added , are unit tests , system tests etc , how do we run them .. few sentences on what all is tested , add any benchmark results if tested" | `TESTING.md` now has Part 1 (automated tests: kinds, counts, how to run, what each checks, coverage, benchmark, what is not tested) above the kind-cluster guide (now Part 2, links unchanged); `README.md` link text updated. Measured with a throwaway local PostgreSQL: 238 tests pass, 86.9% coverage, `BenchmarkAppend` about 234,000 msgs/s |
| 81 | "just link the TEsting.md here" | The README's Test section replaced by one sentence and a link to `TESTING.md` |
| 82 | "we can remove this section as well and link to testing.md?" | README's Deploy section replaced by a link; the settings table and the other-cluster command moved into `TESTING.md` step 2 |
| 83 | "as this section also relates to kind deployment , make sure no redundant exists" | README's "Check the deployment", "Upgrade, scale and remove" and the install commands in Prerequisites removed in favour of links to `TESTING.md`; two details only they held were moved there |
| 84 | "Make sure the readme is updated with the follwoing  README A comprehensive README with: o Clear and detailed writeup of system architecture and design considerations o Build and packaging instructions" | README gained Architecture, Design considerations, and Build and packaging (binaries, images, Helm chart) sections, written from `design.md`, `docs/` and the Makefile and Dockerfile. `make build` and `helm package` were run; images were not rebuilt because the Docker daemon was not running |
| 85 | "As we are done with implementation and testing , read the pdf GPU telemetry  pipeline Message Queue.pdf , evaluate the Deliverables and Success Criteria , list out any tasks that are missing to deliver this project" | A check of the brief against the repository (re-ran `make coverage`, `go vet`, `gofmt`, `make openapi`, `make helm-lint`) and a list of seven missing tasks: commit the work, finish the README, map the AI documents to the four aspects, consolidate the two AI logs, run `make lint`, a final run on the cluster, and remove stale references |
| 86 | "yes, start with the documentation pass tasks 2, 3, 7 .. AI logs consolidation will do last" | README: Architecture heading and a table of contents that matches the headings, an Installation workflow, a Sample user workflow, and a "How AI assistance was used" section; an index of prompts at the top of this file (replaced by prompt 91, then edited by the author); the planned but unbuilt `make bench` and crash test now marked as future goals in `design.md`, `message-queue.md`, `TESTING.md` and the Makefile |
| 87 | "install golangci-lint" | Installed `golangci-lint` 2.16.0 with Homebrew (which also installed Homebrew's own Go 1.27.5 as a dependency) and ran `make lint`: 43 issues (31 unchecked errors shown, most in tests; the real total was 57; six `os.Exit` after `defer`; an error formatted with `%v` instead of `%w`). None fixed yet |
| 88 | "Perform a thorough, end-to-end code review of this repository (`gpu_telemetry`)." (followed by the design constraints, a five-part checklist and the required output format; pasted, so only its opening is quoted here) | A read-only review with findings by severity (4 High, 22 Medium, a few Low) and the top three improvements. `go vet`, `gofmt` and `go test -race ./...` were run; nothing was changed |
| 89 | "fix 1 , 2 and 3" (the top three improvements of the review) | (1) The collector's gate: a check that the database can take writes, a cooldown after failed batches, saving one reading at a time when the database refuses a value, and dead-lettering in chunks. (2) Recovery refuses to drop more than a crash can tear (8 MiB) from the newest segment. (3) `migrate` waits for the database with backoff, `GOMEMLIMIT` from each memory limit, network policies for the brokers and PostgreSQL, and 400 instead of 503 for NUL bytes, invalid UTF-8 and out-of-range cursors. Tests for each; the WAL test was checked by breaking the fix |
| 90 | "ok fix 1-4 items" (the first four of the remaining review items, ordered by priority) | (1) `Ack` refuses more offsets than a `Fetch` can return. (2) The broker's list of lease deadlines is compacted once acknowledged entries outnumber live ones. (3) `Run` now waits at shutdown for the handlers of brokers that left the list. (4) A streamer pass is cut off after one interval and the unsent rest counted as `pass_deadline`. Each has a test, and each was checked by breaking the fix. A first version of the expiries test passed without the fix, because acknowledged entries at the front of the list are discarded at once; it was rewritten to hold one lease at the front |
| 91 | "fix the next review items" | The next four by priority: (5) the gauge `collector_fetching_paused`, so a collector that does not fetch can be alerted on; (6) a failed dead-letter log makes the broker not ready and exit, like the message log; (7) the gateway refuses requests beyond `-max-requests` (32) at once with `503` and `Retry-After`, counted in `gateway_requests_shed_total`; (8) a `preStop` drain for the gateway pods. Each has a test, and each was checked by breaking it. The exit on a failed dead-letter log is tested only through its readiness check, not by failing a real log, which only the `wal` package can do |
| 92 | "fix all the review comments and commit as a single commit" | The remaining review items (9 to 20), then one commit with everything since the previous one. Broker: a cap on quarantined messages (`-max-quarantined`, 16) with the rest acknowledged and counted as `mq_broker_lost_messages_total`; metrics for waiting fetches, failed checkpoints and bytes cut at recovery; one reused timer in `Fetch`; segment files deleted outside the lock; an entry of an acknowledged redelivery is forgotten. Client: a closed gate is asked again every `GateRecheck` (1 s) instead of after the error backoff; a loop that could not connect restarts on the next lookup. Streamer and collector: one set of reading rules (`internal/readingrules`), also applied to the recording at start, so a recording that starts is one the collector accepts; one address per pod when DNS lists both families. Gateway: `end_time` documented as having no upper limit. Chart and image: PostgreSQL passwords as files and quoted by `psql`; `database.existingSecret`; base images pinned by digest and a plain default `docker build`. Tests: sleeps replaced by `synctest`, polling or barriers in the `wal`, `client`, `cmd` and system tests; five repeated `-race` runs of those. `make lint` clean (renamed duration constants and a parameter that shadowed `max`). The full suite ran against a throwaway PostgreSQL 17 (already installed), which showed that the system tests had been skipping without a database. Not done: a read-only root file system for PostgreSQL (needs the image, not pulled), any run on kind, tests of the broker exit on a real dead-letter failure, retention by `DELETE` (partitions are the later fix), and converting every older test to a table |
| 93 | "Perform a thorough, end-to-end code review of this repository (`gpu_telemetry`)." (followed by the design constraints, a five-part checklist and the required output format; pasted, so only its opening is quoted here) | A read-only review: no Critical finding, one High (the broker's admin port came up only after log recovery, so a liveness probe could kill a pod that was still recovering), eleven Medium and a list of nits, with the top three. `go vet`, `gofmt` and `go test -race ./...` were run, also against a throwaway PostgreSQL 17. The generated OpenAPI file and protobuf code were checked against their generators. A first reading of the collector's gate called its blind spot (a missing grant) a High that would destroy the backlog; working out the rate (the cooldown limits it to a few hundred messages in five minutes) lowered it to Medium before the report |
| 94 | "fix top 3 things" | (1) The broker starts its admin port before opening the logs, and `/readyz` says "recovering" until both are open. (2) The collector's check of the database also asks whether its user may write to `gpus` and `telemetry` (`has_table_privilege`), remembers a failed answer for 1 s so that broker loops do not each ping a database that is down, and the init container waits for the same rights. (3) `Ack` is accepted while the broker drains; the queue marks acknowledgements in the log after releasing its own lock; `Log.Read` reads from disk outside the log's lock; a Publish is refused at its headers once `-max-inflight-publishes` are running. Tests: readiness while recovering, the closed queue taking acks, the publish limit (a request held in the handler), reads racing the deletion of their segment, the privilege check as each of the three roles, and the chart's init query. The query was also tried by hand against PostgreSQL with full, select-only and missing tables. A first run of the new WAL race test took 7.6 s under `-race` and was cut to 300 records |
