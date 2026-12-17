# AI usage log

How AI assistance (Claude Code, using Claude Opus 5.5 and Sonnet 5.5) was used on this project. Prompts are quoted exactly as typed, including typos. Updated with each milestone.

## 1. Design and repository bootstrap

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 1 | "I have coding assignement for an interview , files present in the code folder path, as a technical architect go through the project scope , prepare generate a plan first which have the Problem, Goals, Future Goals , high level architecture" | Read the brief, profiled the CSV, and asked about queue availability, datastore and how streamers divide the data |
| 2 | "if we go wit Sharded brokers , what are the implications interms of scale, performnce and availability , compared to replicated brokers .. also in the doc it is mentioned "For the exercise we will not scale the nodes beyond 10 instances for the streamer/collector." do we need replicated brokers in that case" | Comparison and a recommendation for sharded brokers |
| 3 | "yes, go ahead" | First version of the design |
| 4 | Comment on the streamer discovery design: "wouldnt this require a streamer to be stateful set? explain why" | Explanation of why a Deployment is enough, and a corrected design |
| 5 | "first save this as design.md file and init the repository" | `git init`, `design.md`, `.gitignore` |
| 6 | "first bootstarp the git repo" | Go module, Makefile, lint config, folder skeleton, this log |
| 7 | "move the git repo to seeprate folder inside code named with gpu_telemetry or similar" | Repository moved, history kept |

**Where the AI fell short**
- The first design did not say why streamers could be a Deployment. The review comment in prompt 4 exposed that.
- It also claimed a GPU would be skipped or sent twice for only one cycle while scaling. Answering prompt 4 showed DNS caching can extend that to 30 seconds or more.
- The first version of this log paraphrased prompts, although the brief asks for the prompts themselves.

## 2. Message queue design

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 8 | "first generate the detail plan for review for implementing the message queue based on the design" | Detailed queue plan |
| 9 | "broker is deployed as stateful set , but the communication between other services happen via grpc? what other mechanisms we can use" | Protocol comparison; gRPC was then chosen by the author |
| 10 | "how different consumers consume the metrics, so that no 2 consumers (if scaled to 10) doesnt read the same data" | Explanation of leasing and of when redelivery happens |
| 11 | "how does this approach compares to kafka , why is this better in this scenario" | Comparison, added to the plan |

The result is [message-queue.md](message-queue.md).

## 3. Message queue: disk log (`internal/mq/wal`)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 12 | Approval of the queue plan (no typed prompt) | The disk log and its unit tests |
| 13 | "ask for review before each milestone" | Work now pauses for review at every milestone |
| 14 | "add a sequence diagram  for the flow in wal folder  , what is segment /checkpoint here , its the one data point in the csv file called a segement?" | `internal/mq/wal/README.md`, with a glossary and three sequence diagrams |
| 15 | "add the comments for each func to explain what it does" | A comment on every function in the `wal` source files |
| 16 | "yes.. and the sequence diagram and the flow for leasing changes tfirst for review" | Committed the disk log, then wrote the leasing design with diagrams for review (`docs/message-queue-leasing.md`) before any code |
| 17 | "add the comparision between leasing approach , and the topic/key based dividing to collector .. keep in mind the collector can scaled up and down at any given point of time" | New section in the leasing design comparing leasing with key-based partition assignment, with a scale-up diagram and a scenario table |
| 18 | "why each record needs to be stored on disk compared to in memory" | Explanation of the trade-offs |
| 19 | "not required, one line for in-memory vs disk .. add as future goal for flush interval setting .. regarding the questions, current approach sounds good, but for attempt limit , add a limit instead of forever retrying" | One line on disk vs memory, a flush-interval Future Goal, and a broker attempt limit with a dead-letter log |

Prompt 19 led to a design problem the AI found while writing it: with an attempt limit, a database outage could dead-letter the whole backlog. The doc now says collectors stop fetching while the database is down.

| 20 | "no, dont include for now" | Declined the proposed `Release` call, which moved to Future Goals |

The tests were also written by the AI. They cover a crash at every byte of the last write, damaged files, failing disks and concurrent use.

**Where the AI fell short**
- The first version read the segment list without its lock while acknowledgements could be deleting from it. The AI found this data race by rereading its own code, before any test ran.
- The first tests never searched for pending messages beyond the first 64 in a segment. The coverage report showed the gap, and a test was added.

## 4. Message queue: leasing (`internal/mq/broker`)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 21 | "yes" (to starting milestone 2) | `queue.go`, `record.go` and `queue_test.go` |
| 22 | "cant we combine these 2 ? deadline gives when the lease expires as well" | Merged the separate expiry record into the per-message entry. The expiry list now holds pointers to entries |

The tests use Go's `testing/synctest` fake clock, so a 30-second lease expires instantly and no test sleeps.

**Where the AI fell short**
- The first command removed the placeholder file in `internal/mq/broker`, which deleted the now-empty folder, so writing the source files failed. The AI recreated the folder and wrote them again.
- Two of the first tests were wrong, not the code: one published 2,000 messages past the 1,000-message batch limit, and one waited for a lease that outlasted the 20-second fetch-wait cap.
- Coverage alone was not trusted. The AI broke the code in three places on purpose (no recheck after reading, no attempt limit, a reset cursor), and confirmed the tests failed each time.
- Prompt 22's refactor exposed a gap: a deliberate bug (an acknowledged lease keeping its leased flag) passed every test. The AI added a test for it and confirmed it now fails.

## 5. Message queue: API, server and broker binary

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 23 | "yes" (to committing milestone 2 and starting milestone 3) | The protobuf API, code generation setup, gRPC server, metrics, health endpoints, the `broker` binary and their tests |
| 24 | "first write a details in readme for producer and consumer with implementation details" | `internal/mq/client/README.md`: design of the Producer and Consumer, with diagrams, defaults, planned tests and open questions, before any client code |
| 25 | "how is it ensured broker is not overloaded and load distributed evenly" and then "yes" | Explanation, and a new README section on load distribution and overload protection. It exposed a gap: the broker had no limit on concurrent publishes, so a third broker change was added to the plan |
| 26 | "yes" (approving the client design and starting milestone 4) | The three broker changes: lease length in `FetchResponse`, an in-flight publish limit and a keepalive policy |

**Where the AI fell short**
- The pinned `buf` release needs a pre-release of the protobuf library, which conflicted with the stable version the generated code should use. The AI split the tools into separate modules (`tools/buf`, `tools/gen`) so each keeps its own version.
- Adding Prometheus left the module checksums incomplete, so the first build failed until `go mod tidy` ran.
- As before, the AI checked its tests by breaking the code on purpose. Removing the call that wakes waiting fetches on shutdown made the shutdown test fail, as intended.
- Not covered by tests: `main()` itself and the path where the log disk fails and the broker exits.
- The in-flight limit test first hung forever. A channel created outside the fake-time bubble is not seen as idle by Go, so the bubble never settled. The AI found it from the goroutine dump and moved the channel inside.
- The keepalive claim was checked with a throwaway test that holds an idle connection for 35 seconds. With the policy the connection stayed up. With it removed, the connection dropped at about 30 seconds. The test was then deleted, since it is too slow for the regular suite.

## 6. Message queue: client library (`internal/mq/client`)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 27 | "yes" (approving the client design, which started milestone 4) | The Producer, Consumer, resolvers, backoff, metrics and their tests |
| 28 | "why do we have these implemented , cant we use any library which already defines these , also kubernetes also have these implemneted in api machinery?" | A comparison of the hand-written backoff with `cenkalti/backoff` and the Kubernetes `wait` package. The Kubernetes one was rejected because it brings in several more modules |
| 29 | "yes, also explore if any of the handwritten functions can be replaced by library calls instead of reinventing the same logic" | A search of all hand-written helpers for library equivalents |
| 30 | "first let me review what replacements will be applied and where" | A list of eight replacements with locations, behaviour changes and a recommendation for each |
| 31 | "yes" (apply 1-7, skip 8) | Standard library `cmp.Or` and `slices`, `cenkalti/backoff`, `go-grpc-middleware`, `gofrs/flock`, `renameio` and `testify` in place of hand-written code. `peterbourgon/ff` was skipped: last released in 2023, and it would save about 14 lines |

**Where the AI fell short**
- The consumer paused 100 ms after *every* empty fetch, although its own comment claimed this cost nothing. Running the tests eight times in a row found it: one test failed intermittently because a fetch cycle took exactly as long as the window it measured. The fix pauses only when the broker answered faster than 100 ms.
- One deliberate bug (retrying permanent errors) was caught only by a hang, not a clean failure. The test now has a deadline.
- The first tests passed on the first run, which the AI treated with suspicion. It broke the code in four places on purpose, and every one was caught.
- The README claimed that only `INVALID_ARGUMENT` was permanent. The code also treats `UNIMPLEMENTED`, `UNAUTHENTICATED` and `PERMISSION_DENIED` that way, and the README was corrected.
- The AI wrote its own backoff, file lock, atomic file write, gRPC interceptor and test polling without first looking for libraries. Prompts 28 and 29 caught this.
- After prompt 29 it began replacing code before showing what would change. Prompt 30 stopped it. By then the client tests no longer compiled, and one replacement had added a new hand-written helper (`btoi`), which was later removed.
- The review list missed a side effect of `renameio`: its temporary files have random names, so each crash during a write could leave one behind. The AI found it while reading the library's source, and the log now removes leftovers when it opens.
- Two of its deliberate-bug checks on the new code did not compile, so they proved nothing until they were rewritten.

## 7. Message queue: design considerations (`design.md`)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 32 | "in the gpc telemtry pipeline design , capture the tradeoffs with respect to message queue - as its only telemtry metrics data , we can prioritize the availability over consistency, should be scalable horizontally in case we have more data coming in, we can tolerate durability, but prioritze latency . Also we need to build a fault tolerant system. Act as a principle technical architect evaluate the key design choices for this message queue we have to build and identify tradeoffs" | A review of the design and code against these priorities, a latency measurement, and four questions: when to confirm a publish, what to do when brokers are full, replication, and scope |
| 33 | "isnt there a backpressure to slow the streamers to send data in this case?" (on full brokers) and "capture in design docs only and list the resulting code changes as a seperate milestone for my review. Add these as seeprate section for tradeoff for what prioritized" (on scope). The other two answers were the AI's recommended options: flush every second, and no replication | A documentation-only plan that keeps the existing backpressure |
| 34 | "Instead of table , can we add section Design Considerations - In that 3 points - Scalability, Performance, Availability - and add relvant data" | The tradeoffs table rewritten as three sections |
| 35 | "as its GPU data , should we prioritize latest data instead? what is the real time effect if we do that .." | A comparison of backpressure with dropping the oldest messages, which became a Future Goal |
| 36 | "for this assignment i dont have a external disk as of now, can it be tested ? ir should we add as a following goal and just keep in design, it will make things simpler?" | Advice to keep the current flush before confirming, and leave flushing every second as a Future Goal |
| 37 | "what does this mean? streamer sent data , but it fails , so it will retry with other broker?" (on messages stranded by removing a broker) | Clearer wording that separates failed publishes from confirmed but unread messages |
| 38 | "that means disk or OS saving same in this case when saving on laptop" | An explanation of the difference between writing to the operating system and flushing to disk |
| 39 | "then lets keep the current disk save as well" | Confirmed the decision |
| 40 | "update these design considerations into design.md file" | The "Design Considerations" section and a new Future Goal in `design.md` |
| 41 | "yes" (to adding these prompts) | This section |

The latency figures come from a throwaway test of the disk log, run twice and kept outside the repository. A typical append took about 4 ms when flushing first and 0.12 ms when flushing every second.

**Where the AI fell short**
- It first recommended flushing every second, which would have needed several code changes to be safe. Prompt 36 led to the simpler choice: 4 ms matters little when a reading is taken every 10 seconds.
- It asked what should happen when brokers are full without making clear that backpressure was already built. Prompt 33 pointed this out.
- Its first wording, that removing a broker "strands" messages, was unclear and had to be explained after prompt 37.

## 8. Database design (`docs/database.md`)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 42 | "Also , next thing lets elaborate the tables , keys in postgresssql , keeping in mind the API which interacts with database directly" | `docs/database.md`: tables, keys, the API's queries, the collector's writes, retention, and four decisions for review |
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

The AI profiled the sample CSV before choosing the keys. It has not run the SQL: PostgreSQL is not installed, and its attempt to try the schema in a temporary in-process build was blocked by the tool's permission check. Sizes in the document are estimates.

**Where the AI fell short**
- It first proposed an internal numeric GPU ID and hourly partitions. Prompts 43 and 44 replaced both with simpler choices.
- It kept `message_id` in the key and a `dead_letters` table, although neither was needed. Prompts 45 and 46 removed them.
- Its first answer on rendezvous hashing was easy to misread as choosing the broker. Prompt 49 exposed this.
- The client was first named after generic queue roles. Prompt 53 asked for the project's own names.

## 9. Storage and collector (milestone 6)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 57 | "lets start with milestone 6 . Act as lead developer, follow the recent design for storage and collector, write clean, maintainable and well documented code and interfaces with clear logging and error handling , not to reinvent funcs which are widely used and availble in external libraries , handle error paths and memory management gracefully. Also naming conventions, use which are close/relavant to prject can be easily visualized for this project (like streamer, collector, metrics etc), not some generic names . Store this in claude.md as well , this needs to be followed across the project" | `CLAUDE.md` with the conventions, the `Reading` message, the shared `config` package, the `store` package and its migration, the `collector` package, and the `collector`, `migrate` and `retention` commands |
| 58 | "yes, go ahead" (to installing PostgreSQL 17 with Homebrew and running a temporary server for the tests) | The PostgreSQL tests ran and passed. Measurements of size, query plans and delete speed, and a shared `storetest` package for tests |
| 59 | "is this  admin server for prometheus" | An explanation of `/metrics`, `/healthz` and `/readyz`, and why the admin server has its own port |
| 60 | "why cant we use readiness check here? its a statefulset pod" | An explanation that a readiness probe controls traffic, not fetching, and a correction: the collector is a Deployment |
| 61 | "approve milestone 6 and commit it" | Milestone 6 committed as `1115bb0` |

**Where the AI fell short**
- The first collector shutdown code waited for the admin server a second time after it had already stopped, which would have hung. Found by rereading it, before any test ran.
- All tests passed on the first run. Breaking the code on purpose in 15 places showed that two changes got through: the wiring that stops fetching while the database is down, and the removal of duplicate GPUs before saving. A test was added for the first. The second is caught only by the PostgreSQL tests, which have not been run.
- The SQL had never run when the code was written: no PostgreSQL was installed, and installing software needs the user's approval. After approval (prompt 58), PostgreSQL 17 was installed with Homebrew and run on a temporary port.
- Running it found two mistakes in `docs/database.md`: the size was estimated at 4.5 GB a day and measures 6.6 GB, and the cursor query repeated the start-time condition, which was slower than the row comparison alone and could make PostgreSQL sort the whole range. Both were corrected.
- One of eight deliberate SQL bugs got through the first PostgreSQL tests (the error path of the GPU save, which valid SQL never reaches). A test with a row the database refuses was added.
- An earlier attempt to try the schema in a temporary in-process PostgreSQL was blocked, which is why the design was first written without running it.

## 10. Streamer (milestone 7)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 62 | "start milestone 7, the streamer" | `internal/streamer` (recording, ownership, peers, the pass), `cmd/streamer`, `docs/streamer.md`, a shared `mqtest` broker for tests, and `test/system`, the first test of streamers, real brokers, collectors and PostgreSQL together |
| 63 | "isnt this redudant , we need it in collector + streamer?" (about `RecordedGPU`) | A comparison of the three GPU shapes (wire message, database row, recording) and a recommendation to keep all three, with the one change that would remove a copy and why it was not made |
| 64 | "approve milestone 7 as it is and commit it" | Milestone 7 committed as `e4ea81b` |

**Where the AI fell short**
- The first version of one test read the fake broker's list without its lock while the streamer wrote it. The race detector caught it; it was a mistake in the test, not in the streamer.
- The first end-to-end test shared a lock by copying it. `go vet` found it, and the test was restructured.
- Breaking the code on purpose found three gaps in the first tests: a second outage was not warned about again, an unchanged peer list was not checked to be left alone, and one shortcut for empty passes has no visible effect. The first two got tests.
- The end-to-end test was checked by making the client report success without sending. The test failed as it should.
- Nothing yet measures how long it takes for streamers to take over a dead streamer's GPUs; the times in `docs/streamer.md` are estimates.

## 11. API gateway (milestone 8)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 65 | "start milestone 8, the API gateway" | `internal/api` (routes, cursors, errors, metrics, server), `cmd/gateway`, the read side of `internal/store`, `api/openapi.yaml` generated from the code, `docs/api.md`, and the API added to the system test |
| 66 | "what does kubernetes uses to build REST API" | An explanation of the Kubernetes API server (`k8s.io/apiserver`, go-restful, generated OpenAPI) compared with Huma, and a recommendation not to change |
| 67 | "approve milestone 8 and commit it" | Milestone 8 committed |

**Where the AI fell short**
- The first version took the optional times as `*time.Time`. Huma panics at start-up on pointer query parameters; the panic showed on the first run. The times became strings with `format: date-time`, parsed by the handler.
- The first generated OpenAPI document described responses the API never gives: `422` (Huma's default for refused requests, while `design.md` says `400`) and lists that may be `null`. Both were found by reading the generated file, not by a test, and tests were then added so they cannot return.
- All the new tests passed on the first run. Breaking the code on purpose in 23 places showed that two got through. The gateway's read-only connection setting could be removed unnoticed, because nothing the API does writes. It was moved into a small function with a test. The other was a page that is exactly full: the paging test accepted an extra empty page, so a wrong "there is more" went unnoticed. The test now requires the last page to say nothing follows.
- The first draft of `docs/api.md` said a full page is about 2 MB. Measured, it is 1.0 MB (a fake database, 10,000 readings). The speed of the HTTP layer under load, and the gateway against a real cluster, are still not measured.

## 12. Docker and Helm (milestone 9)

| # | Prompt (verbatim) | What the AI produced |
|---|---|---|
| 68 | "why do we need cmd/migrate" | An explanation of separate database rights, one run per install, and rollout order, with the option to drop it |
| 69 | "so. its job is to create tables at the start in postgresssql stateful set" | A correction of two points: the Job is separate from the StatefulSet, and it also upgrades the tables |
| 70 | "start milestone 9, docker and helm" | Asked first, because Docker had only a client and no kind, kubectl or Helm. After the answers (Colima, kind, kubectl and Helm; one Dockerfile with six images): `deploy/docker`, `deploy/helm/gpu-telemetry`, `deploy/kind`, a grants migration, `test/chart`, `docs/deployment.md` |


**Where the AI fell short**
- The chart had never run when it was written. Linting and rendering passed, and the first real install failed: the broker's byte limit came out as `1.073741824e+09` and all three brokers crash-looped. Only a cluster (and now a test) shows that kind of mistake.
- `helm upgrade` after `kubectl scale` failed with a field-ownership conflict, which the design's promise that `kubectl scale` works had not considered. `make deploy` now passes `--force-conflicts`, and the docs say what it does.
- The first design of the migration order would have used a Helm hook. Thinking it through showed that a `pre-install` hook cannot reach a database in the same release, and that a `post-install` hook deadlocks with a collector that waits for the tables. A plain Job was used instead, and the reasoning is in `docs/deployment.md`.
- Breaking the chart on purpose in 14 places, and the grants in 5, found no survivor, but the first version of the replica-count test compared the wrong object (a Service with the same name as a Deployment) and failed for that reason, not for a real fault.
- A durations-as-nanoseconds log problem (`"took":17000000`) in earlier milestones was seen only in the retention job's log on the cluster; the shared logger now writes durations as text.
- The takeover time of `docs/streamer.md`, estimated at 40 s, was measured once on the cluster at about 11 s. It is one run on a laptop.
- Not run: a node failure, a PostgreSQL restart under load, a cloud cluster, and the peak rate. Those belong to milestone 10.
| 71 | "approve milestone 9 and commit it" | Milestone 9 committed |
