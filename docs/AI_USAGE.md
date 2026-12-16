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
