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
