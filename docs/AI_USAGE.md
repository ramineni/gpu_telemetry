# AI usage log

Records how AI assistance (Claude Code) was used, the prompts, and where a prompt fell short and needed manual work. Updated with each step.

## 1. Project and repo bootstrap

| # | Prompt (summarised) | Result | Manual intervention |
|---|---|---|---|
| 1 | "I have a coding assignment, files are in the code folder. As a technical architect, go through the scope and prepare a plan first: Problem, Goals, Future Goals, high-level architecture." | AI read the PDF brief and profiled the CSV (2,470 rows, 247 GPUs, 31 hosts, 10 metrics; `gpu_id` repeats per host so UUID is the key; k8s fields empty). Proposed a design. | I interrupted the first clarifying questions and asked for the trade-offs myself. |
| 2 | "If we go with sharded brokers, what are the implications for scale, performance and availability compared to replicated brokers? Do we need replicated brokers given the 10-instance limit?" | Comparison table. Conclusion: sharded brokers with a disk log; replication moved to Future Goals. | Decision was mine. |
| 3 | "Wouldn't this require a streamer to be a StatefulSet? Explain why." | Plan corrected: streamers stay a Deployment (identity from pod IP plus DNS peer list); only brokers need StatefulSet. | I caught a gap in the first draft's wording. |
| 4 | "First save this as design.md and init the repository." | `git init`, `design.md`, `.gitignore`. | None. |
| 5 | "First bootstrap the git repo." | Go module, Makefile, lint config, folder skeleton, this log. | Pending review. |

### Known shortfalls so far
- The first plan did not explain why streamers need no stable identity; it took a review comment to make that explicit.
