# GPU Telemetry Pipeline: conventions

Read `docs/design.md` first, then the document for the area you touch (`docs/message-queue.md`, `docs/database.md`). These rules apply to every change in this repository.

## Working process

- **One milestone at a time.** Build it, test it, leave it **uncommitted**, summarise it, and wait for review. Commit only after approval.
- **Design before risky code.** If a choice is not already in `docs/design.md` or `docs/`, write it down for review first.
- **Record AI use.** Add each user prompt, verbatim, and where the AI fell short, to `docs/AI_USAGE.md`.
- **Don't install software** (Docker, kind, Helm, PostgreSQL) without asking.

## Naming: use the project's own words

Names must say what the thing is *in this pipeline*. A reader should see GPUs, readings, streamers, collectors and brokers, not "item", "data" or "manager".

| Use | Not |
|---|---|
| `Reading` (one metric value of one GPU at one time), `GPU` | `Record`, `Item`, `Entry`, `Data`, `Info` |
| `StreamerClient`, `CollectorClient`, `Collector`, `Streamer` | `Producer`, `Consumer`, `Worker`, `Processor` |
| `TelemetryDB`, `SaveReadings`, `DeleteReadingsBefore` | `Store.Save`, `Repository`, `DAO` |
| `HandleBatch`, `rejected` (a message the collector cannot use) | `Process`, `Handle`, `bad` |
| `gpu_uuid`, `metric_name`, `hostname` | `id`, `name`, `host` |

- Packages are nouns from the pipeline (`wal`, `broker`, `collector`, `store`). Never `util`, `common`, `helpers`, `misc` or `base`.
- Metrics start with the component: `collector_readings_saved_total`, `mq_broker_pending_messages`.
- Files, tests and log keys use the same words as the types they describe.

## Libraries before hand-written code

Before writing a helper, look for a well-known library or the standard library (`cmp`, `slices`, `errors.Join`, `context`). Existing choices: `pgx` (PostgreSQL), `goose` (migrations), `cenkalti/backoff` (retries), `gofrs/flock`, `renameio`, `grpc-middleware`, `prometheus/client_golang`, `testify`. Add a dependency only if it is maintained and saves real code, and say why in the commit message.

## Code quality

- **Errors:** wrap with context (`fmt.Errorf("save readings: %w", err)`), test with `errors.Is` / `errors.As`, never ignore one silently. Decide for every failure whether it is retried, skipped (and counted) or fatal, and write that decision in a comment. Messages are lower case and have no trailing punctuation.
- **Logging:** `log/slog`, structured key-value pairs, no `fmt.Println`. One line per event, never one per message on a hot path. Say what happened, to what, and what happens next. Never log secrets (database URLs, passwords) or whole payloads.
- **Memory and resources:** every queue, batch and buffer has a limit. Pass `context.Context` first and honour it. Whoever opens a connection, file or pool closes it, and shutdown order is written down. Preallocate slices of known size.
- **Concurrency:** document which types are safe for concurrent use. Tests run with `-race`.
- **Interfaces** are defined where they are used, kept small, and named for what the user needs (`ReadingSaver`), not for the implementation.
- **Docs:** every package has a package comment, and every exported name and non-trivial function has a comment that says *why*, not just what. Keep README / `docs/` in step with the code in the same change.

## Tests

- Table-driven, deterministic (no sleeping; use `testing/synctest` for time), and checked by breaking the code on purpose.
- Tests that need PostgreSQL read `TELEMETRY_TEST_DATABASE_URL` and skip when it is unset.
- `make test`, `make vet` and `gofmt` must pass before a milestone is presented for review.

## Layout

```
cmd/<binary>/         entry point: flags, wiring, shutdown. No business logic.
internal/<package>/   one pipeline concept per package
proto/<area>/v1/      API and message definitions; `make proto` regenerates
docs/                 designs and decisions
```
