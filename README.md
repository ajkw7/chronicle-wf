# chronicle-wf

Event-sourced durable workflow engine in Rust with deterministic replay, durable timers, signals, LIFO sagas, retries/DLQ, transactional outbox, WAL storage, and an `axum` HTTP API.

## Quick start

```powershell
cargo run --offline -p chronicle-cli -- demo order-saga --simulate-crash --fail-shipment
cargo run --offline -p chronicle-cli -- demo approval-timer --approve
cargo run --offline -p chronicle-cli -- serve --bind 127.0.0.1:8080 --data-dir ./chronicle-data
```

## Access and shutdown

The server only serves loopback without authentication. Set `CHRONICLE_AUTH_TOKEN` to require `Authorization: Bearer <token>` on every `/api/v1` route; `serve` refuses a non-loopback `--bind` without it.

On Ctrl+C, and on SIGTERM (Unix) or Ctrl+Break (Windows), `serve` stops accepting requests and starting work, and waits for running requests, workflow turns, activities and outbox deliveries. It exits with code 0 when they are done, after `--shutdown-timeout-secs` (`CHRONICLE_SHUTDOWN_TIMEOUT_SECS`, 1 to 3600, default 20), or on a second signal. Activities and deliveries cut short that way run again after a restart, once their leases have expired. Set the limit below the time your service manager allows before it kills the process.

## Outbox

`serve` logs outbox messages and counts them as dispatched, unless it has a URL to send them to:

| Option | Environment variable | Meaning |
| --- | --- | --- |
| `--outbox-url URL` | `CHRONICLE_OUTBOX_URL` | Where to POST messages. |
| `--outbox-route TOPIC=URL` | `CHRONICLE_OUTBOX_ROUTES` | A URL for one topic, ahead of `--outbox-url`. Repeat the option, or separate routes with spaces. |
| `--outbox-timeout-secs N` | `CHRONICLE_OUTBOX_TIMEOUT_SECS` | Limit for one attempt, 1 to 300. Default 10. |
| `--outbox-max-attempts N` | `CHRONICLE_OUTBOX_MAX_ATTEMPTS` | Attempts before a message goes to the DLQ. Default 10. |

With only routes set, messages of other topics are still just logged. The body is JSON with `id`, `topic`, `partition_key`, `workflow_id`, `run_id`, `created_at`, `headers` and `payload`. Only a 2xx response counts as delivered; redirects are not followed. Anything else is retried after 1 second, doubling up to 5 minutes, and a message that runs out of attempts can be sent again with `POST /api/v1/dlq/{id}/redrive`. `DELETE /api/v1/dlq/{id}` removes an entry for good, for example one whose message has been sent since (redriving it answers 409).

URLs do not hold each other up. Messages can arrive out of order and more than once, for example after a restart: every attempt at a message has the same `Idempotency-Key` header, so use it to drop repeats. No two messages share a key, even if their workflows were started with the same `seed`.

For HTTP basic authentication, put the credentials in the URL, preferably through the environment variable; they are left out of logs and errors.

## HTTP API

`/api/v1/workflows`, `/api/v1/workflows/{id}/history`, `/api/v1/dlq` and `/api/v1/outbox` return the whole list by default. Add `?limit=N` (1 to 1000) to get it in pages. While there is more, the response has an `X-Next-Cursor` header; pass its value as `cursor`, with the same `limit`, to get the next page (100 items if `limit` is left out). Items that exist throughout appear exactly once, however the list changes in between; items added meanwhile may be missed. The pages of a history all come from the run that was the latest when the first one was read.

`POST /api/v1/workflows/{id}/signal/{name}` and `POST /api/v1/workflows/{id}/cancel` answer 202 once the request is recorded in the history, which does not mean that the workflow has acted on it. If the run is about to close in a turn that has not seen the request, it does not close: nothing that turn did takes effect, and the turn is repeated with the request visible. The history shows this as a `workflow_task_failed` event with the message "not closed yet: ...". A run that continues as new does so at once, and the next run gets the request. A workflow that does not look at signals or cancellation closes when the turn is repeated. Signals can keep a run from closing ten times in a row; after that it closes, and those that arrived during the last turn are recorded but not acted on. A cancellation is always seen. Once a run has closed, requests are answered with 409.

## Workflows and activities

`ctx.new_uuid()` and `ctx.random_u64()` depend only on the workflow's seed, so runs started with the same `seed` get the same values. For a key that an external system uses to recognize repeated requests, call `ctx.idempotency_key()` and pass the result to the activity in its input: it differs for every call and every run, and stays the same across replays and activity retries. A run that continues as new gets new keys.

An activity may run until its `start_to_close_timeout`, or without limit if it has none, because its worker keeps renewing the lease. Set a timeout on anything that can hang.

Inputs, outputs, signals and other payloads may be nested up to 100 levels deep. Requests with deeper ones are refused, a workflow turn that produces one fails and is retried, and an activity that returns one fails for good.

A worker only takes activities of types it has registered, so during a rolling deployment old workers leave new activities to the new ones. It logs a warning the first time it meets an unknown type. An activity whose type no worker knows stays queued (`activity_tasks_pending` in `/api/v1/stats`) without using up attempts. With a `schedule_to_close_timeout` it fails into the DLQ when that has passed; without one it waits until a worker with the type starts. `start_to_close_timeout` only counts once a worker has taken the activity.

A workflow task that fails is retried until it succeeds, so that a corrected workflow picks up where the broken one got stuck. The first 30 attempts are recorded in the history. After that, the newest attempt and its error overwrite the ones before, so `inspect` and `/api/v1/workflows/{id}/history` always show the current failure.

`chronicle replay` checks every completed turn, including the last one, against the commands and the way of closing that the history records. A turn that was still under way is not compared.

## Storage and upgrades

WAL files from earlier versions still open, and replay by the rules they were written under.

The rules have versions; this version writes rules 5. A version that only knows earlier rules refuses a WAL with later ones, and the very first version, which does not know about rules at all, may misread it. To keep the way back open during an upgrade, or to go back:

- `serve --storage-rules N` (`CHRONICLE_STORAGE_RULES`, 2 to 5) makes new changes under earlier rules, so that a version that knows them can take over the data directory at any time. The improvements of later rules are missing meanwhile: with 4, a workflow that awaits a timer it has canceled only goes on at the next event, with 3, signals and cancellations that arrive during a closing turn are also recorded but not acted on, and 2 also brings back the bugs that rules 3 fixed. Leave the option out once the upgrade has proven itself.
- `chronicle compact --data-dir DIR` replaces the WAL by a snapshot, which earlier versions can read whatever rules led to it. Stop the server, run the command of the newer version, then start the older one. Use it to go back after changes were made under later rules.

This covers the stored data. Workflow code also has to be able to replay the histories, as with any change to it.

## Layout

- `chronicle-core` — IDs, clock, retry policies, events, commands, task/outbox/DLQ models.
- `chronicle-storage` — `WorkflowStore` trait, `MemoryStore`, and SHA-256-checksummed `WalStore` with torn-tail recovery and automatic compaction. A data directory has one writer at a time; `inspect` only reads and works alongside it.
- `chronicle-sdk` — `WorkflowContext`, replay driver, `HistoryReplayer`, `Saga`, `ActivityContext`.
- `chronicle-engine` — worker queues, timer/lease service, `OutboxRelay` with log and HTTP sinks, `WorkflowClient`, `Engine`.
- `chronicle-server` — HTTP API (`/healthz`, `/api/v1/workflows`, `/dlq`, `/outbox`, `/stats`).
- `chronicle-cli` — `chronicle` CLI (`demo`, `serve`, `replay`, `inspect`, `compact`).

## Testing

```powershell
cargo test --offline --workspace
cargo clippy --offline --workspace --all-targets
```

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
