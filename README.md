# chronicle-wf

Event-sourced durable workflow engine in Rust with deterministic replay, durable timers, signals, LIFO sagas, retries/DLQ, transactional outbox, WAL storage, and an `axum` HTTP API.

- `chronicle-core` — IDs, clock, retry policies, events, commands, task/outbox/DLQ models.
- `chronicle-storage` — `WorkflowStore` trait, `MemoryStore`, and SHA-256-checksummed `WalStore` with torn-tail recovery.
- `chronicle-sdk` — `WorkflowContext`, replay driver, `HistoryReplayer`, `Saga`, `ActivityContext`.
- `chronicle-engine` — worker queues, timer/lease service, `OutboxRelay`, `WorkflowClient`, `Engine`.
- `chronicle-server` — HTTP API (`/healthz`, `/api/v1/workflows`, `/dlq`, `/outbox`, `/stats`).
- `chronicle-cli` — `chronicle` CLI (`demo`, `serve`, `replay`, `inspect`).

```powershell
cargo test --offline --workspace
cargo clippy --offline --workspace --all-targets
cargo run --offline -p chronicle-cli -- demo order-saga --simulate-crash --fail-shipment
cargo run --offline -p chronicle-cli -- demo approval-timer --approve
cargo run --offline -p chronicle-cli -- serve --bind 127.0.0.1:8080 --data-dir ./chronicle-data
```
