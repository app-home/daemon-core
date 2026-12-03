# daemon-core

Reusable async daemon runtime for Rust: task registration, dependency-aware scheduling, supervision, graceful shutdown and health monitoring.

Built on top of [`tokio`](https://tokio.rs) and [`tokio-util`](https://docs.rs/tokio-util), with structured logging via [`tracing`](https://docs.rs/tracing).

## Features

- **Declarative task registration** through a fluent `DaemonBuilder`.
- **Dependency-aware scheduling**: tasks start in dependency order; priority and registration order break ties.
- **Supervision**: unexpected task exits, failures and panics trigger a coordinated shutdown.
- **Graceful shutdown**: cancellation is propagated to every task and a configurable timeout force-aborts stragglers.
- **Health monitoring**: per-task status, heartbeats, stale detection and aggregated metrics.
- **Runtime handles**: observe uptime, metrics and health snapshots without owning the daemon.

## Installation

Add the crate to your `Cargo.toml`:

```toml
[dependencies]
daemon-core = { path = "../daemon-core" }
anyhow = "1"
async-trait = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quick start

Implement `BackgroundTask` for each unit of work. Long-running tasks should observe `TaskContext::cancelled()` to shut down cleanly and call `TaskContext::heartbeat()` to report liveness.

```rust
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use daemon_core::prelude::*;

struct Worker;

#[async_trait]
impl BackgroundTask for Worker {
    fn name(&self) -> &'static str {
        "worker"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        loop {
            tokio::select! {
                _ = context.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(5)) => {
                    context.heartbeat();
                    // Perform the periodic unit of work.
                }
            }
        }

        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let daemon = Daemon::builder()
        .name("my-daemon")
        .shutdown_timeout(Duration::from_secs(10))
        .heartbeat_timeout(Duration::from_secs(30))
        .task(Worker)?
        .build()?;

    daemon.run().await
}
```

`Daemon::run` installs a Ctrl+C handler (and `SIGTERM` on Unix) and shuts down gracefully when a signal is received. To control shutdown yourself, use `run_with_shutdown` with a `CancellationToken`.

## Configuring tasks

Wrap a task in `TaskBuilder` to set priority, dependencies or enablement:

```rust
use daemon_core::prelude::*;

let daemon = Daemon::builder()
    .name("ordered-daemon")
    .task(TaskBuilder::new(DatabaseTask).priority(10).build())?
    .task(
        TaskBuilder::new(ApiTask)
            .depends_on("database")
            .priority(20)
            .build(),
    )?
    .task(TaskBuilder::new(MetricsTask).enabled(false).build())?
    .build()?;
```

- **Priority**: lower values start first (`100` by default).
- **Dependencies**: a task starts after the tasks named in `depends_on`; unknown, self-referential, disabled or circular dependencies are rejected when the daemon is built.
- **Enabled**: disabled tasks are never executed and cannot be depended upon.

## Health and metrics

Grab a cloneable `DaemonHandle` before running the daemon:

```rust
use daemon_core::prelude::*;

let daemon = Daemon::builder().name("observable").task(Worker)?.build()?;
let handle = daemon.handle();

let runner = tokio::spawn(async move { daemon.run().await });

// Inspect state at any time.
let snapshot = handle.health_snapshot();   // overall status + per-task health
let metrics = handle.metrics();            // aggregated task counters
let uptime = handle.uptime();              // Option<Duration>
let full = handle.metrics_snapshot();      // started_at, uptime, tasks

runner.await??;
```

`HealthSnapshot::status` is one of:

- `HealthStatus::Healthy` — all tasks running with fresh heartbeats.
- `HealthStatus::Degraded` — a task is starting, completed, or has a stale heartbeat.
- `HealthStatus::Unhealthy` — at least one task failed.

`HealthMetrics` reports counts for total, starting, running, completed, stopped, failed and stale tasks.

### Built-in tasks

The crate ships two reusable tasks under `daemon_core::runtime::tasks`:

- `HeartbeatTask` — emits periodic heartbeats.
- `HealthCheckTask` — inspects the daemon health snapshot and logs its status.

```rust
use daemon_core::runtime::tasks::{health_check::HealthCheckTask, heartbeat::HeartbeatTask};

let daemon = Daemon::builder()
    .task(HeartbeatTask::new(10))?
    .task(HealthCheckTask::new(30))?
    .build()?;
```

## Shutdown behavior

1. A shutdown signal cancels the root token, which is propagated to child tokens.
2. Tasks that return before the `shutdown_timeout` are awaited normally.
3. Tasks still running after the timeout are aborted and marked as failed.
4. Any task failure (including panics) before shutdown cancels the remaining tasks and surfaces the error from `run`.

## Development

```bash
cargo build
cargo test
```

## License

MIT
