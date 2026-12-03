use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant, SystemTime},
};

use anyhow::Result;
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::runtime::{
    health::{HealthMetrics, HealthMonitor, HealthSnapshot},
    runner::TaskRunner,
};

/// Runtime metrics for the daemon.
#[derive(Debug, Clone)]
pub struct DaemonMetrics {
    pub started_at: SystemTime,
    pub uptime: Duration,
    pub tasks: HealthMetrics,
}

#[derive(Default)]
struct RuntimeState {
    started_at: Option<SystemTime>,
    started_instant: Option<Instant>,
}

/// Cloneable handle for observing a running daemon.
#[derive(Clone)]
pub struct DaemonHandle {
    state: Arc<RwLock<RuntimeState>>,
    health_monitor: HealthMonitor,
}

impl DaemonHandle {
    /// Returns the daemon start time, if it has started.
    pub fn started_at(&self) -> Option<SystemTime> {
        self.state.read().ok()?.started_at
    }

    /// Returns the daemon uptime.
    pub fn uptime(&self) -> Option<Duration> {
        self.state
            .read()
            .ok()?
            .started_instant
            .map(|started| started.elapsed())
    }

    /// Returns aggregated task metrics.
    pub fn metrics(&self) -> HealthMetrics {
        self.health_monitor.metrics()
    }

    /// Returns a snapshot of the daemon health.
    pub fn health_snapshot(&self) -> HealthSnapshot {
        self.health_monitor.snapshot()
    }

    /// Returns a complete runtime metrics snapshot.
    pub fn metrics_snapshot(&self) -> Option<DaemonMetrics> {
        Some(DaemonMetrics {
            started_at: self.started_at()?,
            uptime: self.uptime()?,
            tasks: self.metrics(),
        })
    }

    /// Returns a cloneable handle to the health monitor.
    pub fn health_monitor(&self) -> HealthMonitor {
        self.health_monitor.clone()
    }
}

/// Configured background daemon.
pub struct Daemon {
    name: String,
    runner: TaskRunner,
    shutdown_timeout: Duration,
    handle: DaemonHandle,
}

impl Daemon {
    pub fn builder() -> crate::builder::DaemonBuilder {
        crate::builder::DaemonBuilder::new()
    }

    pub(crate) fn new(
        name: String,
        runner: TaskRunner,
        shutdown_timeout: Duration,
        health_monitor: HealthMonitor,
    ) -> Self {
        Self {
            name,
            runner,
            shutdown_timeout,
            handle: DaemonHandle {
                state: Arc::new(RwLock::new(RuntimeState::default())),
                health_monitor,
            },
        }
    }

    /// Returns a cloneable handle for observing the daemon.
    pub fn handle(&self) -> DaemonHandle {
        self.handle.clone()
    }

    pub fn health_snapshot(&self) -> HealthSnapshot {
        self.handle.health_snapshot()
    }

    pub fn health_monitor(&self) -> HealthMonitor {
        self.handle.health_monitor()
    }

    pub fn metrics(&self) -> HealthMetrics {
        self.handle.metrics()
    }

    pub fn started_at(&self) -> Option<SystemTime> {
        self.handle.started_at()
    }

    pub fn uptime(&self) -> Option<Duration> {
        self.handle.uptime()
    }

    pub fn metrics_snapshot(&self) -> Option<DaemonMetrics> {
        self.handle.metrics_snapshot()
    }

    pub async fn run(self) -> Result<()> {
        let shutdown = CancellationToken::new();
        let worker_shutdown = shutdown.clone();

        let worker = tokio::spawn(async move { self.run_with_shutdown(worker_shutdown).await });

        let signal_result = wait_for_shutdown_signal().await;

        info!("Graceful shutdown requested");
        shutdown.cancel();

        let worker_result = worker.await?;

        signal_result?;
        worker_result?;

        Ok(())
    }

    pub async fn run_with_shutdown(self, shutdown: CancellationToken) -> Result<()> {
        {
            let mut state = self
                .handle
                .state
                .write()
                .expect("Daemon runtime state lock poisoned");

            state.started_at = Some(SystemTime::now());
            state.started_instant = Some(Instant::now());
        }

        info!(
            service = %self.name,
            "Initializing daemon"
        );

        self.runner
            .run(
                shutdown,
                self.shutdown_timeout,
                self.handle.health_monitor.clone(),
            )
            .await?;

        info!(
            service = %self.name,
            "Daemon stopped successfully"
        );

        Ok(())
    }
}

async fn wait_for_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate = signal(SignalKind::terminate())?;

        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }

    #[cfg(windows)]
    {
        tokio::signal::ctrl_c().await?;
    }

    Ok(())
}
