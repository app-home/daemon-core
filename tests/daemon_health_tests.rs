use std::time::{Duration, SystemTime};

use anyhow::Result;
use async_trait::async_trait;
use daemon_core::prelude::*;
use tokio_util::sync::CancellationToken;

struct MonitoringTask;

#[async_trait]
impl BackgroundTask for MonitoringTask {
    fn name(&self) -> &'static str {
        "monitoring-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        loop {
            tokio::select! {
                _ = context.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(20)) => {
                    context.heartbeat();
                }
            }
        }

        Ok(())
    }
}

#[tokio::test]
async fn should_expose_health_while_daemon_is_running() {
    let daemon = Daemon::builder()
        .name("health-test-daemon")
        .heartbeat_timeout(Duration::from_secs(2))
        .task(MonitoringTask)
        .unwrap()
        .build()
        .unwrap();

    // Clone the monitor before consuming the daemon.
    let monitor = daemon.health_monitor();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move { daemon.run_with_shutdown(worker_shutdown).await });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Healthy);
    assert_eq!(snapshot.tasks.len(), 1);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Running);
    assert!(snapshot.tasks[0].last_heartbeat.is_some());

    shutdown.cancel();

    worker.await.unwrap().unwrap();
}

#[tokio::test]
async fn should_report_unhealthy_task_while_daemon_is_running() {
    struct FailingTask;

    #[async_trait]
    impl BackgroundTask for FailingTask {
        fn name(&self) -> &'static str {
            "failing-task"
        }

        async fn execute(&self, _context: TaskContext) -> Result<()> {
            anyhow::bail!("Simulated task failure");
        }
    }

    let daemon = Daemon::builder()
        .task(FailingTask)
        .unwrap()
        .build()
        .unwrap();

    let monitor = daemon.health_monitor();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move { daemon.run_with_shutdown(worker_shutdown).await });

    let result = worker.await.unwrap();

    assert!(result.is_err());

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Unhealthy);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Failed);
    assert_eq!(
        snapshot.tasks[0].error.as_deref(),
        Some("Simulated task failure")
    );
}

#[tokio::test]
async fn should_report_panicked_task_as_unhealthy() {
    struct PanickingTask;

    #[async_trait]
    impl BackgroundTask for PanickingTask {
        fn name(&self) -> &'static str {
            "panicking-task"
        }

        async fn execute(&self, _context: TaskContext) -> Result<()> {
            panic!("Simulated task panic");
        }
    }

    let daemon = Daemon::builder()
        .task(PanickingTask)
        .unwrap()
        .build()
        .unwrap();

    let monitor = daemon.health_monitor();

    let result = daemon.run_with_shutdown(CancellationToken::new()).await;

    assert!(result.is_err());

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Unhealthy);
    assert_eq!(snapshot.tasks.len(), 1);
    assert_eq!(snapshot.tasks[0].name, "panicking-task");
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Failed);

    assert!(
        snapshot.tasks[0]
            .error
            .as_deref()
            .unwrap()
            .contains("panicked")
    );
}

#[tokio::test]
async fn should_track_daemon_uptime() {
    let daemon = Daemon::builder()
        .name("uptime-test-daemon")
        .build()
        .unwrap();

    let handle = daemon.handle();

    assert!(handle.started_at().is_none());
    assert!(handle.uptime().is_none());
    assert!(handle.metrics_snapshot().is_none());

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move { daemon.run_with_shutdown(worker_shutdown).await });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let metrics = handle.metrics_snapshot().unwrap();

    assert!(metrics.uptime >= Duration::from_millis(100));
    assert!(metrics.started_at <= SystemTime::now());
    assert_eq!(metrics.tasks.total_tasks, 0);

    shutdown.cancel();

    worker.await.unwrap().unwrap();

    // The handle remains usable after the daemon stops.
    assert!(handle.uptime().is_some());
    assert!(handle.started_at().is_some());
}

#[tokio::test]
async fn should_expose_task_metrics_while_running() {
    let daemon = Daemon::builder()
        .name("metrics-test-daemon")
        .heartbeat_timeout(Duration::from_secs(2))
        .task(MonitoringTask)
        .unwrap()
        .build()
        .unwrap();

    let monitor = daemon.health_monitor();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move { daemon.run_with_shutdown(worker_shutdown).await });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let metrics = monitor.metrics();

    assert_eq!(metrics.total_tasks, 1);
    assert_eq!(metrics.running_tasks, 1);
    assert_eq!(metrics.failed_tasks, 0);
    assert_eq!(metrics.stale_tasks, 0);

    shutdown.cancel();

    worker.await.unwrap().unwrap();
}
