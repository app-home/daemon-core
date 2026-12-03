use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use daemon_core::prelude::*;

struct ExampleTask;

#[async_trait]
impl BackgroundTask for ExampleTask {
    fn name(&self) -> &'static str {
        "example-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        context.cancelled().await;
        Ok(())
    }
}

#[test]
fn should_build_daemon_with_registered_task() {
    let daemon = DaemonBuilder::new()
        .name("example-daemon")
        .task(ExampleTask)
        .unwrap()
        .build();

    assert!(daemon.is_ok());
}

#[test]
fn should_reject_empty_daemon_name() {
    let result = DaemonBuilder::new().name(" ").build();

    assert!(result.is_err());
}

#[test]
fn should_reject_duplicate_task_names() {
    let result = DaemonBuilder::new()
        .task(ExampleTask)
        .unwrap()
        .task(ExampleTask);

    assert!(result.is_err());
}

#[test]
fn should_use_default_heartbeat_timeout() {
    let daemon = DaemonBuilder::new().build().unwrap();

    let monitor = daemon.health_monitor();

    assert_eq!(monitor.heartbeat_timeout(), Duration::from_secs(30));
}

#[test]
fn should_configure_custom_heartbeat_timeout() {
    let timeout = Duration::from_secs(45);

    let daemon = DaemonBuilder::new()
        .heartbeat_timeout(timeout)
        .build()
        .unwrap();

    let monitor = daemon.health_monitor();

    assert_eq!(monitor.heartbeat_timeout(), timeout);
}

#[test]
fn should_reject_zero_heartbeat_timeout() {
    let result = DaemonBuilder::new()
        .heartbeat_timeout(Duration::ZERO)
        .build();

    assert!(result.is_err());
}

#[test]
fn should_reject_zero_shutdown_timeout() {
    let result = DaemonBuilder::new()
        .shutdown_timeout(Duration::ZERO)
        .build();

    assert!(result.is_err());
}
