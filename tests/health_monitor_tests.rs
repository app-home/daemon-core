use std::time::Duration;

use daemon_core::prelude::*;

#[test]
fn new_monitor_without_tasks_is_healthy() {
    let monitor = HealthMonitor::new();

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Healthy);
    assert!(snapshot.tasks.is_empty());
}

#[test]
fn registered_task_starts_as_degraded() {
    let monitor = HealthMonitor::new();

    monitor.register_task("heartbeat");

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Degraded);
    assert_eq!(snapshot.tasks.len(), 1);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Starting);
}

#[test]
fn running_task_is_healthy() {
    let monitor = HealthMonitor::new();

    monitor.register_task("heartbeat");
    monitor.task_started("heartbeat");

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Healthy);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Running);
    assert!(snapshot.tasks[0].started_at.is_some());
}

#[test]
fn heartbeat_updates_last_heartbeat() {
    let monitor = HealthMonitor::new();

    monitor.register_task("heartbeat");
    monitor.task_started("heartbeat");
    monitor.heartbeat("heartbeat");

    let snapshot = monitor.snapshot();

    assert!(snapshot.tasks[0].last_heartbeat.is_some());
    assert!(!snapshot.tasks[0].heartbeat_stale);
}

#[test]
fn failed_task_makes_monitor_unhealthy() {
    let monitor = HealthMonitor::new();

    monitor.register_task("heartbeat");
    monitor.task_started("heartbeat");
    monitor.task_failed("heartbeat", "Connection lost".to_string());

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Unhealthy);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Failed);
    assert_eq!(snapshot.tasks[0].error.as_deref(), Some("Connection lost"));
}

#[test]
fn completed_task_makes_monitor_degraded() {
    let monitor = HealthMonitor::new();

    monitor.register_task("heartbeat");
    monitor.task_started("heartbeat");
    monitor.task_completed("heartbeat");

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Degraded);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Completed);
}

#[test]
fn stale_heartbeat_makes_monitor_degraded() {
    let monitor = HealthMonitor::with_heartbeat_timeout(Duration::from_millis(50));

    monitor.register_task("slow-task");
    monitor.task_started("slow-task");

    std::thread::sleep(Duration::from_millis(100));

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Degraded);
    assert!(snapshot.tasks[0].heartbeat_stale);
}

#[test]
fn fresh_heartbeat_restores_healthy_status() {
    let monitor = HealthMonitor::with_heartbeat_timeout(Duration::from_millis(100));

    monitor.register_task("worker");
    monitor.task_started("worker");

    std::thread::sleep(Duration::from_millis(120));

    let stale_snapshot = monitor.snapshot();

    assert_eq!(stale_snapshot.status, HealthStatus::Degraded);
    assert!(stale_snapshot.tasks[0].heartbeat_stale);

    monitor.heartbeat("worker");

    let fresh_snapshot = monitor.snapshot();

    assert_eq!(fresh_snapshot.status, HealthStatus::Healthy);
    assert!(!fresh_snapshot.tasks[0].heartbeat_stale);
}

#[test]
fn stopped_task_does_not_degrade_monitor() {
    let monitor = HealthMonitor::new();

    monitor.register_task("worker");
    monitor.task_started("worker");
    monitor.task_stopped("worker");

    let snapshot = monitor.snapshot();

    assert_eq!(snapshot.status, HealthStatus::Healthy);
    assert_eq!(snapshot.tasks[0].status, TaskStatus::Stopped);
}
