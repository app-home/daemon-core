use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use daemon_core::runtime::{
    context::TaskContext,
    health::HealthMonitor,
    runner::TaskRunner,
    task::{BackgroundTask, TaskBuilder},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

struct WaitingTask;

#[async_trait]
impl BackgroundTask for WaitingTask {
    fn name(&self) -> &'static str {
        "waiting-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        context.cancelled().await;
        Ok(())
    }
}

struct FailingTask;

#[async_trait]
impl BackgroundTask for FailingTask {
    fn name(&self) -> &'static str {
        "failing-task"
    }

    async fn execute(&self, _context: TaskContext) -> Result<()> {
        Err(anyhow!("Expected test failure"))
    }
}

struct CompletingTask;

#[async_trait]
impl BackgroundTask for CompletingTask {
    fn name(&self) -> &'static str {
        "completing-task"
    }

    async fn execute(&self, _context: TaskContext) -> Result<()> {
        Ok(())
    }
}

struct UnresponsiveTask;

#[async_trait]
impl BackgroundTask for UnresponsiveTask {
    fn name(&self) -> &'static str {
        "unresponsive-task"
    }

    async fn execute(&self, _context: TaskContext) -> Result<()> {
        std::future::pending::<()>().await;
        Ok(())
    }
}

struct DisabledTask {
    executed: Arc<AtomicBool>,
}

#[async_trait]
impl BackgroundTask for DisabledTask {
    fn name(&self) -> &'static str {
        "disabled-task"
    }

    async fn execute(&self, _context: TaskContext) -> Result<()> {
        self.executed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn should_stop_tasks_when_shutdown_is_requested() {
    let mut runner = TaskRunner::new();
    runner.register(WaitingTask).unwrap();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move {
        runner
            .run(
                worker_shutdown,
                Duration::from_secs(2),
                HealthMonitor::new(),
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown.cancel();

    let result = tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .expect("Runner did not stop in time")
        .unwrap();

    assert!(result.is_ok());
}

#[tokio::test]
async fn should_detect_task_failure() {
    let mut runner = TaskRunner::new();
    runner.register(FailingTask).unwrap();

    let result = runner
        .run(
            CancellationToken::new(),
            Duration::from_secs(2),
            HealthMonitor::new(),
        )
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn should_detect_unexpected_task_completion() {
    let mut runner = TaskRunner::new();
    runner.register(CompletingTask).unwrap();

    let result = runner
        .run(
            CancellationToken::new(),
            Duration::from_secs(2),
            HealthMonitor::new(),
        )
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn should_abort_tasks_after_shutdown_timeout() {
    let mut runner = TaskRunner::new();
    runner.register(UnresponsiveTask).unwrap();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move {
        runner
            .run(
                worker_shutdown,
                Duration::from_millis(200),
                HealthMonitor::new(),
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    shutdown.cancel();

    let result = tokio::time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("Runner did not enforce shutdown timeout")
        .unwrap();

    assert!(result.is_err());
}

#[test]
fn task_builder_should_use_default_priority() {
    let definition = TaskBuilder::new(WaitingTask).build();

    assert_eq!(definition.priority(), 100);
    assert!(definition.is_enabled());
}

#[test]
fn task_builder_should_accept_custom_priority() {
    let definition = TaskBuilder::new(WaitingTask).priority(10).build();

    assert_eq!(definition.priority(), 10);
}

#[test]
fn tasks_with_same_priority_should_keep_their_configuration() {
    let first = TaskBuilder::new(WaitingTask).priority(5).build();

    let second = TaskBuilder::new(FailingTask).priority(5).build();

    assert_eq!(first.priority(), second.priority());
}

#[tokio::test]
async fn disabled_tasks_should_not_be_executed() {
    let executed = Arc::new(AtomicBool::new(false));

    let task = DisabledTask {
        executed: executed.clone(),
    };

    let mut runner = TaskRunner::new();

    runner
        .register(TaskBuilder::new(task).enabled(false).priority(1).build())
        .unwrap();

    let health_monitor = HealthMonitor::new();

    let result = runner
        .run(
            CancellationToken::new(),
            Duration::from_secs(2),
            health_monitor.clone(),
        )
        .await;

    assert!(result.is_ok());
    assert!(!executed.load(Ordering::SeqCst));
    assert!(health_monitor.snapshot().tasks.is_empty());
}

struct DatabaseTask;

#[async_trait]
impl BackgroundTask for DatabaseTask {
    fn name(&self) -> &'static str {
        "database-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        context.cancelled().await;
        Ok(())
    }
}

struct ApiTask;

#[async_trait]
impl BackgroundTask for ApiTask {
    fn name(&self) -> &'static str {
        "api-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        context.cancelled().await;
        Ok(())
    }
}

#[test]
fn should_reject_unknown_dependencies() {
    let mut runner = TaskRunner::new();

    runner
        .register(
            TaskBuilder::new(ApiTask)
                .depends_on("database-task")
                .build(),
        )
        .unwrap();

    let result = runner.validate_dependencies();

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("unknown task"));
}

#[test]
fn should_reject_self_dependencies() {
    let mut runner = TaskRunner::new();

    runner
        .register(
            TaskBuilder::new(DatabaseTask)
                .depends_on("database-task")
                .build(),
        )
        .unwrap();

    let result = runner.validate_dependencies();

    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("cannot depend on itself")
    );
}

#[test]
fn should_detect_circular_dependencies() {
    let mut runner = TaskRunner::new();

    runner
        .register(
            TaskBuilder::new(DatabaseTask)
                .depends_on("api-task")
                .build(),
        )
        .unwrap();

    runner
        .register(
            TaskBuilder::new(ApiTask)
                .depends_on("database-task")
                .build(),
        )
        .unwrap();

    let result = runner.validate_dependencies();

    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Circular dependency")
    );
}

#[test]
fn should_reject_dependencies_on_disabled_tasks() {
    let mut runner = TaskRunner::new();

    runner
        .register(TaskBuilder::new(DatabaseTask).enabled(false).build())
        .unwrap();

    runner
        .register(
            TaskBuilder::new(ApiTask)
                .depends_on("database-task")
                .build(),
        )
        .unwrap();

    let result = runner.validate_dependencies();

    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("disabled task"));
}

struct StartupOrderTask {
    name: &'static str,
    started: Arc<AtomicBool>,
    dependency_started: Option<Arc<AtomicBool>>,
}

#[async_trait]
impl BackgroundTask for StartupOrderTask {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        if let Some(dependency_started) = &self.dependency_started {
            assert!(
                dependency_started.load(Ordering::SeqCst),
                "Dependency must start before dependent task"
            );
        }

        self.started.store(true, Ordering::SeqCst);

        context.cancelled().await;

        Ok(())
    }
}

#[tokio::test]
async fn should_start_tasks_after_their_dependencies() {
    let database_started = Arc::new(AtomicBool::new(false));
    let api_started = Arc::new(AtomicBool::new(false));

    let database_task = StartupOrderTask {
        name: "database",
        started: database_started.clone(),
        dependency_started: None,
    };

    let api_task = StartupOrderTask {
        name: "api",
        started: api_started.clone(),
        dependency_started: Some(database_started.clone()),
    };

    let mut runner = TaskRunner::new();

    // Register the dependent task first.
    runner
        .register(TaskBuilder::new(api_task).depends_on("database").build())
        .unwrap();

    // Register its dependency afterward.
    runner.register(database_task).unwrap();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move {
        runner
            .run(
                worker_shutdown,
                Duration::from_secs(2),
                HealthMonitor::new(),
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        while !api_started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("API task did not start");

    assert!(database_started.load(Ordering::SeqCst));
    assert!(api_started.load(Ordering::SeqCst));

    shutdown.cancel();

    let result = worker.await.unwrap();

    assert!(result.is_ok());
}

struct ShutdownFailingTask;

#[async_trait]
impl BackgroundTask for ShutdownFailingTask {
    fn name(&self) -> &'static str {
        "shutdown-failing-task"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        context.cancelled().await;

        Err(anyhow!("Failure during shutdown"))
    }
}

#[tokio::test]
async fn should_detect_task_failure_during_shutdown() {
    let mut runner = TaskRunner::new();

    runner.register(ShutdownFailingTask).unwrap();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let worker = tokio::spawn(async move {
        runner
            .run(
                worker_shutdown,
                Duration::from_secs(2),
                HealthMonitor::new(),
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown.cancel();

    let result = tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .expect("Runner did not stop in time")
        .unwrap();

    assert!(result.is_err());

    let error = result.unwrap_err();
    let error_message = format!("{error:#}");

    assert!(
        error_message.contains("Failure during shutdown"),
        "Unexpected error: {error_message}"
    );
}

#[tokio::test]
async fn should_mark_aborted_tasks_as_failed() {
    let mut runner = TaskRunner::new();

    runner.register(UnresponsiveTask).unwrap();

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();

    let health_monitor = HealthMonitor::new();
    let worker_health = health_monitor.clone();

    let worker = tokio::spawn(async move {
        runner
            .run(worker_shutdown, Duration::from_millis(200), worker_health)
            .await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    shutdown.cancel();

    let result = worker.await.unwrap();

    assert!(result.is_err());

    let snapshot = health_monitor.snapshot();

    let task = snapshot
        .tasks
        .iter()
        .find(|task| task.name == "unresponsive-task")
        .expect("Task health should exist");

    assert_eq!(
        task.status,
        daemon_core::runtime::health::TaskStatus::Failed
    );

    assert!(
        task.error.is_some(),
        "Aborted task should have an error message"
    );
}

// Tests dependency cancellation.

struct DependencyFailureTask {
    dependent_started: Arc<Notify>,
}

#[async_trait]
impl BackgroundTask for DependencyFailureTask {
    fn name(&self) -> &'static str {
        "dependency"
    }

    async fn execute(&self, _context: TaskContext) -> Result<()> {
        // Wait until the dependent task has started.
        self.dependent_started.notified().await;

        Err(anyhow!("Dependency failed"))
    }
}

struct DependentTask {
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

#[async_trait]
impl BackgroundTask for DependentTask {
    fn name(&self) -> &'static str {
        "dependent"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        // Notify the dependency that this task has started.
        self.started.notify_one();

        // Wait for the runner to request shutdown.
        context.cancelled().await;

        self.cancelled.store(true, Ordering::SeqCst);

        Ok(())
    }
}

#[tokio::test]
async fn should_cancel_dependent_tasks_when_dependency_fails() {
    let dependent_started = Arc::new(Notify::new());
    let dependent_cancelled = Arc::new(AtomicBool::new(false));

    let mut runner = TaskRunner::new();

    // Register the dependent task first to verify dependency ordering.
    runner
        .register(
            TaskBuilder::new(DependentTask {
                started: dependent_started.clone(),
                cancelled: dependent_cancelled.clone(),
            })
            .depends_on("dependency")
            .build(),
        )
        .unwrap();

    runner
        .register(DependencyFailureTask { dependent_started })
        .unwrap();

    let cancellation_token = CancellationToken::new();

    let result = runner
        .run(
            cancellation_token,
            Duration::from_secs(2),
            HealthMonitor::new(),
        )
        .await;

    assert!(result.is_err());

    assert!(
        dependent_cancelled.load(Ordering::SeqCst),
        "Dependent task should receive cancellation when its dependency fails"
    );
}
