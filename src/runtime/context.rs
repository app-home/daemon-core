use tokio_util::sync::CancellationToken;

use super::health::{HealthMonitor, HealthSnapshot};

/// Shared context provided to every background task.
#[derive(Clone)]
pub struct TaskContext {
    cancellation_token: CancellationToken,
    health_monitor: HealthMonitor,
    task_name: &'static str,
}

impl TaskContext {
    pub(crate) fn new(
        cancellation_token: CancellationToken,
        health_monitor: HealthMonitor,
        task_name: &'static str,
    ) -> Self {
        Self {
            cancellation_token,
            health_monitor,
            task_name,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.cancellation_token.cancelled().await;
    }

    /// Records a heartbeat for the current task.
    pub fn heartbeat(&self) {
        self.health_monitor.heartbeat(self.task_name);
    }

    /// Returns a snapshot of all registered tasks.
    pub fn health_snapshot(&self) -> HealthSnapshot {
        self.health_monitor.snapshot()
    }
}
