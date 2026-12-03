use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::{Duration, Instant, SystemTime},
};

const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthStatus {
    Healthy,
    Degraded,
    Unhealthy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskStatus {
    Starting,
    Running,
    Completed,
    Stopped,
    Failed,
}

#[derive(Debug, Clone)]
pub struct TaskHealth {
    pub name: String,
    pub status: TaskStatus,
    pub started_at: Option<SystemTime>,
    pub last_heartbeat: Option<SystemTime>,
    pub heartbeat_stale: bool,
    pub error: Option<String>,
    last_activity: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct HealthSnapshot {
    pub status: HealthStatus,
    pub tasks: Vec<TaskHealth>,
}

/// Aggregated task metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HealthMetrics {
    pub total_tasks: usize,
    pub starting_tasks: usize,
    pub running_tasks: usize,
    pub completed_tasks: usize,
    pub stopped_tasks: usize,
    pub failed_tasks: usize,
    pub stale_tasks: usize,
}

#[derive(Clone)]
pub struct HealthMonitor {
    tasks: Arc<RwLock<HashMap<String, TaskHealth>>>,
    heartbeat_timeout: Duration,
}

impl HealthMonitor {
    pub fn new() -> Self {
        Self::with_heartbeat_timeout(DEFAULT_HEARTBEAT_TIMEOUT)
    }

    pub fn with_heartbeat_timeout(timeout: Duration) -> Self {
        Self {
            tasks: Arc::new(RwLock::new(HashMap::new())),
            heartbeat_timeout: timeout,
        }
    }

    pub fn heartbeat_timeout(&self) -> Duration {
        self.heartbeat_timeout
    }

    pub fn register_task(&self, name: &str) {
        let task = TaskHealth {
            name: name.to_string(),
            status: TaskStatus::Starting,
            started_at: None,
            last_heartbeat: None,
            heartbeat_stale: false,
            error: None,
            last_activity: None,
        };

        self.tasks
            .write()
            .expect("Health monitor lock poisoned")
            .insert(name.to_string(), task);
    }

    pub fn snapshot(&self) -> HealthSnapshot {
        let mut tasks = self
            .tasks
            .read()
            .expect("Health monitor lock poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();

        let now = Instant::now();

        for task in &mut tasks {
            task.heartbeat_stale = match task.status {
                TaskStatus::Running => task.last_activity.is_some_and(|last_activity| {
                    now.duration_since(last_activity) > self.heartbeat_timeout
                }),
                _ => false,
            };
        }

        let status = if tasks.iter().any(|task| task.status == TaskStatus::Failed) {
            HealthStatus::Unhealthy
        } else if tasks.iter().any(|task| {
            matches!(task.status, TaskStatus::Starting | TaskStatus::Completed)
                || task.heartbeat_stale
        }) {
            HealthStatus::Degraded
        } else {
            HealthStatus::Healthy
        };

        HealthSnapshot { status, tasks }
    }

    /// Returns aggregated metrics for all registered tasks.
    pub fn metrics(&self) -> HealthMetrics {
        let snapshot = self.snapshot();

        let mut metrics = HealthMetrics {
            total_tasks: snapshot.tasks.len(),
            ..Default::default()
        };

        for task in &snapshot.tasks {
            match task.status {
                TaskStatus::Starting => metrics.starting_tasks += 1,
                TaskStatus::Running => metrics.running_tasks += 1,
                TaskStatus::Completed => metrics.completed_tasks += 1,
                TaskStatus::Stopped => metrics.stopped_tasks += 1,
                TaskStatus::Failed => metrics.failed_tasks += 1,
            }

            if task.heartbeat_stale {
                metrics.stale_tasks += 1;
            }
        }

        metrics
    }

    pub fn task_started(&self, name: &str) {
        self.update_task(name, |task| {
            let now = Instant::now();

            task.status = TaskStatus::Running;
            task.started_at = Some(SystemTime::now());
            task.last_activity = Some(now);
            task.heartbeat_stale = false;
        });
    }

    pub fn heartbeat(&self, name: &str) {
        self.update_task(name, |task| {
            task.last_heartbeat = Some(SystemTime::now());
            task.last_activity = Some(Instant::now());
            task.heartbeat_stale = false;
        });
    }

    pub fn task_completed(&self, name: &str) {
        self.update_task(name, |task| {
            task.status = TaskStatus::Completed;
            task.heartbeat_stale = false;
        });
    }

    pub fn task_stopped(&self, name: &str) {
        self.update_task(name, |task| {
            task.status = TaskStatus::Stopped;
            task.heartbeat_stale = false;
        });
    }

    pub fn task_failed(&self, name: &str, error: String) {
        self.update_task(name, |task| {
            task.status = TaskStatus::Failed;
            task.error = Some(error);
            task.heartbeat_stale = false;
        });
    }

    fn update_task(&self, name: &str, update: impl FnOnce(&mut TaskHealth)) {
        if let Ok(mut tasks) = self.tasks.write()
            && let Some(task) = tasks.get_mut(name)
        {
            update(task);
        }
    }
}

impl Default for HealthMonitor {
    fn default() -> Self {
        Self::new()
    }
}
