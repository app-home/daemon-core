use anyhow::Result;
use async_trait::async_trait;

use super::context::TaskContext;

/// Contract implemented by every background task.
#[async_trait]
pub trait BackgroundTask: Send + Sync {
    /// Returns the unique task name.
    fn name(&self) -> &'static str;

    /// Executes the background task.
    async fn execute(&self, context: TaskContext) -> Result<()>;
}

/// Configuration for registering a background task.
pub struct TaskDefinition {
    task: Box<dyn BackgroundTask>,
    enabled: bool,
    priority: u32,
    dependencies: Vec<String>,
}

impl TaskDefinition {
    /// Returns whether the task is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Returns the task name.
    pub fn name(&self) -> &'static str {
        self.task.name()
    }

    /// Returns the task priority.
    pub fn priority(&self) -> u32 {
        self.priority
    }

    /// Returns the task dependencies.
    pub fn dependencies(&self) -> &[String] {
        &self.dependencies
    }

    pub(crate) fn into_parts(self) -> (Box<dyn BackgroundTask>, bool) {
        (self.task, self.enabled)
    }
}

/// Builder for configuring a background task.
pub struct TaskBuilder<T> {
    task: T,
    enabled: bool,
    priority: u32,
    dependencies: Vec<String>,
}

impl<T> TaskBuilder<T>
where
    T: BackgroundTask + 'static,
{
    /// Creates a builder for a background task.
    pub fn new(task: T) -> Self {
        Self {
            task,
            enabled: true,
            priority: 100,
            dependencies: Vec::new(),
        }
    }

    /// Configures whether the task should execute.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Configures the task execution priority.
    ///
    /// Lower values represent higher priority.
    pub fn priority(mut self, priority: u32) -> Self {
        self.priority = priority;
        self
    }

    /// Adds a dependency to this task.
    pub fn depends_on(mut self, task_name: impl Into<String>) -> Self {
        self.dependencies.push(task_name.into());
        self
    }

    /// Builds the task definition.
    pub fn build(self) -> TaskDefinition {
        TaskDefinition {
            task: Box::new(self.task),
            enabled: self.enabled,
            priority: self.priority,
            dependencies: self.dependencies,
        }
    }
}

/// Allows registering tasks without explicitly using TaskBuilder.
impl<T> From<T> for TaskDefinition
where
    T: BackgroundTask + 'static,
{
    fn from(task: T) -> Self {
        TaskBuilder::new(task).build()
    }
}
