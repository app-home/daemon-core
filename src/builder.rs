use std::time::Duration;

use anyhow::{Result, bail};

use crate::runtime::{health::HealthMonitor, runner::TaskRunner, task::TaskDefinition};

pub struct DaemonBuilder {
    name: String,
    runner: TaskRunner,
    shutdown_timeout: Duration,
    heartbeat_timeout: Duration,
}

impl DaemonBuilder {
    pub fn new() -> Self {
        Self {
            name: "rust-daemon".to_string(),
            runner: TaskRunner::new(),
            shutdown_timeout: Duration::from_secs(30),
            heartbeat_timeout: Duration::from_secs(30),
        }
    }

    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = timeout;
        self
    }

    /// Registers a background task or configured task definition.
    pub fn task<T>(mut self, task: T) -> Result<Self>
    where
        T: Into<TaskDefinition>,
    {
        self.runner.register(task)?;
        Ok(self)
    }

    pub fn build(self) -> Result<crate::daemon::Daemon> {
        if self.name.trim().is_empty() {
            bail!("Daemon name cannot be empty");
        }

        if self.shutdown_timeout.is_zero() {
            bail!("Shutdown timeout must be greater than zero");
        }

        if self.heartbeat_timeout.is_zero() {
            bail!("Heartbeat timeout must be greater than zero");
        }

        self.runner.validate_dependencies()?;

        let health_monitor = HealthMonitor::with_heartbeat_timeout(self.heartbeat_timeout);

        Ok(crate::daemon::Daemon::new(
            self.name,
            self.runner,
            self.shutdown_timeout,
            health_monitor,
        ))
    }
}

impl Default for DaemonBuilder {
    fn default() -> Self {
        Self::new()
    }
}
