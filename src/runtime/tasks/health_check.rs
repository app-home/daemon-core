use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokio::time;
use tracing::{info, warn};

use crate::runtime::{context::TaskContext, health::HealthStatus, task::BackgroundTask};

pub struct HealthCheckTask {
    interval_seconds: u64,
}

impl HealthCheckTask {
    pub fn new(interval_seconds: u64) -> Self {
        Self { interval_seconds }
    }
}

#[async_trait]
impl BackgroundTask for HealthCheckTask {
    fn name(&self) -> &'static str {
        "health-check"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        let mut ticker = time::interval(Duration::from_secs(self.interval_seconds));

        loop {
            tokio::select! {
                _ = context.cancelled() => {
                    info!("Health check task stopped");
                    break;
                }

                _ = ticker.tick() => {
                    let snapshot = context.health_snapshot();

                    match snapshot.status {
                        HealthStatus::Healthy => {
                            info!(
                                tasks = snapshot.tasks.len(),
                                "Daemon health check passed"
                            );
                        }

                        HealthStatus::Degraded => {
                            warn!(
                                tasks = snapshot.tasks.len(),
                                "Daemon health is degraded"
                            );

                            for task in &snapshot.tasks {
                                if task.heartbeat_stale {
                                    warn!(
                                        task = %task.name,
                                        "Task heartbeat is stale"
                                    );
                                }
                            }
                        }

                        HealthStatus::Unhealthy => {
                            warn!(
                                tasks = snapshot.tasks.len(),
                                "Daemon health is unhealthy"
                            );

                            for task in &snapshot.tasks {
                                if let Some(error) = &task.error {
                                    warn!(
                                        task = %task.name,
                                        error = %error,
                                        "Task failure detected"
                                    );
                                }
                            }
                        }
                    }

                    context.heartbeat();
                }
            }
        }

        Ok(())
    }
}
