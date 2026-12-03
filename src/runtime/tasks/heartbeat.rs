use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokio::time;
use tracing::info;

use crate::runtime::{context::TaskContext, task::BackgroundTask};

pub struct HeartbeatTask {
    interval_seconds: u64,
}

impl HeartbeatTask {
    pub fn new(interval_seconds: u64) -> Self {
        Self { interval_seconds }
    }
}

#[async_trait]
impl BackgroundTask for HeartbeatTask {
    fn name(&self) -> &'static str {
        "heartbeat"
    }

    async fn execute(&self, context: TaskContext) -> Result<()> {
        let mut ticker = time::interval(Duration::from_secs(self.interval_seconds));

        loop {
            tokio::select! {
                _ = context.cancelled() => {
                    info!("Heartbeat task stopped");
                    break;
                }

                _ = ticker.tick() => {
                    context.heartbeat();

                    info!("Heartbeat signal");
                }
            }
        }

        Ok(())
    }
}
