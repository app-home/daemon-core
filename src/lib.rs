pub mod builder;
pub mod daemon;
pub mod runtime;

pub mod prelude {
    pub use crate::builder::DaemonBuilder;
    pub use crate::daemon::{Daemon, DaemonHandle, DaemonMetrics};

    pub use crate::runtime::{
        context::TaskContext,
        health::{
            HealthMetrics, HealthMonitor, HealthSnapshot, HealthStatus, TaskHealth, TaskStatus,
        },
        task::{BackgroundTask, TaskBuilder, TaskDefinition},
    };
}
