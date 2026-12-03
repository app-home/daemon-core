use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail};
use tokio::{task::JoinSet, time};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use super::{context::TaskContext, health::HealthMonitor, task::TaskDefinition};

pub struct TaskRunner {
    tasks: Vec<TaskDefinition>,
}

impl TaskRunner {
    pub fn new() -> Self {
        Self { tasks: Vec::new() }
    }

    /// Registers a background task or task definition.
    pub fn register<T>(&mut self, task: T) -> Result<()>
    where
        T: Into<TaskDefinition>,
    {
        let definition = task.into();
        let name = definition.name();

        if self
            .tasks
            .iter()
            .any(|registered| registered.name() == name)
        {
            bail!("Task '{name}' is already registered");
        }

        self.tasks.push(definition);

        info!(task = name, "Background task registered");

        Ok(())
    }

    /// Validates all registered task dependencies.
    pub fn validate_dependencies(&self) -> Result<()> {
        let mut task_names = HashSet::new();

        for task in &self.tasks {
            task_names.insert(task.name());
        }

        for task in &self.tasks {
            for dependency in task.dependencies() {
                if dependency == task.name() {
                    bail!("Task '{}' cannot depend on itself", task.name());
                }

                if !task_names.contains(dependency.as_str()) {
                    bail!(
                        "Task '{}' depends on unknown task '{}'",
                        task.name(),
                        dependency
                    );
                }

                let dependency_task = self
                    .tasks
                    .iter()
                    .find(|registered| registered.name() == dependency)
                    .expect("Dependency existence was already validated");

                if task.is_enabled() && !dependency_task.is_enabled() {
                    bail!(
                        "Task '{}' depends on disabled task '{}'",
                        task.name(),
                        dependency
                    );
                }
            }
        }

        let mut visited = HashSet::new();
        let mut visiting = HashSet::new();

        for task in &self.tasks {
            Self::visit_dependency(task.name(), &self.tasks, &mut visited, &mut visiting)?;
        }

        Ok(())
    }

    /// Returns task names in dependency-safe execution order.
    ///
    /// Dependencies take precedence over priority.
    /// Registration order breaks ties between equal priorities.
    fn execution_order(&self) -> Result<Vec<&'static str>> {
        let task_count = self.tasks.len();

        let task_indices: HashMap<&str, usize> = self
            .tasks
            .iter()
            .enumerate()
            .map(|(index, task)| (task.name(), index))
            .collect();

        let mut indegree = vec![0usize; task_count];
        let mut dependents = vec![Vec::<usize>::new(); task_count];

        for (index, task) in self.tasks.iter().enumerate() {
            for dependency in task.dependencies() {
                let dependency_index = *task_indices
                    .get(dependency.as_str())
                    .expect("Dependencies must be validated first");

                indegree[index] += 1;
                dependents[dependency_index].push(index);
            }
        }

        let mut order = Vec::with_capacity(task_count);
        let mut processed = vec![false; task_count];

        while order.len() < task_count {
            let next = (0..task_count)
                .filter(|&index| !processed[index] && indegree[index] == 0)
                .min_by_key(|&index| (self.tasks[index].priority(), index));

            let Some(index) = next else {
                bail!("Circular dependency detected");
            };

            processed[index] = true;
            order.push(self.tasks[index].name());

            for &dependent in &dependents[index] {
                indegree[dependent] -= 1;
            }
        }

        Ok(order)
    }

    fn visit_dependency(
        task_name: &str,
        tasks: &[TaskDefinition],
        visited: &mut HashSet<String>,
        visiting: &mut HashSet<String>,
    ) -> Result<()> {
        if visited.contains(task_name) {
            return Ok(());
        }

        if !visiting.insert(task_name.to_string()) {
            bail!("Circular dependency detected involving task '{task_name}'");
        }

        let task = tasks
            .iter()
            .find(|task| task.name() == task_name)
            .expect("Task must exist");

        for dependency in task.dependencies() {
            Self::visit_dependency(dependency, tasks, visited, visiting)?;
        }

        visiting.remove(task_name);
        visited.insert(task_name.to_string());

        Ok(())
    }

    pub async fn run(
        mut self,
        cancellation_token: CancellationToken,
        shutdown_timeout: Duration,
        health_monitor: HealthMonitor,
    ) -> Result<()> {
        self.validate_dependencies()?;

        let mut join_set = JoinSet::new();
        let mut task_names = HashMap::new();

        // Sort tasks by dependencies first, then by priority.
        let execution_order = self.execution_order()?;

        let order_positions: HashMap<&str, usize> = execution_order
            .iter()
            .enumerate()
            .map(|(index, name)| (*name, index))
            .collect();

        self.tasks.sort_by_key(|task| order_positions[task.name()]);

        // Register and start enabled background tasks.
        for definition in self.tasks {
            let (task, enabled) = definition.into_parts();
            let name = task.name();

            if !enabled {
                info!(task = name, "Background task disabled");
                continue;
            }

            let token = cancellation_token.child_token();
            let task_token = token.clone();

            health_monitor.register_task(name);

            let context = TaskContext::new(token, health_monitor.clone(), name);
            let monitor = health_monitor.clone();

            let abort_handle = join_set.spawn(async move {
                info!(task = name, "Background task started");

                monitor.task_started(name);

                let result = task.execute(context).await;

                match &result {
                    Ok(()) => {
                        if task_token.is_cancelled() {
                            monitor.task_stopped(name);
                            info!(task = name, "Background task stopped gracefully");
                        } else {
                            monitor.task_completed(name);
                            info!(task = name, "Background task completed unexpectedly");
                        }
                    }
                    Err(error) => {
                        monitor.task_failed(name, error.to_string());

                        error!(
                            task = name,
                            error = %error,
                            "Background task failed"
                        );
                    }
                }

                (
                    name,
                    result.with_context(|| format!("Task '{name}' failed")),
                )
            });

            task_names.insert(abort_handle.id(), name);
        }

        // Return immediately when no tasks are enabled.
        if join_set.is_empty() {
            info!("No enabled background tasks to run");
            return Ok(());
        }

        let mut failure = None;

        // Supervise tasks until shutdown or an unexpected task exit.
        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    info!("Task runner received shutdown signal");
                    break;
                }

                result = join_set.join_next(), if !join_set.is_empty() => {
                    match result {
                        Some(Ok((name, Ok(())))) => {
                            if !cancellation_token.is_cancelled() {
                                failure = Some(anyhow!(
                                    "Task '{name}' exited unexpectedly"
                                ));

                                cancellation_token.cancel();
                                break;
                            }
                        }

                        Some(Ok((_, Err(error)))) => {
                            failure = Some(error);
                            cancellation_token.cancel();
                            break;
                        }

                        Some(Err(error)) => {
                            let task_name = task_names
                                .get(&error.id())
                                .copied()
                                .unwrap_or("unknown");

                            let message = format!(
                                "Background task '{task_name}' panicked or was cancelled: {error}"
                            );

                            if !error.is_cancelled() {
                                health_monitor.task_failed(task_name, message.clone());
                            }

                            failure = Some(anyhow!(message));

                            cancellation_token.cancel();
                            break;
                        }

                        None => break,
                    }
                }
            }
        }

        // Ensure every remaining task receives shutdown.
        cancellation_token.cancel();

        // Wait for tasks until the shutdown deadline.
        let shutdown_result = time::timeout(shutdown_timeout, async {
            while let Some(result) = join_set.join_next().await {
                match result {
                    Ok((_, Ok(()))) => {}

                    Ok((_, Err(error))) => {
                        if failure.is_none() {
                            failure = Some(error);
                        }
                    }

                    Err(error) => {
                        if failure.is_none() {
                            let task_name =
                                task_names.get(&error.id()).copied().unwrap_or("unknown");

                            let message = format!(
                                "Background task '{task_name}' panicked or was cancelled: {error}"
                            );

                            if !error.is_cancelled() {
                                health_monitor.task_failed(task_name, message.clone());
                            }

                            failure = Some(anyhow!(message));
                        }
                    }
                }
            }
        })
        .await;

        // Force-abort tasks that did not stop before the deadline.
        if shutdown_result.is_err() {
            warn!(
                timeout_seconds = shutdown_timeout.as_secs(),
                "Shutdown timeout exceeded; aborting remaining tasks"
            );

            join_set.abort_all();

            while let Some(result) = join_set.join_next().await {
                if let Err(error) = result {
                    let task_name = task_names.get(&error.id()).copied().unwrap_or("unknown");

                    let message = format!(
                        "Background task '{task_name}' was aborted after shutdown timeout: {error}"
                    );

                    health_monitor.task_failed(task_name, message.clone());

                    if failure.is_none() {
                        failure = Some(anyhow!(message));
                    }
                }
            }

            if failure.is_none() {
                failure = Some(anyhow!(
                    "Background tasks did not stop within {:?}",
                    shutdown_timeout
                ));
            }
        }

        info!("All background tasks stopped");

        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl Default for TaskRunner {
    fn default() -> Self {
        Self::new()
    }
}
