use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use serde_json::Value;
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{Interval, interval};

use crate::codex::client::{CodexAppServer, CodexSpawnOptions};
use crate::codex::protocol::{
    AccountRateLimitsReadResult, ClientInfo, InitializeCapabilities, InitializeParams,
    JsonRpcServerRequest, RateLimitWindow, ServerNotification, ThreadStartParams, TurnStartParams,
};
use crate::config::RalphdConfig;
use crate::dashboard::{Dashboard, DashboardEvent, TaskMetricsDelta, UsageWindowSnapshot};
use crate::git::{self, MergeOutcome};
use crate::prd::{PrdDocument, Task};

pub const DEFAULT_PROGRESS_FILE: &str = "progress.md";
pub const DEFAULT_PROMPT_FILE: &str = "prompt.md";
pub const TASK_BRANCH_PREFIX: &str = "task/";

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub repo_root: PathBuf,
    pub prd_path: PathBuf,
    pub prompt_path: PathBuf,
    pub progress_path: PathBuf,
    pub config_path: Option<PathBuf>,
    pub max_iterations: Option<usize>,
    pub tui: bool,
    pub yolo: bool,
}

#[derive(Debug, Clone)]
pub struct InitOptions {
    pub repo_root: PathBuf,
    pub prd_path: PathBuf,
    pub prompt_path: PathBuf,
    pub progress_path: PathBuf,
    pub config_path: Option<PathBuf>,
}

pub async fn init_files(options: InitOptions) -> Result<()> {
    let prd_path = absolute_path(&options.repo_root, &options.prd_path);
    if !prd_path.exists() {
        let template = PrdDocument::default();
        template.write_pretty(&prd_path)?;
    }

    let progress_path = absolute_path(&options.repo_root, &options.progress_path);
    if !progress_path.exists() {
        fs::write(&progress_path, "").await.with_context(|| {
            format!(
                "failed creating progress file `{}`",
                progress_path.display()
            )
        })?;
    }

    let prompt_path = absolute_path(&options.repo_root, &options.prompt_path);
    if !prompt_path.exists() {
        let fallback_prompt = options.repo_root.join("prompt.md");
        if fallback_prompt.exists() {
            fs::copy(&fallback_prompt, &prompt_path)
                .await
                .with_context(|| {
                    format!(
                        "failed copying prompt from `{}` to `{}`",
                        fallback_prompt.display(),
                        prompt_path.display()
                    )
                })?;
        } else {
            fs::write(&prompt_path, default_prompt_template())
                .await
                .with_context(|| format!("failed writing `{}`", prompt_path.display()))?;
        }
    }

    crate::config::RalphdConfig::write_default(options.config_path.as_deref())?;
    Ok(())
}

pub async fn run(options: RunOptions) -> Result<()> {
    git::ensure_has_commits(&options.repo_root).await?;
    let base_branch = git::current_branch(&options.repo_root).await?;

    let config = RalphdConfig::load(options.config_path.as_deref())?;
    let progress_path = absolute_path(&options.repo_root, &options.progress_path);
    if !progress_path.exists() {
        fs::write(&progress_path, "")
            .await
            .with_context(|| format!("failed creating `{}`", progress_path.display()))?;
    }

    let prompt_path = absolute_path(&options.repo_root, &options.prompt_path);
    let prompt_template = fs::read_to_string(&prompt_path)
        .await
        .with_context(|| format!("failed reading prompt file `{}`", prompt_path.display()))?;

    let mut dashboard = Dashboard::new(options.tui)?;
    let (dash_tx, mut dash_rx) = unbounded_channel();
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = cancel_tx.send(true);
        }
    });

    let mut iteration = 0usize;
    loop {
        if is_cancelled(&cancel_rx) {
            let _ = dash_tx.send(DashboardEvent::GlobalLine {
                line: "Interrupted by Ctrl-C.".to_string(),
            });
            pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
            break;
        }

        if dashboard.poll_quit_requested()? {
            dashboard.disable()?;
        }

        if let Some(limit) = options.max_iterations
            && iteration >= limit
        {
            break;
        }
        iteration += 1;

        let prd_path = absolute_path(&options.repo_root, &options.prd_path);
        let prd = PrdDocument::load(&prd_path)?;
        if prd.all_finished() {
            let _ = dash_tx.send(DashboardEvent::GlobalLine {
                line: "All milestones are complete.".to_string(),
            });
            pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
            break;
        }

        let milestone_idx = prd
            .first_incomplete_milestone_index()
            .ok_or_else(|| anyhow!("no incomplete milestone found"))?;
        let milestone = prd
            .milestones
            .get(milestone_idx)
            .ok_or_else(|| anyhow!("invalid milestone index"))?;
        let incomplete_task_indices = milestone.incomplete_task_indices();
        if incomplete_task_indices.is_empty() {
            continue;
        }

        let _ = dash_tx.send(DashboardEvent::Iteration {
            iteration,
            milestone_idx: milestone_idx + 1,
            milestone_description: milestone.description.clone(),
            total_tasks: incomplete_task_indices.len(),
        });
        let _ = dash_tx.send(DashboardEvent::GlobalLine {
            line: format!(
                "Starting iteration {} for milestone {}",
                iteration,
                milestone_idx + 1
            ),
        });

        let mut plans = Vec::with_capacity(incomplete_task_indices.len());
        for task_idx in incomplete_task_indices {
            let task = milestone
                .tasks
                .get(task_idx)
                .ok_or_else(|| anyhow!("invalid task index"))?
                .clone();
            plans.push(build_task_plan(
                &options.repo_root,
                milestone_idx,
                task_idx,
                &milestone.description,
                task,
                &prompt_template,
            )?);
        }
        assert_unique_short_names(&plans)?;

        for plan in &plans {
            if plan.worktree.exists() {
                bail!(
                    "worktree path already exists: `{}`; remove it before running",
                    plan.worktree.display()
                );
            }
            if git::branch_exists(&options.repo_root, &plan.branch).await? {
                bail!(
                    "branch `{}` already exists; remove it before running",
                    plan.branch
                );
            }
            git::create_worktree(
                &options.repo_root,
                &base_branch,
                &plan.branch,
                &plan.worktree,
            )
            .await?;
            let _ = dash_tx.send(DashboardEvent::GlobalLine {
                line: format!("Created {}", plan.worktree.display()),
            });
            let _ = dash_tx.send(DashboardEvent::TaskRegistered {
                task_key: plan.task_key.clone(),
                title: plan.display_title.clone(),
            });
        }

        let run_results = run_tasks_for_iteration(
            plans.clone(),
            config.clone(),
            dash_tx.clone(),
            &mut dashboard,
            &mut dash_rx,
            cancel_rx.clone(),
            options.yolo,
        )
        .await;

        match run_results {
            Ok(results) => {
                let _ = dash_tx.send(DashboardEvent::GlobalLine {
                    line: "All task threads completed; starting merges.".to_string(),
                });
                merge_all_task_branches(
                    &options.repo_root,
                    &results,
                    iteration,
                    &config,
                    dash_tx.clone(),
                    cancel_rx.clone(),
                    options.yolo,
                )
                .await?;

                cleanup_worktrees_and_branches(&options.repo_root, &results, dash_tx.clone())
                    .await?;
                if is_cancelled(&cancel_rx) {
                    let _ = dash_tx.send(DashboardEvent::GlobalLine {
                        line: "Interrupted by Ctrl-C.".to_string(),
                    });
                    pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
                    break;
                }
                let usage = read_usage_snapshot(&options.repo_root, &config, options.yolo).await?;
                let _ = dash_tx.send(DashboardEvent::UsageUpdated {
                    windows: usage.windows.clone(),
                });
                let _ = dash_tx.send(DashboardEvent::GlobalLine {
                    line: usage.summary_line.clone(),
                });
                if usage.should_halt {
                    let _ = dash_tx.send(DashboardEvent::GlobalLine {
                        line: "Usage threshold reached; halting orchestration.".to_string(),
                    });
                    pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
                    break;
                }
            }
            Err(error) => {
                let _ = dash_tx.send(DashboardEvent::GlobalLine {
                    line: format!("Task execution failed: {error:#}"),
                });
                pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
                signal_task.abort();
                return Err(error);
            }
        }

        pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
    }

    pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
    dashboard.finish()?;
    signal_task.abort();
    Ok(())
}

#[derive(Debug, Default)]
pub struct CleanReport {
    pub removed_worktrees: Vec<PathBuf>,
    pub removed_branches: Vec<String>,
    pub skipped_branches: Vec<String>,
}

pub async fn clean_task_artifacts(repo_root: &Path) -> Result<CleanReport> {
    let mut report = CleanReport::default();
    let root = repo_root
        .canonicalize()
        .unwrap_or_else(|_| repo_root.to_path_buf());

    let worktrees = git::list_worktrees(repo_root).await?;
    for worktree in worktrees {
        let Some(branch) = worktree.branch.as_deref() else {
            continue;
        };
        if !branch.starts_with(TASK_BRANCH_PREFIX) {
            continue;
        }
        let path = worktree
            .path
            .canonicalize()
            .unwrap_or_else(|_| worktree.path.clone());
        if path == root {
            report.skipped_branches.push(branch.to_string());
            continue;
        }
        git::remove_worktree(repo_root, &worktree.path).await?;
        report.removed_worktrees.push(worktree.path);
    }

    let current = git::current_branch(repo_root).await?;
    let branches = git::list_local_branches_with_prefix(repo_root, TASK_BRANCH_PREFIX).await?;
    for branch in branches {
        if branch == current {
            report.skipped_branches.push(branch);
            continue;
        }
        git::delete_branch_force(repo_root, &branch).await?;
        report.removed_branches.push(branch);
    }

    Ok(report)
}

#[derive(Debug, Clone)]
struct TaskPlan {
    task_key: String,
    display_title: String,
    short_name_slug: String,
    prompt: String,
    branch: String,
    worktree: PathBuf,
    log_path: PathBuf,
}

#[derive(Debug, Clone)]
struct TaskRunResult {
    display_title: String,
    short_name_slug: String,
    branch: String,
    worktree: PathBuf,
}

#[derive(Debug, Clone)]
struct UsageSnapshot {
    windows: Vec<UsageWindowSnapshot>,
    should_halt: bool,
    summary_line: String,
}

fn build_task_plan(
    repo_root: &Path,
    milestone_idx: usize,
    task_idx: usize,
    milestone_description: &str,
    task: Task,
    prompt_template: &str,
) -> Result<TaskPlan> {
    let m = milestone_idx + 1;
    let t = task_idx + 1;
    let short_name_slug = slugify(&task.short_name);
    let branch = format!("task/{short_name_slug}");
    let worktree = repo_root.join("worktree").join(short_name_slug.clone());
    let log_name = format!(
        "{}_{}.jsonl",
        short_name_slug,
        Utc::now().format("%Y%m%dT%H%M%S")
    );
    let log_path = repo_root.join("logs").join(log_name);
    let task_key = format!("M{m}.T{t}");
    let display_title = format!("M{m} T{t} {}", task.short_name);
    let prompt = compose_task_prompt(prompt_template, m, t, milestone_description, &task);

    Ok(TaskPlan {
        task_key,
        display_title,
        short_name_slug,
        prompt,
        branch,
        worktree,
        log_path,
    })
}

async fn run_tasks_for_iteration(
    plans: Vec<TaskPlan>,
    config: RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    dashboard: &mut Dashboard,
    dash_rx: &mut UnboundedReceiver<DashboardEvent>,
    mut cancel_rx: watch::Receiver<bool>,
    yolo: bool,
) -> Result<Vec<TaskRunResult>> {
    let mut join_set = JoinSet::new();
    for plan in plans {
        let config = config.clone();
        let dash_tx = dash_tx.clone();
        let cancel_rx = cancel_rx.clone();
        join_set
            .spawn(async move { run_single_task(plan, config, dash_tx, cancel_rx, yolo).await });
    }

    let mut results = Vec::new();
    let mut tick = interval(Duration::from_millis(200));
    while !join_set.is_empty() {
        tokio::select! {
            maybe_event = dash_rx.recv() => {
                if let Some(event) = maybe_event {
                    dashboard.apply(event);
                    dashboard.render()?;
                }
            }
            joined = join_set.join_next() => {
                if let Some(joined) = joined {
                    let outcome = joined.context("task execution join failure")??;
                    results.push(outcome);
                }
            }
            changed = cancel_rx.changed() => {
                if changed.is_ok() && is_cancelled(&cancel_rx) {
                    join_set.abort_all();
                    while join_set.join_next().await.is_some() {}
                    bail!("interrupted by Ctrl-C");
                }
            }
            _ = tick.tick() => {
                if dashboard.poll_quit_requested()? {
                    dashboard.disable()?;
                }
                dashboard.render()?;
            }
        }
    }
    pump_dashboard_until_idle(dashboard, dash_rx).await?;
    Ok(results)
}

async fn run_single_task(
    plan: TaskPlan,
    config: RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    cancel_rx: watch::Receiver<bool>,
    yolo: bool,
) -> Result<TaskRunResult> {
    ensure_parent_dir(&plan.log_path).await?;
    let mut log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&plan.log_path)
        .await
        .with_context(|| format!("failed opening log file `{}`", plan.log_path.display()))?;

    let max_attempts = config.codex.retry_limit + 1;
    for attempt in 1..=max_attempts {
        if is_cancelled(&cancel_rx) {
            bail!("interrupted by Ctrl-C");
        }

        let _ = dash_tx.send(DashboardEvent::TaskStatus {
            task_key: plan.task_key.clone(),
            status: if attempt == 1 {
                "running".to_string()
            } else {
                "retrying".to_string()
            },
        });
        let _ = dash_tx.send(DashboardEvent::TaskLine {
            task_key: plan.task_key.clone(),
            line: format!("Attempt {attempt}/{max_attempts}"),
        });

        let run = run_codex_turn(
            &plan.task_key,
            &plan.prompt,
            &plan.worktree,
            &config.codex.agent_model,
            config.codex.idle_timeout_secs,
            &mut log_file,
            dash_tx.clone(),
            cancel_rx.clone(),
            yolo,
        )
        .await;

        match run {
            Ok(turn_status) if turn_status == "completed" => {
                let _ = dash_tx.send(DashboardEvent::TaskStatus {
                    task_key: plan.task_key.clone(),
                    status: "completed".to_string(),
                });
                return Ok(TaskRunResult {
                    display_title: plan.display_title.clone(),
                    short_name_slug: plan.short_name_slug.clone(),
                    branch: plan.branch,
                    worktree: plan.worktree,
                });
            }
            Ok(turn_status) => {
                if turn_status == "interrupted" {
                    bail!("interrupted by Ctrl-C");
                }
                let _ = dash_tx.send(DashboardEvent::TaskLine {
                    task_key: plan.task_key.clone(),
                    line: format!("Turn ended with status `{turn_status}`"),
                });
            }
            Err(error) => {
                let _ = dash_tx.send(DashboardEvent::TaskLine {
                    task_key: plan.task_key.clone(),
                    line: format!("Attempt {attempt} failed: {error:#}"),
                });
            }
        }
    }

    let _ = dash_tx.send(DashboardEvent::TaskStatus {
        task_key: plan.task_key.clone(),
        status: "failed".to_string(),
    });
    bail!(
        "task {} failed after {} attempts",
        plan.display_title,
        config.codex.retry_limit + 1
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_codex_turn(
    task_key: &str,
    prompt: &str,
    cwd: &Path,
    model: &str,
    idle_timeout_secs: u64,
    log_file: &mut tokio::fs::File,
    dash_tx: UnboundedSender<DashboardEvent>,
    mut cancel_rx: watch::Receiver<bool>,
    yolo: bool,
) -> Result<String> {
    if is_cancelled(&cancel_rx) {
        return Ok("interrupted".to_string());
    }

    let server = CodexAppServer::spawn_with_options(CodexSpawnOptions { yolo }).await?;
    let mut notifications = server.subscribe_notifications();
    let mut server_requests = server.subscribe_server_requests();

    let init_result = server
        .initialize(InitializeParams {
            client_info: ClientInfo {
                name: "ralphd".to_string(),
                title: "Ralphd Orchestrator".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: false,
                opt_out_notification_methods: None,
            }),
        })
        .await?;
    server.initialized().await?;
    if let Some(user_agent) = init_result.user_agent {
        let _ = dash_tx.send(DashboardEvent::TaskLine {
            task_key: task_key.to_string(),
            line: format!("user-agent: {user_agent}"),
        });
    }

    let thread = server
        .thread_start(ThreadStartParams {
            model: Some(model.to_string()),
            cwd: Some(cwd.to_string_lossy().to_string()),
            approval_policy: Some("never".to_string()),
            sandbox: Some(if yolo {
                "danger-full-access".to_string()
            } else {
                "workspace-write".to_string()
            }),
            personality: None,
        })
        .await?;

    let turn = server
        .turn_start(TurnStartParams {
            thread_id: thread.thread.id.clone(),
            input: vec![crate::codex::protocol::InputItem::text(prompt.to_string())],
            model: Some(model.to_string()),
            cwd: Some(cwd.to_string_lossy().to_string()),
            output_schema: None,
            approval_policy: Some("never".to_string()),
        })
        .await?;

    let _ = dash_tx.send(DashboardEvent::TaskLine {
        task_key: task_key.to_string(),
        line: format!("thread={} turn={}", thread.thread.id, turn.turn.id),
    });

    log_json_line(
        log_file,
        serde_json::json!({
            "ts": Utc::now().to_rfc3339(),
            "event": "turn/start",
            "threadId": thread.thread.id,
            "turnId": turn.turn.id,
        }),
    )
    .await?;

    let mut last_activity = Instant::now();
    let mut ticker = interval(Duration::from_secs(1));

    let outcome = loop {
        tokio::select! {
            notification = notifications.recv() => {
                let notification = match notification {
                    Ok(n) => n,
                    Err(_) => break "failed".to_string(),
                };
                last_activity = Instant::now();
                log_json_line(
                    log_file,
                    serde_json::json!({
                        "ts": Utc::now().to_rfc3339(),
                        "event": "notification",
                        "method": notification.method,
                        "params": notification.params,
                    }),
                ).await?;

                let metrics = extract_task_metrics_delta(&notification);
                if !metrics.is_empty() {
                    let _ = dash_tx.send(DashboardEvent::TaskMetrics {
                        task_key: task_key.to_string(),
                        delta: metrics,
                    });
                }

                if should_emit_notification_line(&notification) {
                    let text = format_notification(&notification);
                    let _ = dash_tx.send(DashboardEvent::TaskLine {
                        task_key: task_key.to_string(),
                        line: text,
                    });
                }

                if notification.method == "turn/completed" {
                    break extract_turn_status(&notification).unwrap_or_else(|| "completed".to_string());
                }
            }
            request = server_requests.recv() => {
                if let Ok(request) = request {
                    last_activity = Instant::now();
                    handle_server_request(&server, request, task_key, &dash_tx, log_file).await?;
                }
            }
            changed = cancel_rx.changed() => {
                if changed.is_ok() && is_cancelled(&cancel_rx) {
                    let _ = dash_tx.send(DashboardEvent::TaskLine {
                        task_key: task_key.to_string(),
                        line: "Interrupted by Ctrl-C.".to_string(),
                    });
                    break "interrupted".to_string();
                }
            }
            _ = tick_once(&mut ticker) => {
                if last_activity.elapsed() >= Duration::from_secs(idle_timeout_secs) {
                    let _ = dash_tx.send(DashboardEvent::TaskLine {
                        task_key: task_key.to_string(),
                        line: format!("No events for {}s; restarting attempt", idle_timeout_secs),
                    });
                    break "idle_timeout".to_string();
                }
            }
        }
    };

    server.shutdown().await?;
    Ok(outcome)
}

async fn handle_server_request(
    server: &CodexAppServer,
    request: JsonRpcServerRequest,
    task_key: &str,
    dash_tx: &UnboundedSender<DashboardEvent>,
    log_file: &mut tokio::fs::File,
) -> Result<()> {
    let decision = if request.method.contains("requestApproval") {
        serde_json::Value::String("acceptForSession".to_string())
    } else {
        serde_json::json!({})
    };
    server
        .respond_to_server_request(request.id, decision.clone())
        .await?;

    let _ = dash_tx.send(DashboardEvent::TaskLine {
        task_key: task_key.to_string(),
        line: format!("handled server request `{}`", request.method),
    });
    log_json_line(
        log_file,
        serde_json::json!({
            "ts": Utc::now().to_rfc3339(),
            "event": "server_request",
            "method": request.method,
            "id": request.id,
            "params": request.params,
            "response": decision,
        }),
    )
    .await
}

async fn merge_all_task_branches(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    iteration: usize,
    config: &RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    cancel_rx: watch::Receiver<bool>,
    yolo: bool,
) -> Result<()> {
    for task in task_results {
        if is_cancelled(&cancel_rx) {
            bail!("interrupted by Ctrl-C");
        }
        let max_conflict_attempts = config.codex.retry_limit + 1;
        let mut conflict_attempt = 0usize;
        let _ = dash_tx.send(DashboardEvent::GlobalLine {
            line: format!("Merging `{}`", task.branch),
        });

        loop {
            match git::merge_branch(repo_root, &task.branch).await? {
                MergeOutcome::Merged => break,
                MergeOutcome::Conflict => {
                    conflict_attempt += 1;
                    if conflict_attempt > max_conflict_attempts {
                        bail!(
                            "merge conflict on `{}` exceeded {} attempts",
                            task.branch,
                            max_conflict_attempts
                        );
                    }

                    let conflicts = git::unresolved_conflicts(repo_root).await?;
                    let _ = dash_tx.send(DashboardEvent::GlobalLine {
                        line: format!(
                            "Conflict while merging `{}`: {}",
                            task.branch,
                            conflicts.join(", ")
                        ),
                    });

                    resolve_merge_conflicts(
                        repo_root,
                        &task.branch,
                        &task.short_name_slug,
                        iteration,
                        config,
                        dash_tx.clone(),
                        cancel_rx.clone(),
                        yolo,
                    )
                    .await?;

                    let unresolved = git::unresolved_conflicts(repo_root).await?;
                    if unresolved.is_empty() && git::merge_in_progress(repo_root).await? {
                        git::finalize_merge_commit(repo_root).await?;
                        let _ = dash_tx.send(DashboardEvent::GlobalLine {
                            line: format!("Resolved and committed merge for `{}`", task.branch),
                        });
                    } else if !unresolved.is_empty() {
                        let _ = dash_tx.send(DashboardEvent::GlobalLine {
                            line: format!("Remaining conflicts: {}", unresolved.join(", ")),
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn resolve_merge_conflicts(
    repo_root: &Path,
    branch: &str,
    short_name_slug: &str,
    iteration: usize,
    config: &RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    cancel_rx: watch::Receiver<bool>,
    yolo: bool,
) -> Result<()> {
    if is_cancelled(&cancel_rx) {
        bail!("interrupted by Ctrl-C");
    }
    let unresolved = git::unresolved_conflicts(repo_root).await?;
    let conflict_text = if unresolved.is_empty() {
        "(unknown conflict files)".to_string()
    } else {
        unresolved.join(", ")
    };

    let merge_task_key = format!("merge-{short_name_slug}");
    let log_name = format!(
        "merge_{}_{}_{}.jsonl",
        short_name_slug,
        iteration,
        Utc::now().format("%Y%m%dT%H%M%S")
    );
    let log_path = repo_root.join("logs").join(log_name);
    ensure_parent_dir(&log_path).await?;
    let mut log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .await
        .with_context(|| format!("failed opening merge log `{}`", log_path.display()))?;

    let _ = dash_tx.send(DashboardEvent::TaskRegistered {
        task_key: merge_task_key.clone(),
        title: format!("Merge resolver {}", branch),
    });
    let _ = dash_tx.send(DashboardEvent::TaskStatus {
        task_key: merge_task_key.clone(),
        status: "running".to_string(),
    });

    let prompt = format!(
        "You are resolving an active git merge conflict.\n\
         Repository: {}\n\
         Branch being merged: {}\n\
         Conflicted files: {}\n\
         Resolve conflicts, keep intended behavior from both sides, run relevant checks, stage files, and leave the repository ready to complete the merge. Do not run `git merge --abort`.",
        repo_root.display(),
        branch,
        conflict_text
    );

    let status = run_codex_turn(
        &merge_task_key,
        &prompt,
        repo_root,
        &config.codex.merge_resolver_model,
        config.codex.idle_timeout_secs,
        &mut log_file,
        dash_tx.clone(),
        cancel_rx,
        yolo,
    )
    .await?;

    if status != "completed" {
        let _ = dash_tx.send(DashboardEvent::TaskStatus {
            task_key: merge_task_key.clone(),
            status: "failed".to_string(),
        });
        bail!("merge resolver turn ended with `{status}`");
    }

    let _ = dash_tx.send(DashboardEvent::TaskStatus {
        task_key: merge_task_key,
        status: "completed".to_string(),
    });
    Ok(())
}

async fn cleanup_worktrees_and_branches(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    dash_tx: UnboundedSender<DashboardEvent>,
) -> Result<()> {
    for task in task_results {
        git::remove_worktree(repo_root, &task.worktree).await?;
        git::delete_branch(repo_root, &task.branch).await?;
        let _ = dash_tx.send(DashboardEvent::GlobalLine {
            line: format!("Cleaned {}", task.display_title),
        });
    }
    Ok(())
}

async fn read_usage_snapshot(
    repo_root: &Path,
    config: &RalphdConfig,
    yolo: bool,
) -> Result<UsageSnapshot> {
    let server = CodexAppServer::spawn_with_options(CodexSpawnOptions { yolo }).await?;
    server
        .initialize(InitializeParams {
            client_info: ClientInfo {
                name: "ralphd".to_string(),
                title: "Ralphd Orchestrator".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: false,
                opt_out_notification_methods: None,
            }),
        })
        .await?;
    server.initialized().await?;
    let limits = server.account_rate_limits_read().await?;
    server.shutdown().await?;

    parse_usage_snapshot(repo_root, limits, config)
}

fn parse_usage_snapshot(
    _repo_root: &Path,
    limits: AccountRateLimitsReadResult,
    config: &RalphdConfig,
) -> Result<UsageSnapshot> {
    let mut windows = Vec::new();
    let mut by_duration: HashMap<u64, RateLimitWindow> = HashMap::new();

    if let Some(default_bucket) = limits.rate_limits {
        collect_rate_limit_windows(&default_bucket.primary, &mut by_duration);
        collect_rate_limit_windows(&default_bucket.secondary, &mut by_duration);
    }
    if let Some(by_limit) = limits.rate_limits_by_limit_id {
        for bucket in by_limit.values() {
            collect_rate_limit_windows(&bucket.primary, &mut by_duration);
            collect_rate_limit_windows(&bucket.secondary, &mut by_duration);
        }
    }

    let mut should_halt = false;
    for window_mins in &config.limits.windows_mins {
        if let Some(window) = by_duration.get(window_mins) {
            let label = if *window_mins == 300 {
                "5h".to_string()
            } else if *window_mins == 10080 {
                "weekly".to_string()
            } else {
                format!("{window_mins}m")
            };
            let used = window.used_percent;
            if used >= config.limits.halt_percent {
                should_halt = true;
            }
            windows.push(UsageWindowSnapshot {
                label,
                used_percent: used,
                resets_at: Some(window.resets_at),
            });
        }
    }

    let summary_line = if windows.is_empty() {
        "Usage limits unavailable.".to_string()
    } else {
        let text = windows
            .iter()
            .map(|window| format!("{} {:.1}%", window.label, window.used_percent))
            .collect::<Vec<_>>()
            .join(", ");
        format!("Usage snapshot: {text}")
    };

    Ok(UsageSnapshot {
        windows,
        should_halt,
        summary_line,
    })
}

fn collect_rate_limit_windows(
    window: &Option<RateLimitWindow>,
    by_duration: &mut HashMap<u64, RateLimitWindow>,
) {
    if let Some(window) = window {
        by_duration.insert(window.window_duration_mins, window.clone());
    }
}

fn is_cancelled(cancel_rx: &watch::Receiver<bool>) -> bool {
    *cancel_rx.borrow()
}

fn assert_unique_short_names(plans: &[TaskPlan]) -> Result<()> {
    let mut seen = HashSet::new();
    for plan in plans {
        if !seen.insert(plan.short_name_slug.clone()) {
            bail!(
                "duplicate task short_name detected after normalization: `{}`; short_name must be unique per iteration",
                plan.short_name_slug
            );
        }
    }
    Ok(())
}

async fn pump_dashboard_until_idle(
    dashboard: &mut Dashboard,
    dash_rx: &mut UnboundedReceiver<DashboardEvent>,
) -> Result<()> {
    while let Ok(event) = dash_rx.try_recv() {
        dashboard.apply(event);
    }
    dashboard.render()?;
    Ok(())
}

async fn log_json_line(file: &mut tokio::fs::File, value: serde_json::Value) -> Result<()> {
    let mut line = serde_json::to_vec(&value).context("failed serializing JSONL event")?;
    line.push(b'\n');
    file.write_all(&line)
        .await
        .context("failed writing log line")?;
    file.flush().await.context("failed flushing log line")
}

fn compose_task_prompt(
    prompt_template: &str,
    milestone_idx: usize,
    task_idx: usize,
    milestone_description: &str,
    task: &Task,
) -> String {
    format!(
        "{prompt_template}\n\n## Your assigned task (IMPORTANT)\n\n\
         - milestone_idx: {milestone_idx}\n\
         - milestone_description: {milestone_description}\n\
         - task_idx: {task_idx}\n\
         - task_short_name: {task_short_name}\n\
         - task_description: {task_description}\n\
         - task_success_criteria: {task_success_criteria}\n",
        task_short_name = task.short_name,
        task_description = task.description,
        task_success_criteria = task.success_criteria,
    )
}

fn slugify(value: &str) -> String {
    let mut slug = String::new();
    let mut prev_dash = false;
    for ch in value.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            slug.push(lower);
            prev_dash = false;
        } else if !prev_dash {
            slug.push('_');
            prev_dash = true;
        }
    }
    slug.trim_matches('_').to_string().if_empty_then("task")
}

trait IfEmptyThen {
    fn if_empty_then(self, fallback: &str) -> String;
}

impl IfEmptyThen for String {
    fn if_empty_then(self, fallback: &str) -> String {
        if self.is_empty() {
            fallback.to_string()
        } else {
            self
        }
    }
}

fn format_notification(notification: &ServerNotification) -> String {
    if notification.method.starts_with("codex/event/")
        && let Some(line) = format_legacy_codex_event(&notification.params)
    {
        return line;
    }

    match notification.method.as_str() {
        "thread/started" => format_thread_started(&notification.params),
        "thread/status/changed" => format_thread_status_changed(&notification.params),
        "turn/started" => format_turn_started(&notification.params),
        "turn/completed" => format_turn_completed(&notification.params),
        "item/started" | "item/completed" => {
            format_item_lifecycle(&notification.method, &notification.params)
        }
        "turn/plan/updated" => format_plan_update(&notification.params),
        "thread/tokenUsage/updated" => format_token_usage_update(&notification.params),
        "account/rateLimits/updated" => format_rate_limits_update(&notification.params),
        _ => format_fallback_notification(&notification.method, &notification.params),
    }
}

fn should_emit_notification_line(notification: &ServerNotification) -> bool {
    !matches!(
        notification.method.as_str(),
        "item/agentMessage/delta"
            | "thread/tokenUsage/updated"
            | "account/rateLimits/updated"
            | "codex/event/agent_message_delta"
            | "codex/event/agent_message_content_delta"
            | "codex/event/token_count"
    )
}

fn extract_turn_status(notification: &ServerNotification) -> Option<String> {
    notification
        .params
        .get("turn")
        .and_then(|turn| turn.get("status"))
        .and_then(|status| status.as_str())
        .map(ToString::to_string)
}

fn extract_task_metrics_delta(notification: &ServerNotification) -> TaskMetricsDelta {
    let mut delta = TaskMetricsDelta::default();
    match notification.method.as_str() {
        "thread/tokenUsage/updated" => {
            delta.total_tokens = notification
                .params
                .pointer("/tokenUsage/total/totalTokens")
                .and_then(|v| v.as_u64());
            delta.model_context_window = notification
                .params
                .pointer("/tokenUsage/modelContextWindow")
                .and_then(|v| v.as_u64());
        }
        "account/rateLimits/updated" => {
            delta.primary_ratio = notification
                .params
                .pointer("/rateLimits/primary/usedPercent")
                .and_then(|v| v.as_f64());
            delta.secondary_ratio = notification
                .params
                .pointer("/rateLimits/secondary/usedPercent")
                .and_then(|v| v.as_f64());
        }
        _ if notification.method.starts_with("codex/event/") => {
            let msg = notification.params.get("msg").unwrap_or(&Value::Null);
            if msg.get("type").and_then(|v| v.as_str()) == Some("token_count") {
                delta.total_tokens = msg
                    .pointer("/info/total_token_usage/total_tokens")
                    .and_then(|v| v.as_u64())
                    .or_else(|| {
                        msg.pointer("/info/totalTokenUsage/totalTokens")
                            .and_then(|v| v.as_u64())
                    });
                delta.model_context_window = msg
                    .pointer("/info/model_context_window")
                    .and_then(|v| v.as_u64())
                    .or_else(|| {
                        msg.pointer("/info/modelContextWindow")
                            .and_then(|v| v.as_u64())
                    });
                delta.primary_ratio = msg
                    .pointer("/rate_limits/primary/used_percent")
                    .and_then(|v| v.as_f64())
                    .or_else(|| {
                        msg.pointer("/rateLimits/primary/usedPercent")
                            .and_then(|v| v.as_f64())
                    });
                delta.secondary_ratio = msg
                    .pointer("/rate_limits/secondary/used_percent")
                    .and_then(|v| v.as_f64())
                    .or_else(|| {
                        msg.pointer("/rateLimits/secondary/usedPercent")
                            .and_then(|v| v.as_f64())
                    });
            }
        }
        _ => {}
    }
    delta
}

fn format_thread_started(params: &Value) -> String {
    let thread = params.get("thread").unwrap_or(&Value::Null);
    let id = thread
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let cwd = thread
        .get("cwd")
        .and_then(|v| v.as_str())
        .map(|v| clean_text(v, 48))
        .unwrap_or_else(|| "-".to_string());
    format!("thread started {} cwd={cwd}", short_id(id))
}

fn format_thread_status_changed(params: &Value) -> String {
    let status = params
        .get("status")
        .and_then(|s| s.get("type"))
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let thread_id = params
        .get("threadId")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    format!("thread {} status={status}", short_id(thread_id))
}

fn format_turn_started(params: &Value) -> String {
    let turn = params.get("turn").unwrap_or(&Value::Null);
    let turn_id = turn.get("id").and_then(|v| v.as_str()).unwrap_or("unknown");
    let status = turn
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("inProgress");
    format!("turn started {} status={status}", short_id(turn_id))
}

fn format_turn_completed(params: &Value) -> String {
    let turn = params.get("turn").unwrap_or(&Value::Null);
    let turn_id = turn.get("id").and_then(|v| v.as_str()).unwrap_or("unknown");
    let status = turn
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let error = turn
        .get("error")
        .and_then(|e| e.get("message"))
        .and_then(|v| v.as_str());

    if let Some(message) = error {
        format!(
            "turn completed {} status={status} error={}",
            short_id(turn_id),
            clean_text(message, 140)
        )
    } else {
        format!("turn completed {} status={status}", short_id(turn_id))
    }
}

fn format_plan_update(params: &Value) -> String {
    let plan = params
        .get("plan")
        .and_then(|v| v.as_array())
        .map(|entries| {
            entries
                .iter()
                .take(3)
                .map(|entry| {
                    let step = entry.get("step").and_then(|v| v.as_str()).unwrap_or("step");
                    let status = entry
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("pending");
                    format!("{status}:{step}")
                })
                .collect::<Vec<_>>()
                .join(" | ")
        })
        .unwrap_or_else(|| "plan updated".to_string());
    format!("plan: {}", clean_text(&plan, 180))
}

fn format_token_usage_update(params: &Value) -> String {
    let thread_id = params
        .get("threadId")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let last_total = params
        .get("tokenUsage")
        .and_then(|u| u.get("last"))
        .and_then(|u| u.get("totalTokens"))
        .and_then(|v| v.as_u64());
    let total = params
        .get("tokenUsage")
        .and_then(|u| u.get("total"))
        .and_then(|u| u.get("totalTokens"))
        .and_then(|v| v.as_u64());

    match (last_total, total) {
        (Some(last), Some(all)) => {
            format!("tokens {} last={} total={}", short_id(thread_id), last, all)
        }
        _ => format!("tokens {} updated", short_id(thread_id)),
    }
}

fn format_rate_limits_update(params: &Value) -> String {
    let limits = params.get("rateLimits").unwrap_or(&Value::Null);
    let limit_id = limits
        .get("limitId")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let primary = limits
        .get("primary")
        .and_then(|p| p.get("usedPercent"))
        .and_then(|v| v.as_f64())
        .map(|v| format!("{v:.1}%"))
        .unwrap_or_else(|| "-".to_string());
    let secondary = limits
        .get("secondary")
        .and_then(|p| p.get("usedPercent"))
        .and_then(|v| v.as_f64())
        .map(|v| format!("{v:.1}%"))
        .unwrap_or_else(|| "-".to_string());
    format!("rate-limit {limit_id} primary={primary} secondary={secondary}")
}

fn format_item_lifecycle(method: &str, params: &Value) -> String {
    let marker = if method == "item/started" {
        "item+"
    } else {
        "item="
    };
    let item = params.get("item").unwrap_or(&Value::Null);
    let item_type = item
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    match item_type {
        "userMessage" | "UserMessage" => {
            let text = first_text_from_content(item).unwrap_or_else(|| "<message>".to_string());
            format!("{marker} user {}", clean_text(&text, 140))
        }
        "agentMessage" | "AgentMessage" => {
            let text_owned = item
                .get("text")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
                .or_else(|| first_text_from_content(item))
                .unwrap_or_default();
            format!("{marker} agent {}", clean_text(&text_owned, 140))
        }
        "reasoning" | "Reasoning" => format!("{marker} reasoning"),
        "commandExecution" | "CommandExecution" => {
            let cmd = item
                .get("command")
                .and_then(|v| v.as_str())
                .unwrap_or("<command>");
            let status = item
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("running");
            format!("{marker} cmd [{status}] {}", clean_text(cmd, 120))
        }
        "fileChange" | "FileChange" => {
            let count = item
                .get("changes")
                .and_then(|v| v.as_array())
                .map_or(0, std::vec::Vec::len);
            let status = item
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("running");
            format!("{marker} fileChange [{status}] {count} file(s)")
        }
        "mcpToolCall" | "McpToolCall" => {
            let tool = item.get("tool").and_then(|v| v.as_str()).unwrap_or("tool");
            let status = item
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("running");
            format!("{marker} mcp [{status}] {tool}")
        }
        other => format!("{marker} {other}"),
    }
}

fn format_legacy_codex_event(params: &Value) -> Option<String> {
    let msg = params.get("msg")?;
    let msg_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("event");
    let line = match msg_type {
        "task_started" => {
            let turn_id = msg
                .get("turn_id")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            format!("task started turn={}", short_id(turn_id))
        }
        "task_complete" => {
            let text = msg
                .get("last_agent_message")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            format!("task complete {}", clean_text(text, 120))
        }
        "user_message" => {
            let text = msg.get("message").and_then(|v| v.as_str()).unwrap_or("");
            format!("user: {}", clean_text(text, 140))
        }
        "agent_message_delta" => {
            let text = msg.get("delta").and_then(|v| v.as_str()).unwrap_or("");
            format!("agent: {}", clean_text(text, 140))
        }
        "agent_message" => {
            let text = msg.get("message").and_then(|v| v.as_str()).unwrap_or("");
            format!("agent final: {}", clean_text(text, 140))
        }
        "agent_reasoning" => {
            let text = msg.get("text").and_then(|v| v.as_str()).unwrap_or("");
            format!("reasoning: {}", clean_text(text, 140))
        }
        "mcp_startup_update" => {
            let server = msg.get("server").and_then(|v| v.as_str()).unwrap_or("mcp");
            let state = msg
                .get("status")
                .and_then(|s| s.get("state"))
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            format!("mcp {server} {state}")
        }
        "mcp_startup_complete" => {
            let ready = msg
                .get("ready")
                .and_then(|v| v.as_array())
                .map(|v| v.len())
                .unwrap_or(0);
            let failed = msg
                .get("failed")
                .and_then(|v| v.as_array())
                .map(|v| v.len())
                .unwrap_or(0);
            format!("mcp startup ready={ready} failed={failed}")
        }
        "item_started" | "item_completed" => {
            let item = msg.get("item").unwrap_or(&Value::Null);
            format_item_lifecycle("item/started", &serde_json::json!({ "item": item }))
        }
        "token_count" => {
            let rate = msg.get("rate_limits").unwrap_or(&Value::Null);
            let limit_id = rate
                .get("limit_id")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let primary = rate
                .get("primary")
                .and_then(|p| p.get("used_percent"))
                .and_then(|v| v.as_f64())
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "-".to_string());
            format!("token-count {limit_id} primary={primary}")
        }
        other => format!("event {other}"),
    };
    Some(line)
}

fn format_fallback_notification(method: &str, params: &Value) -> String {
    let thread = params
        .get("threadId")
        .or_else(|| params.get("conversationId"))
        .and_then(|v| v.as_str())
        .map(short_id)
        .unwrap_or_else(|| "-".to_string());
    let turn = params
        .get("turnId")
        .or_else(|| params.get("id"))
        .and_then(|v| v.as_str())
        .map(short_id)
        .unwrap_or_else(|| "-".to_string());
    format!("{method} (thread={thread}, turn={turn})")
}

fn first_text_from_content(item: &Value) -> Option<String> {
    item.get("content")
        .and_then(|v| v.as_array())
        .and_then(|parts| {
            parts.iter().find_map(|part| {
                part.get("text")
                    .and_then(|v| v.as_str())
                    .map(ToString::to_string)
            })
        })
}

fn clean_text(value: &str, max: usize) -> String {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_line(&normalized, max)
}

fn short_id(value: &str) -> String {
    if value.len() <= 12 {
        value.to_string()
    } else {
        format!("{}…", &value[..12])
    }
}

fn truncate_line(value: &str, max: usize) -> String {
    if value.len() <= max {
        return value.to_string();
    }
    format!("{}...", &value[..max])
}

async fn ensure_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed creating directory `{}`", parent.display()))?;
    }
    Ok(())
}

fn absolute_path(repo_root: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        repo_root.join(path)
    }
}

async fn tick_once(ticker: &mut Interval) {
    ticker.tick().await;
}

fn default_prompt_template() -> &'static str {
    "You are an autonomous coding agent working on this repository.\n\
     Follow the task metadata exactly and only implement the assigned task."
}

#[cfg(test)]
mod tests {
    use super::{format_notification, should_emit_notification_line, slugify};
    use crate::codex::protocol::ServerNotification;
    use serde_json::json;

    #[test]
    fn slugify_short_name() {
        assert_eq!(slugify("Add API + tests"), "add_api_tests");
        assert_eq!(slugify("  "), "task");
    }

    #[test]
    fn formats_turn_completed_human_readable() {
        let notification = ServerNotification {
            method: "turn/completed".to_string(),
            params: json!({
                "turn": {
                    "id": "turn_1234567890abcdef",
                    "status": "completed",
                }
            }),
        };
        assert_eq!(
            format_notification(&notification),
            "turn completed turn_1234567… status=completed"
        );
    }

    #[test]
    fn formats_legacy_agent_delta_human_readable() {
        let notification = ServerNotification {
            method: "codex/event/agent_message_delta".to_string(),
            params: json!({
                "msg": {
                    "type": "agent_message_delta",
                    "delta": "hello from model"
                }
            }),
        };
        assert_eq!(
            format_notification(&notification),
            "agent: hello from model"
        );
    }

    #[test]
    fn suppresses_delta_and_usage_lines_from_pane() {
        let delta = ServerNotification {
            method: "item/agentMessage/delta".to_string(),
            params: json!({ "delta": "partial" }),
        };
        let usage = ServerNotification {
            method: "thread/tokenUsage/updated".to_string(),
            params: json!({}),
        };
        let completed = ServerNotification {
            method: "turn/completed".to_string(),
            params: json!({
                "turn": { "id": "turn_1", "status": "completed" }
            }),
        };

        assert!(!should_emit_notification_line(&delta));
        assert!(!should_emit_notification_line(&usage));
        assert!(should_emit_notification_line(&completed));
    }
}
