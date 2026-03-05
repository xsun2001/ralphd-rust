use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use serde_json::Value;
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;
use tokio::time::{Interval, interval};

use crate::codex::client::{CodexAppServer, CodexSpawnOptions};
use crate::codex::protocol::{
    AccountRateLimitsReadResult, ClientInfo, InitializeCapabilities, InitializeParams,
    JsonRpcServerRequest, RateLimitWindow, ServerNotification, ThreadStartParams, TurnStartParams,
};
use crate::config::RalphdConfig;
use crate::dashboard::{
    Dashboard, DashboardEvent, TaskLineKind, TaskMetricsDelta, UsageWindowSnapshot,
};
use crate::git;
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
    let (orchestrator_log, orchestrator_log_path) =
        open_orchestrator_log(&options.repo_root).await?;
    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "orchestrator/start",
            "repo_root": options.repo_root.display().to_string(),
            "base_branch": base_branch.as_str(),
            "builder_model": config.codex.agent_model.as_str(),
            "merger_model": config.codex.merge_resolver_model.as_str(),
            "yolo": options.yolo,
        }),
    )
    .await?;

    let mut dashboard = Dashboard::new(options.tui)?;
    let (dash_tx, mut dash_rx) = unbounded_channel();
    let _ = dash_tx.send(DashboardEvent::GlobalLine {
        line: format!("ralphd log: {}", orchestrator_log_path.display()),
    });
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
        log_orchestrator_event(
            &orchestrator_log,
            serde_json::json!({
                "event": "iteration/start",
                "iteration": iteration,
                "milestone_idx": milestone_idx + 1,
                "milestone_description": milestone.description.as_str(),
            }),
        )
        .await?;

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
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/create_worktree/start",
                    "branch": plan.branch.as_str(),
                    "base_branch": base_branch.as_str(),
                    "worktree": plan.worktree.display().to_string(),
                }),
            )
            .await?;
            git::create_worktree(
                &options.repo_root,
                &base_branch,
                &plan.branch,
                &plan.worktree,
            )
            .await?;
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/create_worktree/completed",
                    "branch": plan.branch.as_str(),
                    "base_branch": base_branch.as_str(),
                    "worktree": plan.worktree.display().to_string(),
                }),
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
            orchestrator_log.clone(),
            options.yolo,
        )
        .await;

        match run_results {
            Ok(results) => {
                let _ = dash_tx.send(DashboardEvent::GlobalLine {
                    line: "All task threads completed; starting merges.".to_string(),
                });
                for task in &results {
                    let _ = dash_tx.send(DashboardEvent::TaskClosed {
                        task_key: task.task_key.clone(),
                    });
                }
                pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
                run_merger_phase(
                    &options.repo_root,
                    &results,
                    &base_branch,
                    milestone_idx,
                    iteration,
                    &config,
                    dash_tx.clone(),
                    &mut dashboard,
                    &mut dash_rx,
                    cancel_rx.clone(),
                    orchestrator_log.clone(),
                    options.yolo,
                )
                .await?;
                let _ = dash_tx.send(DashboardEvent::TaskClosed {
                    task_key: format!("merge-I{iteration}"),
                });
                pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
                mark_milestone_finished(
                    &options.repo_root,
                    &options.prd_path,
                    milestone_idx,
                    dash_tx.clone(),
                )
                .await?;

                cleanup_worktrees_and_branches(
                    &options.repo_root,
                    &results,
                    dash_tx.clone(),
                    orchestrator_log.clone(),
                )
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
                    log_orchestrator_event(
                        &orchestrator_log,
                        serde_json::json!({
                            "event": "orchestrator/halt_on_usage",
                            "summary": usage.summary_line,
                        }),
                    )
                    .await?;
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
                log_orchestrator_event(
                    &orchestrator_log,
                    serde_json::json!({
                        "event": "orchestrator/error",
                        "error": format!("{error:#}"),
                    }),
                )
                .await?;
                return Err(error);
            }
        }

        pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
    }

    pump_dashboard_until_idle(&mut dashboard, &mut dash_rx).await?;
    dashboard.finish()?;
    signal_task.abort();
    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "orchestrator/stop",
            "iteration_count": iteration,
        }),
    )
    .await?;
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
    task_key: String,
    display_title: String,
    branch: String,
    worktree: PathBuf,
}

type OrchestratorLog = Arc<Mutex<tokio::fs::File>>;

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
    orchestrator_log: OrchestratorLog,
    yolo: bool,
) -> Result<Vec<TaskRunResult>> {
    let mut join_set = JoinSet::new();
    for plan in plans {
        let config = config.clone();
        let dash_tx = dash_tx.clone();
        let cancel_rx = cancel_rx.clone();
        let orchestrator_log = orchestrator_log.clone();
        join_set.spawn(async move {
            run_single_task(plan, config, dash_tx, cancel_rx, orchestrator_log, yolo).await
        });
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
    orchestrator_log: OrchestratorLog,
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
            kind: TaskLineKind::System,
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
            orchestrator_log.clone(),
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
                    task_key: plan.task_key.clone(),
                    display_title: plan.display_title.clone(),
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
                    kind: TaskLineKind::System,
                });
            }
            Err(error) => {
                let _ = dash_tx.send(DashboardEvent::TaskLine {
                    task_key: plan.task_key.clone(),
                    line: format!("Attempt {attempt} failed: {error:#}"),
                    kind: TaskLineKind::System,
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
    orchestrator_log: OrchestratorLog,
    yolo: bool,
) -> Result<String> {
    if is_cancelled(&cancel_rx) {
        return Ok("interrupted".to_string());
    }

    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "agent/spawn",
            "task_key": task_key,
            "agent_role": task_role(task_key),
            "model": model,
            "cwd": cwd.display().to_string(),
        }),
    )
    .await?;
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
            kind: TaskLineKind::System,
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
        kind: TaskLineKind::System,
    });
    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "agent/session_started",
            "task_key": task_key,
            "agent_role": task_role(task_key),
            "model": model,
            "session_id": thread.thread.id,
            "turn_id": turn.turn.id,
            "cwd": cwd.display().to_string(),
        }),
    )
    .await?;

    log_json_line(
        log_file,
        serde_json::json!({
            "ts": Utc::now().to_rfc3339(),
            "event": "turn/start",
            "threadId": thread.thread.id,
            "turnId": turn.turn.id,
            "model": model,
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

                if let Some(monitored_line) = format_monitored_notification(&notification) {
                    let _ = dash_tx.send(DashboardEvent::TaskLine {
                        task_key: task_key.to_string(),
                        line: monitored_line.text,
                        kind: monitored_line.kind,
                    });
                }
                maybe_log_git_command_from_notification(&orchestrator_log, task_key, &notification)
                    .await?;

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
                        kind: TaskLineKind::System,
                    });
                    break "interrupted".to_string();
                }
            }
            _ = tick_once(&mut ticker) => {
                if last_activity.elapsed() >= Duration::from_secs(idle_timeout_secs) {
                    let _ = dash_tx.send(DashboardEvent::TaskLine {
                        task_key: task_key.to_string(),
                        line: format!("No events for {}s; restarting attempt", idle_timeout_secs),
                        kind: TaskLineKind::System,
                    });
                    break "idle_timeout".to_string();
                }
            }
        }
    };

    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "agent/turn_completed",
            "task_key": task_key,
            "agent_role": task_role(task_key),
            "model": model,
            "status": outcome,
        }),
    )
    .await?;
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
        kind: TaskLineKind::System,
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

#[allow(clippy::too_many_arguments)]
async fn run_merger_agent_until_all_merged(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    base_branch: &str,
    milestone_idx: usize,
    iteration: usize,
    config: &RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    cancel_rx: watch::Receiver<bool>,
    orchestrator_log: OrchestratorLog,
    yolo: bool,
) -> Result<()> {
    let merge_task_key = format!("merge-I{iteration}");
    let _ = dash_tx.send(DashboardEvent::TaskRegistered {
        task_key: merge_task_key.clone(),
        title: format!("Merger iteration {iteration}"),
    });
    let _ = dash_tx.send(DashboardEvent::TaskLine {
        task_key: merge_task_key.clone(),
        line: format!(
            "Configured merge model: {}",
            config.codex.merge_resolver_model
        ),
        kind: TaskLineKind::System,
    });
    log_orchestrator_event(
        &orchestrator_log,
        serde_json::json!({
            "event": "merger/config",
            "iteration": iteration,
            "task_key": merge_task_key.as_str(),
            "model": config.codex.merge_resolver_model.as_str(),
            "base_branch": base_branch,
        }),
    )
    .await?;

    let max_attempts = config.codex.retry_limit + 1;
    for attempt in 1..=max_attempts {
        if is_cancelled(&cancel_rx) {
            bail!("interrupted by Ctrl-C");
        }

        let pending_branches =
            collect_unmerged_task_branches(repo_root, task_results, base_branch).await?;
        let merge_in_progress = git::merge_in_progress(repo_root).await?;
        if pending_branches.is_empty() && !merge_in_progress {
            let _ = dash_tx.send(DashboardEvent::TaskLine {
                task_key: merge_task_key.clone(),
                line: "All task branches are merged.".to_string(),
                kind: TaskLineKind::System,
            });
            let _ = dash_tx.send(DashboardEvent::TaskStatus {
                task_key: merge_task_key.clone(),
                status: "completed".to_string(),
            });
            return Ok(());
        }

        let _ = dash_tx.send(DashboardEvent::TaskStatus {
            task_key: merge_task_key.clone(),
            status: if attempt == 1 {
                "running".to_string()
            } else {
                "retrying".to_string()
            },
        });
        let _ = dash_tx.send(DashboardEvent::TaskLine {
            task_key: merge_task_key.clone(),
            line: format!("Attempt {attempt}/{max_attempts}"),
            kind: TaskLineKind::System,
        });

        let pending_text = if pending_branches.is_empty() {
            "(none)".to_string()
        } else {
            pending_branches.join(", ")
        };
        let _ = dash_tx.send(DashboardEvent::TaskLine {
            task_key: merge_task_key.clone(),
            line: format!("Pending merges: {pending_text}"),
            kind: TaskLineKind::System,
        });

        let log_name = format!(
            "merge_iteration_{}_attempt_{}_{}.jsonl",
            iteration,
            attempt,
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

        let prompt = compose_merger_prompt(
            repo_root,
            base_branch,
            milestone_idx,
            &pending_branches,
            merge_in_progress,
        );
        let status = run_codex_turn(
            &merge_task_key,
            &prompt,
            repo_root,
            &config.codex.merge_resolver_model,
            config.codex.idle_timeout_secs,
            &mut log_file,
            dash_tx.clone(),
            cancel_rx.clone(),
            orchestrator_log.clone(),
            yolo,
        )
        .await?;

        if status == "interrupted" {
            bail!("interrupted by Ctrl-C");
        }
        if status != "completed" {
            let _ = dash_tx.send(DashboardEvent::TaskLine {
                task_key: merge_task_key.clone(),
                line: format!("Merger turn ended with status `{status}`"),
                kind: TaskLineKind::System,
            });
        }
    }

    let remaining = collect_unmerged_task_branches(repo_root, task_results, base_branch).await?;
    let merge_in_progress = git::merge_in_progress(repo_root).await?;
    let mut details = Vec::new();
    if !remaining.is_empty() {
        details.push(format!("unmerged branches: {}", remaining.join(", ")));
    }
    if merge_in_progress {
        let unresolved = git::unresolved_conflicts(repo_root).await?;
        if unresolved.is_empty() {
            details.push("merge still in progress".to_string());
        } else {
            details.push(format!("conflicts: {}", unresolved.join(", ")));
        }
    }
    let detail = if details.is_empty() {
        "merge verification failed".to_string()
    } else {
        details.join(" | ")
    };
    let _ = dash_tx.send(DashboardEvent::TaskStatus {
        task_key: merge_task_key.clone(),
        status: "failed".to_string(),
    });
    bail!(
        "merger agent did not finish after {} attempts: {}",
        max_attempts,
        detail
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_merger_phase(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    base_branch: &str,
    milestone_idx: usize,
    iteration: usize,
    config: &RalphdConfig,
    dash_tx: UnboundedSender<DashboardEvent>,
    dashboard: &mut Dashboard,
    dash_rx: &mut UnboundedReceiver<DashboardEvent>,
    mut cancel_rx: watch::Receiver<bool>,
    orchestrator_log: OrchestratorLog,
    yolo: bool,
) -> Result<()> {
    let merger = run_merger_agent_until_all_merged(
        repo_root,
        task_results,
        base_branch,
        milestone_idx,
        iteration,
        config,
        dash_tx,
        cancel_rx.clone(),
        orchestrator_log,
        yolo,
    );
    tokio::pin!(merger);

    let mut tick = interval(Duration::from_millis(200));
    loop {
        tokio::select! {
            maybe_event = dash_rx.recv() => {
                if let Some(event) = maybe_event {
                    dashboard.apply(event);
                    dashboard.render()?;
                }
            }
            result = &mut merger => {
                result?;
                break;
            }
            changed = cancel_rx.changed() => {
                if changed.is_ok() && is_cancelled(&cancel_rx) {
                    // Let merger routine observe cancellation and return.
                    continue;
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
    Ok(())
}

async fn collect_unmerged_task_branches(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    base_branch: &str,
) -> Result<Vec<String>> {
    let mut pending = Vec::new();
    for task in task_results {
        if !git::branch_merged_into_branch(repo_root, &task.branch, base_branch).await? {
            pending.push(task.branch.clone());
        }
    }
    Ok(pending)
}

fn compose_merger_prompt(
    repo_root: &Path,
    base_branch: &str,
    milestone_idx: usize,
    pending_branches: &[String],
    merge_in_progress: bool,
) -> String {
    let branches_text = if pending_branches.is_empty() {
        "(none; finalize any in-progress merge)".to_string()
    } else {
        pending_branches.join(", ")
    };
    format!(
        r#"# Merge Agent Instructions

         You are "Linus Torvalds" for this repository.
         You are going to make this project move to next milestone by integrating all task branches of current milestone.
         
         ## Procedure

         - Read possible `AGENTS.md` to understand the codebase and remember the guidelines & patterns.
         - Read the PRD at `prd.json` to understand the goals of current assigned milestone and tasks to be merged.
         - Merge each branch `task/<name>` one by one from its worktree at `worktree/<name>`.
         - After all branches are merged, run required lints, checks, tests to ensure the success criteria of current milestone.
         - Append your progress to `progress.md`. Update the PRD to set `finished: true` for the completed milestone.
         - Make sure all branches merged, all tests passed and git status is clean before stopping.
         
         ## Requirements:
         1) Merge each listed branch into the current branch one by one.
         2) If conflicts happen, resolve them and complete the merge commit.
         3) Repeat until every listed branch is fully merged.
         4) Leave the repository with no active merge in progress.
         5) Do not delete any branches or worktrees.
         6) Do not run `git merge --abort`.
         7) Run relevant checks when needed after conflict resolution.
         8) Stop only when all merges are complete and clean.
         
         ## Context (IMPORTANT)
         - Repo root: {}
         - Base branch to merge into: {}
         - Milestone Index: {}
         - Merge in progress: {}
         - Pending branches: {}
         "#,
        repo_root.display(),
        base_branch,
        milestone_idx,
        merge_in_progress,
        branches_text
    )
}

async fn mark_milestone_finished(
    repo_root: &Path,
    prd_path: &Path,
    milestone_idx: usize,
    dash_tx: UnboundedSender<DashboardEvent>,
) -> Result<()> {
    let prd_path = absolute_path(repo_root, prd_path);
    let mut prd = PrdDocument::load(&prd_path)?;
    let milestone = prd
        .milestones
        .get_mut(milestone_idx)
        .ok_or_else(|| anyhow!("invalid milestone index {milestone_idx}"))?;
    if !milestone.finished {
        milestone.finished = true;
        prd.write_pretty(&prd_path)?;
    }
    let _ = dash_tx.send(DashboardEvent::GlobalLine {
        line: format!("Marked milestone {} as finished.", milestone_idx + 1),
    });
    Ok(())
}

async fn cleanup_worktrees_and_branches(
    repo_root: &Path,
    task_results: &[TaskRunResult],
    dash_tx: UnboundedSender<DashboardEvent>,
    orchestrator_log: OrchestratorLog,
) -> Result<()> {
    for task in task_results {
        if task.worktree.exists() {
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/remove_worktree/start",
                    "task_key": task.task_key.as_str(),
                    "branch": task.branch.as_str(),
                    "worktree": task.worktree.display().to_string(),
                }),
            )
            .await?;
            git::remove_worktree(repo_root, &task.worktree).await?;
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/remove_worktree/completed",
                    "task_key": task.task_key.as_str(),
                    "branch": task.branch.as_str(),
                    "worktree": task.worktree.display().to_string(),
                }),
            )
            .await?;
        }
        if git::branch_exists(repo_root, &task.branch).await? {
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/delete_branch/start",
                    "task_key": task.task_key.as_str(),
                    "branch": task.branch.as_str(),
                }),
            )
            .await?;
            git::delete_branch(repo_root, &task.branch).await?;
            log_orchestrator_event(
                &orchestrator_log,
                serde_json::json!({
                    "event": "git/delete_branch/completed",
                    "task_key": task.task_key.as_str(),
                    "branch": task.branch.as_str(),
                }),
            )
            .await?;
        }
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

async fn open_orchestrator_log(repo_root: &Path) -> Result<(OrchestratorLog, PathBuf)> {
    let file_name = format!("ralphd_{}.jsonl", Utc::now().format("%Y%m%dT%H%M%S"));
    let path = repo_root.join("logs").join(file_name);
    ensure_parent_dir(&path).await?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .with_context(|| format!("failed opening orchestrator log `{}`", path.display()))?;
    Ok((Arc::new(Mutex::new(file)), path))
}

async fn log_orchestrator_event(log: &OrchestratorLog, value: Value) -> Result<()> {
    let mut event = serde_json::Map::new();
    event.insert("ts".to_string(), Value::String(Utc::now().to_rfc3339()));
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                event.insert(k, v);
            }
        }
        other => {
            event.insert(
                "event".to_string(),
                Value::String("orchestrator/raw".to_string()),
            );
            event.insert("value".to_string(), other);
        }
    }
    let mut file = log.lock().await;
    log_json_line(&mut file, Value::Object(event)).await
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

#[derive(Debug, Clone)]
struct MonitoredTaskLine {
    text: String,
    kind: TaskLineKind,
}

fn format_monitored_notification(notification: &ServerNotification) -> Option<MonitoredTaskLine> {
    match notification.method.as_str() {
        "item/started" | "item/completed" => {
            format_monitored_item_line(&notification.method, &notification.params)
        }
        _ => None,
    }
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
    if notification.method != "codex/event/token_count" {
        return TaskMetricsDelta::default();
    }
    let msg = notification
        .params
        .get("msg")
        .unwrap_or(&notification.params);

    let cached = value_at_f64(
        msg,
        &[
            "/last_token_usage/cached_input_tokens",
            "/lastTokenUsage/cachedInputTokens",
            "/info/last_token_usage/cached_input_tokens",
            "/info/lastTokenUsage/cachedInputTokens",
        ],
    );
    let input = value_at_f64(
        msg,
        &[
            "/last_token_usage/input_tokens",
            "/lastTokenUsage/inputTokens",
            "/info/last_token_usage/input_tokens",
            "/info/lastTokenUsage/inputTokens",
        ],
    );
    let model_context_window = value_at_f64(
        msg,
        &[
            "/model_context_window",
            "/modelContextWindow",
            "/info/model_context_window",
            "/info/modelContextWindow",
        ],
    );

    let context_ratio = match (cached, input, model_context_window) {
        (Some(cached_input_tokens), Some(input_tokens), Some(model_context_window))
            if model_context_window > 0.0 =>
        {
            Some((cached_input_tokens + input_tokens) / model_context_window)
        }
        _ => None,
    };

    let primary_ratio = value_at_f64(
        msg,
        &[
            "/rate_limits/primary/used_precent",
            "/rate_limits/primary/used_percent",
            "/rate_limits/primary/usedPercent",
            "/rateLimits/primary/used_precent",
            "/rateLimits/primary/used_percent",
            "/rateLimits/primary/usedPercent",
        ],
    );
    let secondary_ratio = value_at_f64(
        msg,
        &[
            "/rate_limits/secondary/used_precent",
            "/rate_limits/secondary/used_percent",
            "/rate_limits/secondary/usedPercent",
            "/rateLimits/secondary/used_precent",
            "/rateLimits/secondary/used_percent",
            "/rateLimits/secondary/usedPercent",
        ],
    );

    TaskMetricsDelta {
        context_ratio,
        primary_ratio,
        secondary_ratio,
    }
}

fn format_monitored_item_line(method: &str, params: &Value) -> Option<MonitoredTaskLine> {
    let item = params.get("item").unwrap_or(&Value::Null);
    let item_type_key = item
        .get("type")
        .and_then(|v: &Value| v.as_str())
        .map(normalize_item_type)
        .unwrap_or_else(|| "unknown".to_string());

    let line_and_kind = match (method, item_type_key.as_str()) {
        ("item/completed", "usermessage") => {
            let message = extract_message_text(item).unwrap_or_else(|| "<message>".to_string());
            (
                format!("[user]: {}", clean_text(&message, 220)),
                TaskLineKind::User,
            )
        }
        ("item/completed", "reasoning") => {
            let summary = extract_reasoning_summary(item)?;
            (clean_text(&summary, 220), TaskLineKind::Reasoning)
        }
        ("item/completed", "agentmessage") => {
            let message = extract_message_text(item).unwrap_or_else(|| "<message>".to_string());
            (
                format!("[agent]: {}", clean_text(&message, 220)),
                TaskLineKind::Agent,
            )
        }
        ("item/started", "commandexecution") => {
            let command = extract_command_text(item).unwrap_or_else(|| "<command>".to_string());
            (
                format!("[command] [executing]: {}", clean_text(&command, 220)),
                TaskLineKind::Command,
            )
        }
        ("item/completed", "commandexecution") => {
            let command = extract_command_text(item).unwrap_or_else(|| "<command>".to_string());
            (
                format!("[command] [completed]: {}", clean_text(&command, 220)),
                TaskLineKind::Command,
            )
        }
        ("item/completed", "filechanges") | ("item/completed", "filechange") => {
            let paths = extract_changed_paths(item).unwrap_or_else(|| "<none>".to_string());
            (
                format!("[file-changes]: {}", clean_text(&paths, 220)),
                TaskLineKind::FileChanges,
            )
        }
        _ => return None,
    };

    Some(MonitoredTaskLine {
        text: with_datetime_prefix(&line_and_kind.0),
        kind: line_and_kind.1,
    })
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

fn extract_message_text(item: &Value) -> Option<String> {
    item.get("message")
        .and_then(|v| v.as_str())
        .map(ToString::to_string)
        .or_else(|| {
            item.get("text")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
        })
        .or_else(|| first_text_from_content(item))
}

fn extract_reasoning_summary(item: &Value) -> Option<String> {
    item.get("summary")
        .and_then(summary_value_to_text)
        .or_else(|| {
            item.get("text")
                .and_then(|v| v.as_str())
                .map(ToString::to_string)
        })
        .or_else(|| first_text_from_content(item))
}

fn summary_value_to_text(value: &Value) -> Option<String> {
    if let Some(text) = value.as_str() {
        let trimmed = text.trim();
        return (!trimmed.is_empty()).then_some(trimmed.to_string());
    }
    let parts = value
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    entry
                        .as_str()
                        .or_else(|| entry.get("text").and_then(|v| v.as_str()))
                        .map(str::trim)
                        .filter(|text| !text.is_empty())
                        .map(ToString::to_string)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" "))
    }
}

fn extract_command_text(item: &Value) -> Option<String> {
    let action_commands = item
        .get("commandActions")
        .and_then(|v| v.as_array())
        .map(|actions| {
            actions
                .iter()
                .filter_map(|action| action.get("command"))
                .filter_map(command_value_to_text)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    if !action_commands.is_empty() {
        return Some(action_commands.join(" | "));
    }

    item.get("command").and_then(command_value_to_text)
}

fn command_value_to_text(command: &Value) -> Option<String> {
    if let Some(text) = command.as_str() {
        return Some(text.to_string());
    }
    command.as_array().map(|parts| {
        parts
            .iter()
            .filter_map(|part| part.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    })
}

fn extract_changed_paths(item: &Value) -> Option<String> {
    let paths = item
        .get("changes")
        .and_then(|v| v.as_array())
        .map(|changes| {
            changes
                .iter()
                .filter_map(|change| change.get("path").and_then(|v| v.as_str()))
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if paths.is_empty() {
        None
    } else {
        Some(paths.join(", "))
    }
}

fn value_at_f64(value: &Value, pointers: &[&str]) -> Option<f64> {
    pointers
        .iter()
        .find_map(|pointer| value.pointer(pointer).and_then(as_f64))
}

fn as_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_u64().map(|v| v as f64))
        .or_else(|| value.as_i64().map(|v| v as f64))
}

fn normalize_item_type(item_type: &str) -> String {
    item_type
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn with_datetime_prefix(line: &str) -> String {
    format!("[{}] {}", Utc::now().format("%Y-%m-%d %H:%M:%S"), line)
}

fn clean_text(value: &str, max: usize) -> String {
    let normalized = value.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_line(&normalized, max)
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

fn task_role(task_key: &str) -> &'static str {
    if task_key.starts_with("merge-") {
        "merge"
    } else {
        "builder"
    }
}

async fn maybe_log_git_command_from_notification(
    orchestrator_log: &OrchestratorLog,
    task_key: &str,
    notification: &ServerNotification,
) -> Result<()> {
    if notification.method != "item/started" && notification.method != "item/completed" {
        return Ok(());
    }
    let item = notification.params.get("item").unwrap_or(&Value::Null);
    let item_type_key = item
        .get("type")
        .and_then(Value::as_str)
        .map(normalize_item_type)
        .unwrap_or_default();
    if item_type_key != "commandexecution" {
        return Ok(());
    }
    let Some(command) = extract_command_text(item) else {
        return Ok(());
    };
    if !command.contains("git ") {
        return Ok(());
    }

    let normalized = command.replace('"', "");
    let action = if normalized.contains("git merge") {
        "merge"
    } else if normalized.contains("git worktree add") {
        "worktree_create"
    } else if normalized.contains("git worktree remove") {
        "worktree_delete"
    } else if normalized.contains("git branch -D") || normalized.contains("git branch -d") {
        "branch_delete"
    } else {
        "command"
    };

    log_orchestrator_event(
        orchestrator_log,
        serde_json::json!({
            "event": "git/command_observed",
            "task_key": task_key,
            "agent_role": task_role(task_key),
            "phase": if notification.method == "item/started" { "started" } else { "completed" },
            "action": action,
            "command": command,
        }),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{extract_task_metrics_delta, format_monitored_notification, slugify};
    use crate::codex::protocol::ServerNotification;
    use crate::dashboard::TaskLineKind;
    use serde_json::json;

    #[test]
    fn slugify_short_name() {
        assert_eq!(slugify("Add API + tests"), "add_api_tests");
        assert_eq!(slugify("  "), "task");
    }

    #[test]
    fn formats_monitored_user_message_line() {
        let notification = ServerNotification {
            method: "item/completed".to_string(),
            params: json!({
                "item": {
                    "type": "userMessage",
                    "text": "hello from user"
                }
            }),
        };
        let formatted = format_monitored_notification(&notification).expect("line expected");
        assert_eq!(formatted.kind, TaskLineKind::User);
        assert!(formatted.text.contains("[user]: hello from user"));
    }

    #[test]
    fn ignores_unlisted_methods() {
        let notification = ServerNotification {
            method: "turn/completed".to_string(),
            params: json!({
                "turn": { "status": "completed" }
            }),
        };
        assert!(format_monitored_notification(&notification).is_none());
    }

    #[test]
    fn extracts_token_count_metrics() {
        let notification = ServerNotification {
            method: "codex/event/token_count".to_string(),
            params: json!({
                "msg": {
                    "last_token_usage": {
                        "cached_input_tokens": 40,
                        "input_tokens": 10
                    },
                    "model_context_window": 200,
                    "rate_limits": {
                        "primary": { "used_precent": 61.5 },
                        "secondary": { "used_precent": 23.0 }
                    }
                }
            }),
        };
        let delta = extract_task_metrics_delta(&notification);
        assert_eq!(delta.context_ratio, Some(0.25));
        assert_eq!(delta.primary_ratio, Some(61.5));
        assert_eq!(delta.secondary_ratio, Some(23.0));
    }

    #[test]
    fn formats_reasoning_completed_from_summary_array_without_status_tags() {
        let notification = ServerNotification {
            method: "item/completed".to_string(),
            params: json!({
                "item": {
                    "type": "reasoning",
                    "summary": ["**Checking dependency presence**"]
                }
            }),
        };
        let formatted = format_monitored_notification(&notification).expect("line expected");
        assert_eq!(formatted.kind, TaskLineKind::Reasoning);
        assert!(formatted.text.contains("Checking dependency presence"));
        assert!(!formatted.text.contains("[in_progress]"));
        assert!(!formatted.text.contains("[completed]"));
    }

    #[test]
    fn skips_reasoning_started_line() {
        let notification = ServerNotification {
            method: "item/started".to_string(),
            params: json!({
                "item": {
                    "type": "reasoning"
                }
            }),
        };
        assert!(format_monitored_notification(&notification).is_none());
    }
}
