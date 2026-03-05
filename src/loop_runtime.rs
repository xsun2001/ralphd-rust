use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use csv::{ReaderBuilder, StringRecord};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::codex::client::{CodexAppServer, CodexSpawnOptions};
use crate::codex::protocol::{
    ClientInfo, InitializeCapabilities, InitializeParams, ServerNotification, ThreadStartParams,
    TurnStartParams,
};
use crate::command_runner::{CommandRunRequest, CommandRunResult, run_command};
use crate::config::RalphdConfig;
use crate::loop_config::{
    CommandInvocation, CsvSourceConfig, LoopConfig, LoopDefinition, LoopStep, PromptSource,
    StepKind,
};
use crate::prompt::{PromptContext, SubAgentContext, render_template_strict};
use crate::state::{
    FrozenManifest, FrozenSubAgent, RunStatus, RunSummary, StateStore, StoredEvent,
    open_state_store,
};

#[derive(Debug, Clone)]
pub struct RuntimeOptions {
    pub repo_root: PathBuf,
    pub loop_config: LoopConfig,
    pub system_config: RalphdConfig,
    pub yolo: bool,
    pub live_event_tx: Option<tokio::sync::mpsc::UnboundedSender<StoredEvent>>,
}

#[derive(Debug, Clone)]
pub struct RuntimeRunResult {
    pub run_id: String,
    pub run_status: RunStatus,
}

#[derive(Clone)]
struct RunRecorder {
    run_id: String,
    store: Arc<dyn StateStore>,
    seq: Arc<AtomicU64>,
    live_event_tx: Option<tokio::sync::mpsc::UnboundedSender<StoredEvent>>,
}

impl RunRecorder {
    fn emit(&self, kind: &str, data: Value) -> Result<()> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let event = StoredEvent {
            run_id: self.run_id.clone(),
            seq,
            ts: Utc::now().to_rfc3339(),
            kind: kind.to_string(),
            data,
        };
        self.store.append_event(&event)?;
        if let Some(tx) = &self.live_event_tx {
            let _ = tx.send(event);
        }
        Ok(())
    }
}

#[derive(Clone)]
struct RuntimeContext {
    options: RuntimeOptions,
    recorder: RunRecorder,
    store: Arc<dyn StateStore>,
    cancel_rx: watch::Receiver<bool>,
}

pub async fn run_runtime(options: RuntimeOptions) -> Result<RuntimeRunResult> {
    let store = open_state_store(&options.loop_config.state, &options.repo_root)?;

    let run_id = generate_run_id();
    let started_at = Utc::now().to_rfc3339();
    let run_summary = RunSummary {
        run_id: run_id.clone(),
        name: options.loop_config.name.clone(),
        status: RunStatus::Running,
        started_at,
        ended_at: None,
    };
    store.create_run(&run_summary)?;

    let recorder = RunRecorder {
        run_id: run_id.clone(),
        store: store.clone(),
        seq: Arc::new(AtomicU64::new(0)),
        live_event_tx: options.live_event_tx.clone(),
    };

    recorder.emit(
        "run_started",
        json!({
            "run_id": run_id,
            "name": options.loop_config.name,
            "entry_loop": options.loop_config.entry_loop,
            "state_backend": store.backend_name(),
        }),
    )?;

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = cancel_tx.send(true);
        }
    });

    let mut context = RuntimeContext {
        options: options.clone(),
        recorder: recorder.clone(),
        store,
        cancel_rx,
    };

    let entry_loop_name = context.options.loop_config.entry_loop.clone();
    let entry_cwd = context.options.repo_root.clone();
    let result = execute_loop(&mut context, &entry_loop_name, entry_cwd, true).await;

    signal_task.abort();

    match result {
        Ok(()) => {
            let ended_at = Utc::now().to_rfc3339();
            context.store.finalize_run(
                &context.recorder.run_id,
                RunStatus::Completed,
                &ended_at,
            )?;
            context.recorder.emit(
                "run_completed",
                json!({
                    "run_id": context.recorder.run_id,
                    "ended_at": ended_at,
                }),
            )?;
            Ok(RuntimeRunResult {
                run_id: context.recorder.run_id,
                run_status: RunStatus::Completed,
            })
        }
        Err(error) => {
            let ended_at = Utc::now().to_rfc3339();
            context
                .store
                .finalize_run(&context.recorder.run_id, RunStatus::Failed, &ended_at)?;
            let _ = context.recorder.emit(
                "run_failed",
                json!({
                    "run_id": context.recorder.run_id,
                    "ended_at": ended_at,
                    "error": format!("{error:#}"),
                }),
            );
            Err(error)
        }
    }
}

#[async_recursion::async_recursion]
async fn execute_loop(
    context: &mut RuntimeContext,
    loop_name: &str,
    loop_cwd: PathBuf,
    is_entry: bool,
) -> Result<()> {
    let loop_def = context
        .options
        .loop_config
        .loop_by_name(loop_name)
        .with_context(|| format!("unknown loop `{}`", loop_name))?
        .clone();

    let mut iteration = 0u64;
    loop {
        if is_cancelled(&context.cancel_rx) {
            bail!("interrupted by Ctrl-C");
        }
        if is_entry && context.options.loop_config.max_iterations > 0 {
            if iteration >= context.options.loop_config.max_iterations {
                context.recorder.emit(
                    "loop_max_iterations_reached",
                    json!({
                        "loop": loop_name,
                        "max_iterations": context.options.loop_config.max_iterations,
                    }),
                )?;
                break;
            }
        }

        iteration += 1;
        context.recorder.emit(
            "loop_iteration_started",
            json!({
                "loop": loop_name,
                "iteration": iteration,
            }),
        )?;

        let while_id = format!("while:{loop_name}:i{iteration}");
        let while_result = run_command_with_events(
            context,
            &while_id,
            "while",
            &loop_def.while_clause,
            &loop_cwd,
            None,
            Some(loop_name),
            Some(iteration),
            None,
        )
        .await?;

        context.recorder.emit(
            "loop_while_checked",
            json!({
                "loop": loop_name,
                "iteration": iteration,
                "exit_code": while_result.exit_code,
                "continue": while_result.success,
            }),
        )?;

        if !while_result.success {
            context.recorder.emit(
                "loop_iteration_stopped",
                json!({
                    "loop": loop_name,
                    "iteration": iteration,
                    "reason": "while_non_zero",
                }),
            )?;
            break;
        }

        for step in &loop_def.steps {
            execute_step(context, &loop_def, step, iteration, &loop_cwd).await?;
        }

        context.recorder.emit(
            "loop_iteration_completed",
            json!({
                "loop": loop_name,
                "iteration": iteration,
            }),
        )?;
    }

    Ok(())
}

async fn execute_step(
    context: &mut RuntimeContext,
    loop_def: &LoopDefinition,
    step: &LoopStep,
    iteration: u64,
    loop_cwd: &Path,
) -> Result<()> {
    let step_cwd = resolve_step_cwd(&context.options.repo_root, loop_cwd, step.cwd.as_deref());
    context.recorder.emit(
        "step_started",
        json!({
            "loop": loop_def.name,
            "iteration": iteration,
            "step_id": step.id,
            "kind": format!("{:?}", step.kind).to_lowercase(),
            "cwd": step_cwd.display().to_string(),
        }),
    )?;

    let result = match step.kind {
        StepKind::Command => {
            let command = step
                .run
                .clone()
                .ok_or_else(|| anyhow::anyhow!("step `{}` missing run", step.id))?;
            let invocation = CommandInvocation {
                command,
                shell: step.shell.clone(),
                timeout_secs: step.timeout_secs,
            };
            let cmd_id = format!("command:{}:i{}:{}", loop_def.name, iteration, step.id);
            let output = run_command_with_events(
                context,
                &cmd_id,
                "command_step",
                &invocation,
                &step_cwd,
                None,
                Some(loop_def.name.as_str()),
                Some(iteration),
                Some(step.id.as_str()),
            )
            .await?;
            if !output.success {
                bail!(
                    "command step `{}` failed with exit code {:?}",
                    step.id,
                    output.exit_code
                );
            }
            Ok(())
        }
        StepKind::Agent => {
            run_single_agent_step(context, loop_def, step, iteration, &step_cwd, None, None).await
        }
        StepKind::Loop => {
            let nested_name = step
                .loop_ref
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("loop step `{}` missing `loop` field", step.id))?;
            execute_loop(context, nested_name, step_cwd, false).await
        }
        StepKind::ParallelAgents => {
            run_parallel_agents_step(context, loop_def, step, iteration, &step_cwd).await
        }
    };

    match result {
        Ok(()) => {
            context.recorder.emit(
                "step_completed",
                json!({
                    "loop": loop_def.name,
                    "iteration": iteration,
                    "step_id": step.id,
                }),
            )?;
            Ok(())
        }
        Err(error) => {
            context.recorder.emit(
                "step_failed",
                json!({
                    "loop": loop_def.name,
                    "iteration": iteration,
                    "step_id": step.id,
                    "error": format!("{error:#}"),
                }),
            )?;
            Err(error)
        }
    }
}

async fn run_single_agent_step(
    context: &mut RuntimeContext,
    loop_def: &LoopDefinition,
    step: &LoopStep,
    iteration: u64,
    step_cwd: &Path,
    frozen_sub_agent: Option<FrozenSubAgent>,
    sub_agent_count: Option<usize>,
) -> Result<()> {
    let prompt_source = step
        .prompt
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("agent step `{}` missing prompt", step.id))?;

    let model = step
        .model
        .clone()
        .unwrap_or_else(|| context.options.system_config.codex.default_model.clone());
    let effort = step
        .think_level
        .as_ref()
        .map(|level| level.as_effort().to_string())
        .unwrap_or_else(|| {
            context
                .options
                .system_config
                .codex
                .normalized_effort()
                .to_string()
        });

    let retry_limit = context.options.system_config.codex.retry_limit;
    let max_attempts = retry_limit + 1;

    for attempt in 1..=max_attempts {
        let prompt = render_prompt_for_step(
            prompt_source,
            &context.options.repo_root,
            PromptContext {
                run_id: context.recorder.run_id.clone(),
                iteration,
                step_id: step.id.clone(),
                sub_agent: frozen_sub_agent.as_ref().map(|sub| SubAgentContext {
                    count: sub_agent_count.unwrap_or(0),
                    index0: sub.index0,
                    index1: sub.index1,
                    id: sub.id.clone(),
                }),
                args: frozen_sub_agent
                    .as_ref()
                    .map(|sub| sub.args.clone())
                    .unwrap_or_default(),
            },
            frozen_sub_agent.as_ref().map(|sub| sub.id.as_str()),
            frozen_sub_agent
                .as_ref()
                .map(|sub| sub.args.clone())
                .unwrap_or_default(),
        )?;

        let agent_scope = frozen_sub_agent
            .as_ref()
            .map(|sub| format!("sub_agent:{}", sub.id))
            .unwrap_or_else(|| "agent_step".to_string());

        context.recorder.emit(
            "agent_started",
            json!({
                "loop": loop_def.name,
                "iteration": iteration,
                "step_id": step.id,
                "attempt": attempt,
                "model": model,
                "effort": effort,
                "cwd": step_cwd.display().to_string(),
                "scope": agent_scope,
                "sub_agent_id": frozen_sub_agent.as_ref().map(|sub| sub.id.as_str()),
            }),
        )?;

        let status = run_codex_turn(
            &context.recorder,
            &context.cancel_rx,
            &model,
            &effort,
            step_cwd,
            &prompt,
            context.options.system_config.codex.idle_timeout_secs,
            context.options.yolo,
            loop_def.name.as_str(),
            iteration,
            step.id.as_str(),
            frozen_sub_agent.as_ref(),
        )
        .await?;

        if status == "completed" {
            context.recorder.emit(
                "agent_completed",
                json!({
                    "loop": loop_def.name,
                    "iteration": iteration,
                    "step_id": step.id,
                    "attempt": attempt,
                    "status": status,
                    "sub_agent_id": frozen_sub_agent.as_ref().map(|sub| sub.id.as_str()),
                }),
            )?;
            return Ok(());
        }

        if status == "interrupted" {
            bail!("agent turn interrupted by Ctrl-C");
        }

        context.recorder.emit(
            "agent_attempt_failed",
            json!({
                "loop": loop_def.name,
                "iteration": iteration,
                "step_id": step.id,
                "attempt": attempt,
                "status": status,
                "sub_agent_id": frozen_sub_agent.as_ref().map(|sub| sub.id.as_str()),
            }),
        )?;
    }

    bail!(
        "agent step `{}` failed after {} attempts",
        step.id,
        max_attempts
    )
}

async fn run_parallel_agents_step(
    context: &mut RuntimeContext,
    loop_def: &LoopDefinition,
    step: &LoopStep,
    iteration: u64,
    step_cwd: &Path,
) -> Result<()> {
    let manifest =
        match context
            .store
            .load_manifest(&context.recorder.run_id, iteration, &step.id)?
        {
            Some(found) => found,
            None => {
                let new_manifest =
                    freeze_parallel_manifest(context, loop_def, step, iteration, step_cwd)
                        .await
                        .with_context(|| {
                            format!("failed freezing manifest for step `{}`", step.id)
                        })?;
                context.store.write_manifest(&new_manifest)?;
                context.recorder.emit(
                    "parallel_manifest_frozen",
                    json!({
                        "loop": loop_def.name,
                        "iteration": iteration,
                        "step_id": step.id,
                        "sub_agent_count": new_manifest.sub_agent_count,
                    }),
                )?;
                new_manifest
            }
        };

    if manifest.sub_agent_count == 0 {
        context.recorder.emit(
            "parallel_fanout_empty",
            json!({
                "loop": loop_def.name,
                "iteration": iteration,
                "step_id": step.id,
            }),
        )?;
        return Ok(());
    }

    let max_parallel = step.max_parallel.unwrap_or(manifest.sub_agent_count.max(1));
    let semaphore = Arc::new(Semaphore::new(max_parallel));
    let mut join_set = JoinSet::new();

    for sub_agent in manifest.agents.clone() {
        let permit = semaphore.clone().acquire_owned().await?;
        let mut context_clone = context.clone();
        let loop_def = loop_def.clone();
        let step = step.clone();
        let step_cwd = step_cwd.to_path_buf();
        let sub_agent_id = sub_agent.id.clone();

        join_set.spawn(async move {
            let _permit = permit;
            context_clone.recorder.emit(
                "sub_agent_started",
                json!({
                    "loop": loop_def.name,
                    "iteration": iteration,
                    "step_id": step.id,
                    "sub_agent_id": sub_agent_id,
                    "index0": sub_agent.index0,
                    "index1": sub_agent.index1,
                }),
            )?;

            let result = run_single_agent_step(
                &mut context_clone,
                &loop_def,
                &step,
                iteration,
                &step_cwd,
                Some(sub_agent.clone()),
                Some(manifest.sub_agent_count),
            )
            .await;

            match result {
                Ok(()) => {
                    context_clone.recorder.emit(
                        "sub_agent_completed",
                        json!({
                            "loop": loop_def.name,
                            "iteration": iteration,
                            "step_id": step.id,
                            "sub_agent_id": sub_agent.id,
                        }),
                    )?;
                    Ok::<(), anyhow::Error>(())
                }
                Err(error) => {
                    context_clone.recorder.emit(
                        "sub_agent_failed",
                        json!({
                            "loop": loop_def.name,
                            "iteration": iteration,
                            "step_id": step.id,
                            "sub_agent_id": sub_agent.id,
                            "error": format!("{error:#}"),
                        }),
                    )?;
                    Err(error)
                }
            }
        });
    }

    while let Some(joined) = join_set.join_next().await {
        joined.context("sub-agent task join failed")??;
    }

    Ok(())
}

async fn freeze_parallel_manifest(
    context: &mut RuntimeContext,
    loop_def: &LoopDefinition,
    step: &LoopStep,
    iteration: u64,
    step_cwd: &Path,
) -> Result<FrozenManifest> {
    let source = step
        .source
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("parallel step `{}` missing source", step.id))?;

    let source_invocation = CommandInvocation {
        command: source.command.clone(),
        shell: source.shell.clone(),
        timeout_secs: source.timeout_secs,
    };

    let source_cmd_id = format!("source:{}:i{}:{}", loop_def.name, iteration, step.id);
    let output = run_command_with_events(
        context,
        &source_cmd_id,
        "parallel_source",
        &source_invocation,
        step_cwd,
        None,
        Some(loop_def.name.as_str()),
        Some(iteration),
        Some(step.id.as_str()),
    )
    .await?;

    if !output.success {
        bail!(
            "parallel source command failed for step `{}` with exit code {:?}",
            step.id,
            output.exit_code
        );
    }

    let rows = parse_csv_rows(&output.stdout, &source.csv)?;

    Ok(build_frozen_manifest(
        context.recorder.run_id.clone(),
        iteration,
        step.id.clone(),
        rows,
    ))
}

pub fn build_frozen_manifest(
    run_id: String,
    iteration: u64,
    step_id: String,
    rows: Vec<BTreeMap<String, String>>,
) -> FrozenManifest {
    let agents = rows
        .into_iter()
        .enumerate()
        .map(|(index0, args)| FrozenSubAgent {
            index0,
            index1: index0 + 1,
            id: format!("{}-i{}-a{}", step_id, iteration, index0),
            args,
        })
        .collect::<Vec<_>>();

    FrozenManifest {
        run_id,
        iteration,
        step_id,
        sub_agent_count: agents.len(),
        agents,
    }
}

fn render_prompt_for_step(
    prompt_source: &PromptSource,
    repo_root: &Path,
    mut context: PromptContext,
    sub_agent_id: Option<&str>,
    args: BTreeMap<String, String>,
) -> Result<String> {
    if let Some(sub) = context.sub_agent.as_mut() {
        if sub_agent_id.is_some() {
            sub.id = sub_agent_id.unwrap_or_default().to_string();
        }
    }
    context.args = args;

    let template = match (&prompt_source.file, &prompt_source.template) {
        (Some(file), None) => {
            let path = if file.is_absolute() {
                file.clone()
            } else {
                repo_root.join(file)
            };
            std::fs::read_to_string(&path)
                .with_context(|| format!("failed reading prompt file `{}`", path.display()))?
        }
        (None, Some(template)) => template.clone(),
        _ => bail!("prompt source must include either file or template"),
    };

    render_template_strict(&template, &context.to_value())
}

fn resolve_step_cwd(repo_root: &Path, parent_cwd: &Path, override_cwd: Option<&Path>) -> PathBuf {
    match override_cwd {
        Some(cwd) if cwd.is_absolute() => cwd.to_path_buf(),
        Some(cwd) => repo_root.join(cwd),
        None => parent_cwd.to_path_buf(),
    }
}

fn resolve_csv_columns(raw_csv: &str, cfg: &CsvSourceConfig) -> Result<Vec<String>> {
    if !cfg.columns.is_empty() {
        return Ok(cfg.columns.clone());
    }
    if !cfg.has_header {
        bail!("CSV columns are required when has_header=false");
    }

    let delimiter = cfg.delimiter_byte()?;
    let mut reader = ReaderBuilder::new()
        .has_headers(true)
        .delimiter(delimiter)
        .from_reader(raw_csv.as_bytes());

    let headers = reader
        .headers()
        .context("failed reading CSV headers")?
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();

    if headers.is_empty() {
        bail!("CSV header is empty");
    }
    Ok(headers)
}

pub fn parse_csv_rows(
    raw_csv: &str,
    cfg: &CsvSourceConfig,
) -> Result<Vec<BTreeMap<String, String>>> {
    let columns = resolve_csv_columns(raw_csv, cfg)?;
    let delimiter = cfg.delimiter_byte()?;
    let mut reader = ReaderBuilder::new()
        .has_headers(cfg.has_header)
        .delimiter(delimiter)
        .from_reader(raw_csv.as_bytes());

    let mut rows = Vec::new();
    for (row_index, record) in reader.records().enumerate() {
        let record =
            record.with_context(|| format!("invalid CSV record at row {}", row_index + 1))?;
        rows.push(row_to_args(&record, &columns, row_index)?);
    }

    Ok(rows)
}

fn row_to_args(
    record: &StringRecord,
    columns: &[String],
    row_index: usize,
) -> Result<BTreeMap<String, String>> {
    if record.len() != columns.len() {
        bail!(
            "CSV row {} has {} fields but {} columns were configured",
            row_index + 1,
            record.len(),
            columns.len()
        );
    }

    let mut args = BTreeMap::new();
    for (column, value) in columns.iter().zip(record.iter()) {
        args.insert(column.clone(), value.to_string());
    }
    Ok(args)
}

#[allow(clippy::too_many_arguments)]
async fn run_command_with_events(
    context: &RuntimeContext,
    command_id: &str,
    command_role: &str,
    invocation: &CommandInvocation,
    cwd: &Path,
    stdin: Option<Vec<u8>>,
    loop_name: Option<&str>,
    iteration: Option<u64>,
    step_id: Option<&str>,
) -> Result<CommandRunResult> {
    context.recorder.emit(
        "command_started",
        json!({
            "command_id": command_id,
            "role": command_role,
            "loop": loop_name,
            "iteration": iteration,
            "step_id": step_id,
            "command": invocation.command,
            "shell": invocation.shell,
            "timeout_secs": invocation.timeout_secs,
            "cwd": cwd.display().to_string(),
        }),
    )?;

    let output = run_command(
        CommandRunRequest {
            command: invocation.command.clone(),
            shell: invocation.shell.clone(),
            timeout_secs: invocation.timeout_secs,
            cwd: Some(cwd.to_path_buf()),
            stdin,
        },
        &context.options.repo_root,
    )
    .await;

    match output {
        Ok(result) => {
            context.recorder.emit(
                "command_completed",
                json!({
                    "command_id": command_id,
                    "role": command_role,
                    "loop": loop_name,
                    "iteration": iteration,
                    "step_id": step_id,
                    "success": result.success,
                    "exit_code": result.exit_code,
                    "duration_ms": result.duration_ms,
                    "stdout": result.stdout,
                    "stderr": result.stderr,
                }),
            )?;
            Ok(result)
        }
        Err(error) => {
            context.recorder.emit(
                "command_failed",
                json!({
                    "command_id": command_id,
                    "role": command_role,
                    "loop": loop_name,
                    "iteration": iteration,
                    "step_id": step_id,
                    "error": format!("{error:#}"),
                }),
            )?;
            Err(error)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_codex_turn(
    recorder: &RunRecorder,
    cancel_rx: &watch::Receiver<bool>,
    model: &str,
    effort: &str,
    cwd: &Path,
    prompt: &str,
    idle_timeout_secs: u64,
    yolo: bool,
    loop_name: &str,
    iteration: u64,
    step_id: &str,
    sub_agent: Option<&FrozenSubAgent>,
) -> Result<String> {
    if is_cancelled(cancel_rx) {
        return Ok("interrupted".to_string());
    }

    let server = CodexAppServer::spawn_with_options(CodexSpawnOptions { yolo }).await?;
    let mut notifications = server.subscribe_notifications();
    let mut server_requests = server.subscribe_server_requests();

    server
        .initialize(InitializeParams {
            client_info: ClientInfo {
                name: "ralphd".to_string(),
                title: "Ralphd Loop Runtime".to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
            capabilities: Some(InitializeCapabilities {
                experimental_api: false,
                opt_out_notification_methods: None,
            }),
        })
        .await?;
    server.initialized().await?;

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
            effort: Some(effort.to_string()),
            cwd: Some(cwd.to_string_lossy().to_string()),
            output_schema: None,
            approval_policy: Some("never".to_string()),
        })
        .await?;

    recorder.emit(
        "agent_session_started",
        json!({
            "loop": loop_name,
            "iteration": iteration,
            "step_id": step_id,
            "sub_agent_id": sub_agent.map(|s| s.id.as_str()),
            "thread_id": thread.thread.id,
            "turn_id": turn.turn.id,
            "model": model,
            "effort": effort,
        }),
    )?;

    let mut last_activity = std::time::Instant::now();
    let status = loop {
        if is_cancelled(cancel_rx) {
            break "interrupted".to_string();
        }

        match server_requests.try_recv() {
            Ok(request) => {
                last_activity = std::time::Instant::now();
                let decision = if request.method.contains("requestApproval") {
                    serde_json::Value::String("acceptForSession".to_string())
                } else {
                    serde_json::json!({})
                };
                server
                    .respond_to_server_request(request.id, decision.clone())
                    .await?;
                recorder.emit(
                    "agent_server_request",
                    json!({
                        "loop": loop_name,
                        "iteration": iteration,
                        "step_id": step_id,
                        "sub_agent_id": sub_agent.map(|s| s.id.as_str()),
                        "method": request.method,
                        "id": request.id,
                        "response": decision,
                    }),
                )?;
                continue;
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {}
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {}
        }

        match timeout(Duration::from_secs(1), notifications.recv()).await {
            Ok(Ok(notification)) => {
                last_activity = std::time::Instant::now();
                emit_agent_notification(
                    recorder,
                    &notification,
                    loop_name,
                    iteration,
                    step_id,
                    sub_agent,
                )
                .await?;
                if notification.method == "turn/completed" {
                    let status = extract_turn_status(&notification)
                        .unwrap_or_else(|| "completed".to_string());
                    break status;
                }
            }
            Ok(Err(_)) => break "failed".to_string(),
            Err(_) => {
                if last_activity.elapsed() >= Duration::from_secs(idle_timeout_secs) {
                    break "idle_timeout".to_string();
                }
            }
        }
    };

    server.shutdown().await?;
    Ok(status)
}

async fn emit_agent_notification(
    recorder: &RunRecorder,
    notification: &ServerNotification,
    loop_name: &str,
    iteration: u64,
    step_id: &str,
    sub_agent: Option<&FrozenSubAgent>,
) -> Result<()> {
    recorder.emit(
        "agent_notification",
        json!({
            "loop": loop_name,
            "iteration": iteration,
            "step_id": step_id,
            "sub_agent_id": sub_agent.map(|s| s.id.as_str()),
            "method": notification.method,
            "params": notification.params,
        }),
    )?;

    if notification.method == "item/started" || notification.method == "item/completed" {
        if let Some(item) = notification.params.get("item") {
            let item_type = item
                .get("type")
                .and_then(Value::as_str)
                .map(normalize_item_type)
                .unwrap_or_else(|| "unknown".to_string());

            if item_type == "reasoning" {
                let kind = if notification.method == "item/started" {
                    "agent_reasoning_started"
                } else {
                    "agent_reasoning_completed"
                };
                recorder.emit(
                    kind,
                    json!({
                        "loop": loop_name,
                        "iteration": iteration,
                        "step_id": step_id,
                        "sub_agent_id": sub_agent.map(|s| s.id.as_str()),
                        "summary": extract_reasoning_summary(item),
                    }),
                )?;
            }

            if item_type == "commandexecution" {
                let command_id = item
                    .get("id")
                    .and_then(Value::as_str)
                    .map(ToString::to_string)
                    .unwrap_or_else(|| {
                        format!(
                            "agent-cmd:{}:{}:{}:{}",
                            loop_name,
                            iteration,
                            step_id,
                            sub_agent.map(|s| s.index0).unwrap_or(0)
                        )
                    });
                let command_text = extract_command_text(item).unwrap_or_default();
                let kind = if notification.method == "item/started" {
                    "command_started"
                } else {
                    "command_completed"
                };
                recorder.emit(
                    kind,
                    json!({
                        "command_id": command_id,
                        "role": "agent_command",
                        "loop": loop_name,
                        "iteration": iteration,
                        "step_id": step_id,
                        "sub_agent_id": sub_agent.map(|s| s.id.as_str()),
                        "command": command_text,
                        "from_agent": true,
                    }),
                )?;
            }
        }
    }

    Ok(())
}

fn extract_reasoning_summary(item: &Value) -> Option<String> {
    item.get("summary")
        .and_then(|summary| {
            if let Some(text) = summary.as_str() {
                return Some(text.to_string());
            }
            summary.as_array().map(|arr| {
                arr.iter()
                    .filter_map(|part| {
                        part.as_str()
                            .or_else(|| part.get("text").and_then(Value::as_str))
                            .map(ToString::to_string)
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
            })
        })
        .or_else(|| {
            item.get("text")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
}

fn extract_command_text(item: &Value) -> Option<String> {
    let from_actions = item
        .get("commandActions")
        .and_then(Value::as_array)
        .map(|actions| {
            actions
                .iter()
                .filter_map(|action| action.get("command"))
                .filter_map(command_value_to_text)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    if !from_actions.is_empty() {
        return Some(from_actions.join(" | "));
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
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" ")
    })
}

fn normalize_item_type(item_type: &str) -> String {
    item_type
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .map(|ch| ch.to_ascii_lowercase())
        .collect()
}

fn extract_turn_status(notification: &ServerNotification) -> Option<String> {
    notification
        .params
        .get("turn")
        .and_then(|turn| turn.get("status"))
        .and_then(Value::as_str)
        .map(ToString::to_string)
}

fn is_cancelled(cancel_rx: &watch::Receiver<bool>) -> bool {
    *cancel_rx.borrow()
}

fn generate_run_id() -> String {
    Utc::now().format("%Y%m%dT%H%M%S%.3fZ").to_string()
}

#[cfg(test)]
mod tests {
    use super::{build_frozen_manifest, parse_csv_rows};
    use crate::loop_config::CsvSourceConfig;

    #[test]
    fn parses_csv_with_quotes_newlines_and_commas() {
        let raw = "\"id\",\"desc\"\n\"p1\",\"first line\nsecond line\"\n\"p2\",\"comma,inside\"\n";
        let cfg = CsvSourceConfig {
            has_header: true,
            columns: vec![],
            delimiter: ",".to_string(),
        };

        let rows = parse_csv_rows(raw, &cfg).expect("parse csv");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], "p1");
        assert_eq!(rows[0]["desc"], "first line\nsecond line");
        assert_eq!(rows[1]["desc"], "comma,inside");
    }

    #[test]
    fn deterministic_manifest_sub_agent_ids() {
        let rows = vec![
            std::collections::BTreeMap::from([("id".to_string(), "P1".to_string())]),
            std::collections::BTreeMap::from([("id".to_string(), "P2".to_string())]),
        ];

        let manifest =
            build_frozen_manifest("run-1".to_string(), 4, "price-workers".to_string(), rows);

        assert_eq!(manifest.sub_agent_count, 2);
        assert_eq!(manifest.agents[0].id, "price-workers-i4-a0");
        assert_eq!(manifest.agents[1].id, "price-workers-i4-a1");
        assert_eq!(manifest.agents[0].index1, 1);
        assert_eq!(manifest.agents[1].index1, 2);
    }
}
