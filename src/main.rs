use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, Subcommand};
use ralphd::codex::client::{CodexAppServer, CodexSpawnOptions};
use ralphd::codex::protocol::{
    ClientInfo, InitializeCapabilities, InitializeParams, ThreadStartParams, TurnStartParams,
};
use ralphd::orchestrator::{
    DEFAULT_PROGRESS_FILE, DEFAULT_PROMPT_FILE, InitOptions, RunOptions, clean_task_artifacts,
    init_files, run,
};
use ralphd::prd::DEFAULT_PRD_FILE;
use tokio::time::timeout;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "ralphd",
    version,
    about = "Deterministic Codex controller bootstrap"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Init(InitArgs),
    Run(RunArgs),
    Clean,
    CodexSmoke(CodexSmokeArgs),
}

#[derive(Debug, clap::Args)]
struct InitArgs {
    #[arg(long, default_value = DEFAULT_PRD_FILE)]
    prd: PathBuf,
    #[arg(long, default_value = DEFAULT_PROMPT_FILE)]
    prompt: PathBuf,
    #[arg(long, default_value = DEFAULT_PROGRESS_FILE)]
    progress: PathBuf,
    #[arg(long, default_value = "ralphd.toml")]
    config: PathBuf,
}

#[derive(Debug, clap::Args)]
struct RunArgs {
    #[arg(long, default_value = DEFAULT_PRD_FILE)]
    prd: PathBuf,
    #[arg(long, default_value = DEFAULT_PROMPT_FILE)]
    prompt: PathBuf,
    #[arg(long, default_value = DEFAULT_PROGRESS_FILE)]
    progress: PathBuf,
    #[arg(long, default_value = "ralphd.toml")]
    config: PathBuf,
    #[arg(short = 'N', long)]
    max_iterations: Option<usize>,
    #[arg(long, default_value_t = false)]
    no_tui: bool,
    #[arg(long, default_value_t = false)]
    yolo: bool,
}

#[derive(Debug, clap::Args)]
struct CodexSmokeArgs {
    #[arg(long, default_value = "gpt-5.3-codex")]
    model: String,
    #[arg(
        long,
        default_value = "Summarize this repository in three bullet points."
    )]
    prompt: String,
    #[arg(long)]
    cwd: Option<PathBuf>,
    #[arg(long, default_value_t = true)]
    stream_events: bool,
    #[arg(long, default_value_t = false)]
    yolo: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();
    match cli.command {
        Commands::Init(args) => init(args).await,
        Commands::Run(args) => orchestrate(args).await,
        Commands::Clean => clean().await,
        Commands::CodexSmoke(args) => codex_smoke(args).await,
    }
}

async fn init(args: InitArgs) -> Result<()> {
    init_files(InitOptions {
        repo_root: std::env::current_dir()?,
        prd_path: args.prd,
        prompt_path: args.prompt,
        progress_path: args.progress,
        config_path: Some(args.config),
    })
    .await
}

async fn orchestrate(args: RunArgs) -> Result<()> {
    run(RunOptions {
        repo_root: std::env::current_dir()?,
        prd_path: args.prd,
        prompt_path: args.prompt,
        progress_path: args.progress,
        config_path: Some(args.config),
        max_iterations: args.max_iterations,
        tui: !args.no_tui,
        yolo: args.yolo,
    })
    .await
}

async fn clean() -> Result<()> {
    let repo_root = std::env::current_dir()?;
    let report = clean_task_artifacts(&repo_root).await?;
    println!("removed_worktrees={}", report.removed_worktrees.len());
    for path in report.removed_worktrees {
        println!("worktree_removed={}", path.display());
    }
    println!("removed_branches={}", report.removed_branches.len());
    for branch in report.removed_branches {
        println!("branch_removed={branch}");
    }
    if !report.skipped_branches.is_empty() {
        println!("skipped_branches={}", report.skipped_branches.join(","));
    }
    Ok(())
}

async fn codex_smoke(args: CodexSmokeArgs) -> Result<()> {
    let server = CodexAppServer::spawn_with_options(CodexSpawnOptions { yolo: args.yolo }).await?;
    let mut notifications = server.subscribe_notifications();

    let init_result = server
        .initialize(InitializeParams {
            client_info: ClientInfo {
                name: "ralphd".to_string(),
                title: "Ralphd Controller".to_string(),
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
        info!("app-server user agent: {user_agent}");
    }

    let cwd = args.cwd.map(|path| path.to_string_lossy().to_string());
    let thread = server
        .thread_start(ThreadStartParams {
            model: Some(args.model.clone()),
            cwd: cwd.clone(),
            approval_policy: Some("never".to_string()),
            sandbox: Some(if args.yolo {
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
            input: vec![ralphd::codex::protocol::InputItem::text(args.prompt)],
            model: Some(args.model),
            cwd,
            output_schema: None,
            approval_policy: Some("never".to_string()),
        })
        .await?;

    println!("thread_id={}", thread.thread.id);
    println!("turn_id={}", turn.turn.id);

    if args.stream_events {
        let ctrl_c = tokio::signal::ctrl_c();
        tokio::pin!(ctrl_c);
        loop {
            tokio::select! {
                _ = &mut ctrl_c => {
                    println!("received Ctrl-C, shutting down app-server");
                    break;
                }
                recv = timeout(Duration::from_secs(90), notifications.recv()) => {
                    match recv {
                        Ok(Ok(notification)) => {
                            println!(
                                "event={} params={}",
                                notification.method, notification.params
                            );
                            if notification.method == "turn/completed" {
                                break;
                            }
                        }
                        Ok(Err(_)) => break,
                        Err(_) => {
                            println!("timed out waiting for notifications");
                            break;
                        }
                    }
                }
            }
        }
    }

    server.shutdown().await?;
    Ok(())
}

fn init_tracing() {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();
}
