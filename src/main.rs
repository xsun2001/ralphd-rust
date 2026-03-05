use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use ralphd::orchestrator::{RunOptions, ViewOptions, default_loop_config_path, run, view};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "ralphd",
    version,
    about = "Generic Ralph loop runtime and replay UI"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Execute a loop run from ralph-loop.toml
    Run(RunArgs),
    /// Replay historical events from the configured state backend
    View(ViewArgs),
}

#[derive(Debug, clap::Args)]
struct RunArgs {
    #[arg(long, default_value_os_t = default_loop_config_path())]
    loop_config: PathBuf,
    #[arg(long, default_value = "ralphd.toml")]
    config: PathBuf,
    #[arg(long, default_value_t = false)]
    no_tui: bool,
    #[arg(long, default_value_t = false)]
    yolo: bool,
}

#[derive(Debug, clap::Args)]
struct ViewArgs {
    #[arg(long, default_value_os_t = default_loop_config_path())]
    loop_config: PathBuf,
    #[arg(long)]
    run_id: Option<String>,
    #[arg(long, default_value_t = false)]
    no_tui: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();
    let cli = Cli::parse();

    match cli.command {
        Commands::Run(args) => {
            run(RunOptions {
                repo_root: std::env::current_dir()?,
                loop_config_path: args.loop_config,
                system_config_path: Some(args.config),
                tui: !args.no_tui,
                yolo: args.yolo,
            })
            .await
        }
        Commands::View(args) => {
            view(ViewOptions {
                repo_root: std::env::current_dir()?,
                loop_config_path: args.loop_config,
                run_id: args.run_id,
                tui: !args.no_tui,
            })
            .await
        }
    }
}

fn init_tracing() {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();
}
