use std::path::PathBuf;

use anyhow::{Context, Result, bail};

use crate::config::RalphdConfig;
use crate::dashboard;
use crate::loop_config::{DEFAULT_LOOP_CONFIG_FILE, LoopConfig};
use crate::loop_runtime::{RuntimeOptions, run_runtime};
use crate::state::{open_state_store, require_run_exists};

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub repo_root: PathBuf,
    pub loop_config_path: PathBuf,
    pub system_config_path: Option<PathBuf>,
    pub tui: bool,
    pub yolo: bool,
}

#[derive(Debug, Clone)]
pub struct ViewOptions {
    pub repo_root: PathBuf,
    pub loop_config_path: PathBuf,
    pub run_id: Option<String>,
    pub tui: bool,
}

pub async fn run(options: RunOptions) -> Result<()> {
    let loop_config_path = absolute_path(&options.repo_root, &options.loop_config_path);
    let loop_config = LoopConfig::load(&loop_config_path).with_context(|| {
        format!(
            "failed loading loop config `{}`",
            loop_config_path.display()
        )
    })?;
    let system_config = RalphdConfig::load(options.system_config_path.as_deref())?;

    if options.tui {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let runtime_task = tokio::spawn(run_runtime(RuntimeOptions {
            repo_root: options.repo_root,
            loop_config,
            system_config,
            yolo: options.yolo,
            live_event_tx: Some(tx),
        }));
        let result = dashboard::run_live_dashboard(rx, runtime_task).await?;
        println!("run_id={}", result.run_id);
        println!("status={:?}", result.run_status);
        return Ok(());
    }

    let result = run_runtime(RuntimeOptions {
        repo_root: options.repo_root,
        loop_config,
        system_config,
        yolo: options.yolo,
        live_event_tx: None,
    })
    .await?;

    println!("run_id={}", result.run_id);
    println!("status={:?}", result.run_status);
    Ok(())
}

pub async fn view(options: ViewOptions) -> Result<()> {
    let loop_config_path = absolute_path(&options.repo_root, &options.loop_config_path);
    let loop_config = LoopConfig::load(&loop_config_path).with_context(|| {
        format!(
            "failed loading loop config `{}`",
            loop_config_path.display()
        )
    })?;

    let store = open_state_store(&loop_config.state, &options.repo_root)?;
    let runs = store.list_runs()?;
    if runs.is_empty() {
        bail!(
            "no historical runs found in state backend `{}`",
            store.backend_name()
        );
    }

    let chosen_run_id = if let Some(run_id) = options.run_id {
        require_run_exists(&runs, &run_id)?;
        run_id
    } else if options.tui {
        dashboard::select_run(&runs)?.ok_or_else(|| anyhow::anyhow!("run selection canceled"))?
    } else {
        runs[0].run_id.clone()
    };

    let events = store.load_events(&chosen_run_id)?;
    if options.tui {
        dashboard::run_replay_dashboard(&chosen_run_id, runs, events)?;
    } else {
        println!("run_id={}", chosen_run_id);
        for event in events {
            println!(
                "seq={} ts={} kind={} data={}",
                event.seq, event.ts, event.kind, event.data
            );
        }
    }

    Ok(())
}

fn absolute_path(repo_root: &std::path::Path, path: &std::path::Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        repo_root.join(path)
    }
}

pub fn default_loop_config_path() -> PathBuf {
    PathBuf::from(DEFAULT_LOOP_CONFIG_FILE)
}
