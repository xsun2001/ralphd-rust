use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::loop_config::{LoopStateConfig, StateBackendKind};

mod jsonl;
mod sqlite;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSummary {
    pub run_id: String,
    pub name: String,
    pub status: RunStatus,
    pub started_at: String,
    pub ended_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredEvent {
    pub run_id: String,
    pub seq: u64,
    pub ts: String,
    pub kind: String,
    #[serde(default)]
    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrozenManifest {
    pub run_id: String,
    pub iteration: u64,
    pub step_id: String,
    pub sub_agent_count: usize,
    pub agents: Vec<FrozenSubAgent>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FrozenSubAgent {
    pub index0: usize,
    pub index1: usize,
    pub id: String,
    pub args: BTreeMap<String, String>,
}

pub trait StateStore: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn create_run(&self, run: &RunSummary) -> Result<()>;
    fn finalize_run(&self, run_id: &str, status: RunStatus, ended_at: &str) -> Result<()>;
    fn append_event(&self, event: &StoredEvent) -> Result<()>;
    fn list_runs(&self) -> Result<Vec<RunSummary>>;
    fn load_events(&self, run_id: &str) -> Result<Vec<StoredEvent>>;
    fn write_manifest(&self, manifest: &FrozenManifest) -> Result<()>;
    fn load_manifest(
        &self,
        run_id: &str,
        iteration: u64,
        step_id: &str,
    ) -> Result<Option<FrozenManifest>>;
}

pub fn open_state_store(cfg: &LoopStateConfig, repo_root: &Path) -> Result<Arc<dyn StateStore>> {
    let path = absolute_path(repo_root, &cfg.path);
    match cfg.backend {
        StateBackendKind::Jsonl => Ok(Arc::new(jsonl::JsonlStateStore::new(path))),
        StateBackendKind::Sqlite => Ok(Arc::new(sqlite::SqliteStateStore::new(path)?)),
    }
}

pub fn absolute_path(repo_root: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        repo_root.join(path)
    }
}

pub fn require_run_exists(runs: &[RunSummary], run_id: &str) -> Result<()> {
    if runs.iter().any(|run| run.run_id == run_id) {
        return Ok(());
    }
    bail!("run `{}` not found", run_id)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tempfile::tempdir;

    use super::{FrozenManifest, FrozenSubAgent, RunStatus, RunSummary, StateStore, StoredEvent};

    fn sample_manifest() -> FrozenManifest {
        FrozenManifest {
            run_id: "run-1".to_string(),
            iteration: 4,
            step_id: "price-workers".to_string(),
            sub_agent_count: 2,
            agents: vec![
                FrozenSubAgent {
                    index0: 0,
                    index1: 1,
                    id: "price-workers-i4-a0".to_string(),
                    args: BTreeMap::from([
                        ("id".to_string(), "P1".to_string()),
                        ("price".to_string(), "9.99".to_string()),
                    ]),
                },
                FrozenSubAgent {
                    index0: 1,
                    index1: 2,
                    id: "price-workers-i4-a1".to_string(),
                    args: BTreeMap::from([
                        ("id".to_string(), "P2".to_string()),
                        ("price".to_string(), "19.99".to_string()),
                    ]),
                },
            ],
        }
    }

    fn sample_run() -> RunSummary {
        RunSummary {
            run_id: "run-1".to_string(),
            name: "test".to_string(),
            status: RunStatus::Running,
            started_at: "2026-03-06T00:00:00Z".to_string(),
            ended_at: None,
        }
    }

    fn sample_event(seq: u64, kind: &str) -> StoredEvent {
        StoredEvent {
            run_id: "run-1".to_string(),
            seq,
            ts: format!("2026-03-06T00:00:0{}Z", seq),
            kind: kind.to_string(),
            data: serde_json::json!({"seq": seq}),
        }
    }

    #[test]
    fn backends_have_equivalent_logical_events() {
        let dir = tempdir().expect("tmp");
        let jsonl = super::jsonl::JsonlStateStore::new(dir.path().join("state.jsonl"));
        let sqlite =
            super::sqlite::SqliteStateStore::new(dir.path().join("state.db")).expect("sqlite");

        let run = sample_run();
        let manifest = sample_manifest();

        for store in [
            &jsonl as &dyn super::StateStore,
            &sqlite as &dyn super::StateStore,
        ] {
            store.create_run(&run).expect("create run");
            store
                .append_event(&sample_event(1, "run_started"))
                .expect("append e1");
            store
                .append_event(&sample_event(2, "step_started"))
                .expect("append e2");
            store.write_manifest(&manifest).expect("manifest");
            store
                .finalize_run("run-1", RunStatus::Completed, "2026-03-06T00:10:00Z")
                .expect("finalize");
        }

        let json_events = jsonl.load_events("run-1").expect("json events");
        let sqlite_events = sqlite.load_events("run-1").expect("sqlite events");
        assert_eq!(json_events.len(), sqlite_events.len());
        assert_eq!(json_events[0].kind, sqlite_events[0].kind);
        assert_eq!(json_events[1].kind, sqlite_events[1].kind);

        let json_manifest = jsonl
            .load_manifest("run-1", 4, "price-workers")
            .expect("json manifest")
            .expect("present");
        let sqlite_manifest = sqlite
            .load_manifest("run-1", 4, "price-workers")
            .expect("sqlite manifest")
            .expect("present");
        assert_eq!(json_manifest, sqlite_manifest);
    }
}
