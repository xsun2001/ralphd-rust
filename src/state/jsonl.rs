use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::{FrozenManifest, RunStatus, RunSummary, StateStore, StoredEvent};

#[derive(Debug, Clone)]
pub struct JsonlStateStore {
    path: PathBuf,
}

impl JsonlStateStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn append_record(&self, record: &JsonlRecord) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed creating JSONL state directory `{}`",
                    parent.display()
                )
            })?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .with_context(|| {
                format!(
                    "failed opening JSONL state store `{}` for append",
                    self.path.display()
                )
            })?;

        let mut line = serde_json::to_vec(record).context("failed serializing JSONL record")?;
        line.push(b'\n');
        file.write_all(&line)
            .context("failed writing JSONL state record")?;
        file.flush().context("failed flushing JSONL state record")?;
        Ok(())
    }

    fn read_records(&self) -> Result<Vec<JsonlRecord>> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }

        let file = OpenOptions::new()
            .read(true)
            .open(&self.path)
            .with_context(|| {
                format!(
                    "failed opening JSONL state store `{}` for read",
                    self.path.display()
                )
            })?;

        let mut records = Vec::new();
        for (line_no, line) in BufReader::new(file).lines().enumerate() {
            let line =
                line.with_context(|| format!("failed reading JSONL line {}", line_no + 1))?;
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let record: JsonlRecord = serde_json::from_str(line)
                .with_context(|| format!("invalid JSONL record at line {}", line_no + 1))?;
            records.push(record);
        }
        Ok(records)
    }
}

impl StateStore for JsonlStateStore {
    fn backend_name(&self) -> &'static str {
        "jsonl"
    }

    fn create_run(&self, run: &RunSummary) -> Result<()> {
        self.append_record(&JsonlRecord::Run { run: run.clone() })
    }

    fn finalize_run(&self, run_id: &str, status: RunStatus, ended_at: &str) -> Result<()> {
        self.append_record(&JsonlRecord::RunFinalized {
            run_id: run_id.to_string(),
            status,
            ended_at: ended_at.to_string(),
        })
    }

    fn append_event(&self, event: &StoredEvent) -> Result<()> {
        self.append_record(&JsonlRecord::Event {
            event: event.clone(),
        })
    }

    fn list_runs(&self) -> Result<Vec<RunSummary>> {
        let records = self.read_records()?;
        let mut runs: HashMap<String, RunSummary> = HashMap::new();

        for record in records {
            match record {
                JsonlRecord::Run { run } => {
                    runs.insert(run.run_id.clone(), run);
                }
                JsonlRecord::RunFinalized {
                    run_id,
                    status,
                    ended_at,
                } => {
                    if let Some(run) = runs.get_mut(&run_id) {
                        run.status = status;
                        run.ended_at = Some(ended_at);
                    }
                }
                JsonlRecord::Event { .. } | JsonlRecord::Manifest { .. } => {}
            }
        }

        let mut out = runs.into_values().collect::<Vec<_>>();
        out.sort_by(|a, b| b.started_at.cmp(&a.started_at));
        Ok(out)
    }

    fn load_events(&self, run_id: &str) -> Result<Vec<StoredEvent>> {
        let records = self.read_records()?;
        let mut events = records
            .into_iter()
            .filter_map(|record| match record {
                JsonlRecord::Event { event } if event.run_id == run_id => Some(event),
                _ => None,
            })
            .collect::<Vec<_>>();
        events.sort_by_key(|event| event.seq);
        Ok(events)
    }

    fn write_manifest(&self, manifest: &FrozenManifest) -> Result<()> {
        self.append_record(&JsonlRecord::Manifest {
            manifest: manifest.clone(),
        })
    }

    fn load_manifest(
        &self,
        run_id: &str,
        iteration: u64,
        step_id: &str,
    ) -> Result<Option<FrozenManifest>> {
        let records = self.read_records()?;
        let found = records
            .into_iter()
            .filter_map(|record| match record {
                JsonlRecord::Manifest { manifest }
                    if manifest.run_id == run_id
                        && manifest.iteration == iteration
                        && manifest.step_id == step_id =>
                {
                    Some(manifest)
                }
                _ => None,
            })
            .last();
        Ok(found)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
enum JsonlRecord {
    Run {
        run: RunSummary,
    },
    RunFinalized {
        run_id: String,
        status: RunStatus,
        ended_at: String,
    },
    Event {
        event: StoredEvent,
    },
    Manifest {
        manifest: FrozenManifest,
    },
}
