use std::path::PathBuf;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

use super::{FrozenManifest, RunStatus, RunSummary, StateStore, StoredEvent};

#[derive(Debug, Clone)]
pub struct SqliteStateStore {
    path: PathBuf,
}

impl SqliteStateStore {
    pub fn new(path: PathBuf) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed creating sqlite state directory `{}`",
                    parent.display()
                )
            })?;
        }
        let store = Self { path };
        store.ensure_schema()?;
        Ok(store)
    }

    fn with_connection<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = Connection::open(&self.path).with_context(|| {
            format!(
                "failed opening sqlite state store `{}`",
                self.path.display()
            )
        })?;
        self.init_schema(&conn)?;
        f(&conn)
    }

    fn ensure_schema(&self) -> Result<()> {
        self.with_connection(|_| Ok(()))
    }

    fn init_schema(&self, conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT NOT NULL,
                ended_at TEXT
            );

            CREATE TABLE IF NOT EXISTS events (
                run_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                ts TEXT NOT NULL,
                kind TEXT NOT NULL,
                data TEXT NOT NULL,
                PRIMARY KEY (run_id, seq)
            );

            CREATE TABLE IF NOT EXISTS manifests (
                run_id TEXT NOT NULL,
                iteration INTEGER NOT NULL,
                step_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY (run_id, iteration, step_id)
            );
            ",
        )
        .context("failed initializing sqlite state schema")?;
        Ok(())
    }
}

impl StateStore for SqliteStateStore {
    fn backend_name(&self) -> &'static str {
        "sqlite"
    }

    fn create_run(&self, run: &RunSummary) -> Result<()> {
        self.with_connection(|conn| {
            conn.execute(
                "
                INSERT OR REPLACE INTO runs (run_id, name, status, started_at, ended_at)
                VALUES (?1, ?2, ?3, ?4, ?5)
                ",
                params![
                    run.run_id,
                    run.name,
                    run_status_as_str(&run.status),
                    run.started_at,
                    run.ended_at
                ],
            )
            .context("failed inserting run into sqlite state")?;
            Ok(())
        })
    }

    fn finalize_run(&self, run_id: &str, status: RunStatus, ended_at: &str) -> Result<()> {
        self.with_connection(|conn| {
            conn.execute(
                "UPDATE runs SET status = ?2, ended_at = ?3 WHERE run_id = ?1",
                params![run_id, run_status_as_str(&status), ended_at],
            )
            .with_context(|| format!("failed finalizing run `{}` in sqlite state", run_id))?;
            Ok(())
        })
    }

    fn append_event(&self, event: &StoredEvent) -> Result<()> {
        self.with_connection(|conn| {
            let payload = serde_json::to_string(&event.data)
                .context("failed serializing sqlite event data")?;
            conn.execute(
                "
                INSERT INTO events (run_id, seq, ts, kind, data)
                VALUES (?1, ?2, ?3, ?4, ?5)
                ",
                params![event.run_id, event.seq, event.ts, event.kind, payload],
            )
            .context("failed inserting event into sqlite state")?;
            Ok(())
        })
    }

    fn list_runs(&self) -> Result<Vec<RunSummary>> {
        self.with_connection(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT run_id, name, status, started_at, ended_at FROM runs ORDER BY started_at DESC",
                )
                .context("failed preparing list-runs query")?;

            let rows = stmt
                .query_map([], |row| {
                    let status: String = row.get(2)?;
                    Ok(RunSummary {
                        run_id: row.get(0)?,
                        name: row.get(1)?,
                        status: run_status_from_str(&status),
                        started_at: row.get(3)?,
                        ended_at: row.get(4)?,
                    })
                })
                .context("failed querying runs")?;

            let mut runs = Vec::new();
            for row in rows {
                runs.push(row.context("failed decoding run row")?);
            }
            Ok(runs)
        })
    }

    fn load_events(&self, run_id: &str) -> Result<Vec<StoredEvent>> {
        self.with_connection(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT run_id, seq, ts, kind, data FROM events WHERE run_id = ?1 ORDER BY seq ASC",
                )
                .with_context(|| format!("failed preparing events query for run `{}`", run_id))?;

            let rows = stmt
                .query_map(params![run_id], |row| {
                    let data_raw: String = row.get(4)?;
                    let data = serde_json::from_str(&data_raw).unwrap_or(serde_json::Value::Null);
                    Ok(StoredEvent {
                        run_id: row.get(0)?,
                        seq: row.get(1)?,
                        ts: row.get(2)?,
                        kind: row.get(3)?,
                        data,
                    })
                })
                .context("failed querying events")?;

            let mut events = Vec::new();
            for row in rows {
                events.push(row.context("failed decoding event row")?);
            }
            Ok(events)
        })
    }

    fn write_manifest(&self, manifest: &FrozenManifest) -> Result<()> {
        self.with_connection(|conn| {
            let payload = serde_json::to_string(manifest)
                .context("failed serializing manifest for sqlite")?;
            conn.execute(
                "
                INSERT OR REPLACE INTO manifests (run_id, iteration, step_id, payload)
                VALUES (?1, ?2, ?3, ?4)
                ",
                params![
                    manifest.run_id,
                    manifest.iteration,
                    manifest.step_id,
                    payload
                ],
            )
            .context("failed storing manifest in sqlite")?;
            Ok(())
        })
    }

    fn load_manifest(
        &self,
        run_id: &str,
        iteration: u64,
        step_id: &str,
    ) -> Result<Option<FrozenManifest>> {
        self.with_connection(|conn| {
            let payload: Option<String> = conn
                .query_row(
                    "
                    SELECT payload FROM manifests
                    WHERE run_id = ?1 AND iteration = ?2 AND step_id = ?3
                    ",
                    params![run_id, iteration, step_id],
                    |row| row.get(0),
                )
                .optional()
                .context("failed querying manifest")?;

            match payload {
                Some(raw) => {
                    let manifest: FrozenManifest = serde_json::from_str(&raw)
                        .context("failed decoding sqlite manifest payload")?;
                    Ok(Some(manifest))
                }
                None => Ok(None),
            }
        })
    }
}

fn run_status_as_str(status: &RunStatus) -> &'static str {
    match status {
        RunStatus::Running => "running",
        RunStatus::Completed => "completed",
        RunStatus::Failed => "failed",
    }
}

fn run_status_from_str(value: &str) -> RunStatus {
    match value {
        "completed" => RunStatus::Completed,
        "failed" => RunStatus::Failed,
        _ => RunStatus::Running,
    }
}
