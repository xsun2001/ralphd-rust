use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

pub const DEFAULT_LOOP_CONFIG_FILE: &str = "ralph-loop.toml";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopConfig {
    pub version: u32,
    pub name: String,
    #[serde(default)]
    pub max_iterations: u64,
    #[serde(default = "default_entry_loop")]
    pub entry_loop: String,
    #[serde(default)]
    pub state: LoopStateConfig,
    pub loops: Vec<LoopDefinition>,
}

impl LoopConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading loop config `{}`", path.display()))?;
        let mut cfg: Self = toml::from_str(&raw)
            .with_context(|| format!("invalid TOML in `{}`", path.display()))?;
        cfg.normalize()?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn loop_by_name(&self, name: &str) -> Option<&LoopDefinition> {
        self.loops.iter().find(|lp| lp.name == name)
    }

    fn normalize(&mut self) -> Result<()> {
        for lp in &mut self.loops {
            lp.while_clause.command = lp.while_clause.command.trim().to_string();
            for step in &mut lp.steps {
                step.id = step.id.trim().to_string();
                if let Some(run) = &mut step.run {
                    *run = run.trim().to_string();
                }
                if let Some(loop_ref) = &mut step.loop_ref {
                    *loop_ref = loop_ref.trim().to_string();
                }
                if let Some(source) = &mut step.source {
                    source.command = source.command.trim().to_string();
                }
                if let Some(prompt) = &mut step.prompt {
                    if let Some(template) = &mut prompt.template {
                        *template = template.trim().to_string();
                    }
                }
            }
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        if self.version != 1 {
            bail!(
                "unsupported loop config version {}; only version=1 is supported",
                self.version
            );
        }
        if self.loops.is_empty() {
            bail!("loop config requires at least one [[loops]] entry");
        }

        let mut loop_names = HashSet::new();
        for lp in &self.loops {
            if lp.name.trim().is_empty() {
                bail!("loop name cannot be empty");
            }
            if !loop_names.insert(lp.name.clone()) {
                bail!("duplicate loop name `{}`", lp.name);
            }
            if lp.while_clause.command.trim().is_empty() {
                bail!("loop `{}` has empty while.command", lp.name);
            }

            let mut step_ids = HashSet::new();
            for step in &lp.steps {
                if step.id.is_empty() {
                    bail!("loop `{}` contains a step with empty id", lp.name);
                }
                if !step_ids.insert(step.id.clone()) {
                    bail!("loop `{}` has duplicate step id `{}`", lp.name, step.id);
                }
                self.validate_step(lp, step)?;
            }
        }

        if !loop_names.contains(&self.entry_loop) {
            bail!(
                "entry_loop `{}` does not exist in [[loops]]",
                self.entry_loop
            );
        }

        for lp in &self.loops {
            for step in &lp.steps {
                if step.kind == StepKind::Loop {
                    let target = step.loop_ref.as_deref().unwrap_or_default();
                    if !loop_names.contains(target) {
                        bail!(
                            "loop `{}` step `{}` references unknown loop `{}`",
                            lp.name,
                            step.id,
                            target
                        );
                    }
                }
            }
        }

        self.validate_loop_cycles()?;
        Ok(())
    }

    fn validate_step(&self, lp: &LoopDefinition, step: &LoopStep) -> Result<()> {
        let step_ctx = format!("loop `{}` step `{}`", lp.name, step.id);

        if step.kind != StepKind::Agent && step.kind != StepKind::ParallelAgents {
            if step.model.is_some() {
                bail!("{step_ctx}: `model` is only allowed on agent/parallel_agents steps");
            }
            if step.think_level.is_some() {
                bail!("{step_ctx}: `think_level` is only allowed on agent/parallel_agents steps");
            }
        }

        match step.kind {
            StepKind::Agent => {
                validate_prompt_source(step.prompt.as_ref(), &step_ctx)?;
                if step.prompt.is_none() {
                    bail!("{step_ctx}: agent step requires prompt.file or prompt.template");
                }
                if step.run.is_some() || step.source.is_some() || step.loop_ref.is_some() {
                    bail!(
                        "{step_ctx}: agent step may not include command/loop/source-specific fields"
                    );
                }
            }
            StepKind::Command => {
                if step.run.as_deref().unwrap_or_default().is_empty() {
                    bail!("{step_ctx}: command step requires non-empty `run`");
                }
                if step.loop_ref.is_some() || step.prompt.is_some() || step.source.is_some() {
                    bail!("{step_ctx}: command step includes unsupported fields");
                }
            }
            StepKind::Loop => {
                if step.loop_ref.as_deref().unwrap_or_default().is_empty() {
                    bail!("{step_ctx}: loop step requires `loop = \"<name>\"`");
                }
                if step.run.is_some() || step.prompt.is_some() || step.source.is_some() {
                    bail!("{step_ctx}: loop step includes unsupported fields");
                }
            }
            StepKind::ParallelAgents => {
                let source = step.source.as_ref().ok_or_else(|| {
                    anyhow::anyhow!("{step_ctx}: parallel_agents requires source.*")
                })?;
                if source.command.trim().is_empty() {
                    bail!("{step_ctx}: parallel_agents.source.command cannot be empty");
                }
                if source.csv.delimiter.is_empty() {
                    bail!("{step_ctx}: source.csv.delimiter cannot be empty");
                }
                if !source.csv.has_header && source.csv.columns.is_empty() {
                    bail!(
                        "{step_ctx}: source.csv.columns is required when source.csv.has_header=false"
                    );
                }
                if let Some(max_parallel) = step.max_parallel
                    && max_parallel == 0
                {
                    bail!("{step_ctx}: max_parallel must be >= 1");
                }
                validate_prompt_source(step.prompt.as_ref(), &step_ctx)?;
                if step.prompt.is_none() {
                    bail!(
                        "{step_ctx}: parallel_agents step requires prompt.file or prompt.template"
                    );
                }
                if step.run.is_some() || step.loop_ref.is_some() {
                    bail!(
                        "{step_ctx}: parallel_agents step may not include command/loop-specific fields"
                    );
                }
            }
        }

        Ok(())
    }

    fn validate_loop_cycles(&self) -> Result<()> {
        let mut graph: HashMap<&str, Vec<&str>> = HashMap::new();
        for lp in &self.loops {
            let edges = lp
                .steps
                .iter()
                .filter(|step| step.kind == StepKind::Loop)
                .filter_map(|step| step.loop_ref.as_deref())
                .collect::<Vec<_>>();
            graph.insert(lp.name.as_str(), edges);
        }

        let mut visiting = HashSet::new();
        let mut visited = HashSet::new();

        for lp in &self.loops {
            if has_cycle(
                lp.name.as_str(),
                &graph,
                &mut visiting,
                &mut visited,
                &mut Vec::new(),
            )? {
                bail!("loop cycle detected starting at `{}`", lp.name);
            }
        }
        Ok(())
    }
}

fn has_cycle<'a>(
    node: &'a str,
    graph: &HashMap<&'a str, Vec<&'a str>>,
    visiting: &mut HashSet<&'a str>,
    visited: &mut HashSet<&'a str>,
    stack: &mut Vec<&'a str>,
) -> Result<bool> {
    if visited.contains(node) {
        return Ok(false);
    }
    if !visiting.insert(node) {
        return Ok(true);
    }
    stack.push(node);

    if let Some(neighbors) = graph.get(node) {
        for neighbor in neighbors {
            if visiting.contains(neighbor) {
                return Ok(true);
            }
            if has_cycle(neighbor, graph, visiting, visited, stack)? {
                return Ok(true);
            }
        }
    }

    visiting.remove(node);
    visited.insert(node);
    stack.pop();
    Ok(false)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopDefinition {
    pub name: String,
    #[serde(rename = "while")]
    pub while_clause: CommandInvocation,
    #[serde(default)]
    pub steps: Vec<LoopStep>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    Agent,
    Command,
    Loop,
    ParallelAgents,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ThinkLevel {
    Low,
    Medium,
    High,
    Xhigh,
}

impl ThinkLevel {
    pub fn as_effort(&self) -> &'static str {
        match self {
            ThinkLevel::Low => "low",
            ThinkLevel::Medium => "medium",
            ThinkLevel::High => "high",
            ThinkLevel::Xhigh => "xhigh",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopStep {
    pub id: String,
    pub kind: StepKind,
    #[serde(default)]
    pub cwd: Option<PathBuf>,

    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub think_level: Option<ThinkLevel>,

    #[serde(default)]
    pub run: Option<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub shell: Option<String>,

    #[serde(default, rename = "loop")]
    pub loop_ref: Option<String>,

    #[serde(default)]
    pub prompt: Option<PromptSource>,

    #[serde(default)]
    pub source: Option<ParallelSource>,
    #[serde(default)]
    pub max_parallel: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptSource {
    #[serde(default)]
    pub file: Option<PathBuf>,
    #[serde(default)]
    pub template: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParallelSource {
    pub command: String,
    #[serde(default)]
    pub shell: Option<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub csv: CsvSourceConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandInvocation {
    pub command: String,
    #[serde(default)]
    pub shell: Option<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CsvSourceConfig {
    #[serde(default)]
    pub has_header: bool,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default = "default_delimiter")]
    pub delimiter: String,
}

impl Default for CsvSourceConfig {
    fn default() -> Self {
        Self {
            has_header: false,
            columns: Vec::new(),
            delimiter: default_delimiter(),
        }
    }
}

impl CsvSourceConfig {
    pub fn delimiter_byte(&self) -> Result<u8> {
        let mut bytes = self.delimiter.as_bytes().iter().copied();
        let first = bytes
            .next()
            .ok_or_else(|| anyhow::anyhow!("CSV delimiter cannot be empty"))?;
        if bytes.next().is_some() {
            bail!("CSV delimiter must be exactly one byte");
        }
        Ok(first)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateBackendKind {
    Sqlite,
    Jsonl,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopStateConfig {
    #[serde(default = "default_state_backend")]
    pub backend: StateBackendKind,
    #[serde(default = "default_state_path")]
    pub path: PathBuf,
}

impl Default for LoopStateConfig {
    fn default() -> Self {
        Self {
            backend: default_state_backend(),
            path: default_state_path(),
        }
    }
}

fn validate_prompt_source(prompt: Option<&PromptSource>, step_ctx: &str) -> Result<()> {
    let Some(prompt) = prompt else {
        return Ok(());
    };

    let source_count = usize::from(prompt.file.is_some()) + usize::from(prompt.template.is_some());
    if source_count == 0 {
        bail!("{step_ctx}: prompt requires either prompt.file or prompt.template");
    }
    if source_count > 1 {
        bail!("{step_ctx}: prompt.file and prompt.template are mutually exclusive");
    }
    Ok(())
}

fn default_entry_loop() -> String {
    "main".to_string()
}

fn default_delimiter() -> String {
    ",".to_string()
}

fn default_state_backend() -> StateBackendKind {
    StateBackendKind::Sqlite
}

fn default_state_path() -> PathBuf {
    PathBuf::from(".ralph/state.db")
}

#[cfg(test)]
mod tests {
    use super::{LoopConfig, ThinkLevel};

    fn load(raw: &str) -> anyhow::Result<LoopConfig> {
        let mut cfg: LoopConfig = toml::from_str(raw)?;
        cfg.normalize()?;
        cfg.validate()?;
        Ok(cfg)
    }

    #[test]
    fn valid_minimal_config() {
        let cfg = load(
            r#"
version = 1
name = "test"

[[loops]]
name = "main"
while.command = "true"

[[loops.steps]]
id = "a"
kind = "command"
run = "echo hi"
"#,
        )
        .expect("valid config");

        assert_eq!(cfg.entry_loop, "main");
        assert_eq!(cfg.loops.len(), 1);
    }

    #[test]
    fn rejects_unknown_entry_loop() {
        let error = load(
            r#"
version = 1
name = "test"
entry_loop = "x"

[[loops]]
name = "main"
while.command = "true"
"#,
        )
        .expect_err("must fail");

        assert!(error.to_string().contains("entry_loop"));
    }

    #[test]
    fn rejects_loop_cycles() {
        let error = load(
            r#"
version = 1
name = "test"

[[loops]]
name = "main"
while.command = "true"

[[loops.steps]]
id = "x"
kind = "loop"
loop = "nested"

[[loops]]
name = "nested"
while.command = "true"

[[loops.steps]]
id = "y"
kind = "loop"
loop = "main"
"#,
        )
        .expect_err("cycle must fail");

        assert!(error.to_string().contains("cycle"));
    }

    #[test]
    fn rejects_nonexclusive_prompt_source() {
        let error = load(
            r#"
version = 1
name = "test"

[[loops]]
name = "main"
while.command = "true"

[[loops.steps]]
id = "agent"
kind = "agent"
prompt.file = "a.md"
prompt.template = "{{x}}"
"#,
        )
        .expect_err("must fail");

        assert!(error.to_string().contains("mutually exclusive"));
    }

    #[test]
    fn think_level_xhigh_maps_to_effort() {
        assert_eq!(ThinkLevel::Xhigh.as_effort(), "xhigh");
    }
}
