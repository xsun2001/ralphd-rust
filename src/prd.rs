use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_PRD_FILE: &str = "prd.json";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct PrdDocument {
    pub milestones: Vec<Milestone>,
}

impl PrdDocument {
    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading PRD file `{}`", path.display()))?;
        let prd: Self = serde_json::from_str(&raw)
            .with_context(|| format!("invalid PRD JSON in `{}`", path.display()))?;
        Ok(prd)
    }

    pub fn write_pretty(&self, path: &Path) -> Result<()> {
        let raw = serde_json::to_string_pretty(self).context("failed serializing PRD JSON")?;
        fs::write(path, raw)
            .with_context(|| format!("failed writing PRD file `{}`", path.display()))
    }

    pub fn all_finished(&self) -> bool {
        self.milestones
            .iter()
            .all(|milestone| milestone.finished || milestone.tasks.iter().all(|task| task.finished))
    }

    pub fn first_incomplete_milestone_index(&self) -> Option<usize> {
        self.milestones.iter().position(|milestone| {
            !milestone.finished && milestone.tasks.iter().any(|task| !task.finished)
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Milestone {
    pub description: String,
    pub finished: bool,
    pub tasks: Vec<Task>,
}

impl Milestone {
    pub fn incomplete_task_indices(&self) -> Vec<usize> {
        self.tasks
            .iter()
            .enumerate()
            .filter_map(|(idx, task)| (!task.finished).then_some(idx))
            .collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Task {
    pub short_name: String,
    pub description: String,
    pub success_criteria: String,
    pub finished: bool,
}

#[cfg(test)]
mod tests {
    use super::{Milestone, PrdDocument, Task};

    #[test]
    fn finds_first_incomplete_milestone() {
        let prd = PrdDocument {
            milestones: vec![
                Milestone {
                    description: "A".into(),
                    finished: true,
                    tasks: vec![],
                },
                Milestone {
                    description: "B".into(),
                    finished: false,
                    tasks: vec![
                        Task {
                            short_name: "one".into(),
                            description: String::new(),
                            success_criteria: String::new(),
                            finished: true,
                        },
                        Task {
                            short_name: "two".into(),
                            description: String::new(),
                            success_criteria: String::new(),
                            finished: false,
                        },
                    ],
                },
            ],
        };
        assert_eq!(prd.first_incomplete_milestone_index(), Some(1));
    }

    #[test]
    fn milestone_incomplete_task_indices() {
        let milestone = Milestone {
            description: String::new(),
            finished: false,
            tasks: vec![
                Task {
                    short_name: String::new(),
                    description: String::new(),
                    success_criteria: String::new(),
                    finished: false,
                },
                Task {
                    short_name: String::new(),
                    description: String::new(),
                    success_criteria: String::new(),
                    finished: true,
                },
                Task {
                    short_name: String::new(),
                    description: String::new(),
                    success_criteria: String::new(),
                    finished: false,
                },
            ],
        };
        assert_eq!(milestone.incomplete_task_indices(), vec![0, 2]);
    }
}
