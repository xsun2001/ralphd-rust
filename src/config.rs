use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_CONFIG_FILE: &str = "ralphd.toml";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RalphdConfig {
    pub codex: CodexRuntimeConfig,
}

impl RalphdConfig {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let path = path.unwrap_or_else(|| Path::new(DEFAULT_CONFIG_FILE));
        if !path.exists() {
            return Ok(Self::default());
        }

        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed reading config file `{}`", path.display()))?;
        let config: Self = toml::from_str(&raw)
            .with_context(|| format!("invalid TOML in `{}`", path.display()))?;
        Ok(config)
    }

    pub fn write_default(path: Option<&Path>) -> Result<PathBuf> {
        let path = path.unwrap_or_else(|| Path::new(DEFAULT_CONFIG_FILE));
        if path.exists() {
            return Ok(path.to_path_buf());
        }

        let default_text = toml::to_string_pretty(&Self::default())
            .context("failed serializing default config")?;
        fs::write(path, default_text)
            .with_context(|| format!("failed writing config file `{}`", path.display()))?;
        Ok(path.to_path_buf())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CodexRuntimeConfig {
    pub default_model: String,
    pub default_effort: String,
    pub idle_timeout_secs: u64,
    pub retry_limit: usize,
}

impl CodexRuntimeConfig {
    pub fn normalized_effort(&self) -> &str {
        match self.default_effort.as_str() {
            "low" | "medium" | "high" => &self.default_effort,
            _ => "medium",
        }
    }
}

impl Default for CodexRuntimeConfig {
    fn default() -> Self {
        Self {
            default_model: "gpt-5.3-codex".to_string(),
            default_effort: "medium".to_string(),
            idle_timeout_secs: 300,
            retry_limit: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RalphdConfig;

    #[test]
    fn defaults_match_runtime_expectations() {
        let cfg = RalphdConfig::default();
        assert_eq!(cfg.codex.default_model, "gpt-5.3-codex");
        assert_eq!(cfg.codex.normalized_effort(), "medium");
        assert_eq!(cfg.codex.idle_timeout_secs, 300);
        assert_eq!(cfg.codex.retry_limit, 0);
    }
}
