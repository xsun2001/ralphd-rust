use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_CONFIG_FILE: &str = "ralphd.toml";

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RalphdConfig {
    pub codex: CodexConfig,
    pub limits: LimitConfig,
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
pub struct CodexConfig {
    pub agent_model: String,
    pub merge_resolver_model: String,
    pub idle_timeout_secs: u64,
    pub retry_limit: usize,
}

impl Default for CodexConfig {
    fn default() -> Self {
        Self {
            agent_model: "gpt-5.3-codex".to_string(),
            merge_resolver_model: "gpt-5.3-codex-spark".to_string(),
            idle_timeout_secs: 300,
            retry_limit: 3,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitConfig {
    pub halt_percent: f64,
    pub windows_mins: Vec<u64>,
}

impl Default for LimitConfig {
    fn default() -> Self {
        Self {
            halt_percent: 80.0,
            windows_mins: vec![300, 10080],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RalphdConfig;

    #[test]
    fn default_config_has_required_values() {
        let cfg = RalphdConfig::default();
        assert_eq!(cfg.codex.agent_model, "gpt-5.3-codex");
        assert_eq!(cfg.codex.merge_resolver_model, "gpt-5.3-codex-spark");
        assert_eq!(cfg.codex.idle_timeout_secs, 300);
        assert_eq!(cfg.codex.retry_limit, 3);
        assert_eq!(cfg.limits.halt_percent, 80.0);
        assert_eq!(cfg.limits.windows_mins, vec![300, 10080]);
    }
}
