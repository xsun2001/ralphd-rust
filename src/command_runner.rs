use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::time::timeout;

const DEFAULT_SHELL: &str = "bash";

#[derive(Debug, Clone)]
pub struct CommandRunRequest {
    pub command: String,
    pub shell: Option<String>,
    pub timeout_secs: Option<u64>,
    pub cwd: Option<std::path::PathBuf>,
    pub stdin: Option<Vec<u8>>,
}

impl CommandRunRequest {
    pub fn new(command: String) -> Self {
        Self {
            command,
            shell: None,
            timeout_secs: None,
            cwd: None,
            stdin: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CommandRunResult {
    pub success: bool,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub duration_ms: u128,
}

pub async fn run_command(request: CommandRunRequest, base_cwd: &Path) -> Result<CommandRunResult> {
    let shell = request.shell.as_deref().unwrap_or(DEFAULT_SHELL);
    let cwd = request.cwd.as_deref().unwrap_or(base_cwd);

    let mut command = Command::new(shell);
    command
        .arg("-lc")
        .arg(&request.command)
        .current_dir(cwd)
        .kill_on_drop(true);

    if request.stdin.is_some() {
        command.stdin(std::process::Stdio::piped());
    }
    command.stdout(std::process::Stdio::piped());
    command.stderr(std::process::Stdio::piped());

    let start = Instant::now();
    let mut child = command.spawn().with_context(|| {
        format!(
            "failed spawning command `{}` with shell `{}`",
            request.command, shell
        )
    })?;

    if let Some(stdin) = request.stdin {
        let mut pipe = child
            .stdin
            .take()
            .context("failed taking child stdin for command")?;
        pipe.write_all(&stdin)
            .await
            .context("failed writing command stdin")?;
        pipe.shutdown()
            .await
            .context("failed closing command stdin")?;
    }

    let output = if let Some(timeout_secs) = request.timeout_secs {
        match timeout(Duration::from_secs(timeout_secs), child.wait_with_output()).await {
            Ok(wait_result) => wait_result.context("failed waiting for command output")?,
            Err(_) => {
                bail!(
                    "command timed out after {}s: `{}`",
                    timeout_secs,
                    request.command
                );
            }
        }
    } else {
        child
            .wait_with_output()
            .await
            .context("failed waiting for command output")?
    };

    let duration_ms = start.elapsed().as_millis();
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let exit_code = output.status.code();

    if output.status.code().is_none() && !output.status.success() {
        bail!("command terminated by signal: `{}`", request.command);
    }

    Ok(CommandRunResult {
        success: output.status.success(),
        exit_code,
        stdout,
        stderr,
        duration_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::{CommandRunRequest, run_command};

    #[tokio::test]
    async fn captures_non_zero_exit() {
        let request = CommandRunRequest::new("exit 3".to_string());
        let output = run_command(request, std::path::Path::new("."))
            .await
            .expect("command runs");
        assert!(!output.success);
        assert_eq!(output.exit_code, Some(3));
    }

    #[tokio::test]
    async fn enforces_timeout() {
        let mut request = CommandRunRequest::new("sleep 2".to_string());
        request.timeout_secs = Some(1);
        let err = run_command(request, std::path::Path::new("."))
            .await
            .expect_err("should timeout");
        assert!(err.to_string().contains("timed out"));
    }

    #[tokio::test]
    async fn supports_stdin_pipe() {
        let mut request = CommandRunRequest::new("cat".to_string());
        request.stdin = Some(b"hello\n".to_vec());
        let output = run_command(request, std::path::Path::new("."))
            .await
            .expect("command runs");
        assert!(output.success);
        assert_eq!(output.stdout, "hello\n");
    }
}
