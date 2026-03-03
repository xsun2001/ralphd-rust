use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use tokio::process::Command;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeOutcome {
    Merged,
    Conflict,
}

pub async fn ensure_has_commits(repo_root: &Path) -> Result<()> {
    let output = run_git(repo_root, &["rev-parse", "--verify", "HEAD"]).await?;
    if output.success {
        return Ok(());
    }
    bail!("repository has no commits; create an initial commit before running orchestration")
}

pub async fn current_branch(repo_root: &Path) -> Result<String> {
    let output = run_git(repo_root, &["branch", "--show-current"]).await?;
    if !output.success {
        bail!("failed reading current branch: {}", output.stderr.trim());
    }
    let branch = output.stdout.trim().to_string();
    if branch.is_empty() {
        bail!("not currently on a named branch");
    }
    Ok(branch)
}

pub async fn branch_exists(repo_root: &Path, branch: &str) -> Result<bool> {
    let output = run_git(
        repo_root,
        &["show-ref", "--verify", &format!("refs/heads/{branch}")],
    )
    .await?;
    Ok(output.success)
}

pub async fn create_worktree(
    repo_root: &Path,
    base_branch: &str,
    branch: &str,
    worktree: &Path,
) -> Result<()> {
    let worktree_path = worktree
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 worktree path"))?;
    let output = run_git(
        repo_root,
        &["worktree", "add", "-b", branch, worktree_path, base_branch],
    )
    .await?;
    if !output.success {
        bail!(
            "failed creating worktree `{}`: {}",
            worktree.display(),
            output.stderr.trim()
        );
    }
    Ok(())
}

pub async fn remove_worktree(repo_root: &Path, worktree: &Path) -> Result<()> {
    let worktree_path = worktree
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("invalid UTF-8 worktree path"))?;
    let output = run_git(repo_root, &["worktree", "remove", "--force", worktree_path]).await?;
    if !output.success {
        bail!(
            "failed removing worktree `{}`: {}",
            worktree.display(),
            output.stderr.trim()
        );
    }
    Ok(())
}

pub async fn delete_branch(repo_root: &Path, branch: &str) -> Result<()> {
    let output = run_git(repo_root, &["branch", "-d", branch]).await?;
    if !output.success {
        bail!(
            "failed deleting branch `{branch}`: {}",
            output.stderr.trim()
        );
    }
    Ok(())
}

pub async fn delete_branch_force(repo_root: &Path, branch: &str) -> Result<()> {
    let output = run_git(repo_root, &["branch", "-D", branch]).await?;
    if !output.success {
        bail!(
            "failed force-deleting branch `{branch}`: {}",
            output.stderr.trim()
        );
    }
    Ok(())
}

pub async fn list_local_branches_with_prefix(
    repo_root: &Path,
    prefix: &str,
) -> Result<Vec<String>> {
    let ref_prefix = format!("refs/heads/{prefix}");
    let output = run_git(
        repo_root,
        &["for-each-ref", "--format=%(refname:short)", &ref_prefix],
    )
    .await?;
    if !output.success {
        bail!(
            "failed listing local branches with prefix `{prefix}`: {}",
            output.stderr.trim()
        );
    }
    Ok(output
        .stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToString::to_string)
        .collect())
}

pub async fn list_worktrees(repo_root: &Path) -> Result<Vec<GitWorktree>> {
    let output = run_git(repo_root, &["worktree", "list", "--porcelain"]).await?;
    if !output.success {
        bail!("failed listing git worktrees: {}", output.stderr.trim());
    }
    parse_worktree_list(&output.stdout)
}

pub async fn merge_branch(repo_root: &Path, branch: &str) -> Result<MergeOutcome> {
    let output = run_git(repo_root, &["merge", "--no-ff", "--no-edit", branch]).await?;
    if output.success {
        return Ok(MergeOutcome::Merged);
    }

    let conflicts = unresolved_conflicts(repo_root).await?;
    if conflicts.is_empty() {
        bail!("failed merging branch `{branch}`: {}", output.stderr.trim());
    }
    Ok(MergeOutcome::Conflict)
}

pub async fn unresolved_conflicts(repo_root: &Path) -> Result<Vec<String>> {
    let output = run_git(repo_root, &["diff", "--name-only", "--diff-filter=U"]).await?;
    if !output.success {
        bail!("failed checking merge conflicts: {}", output.stderr.trim());
    }
    let files = output
        .stdout
        .lines()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .map(ToString::to_string)
        .collect();
    Ok(files)
}

pub async fn finalize_merge_commit(repo_root: &Path) -> Result<()> {
    let output = run_git(repo_root, &["commit", "--no-edit"]).await?;
    if !output.success {
        bail!(
            "failed finalizing merge commit after conflict resolution: {}",
            output.stderr.trim()
        );
    }
    Ok(())
}

pub async fn merge_in_progress(repo_root: &Path) -> Result<bool> {
    let output = run_git(repo_root, &["rev-parse", "-q", "--verify", "MERGE_HEAD"]).await?;
    Ok(output.success)
}

pub async fn branch_merged_into_branch(
    repo_root: &Path,
    branch: &str,
    target_branch: &str,
) -> Result<bool> {
    if !branch_exists(repo_root, branch).await? {
        return Ok(false);
    }
    if !branch_exists(repo_root, target_branch).await? {
        bail!("target branch `{target_branch}` does not exist");
    }
    let output = run_git(
        repo_root,
        &["merge-base", "--is-ancestor", branch, target_branch],
    )
    .await?;
    if output.success {
        return Ok(true);
    }
    if output.stderr.trim().is_empty() {
        return Ok(false);
    }
    bail!(
        "failed checking whether branch `{branch}` is merged into `{target_branch}`: {}",
        output.stderr.trim()
    )
}

pub async fn run_git(repo_root: &Path, args: &[&str]) -> Result<GitCommandOutput> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(args)
        .output()
        .await
        .with_context(|| format!("failed running git {:?}", args))?;
    Ok(GitCommandOutput {
        success: output.status.success(),
        stdout: String::from_utf8_lossy(&output.stdout).to_string(),
        stderr: String::from_utf8_lossy(&output.stderr).to_string(),
    })
}

#[derive(Debug, Clone)]
pub struct GitCommandOutput {
    pub success: bool,
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug, Clone)]
pub struct GitWorktree {
    pub path: PathBuf,
    pub branch: Option<String>,
}

fn parse_worktree_list(raw: &str) -> Result<Vec<GitWorktree>> {
    let mut result = Vec::new();
    let mut current_path: Option<PathBuf> = None;
    let mut current_branch: Option<String> = None;

    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            if let Some(path) = current_path.take() {
                result.push(GitWorktree {
                    path,
                    branch: current_branch.take(),
                });
            }
            continue;
        }

        if let Some(path) = line.strip_prefix("worktree ") {
            current_path = Some(PathBuf::from(path));
            continue;
        }
        if let Some(branch_ref) = line.strip_prefix("branch refs/heads/") {
            current_branch = Some(branch_ref.to_string());
            continue;
        }
    }

    if let Some(path) = current_path.take() {
        result.push(GitWorktree {
            path,
            branch: current_branch.take(),
        });
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::parse_worktree_list;

    #[test]
    fn parses_worktree_porcelain() {
        let raw = "\
worktree /repo\n\
HEAD abc\n\
branch refs/heads/main\n\
\n\
worktree /repo/worktree/task_a\n\
HEAD def\n\
branch refs/heads/task/task_a\n\
";
        let parsed = parse_worktree_list(raw).expect("parse worktree list");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].branch.as_deref(), Some("main"));
        assert_eq!(parsed[1].branch.as_deref(), Some("task/task_a"));
    }
}
