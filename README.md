# ralphd

Rust orchestrator for deterministic multi-thread Codex app-server workflows.

## Workflow

1. Initialize project files:
```bash
cargo run -- init
```
This creates `prd.json`, `progress.md`, `prompt.txt`, and `ralphd.toml` if missing.

2. Fill `prd.json` milestones/tasks:
```json
{
  "milestones": [
    {
      "description": "<description>",
      "finished": false,
      "tasks": [
        {
          "short_name": "<short_name>",
          "description": "<description>",
          "success_criteria": "<success_criteria>",
          "finished": false
        }
      ]
    }
  ]
}
```

3. Run orchestration:
```bash
cargo run -- run --max-iterations 3
```

For each iteration, `ralphd`:
- picks the first incomplete milestone and all incomplete tasks in it
- creates per-task branch/worktree:
  - branch: `task/M<milestone_idx>_T<task_idx>_<short_name>`
  - worktree: `worktree/M<milestone_idx>_T<task_idx>_<short_name>`
- starts one Codex app-server thread per task with prompt metadata appended to `prompt.txt`
- retries a task when no events arrive for `idle_timeout_secs` (default `300`) up to `retry_limit` (default `3`)
- merges finished task branches into current branch
- if merge conflicts occur, starts a dedicated conflict-resolver Codex thread and repeats merge/resolve until clean
- removes merged worktrees and branches
- checks account rate limits after each iteration and halts if monitored windows hit threshold

Run stops when all milestones are complete or iteration limit is reached.

## Config

`ralphd.toml` defaults:

```toml
[codex]
agent_model = "gpt-5.3-codex"
merge_resolver_model = "gpt-5.3-codex-spark"
idle_timeout_secs = 300
retry_limit = 3

[limits]
halt_percent = 80.0
windows_mins = [300, 10080] # 5h and weekly
```

## Logs and TUI

- Raw notification/request events are written to:
  - `logs/M<milestone_idx>_T<task_idx>_<datetime>.jsonl`
  - merge resolver logs: `logs/merge_M<milestone_idx>_iter<iteration>_<datetime>.jsonl`
- Live `ratatui` dashboard:
  - auto-split panes for active threads
  - per-thread rich event stream
  - iteration/milestone/task summary
  - usage snapshot (5h/weekly)
  - press `q` to close the dashboard view

Disable TUI:
```bash
cargo run -- run --no-tui
```

## Smoke test

```bash
cargo run -- codex-smoke --model gpt-5.3-codex --prompt "Summarize this repository."
```
