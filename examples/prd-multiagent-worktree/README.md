# PRD Multi-Agent Worktree Example

This is a complete runnable example for `ralphd` using:

- `parallel_agents` for builder fan-out
- nested `loop` for merge phase
- PRD-driven task extraction

## Prerequisites

- `codex` CLI installed and authenticated
- `jq` available in PATH
- run from a git repository with at least one commit

## Run

From repository root:

```bash
cargo run -- run \
  --loop-config examples/prd-multiagent-worktree/ralph-loop.toml \
  --config examples/prd-multiagent-worktree/ralphd.toml
```

Optional:

- add `--no-tui` to disable live dashboard
- add `--yolo` if you want danger-full-access sandbox mode

## Replay

```bash
cargo run -- view --loop-config examples/prd-multiagent-worktree/ralph-loop.toml
```

## What this example does

1. Main loop checks whether there are unfinished PRD tasks.
2. Builder fan-out emits one CSV row per unfinished task in the first unfinished milestone.
3. One sub-agent is started per row using `args` payload and a dedicated worktree/branch strategy.
4. Nested merge loop runs while `task/*` branches exist and asks a merge agent to merge them.

`max_iterations = 1` is set in this example to keep demo runs bounded.
