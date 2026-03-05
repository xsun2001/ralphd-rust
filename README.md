# ralphd

`ralphd` is a daemon/runtime + TUI for a generic Ralph loop.

Original Ralph pattern:

```bash
while :; do cat PROMPT.md | claude-code ; done
```

Generalized runtime model:

```python
while preprocess():
    for task in agentic_task_list:
        task()
```

Where each `task()` can be:

- a single coding agent run
- parallel coding agent runs from CSV rows
- a nested loop
- a normal shell command

## Conceptual examples

### `prd.json` multi-agent + merge loop

```python
while not_all_milestones_are_finished():
    parallel for i in task_count_in_current_milestone():
        cat builder_prompt.md | claude-code
    while not_all_branches_are_merged():
        cat merger_prompt.md | claude-code
```

### Auto arXiv filter + summarize

```python
while fetch_arXiv_paper_and_have_unprocessed_papers():
    cat prompt.md | claude-code
```

## Why this project exists

Design goals:

- remove built-in domain logic from the engine
- drive control flow and fan-out through shell command contracts
- keep prompt rendering strict and deterministic
- keep parallel fan-out deterministic across retries
- support live execution and historical replay

## Runtime model and config split

There are two config files with different responsibilities:

- `ralph-loop.toml`: project workflow and loop graph
- `ralphd.toml`: system/runtime defaults

Do not merge these two roles.

## CLI

### `run`

```bash
cargo run -- run --loop-config ralph-loop.toml --config ralphd.toml
```

Flags:

- `--no-tui`: run without the live dashboard
- `--yolo`: pass danger-full-access to Codex app-server

### `view`

```bash
cargo run -- view --loop-config ralph-loop.toml
```

Flags:

- `--run-id <id>`: replay a specific run
- `--no-tui`: print persisted events to stdout

Without `--run-id`, `view` opens a historical run selector in TUI mode.

## `ralph-loop.toml` schema

Top-level:

```toml
version = 1
name = "general-ralph-loop"
max_iterations = 0 # 0 = unlimited
entry_loop = "main" # optional, defaults to "main"

[state]
backend = "sqlite" # sqlite | jsonl
path = ".ralph/state.db"
```

## Loop contract

Config contains an array of loops: `[[loops]]`.

- each loop must have a unique `name`
- `entry_loop` points to the loop where execution starts
- nested loops reference target loop names

Each loop has `while.command`:

- exit `0`: continue loop iteration
- non-zero exit: stop loop normally
- timeout/signal/spawn error: fail-fast

Example:

```toml
[[loops]]
name = "main"
while.command = "./scripts/loop_continue.sh"
while.shell = "bash"
# while.timeout_secs is optional
```

## Step kinds

Supported step kinds:

- `agent`
- `command`
- `loop`
- `parallel_agents`

### `agent`

```toml
[[loops.steps]]
id = "single-task"
kind = "agent"
model = "gpt-5.3-codex"
think_level = "high" # low | medium | high | xhigh
cwd = "." # optional
prompt.file = "prompt.md"
```

`think_level` maps directly to Codex `effort`.

### `command`

```toml
[[loops.steps]]
id = "fetch-arxiv"
kind = "command"
run = "python scripts/fetch_arxiv.py"
# timeout_secs is optional
cwd = "." # optional
```

`command` is fail-fast:

- exit `0`: success
- non-zero exit: run fails
- timeout/signal/spawn error: run fails

### `loop` (nested)

```toml
[[loops.steps]]
id = "merge-loop"
kind = "loop"
loop = "merge-loop"
cwd = "." # optional
```

### `parallel_agents` (CSV fan-out)

```toml
[[loops.steps]]
id = "price-workers"
kind = "parallel_agents"
# max_parallel is optional (defaults to full fan-out for the iteration)
# model is optional (falls back to ralphd.toml default_model)
# think_level is optional (falls back to ralphd.toml default_effort)
think_level = "xhigh"
cwd = "." # optional

source.command = "jq -r '.[] | [.id, .name, .price] | @csv' data/products.json"
# source.timeout_secs is optional
source.csv.has_header = false
source.csv.columns = ["id", "name", "price"]
source.csv.delimiter = ","

prompt.template = """
Worker {{sub_agent.index1}}/{{sub_agent.count}}.
Product id={{args.id}}, name={{args.name}}, price={{args.price}}.
"""
```

## Strict prompt rendering (`mustache_v1` style)

Reserved variables:

- `run.id`
- `iteration`
- `step.id`
- `sub_agent.count`
- `sub_agent.index0`
- `sub_agent.index1`
- `sub_agent.id`
- `args.*`

Rules:

- unknown/missing variables fail fast
- prompt source must be exactly one of `prompt.file` or `prompt.template`
- `args` is the unified row payload for fan-out prompts

## Deterministic parallel fan-out and frozen manifest

For each `parallel_agents` step iteration:

1. run `source.command` once
2. parse CSV once
3. persist a frozen manifest
4. launch sub-agents from the frozen rows only

Deterministic sub-agent ID:

`<step_id>-i<iteration>-a<index0>`

Example manifest shape:

```json
{
  "run_id": "20260305T120102Z",
  "iteration": 4,
  "step_id": "price-workers",
  "sub_agent_count": 3,
  "agents": [
    {"index0":0,"index1":1,"id":"price-workers-i4-a0","args":{"id":"P1","name":"A","price":"9.99"}},
    {"index0":1,"index1":2,"id":"price-workers-i4-a1","args":{"id":"P2","name":"B","price":"19.99"}},
    {"index0":2,"index1":3,"id":"price-workers-i4-a2","args":{"id":"P3","name":"C","price":"29.99"}}
  ]
}
```

Zero rows is valid and treated as no-op success.

## Validation rules

`ralph-loop.toml` validation enforces:

- supported `version`
- unique `loops[*].name`
- existing `entry_loop`
- unique `steps[*].id` within each loop
- non-empty `while.command`
- valid nested loop references
- cycle detection in nested loop graph
- required fields by step kind
- prompt source exclusivity
- non-empty `parallel_agents.source.command`
- `model` / `think_level` only on `agent` or `parallel_agents`

## State backends

v1 supports both:

- `sqlite`
- `jsonl`

Both store equivalent logical data:

- run metadata
- canonical event stream
- frozen manifests

Replay works with either backend.

## Event model and observability

Live UI and replay UI consume the same persisted event schema, including:

- run start/completion/failure
- loop iteration + while checks
- step lifecycle
- command lifecycle and outputs (including `while` checks)
- agent lifecycle/notifications
- parallel manifest + sub-agent lifecycle

## TUI

Conceptual layout:

```text
┌───────────────────────────────────────────┐
│General information                        │
└───────────────────────────────────────────┘
┌───────────────────────────────────────────┐
│ subagent windows grid                     │
└───────────────────────────────────────────┘
┌───────────────────────────────────────────┐
│Flow information + selected detail         │
└───────────────────────────────────────────┘
```

Live/replay TUI features:

- sub-agent window grid
- scrollable/selectable flow panel
- linked detail view for selected flow entry
- command and reasoning running states shown with `throbber-widgets-tui`
- `tui-scrollview`-based scrolling
- command logs include while-related commands

Replay controls:

- `space`: play/pause
- `n`: single-step event
- `g` / `G`: jump to start/end
- `Tab`: switch flow/detail focus
- `q`: quit

## Locked behavior clarifications

- runtime execution is generic loop execution from `ralph-loop.toml`
- `think_level` maps to Codex `effort`
- prompt row payload is `args`
- while command errors are fail-fast
- command step failures are fail-fast
- modes are only `run` and `view`
- per-step `cwd` override is supported

## `ralphd.toml` (system config)

Default:

```toml
[codex]
default_model = "gpt-5.3-codex"
default_effort = "medium"
idle_timeout_secs = 300
retry_limit = 0
```

## Full workflow example (PRD builder + merge loop)

This mirrors the project-building workflow described in the proposal.

```toml
version = 1
name = "readme-project-build-loop"
max_iterations = 0
entry_loop = "main"

[[loops]]
name = "main"
while.command = "jq -e '[.milestones[] | select((.finished | not) and (([.tasks[]? | select(.finished | not)] | length) > 0))] | length > 0' prd.json >/dev/null"
while.shell = "bash"
# while.timeout_secs optional

[[loops.steps]]
id = "builder-parallel"
kind = "parallel_agents"
# model optional
# think_level optional
source.command = """
jq -r '
  .milestones
  | to_entries
  | map(select((.value.finished | not) and any(.value.tasks[]?; .finished | not)))
  | first as $m
  | $m.value.tasks
  | to_entries[]
  | select(.value.finished | not)
  | [
      ($m.key + 1),
      $m.value.description,
      (.key + 1),
      .value.short_name,
      .value.description,
      .value.success_criteria
    ]
  | @csv
' prd.json
"""
# source.timeout_secs optional
source.csv.has_header = false
source.csv.columns = [
  "milestone_idx",
  "milestone_description",
  "task_idx",
  "task_short_name",
  "task_description",
  "task_success_criteria"
]
source.csv.delimiter = ","

prompt.template = """
# Builder Agent

You are worker {{sub_agent.index1}}/{{sub_agent.count}}.

## Assigned task
- milestone_idx: {{args.milestone_idx}}
- milestone_description: {{args.milestone_description}}
- task_idx: {{args.task_idx}}
- task_short_name: {{args.task_short_name}}
- task_description: {{args.task_description}}
- task_success_criteria: {{args.task_success_criteria}}
"""

[[loops.steps]]
id = "run-merge-loop"
kind = "loop"
loop = "merge-loop"

[[loops]]
name = "merge-loop"
while.command = "git for-each-ref --format='%(refname:short)' refs/heads/task/ | grep -q ."
while.shell = "bash"
# while.timeout_secs optional

[[loops.steps]]
id = "merge-once"
kind = "agent"
think_level = "medium"
prompt.file = "merger_prompt.md"
```

## Additional templates

See:

- `docs/ralph-loop.example.toml`
- `docs/ralph-loop.readme-workflow.toml`
- `examples/prd-multiagent-worktree`

## Notes

- In the PRD workflow, fan-out count is implicit: number of rows returned by `source.command`.
- `sub_agent.count` is therefore stable and equal to frozen manifest row count.
- If fields may contain commas/newlines/quotes, keep using `@csv`; runtime parsing is RFC-compliant.
