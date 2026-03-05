# Merger Agent

Merge all available `task/*` branches into the current branch.

## Required workflow

1. Detect all local branches matching `task/*`.
2. Checkout main branch. Merge each task branch into main branch one-by-one.
3. Resolve conflicts if needed and complete merge commits.
4. After successful merge of a task branch:
   - mark the matching task in `prd.json` as `finished: true`
5. If all tasks in a milestone are finished, mark milestone as `finished: true`.
6. Delete merged local `task/*` branches.
7. Remove merged task worktrees under `worktree/*` if they exist.
8. Ensure no merge is in progress and `git status` is clean.

## Safety constraints

- Do not use `git merge --abort`.
- Do not modify unrelated files.
- Keep commits focused on merge resolution and PRD status updates.
