# Forkeep Reference: Operations and Configuration

- [Task lifecycle and delegation](#task-lifecycle-and-delegation)
  - [Worktrees, naming, and edit guards](#worktrees-naming-and-edit-guards)
  - [Waiting, bounded reports, and takeover](#waiting-bounded-reports-and-takeover)
  - [Steering, promoting, and retrying](#steering-promoting-and-retrying)
- [Inspecting logs](#inspecting-logs)
- [Recovery and cleanup](#recovery-and-cleanup)
- [Local state and configuration](#local-state-and-configuration)
  - [Default config.json](#default-configjson)
  - [Configuration fields](#configuration-fields)
  - [writable_dirs and protected host trees](#writable_dirs-and-protected-host-trees)
  - [idle_timeout_sec and tool-aware watchdog](#idle_timeout_sec-and-tool-aware-watchdog)
  - [Per-agent binaries and Codex MCP pruning](#per-agent-binaries-and-codex-mcp-pruning)
  - [Applying changes](#applying-changes)

## Task lifecycle and delegation

Write a brief with the goal, editable scope, constraints, and verification steps to an absolute path. `send`, `retry`, `diff`, and `close` address a task by `task_id` or partner name; `wait` accepts dispatch IDs, task IDs, or partner names; `logs` and `stop` take a `dispatch_id`:

```bash
forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
forkeep wait coder --json
forkeep diff --task coder
forkeep send --task coder --body-file /tmp/fix.md --json
```

### Worktrees, naming, and edit guards

- **Defaults**: Tasks default to read-only (`--mode readonly`) in the current Git repository root (or the current directory outside Git). Read-only tasks always run in the current workspace (even if `--worktree new` is passed); only `--mode edit` defaults to (and can create) a new Git worktree (`--worktree new`) branched from `HEAD`.
- **Base ref and setup**: Use `--base-ref <branch>` to branch from a different ref and `--setup-cmd "<cmd>"` to initialize a newly created worktree (failed setup rolls back both the worktree and branch). Uncommitted changes remain untouched in the original checkout.
- **In-place edits**: Use `--mode edit --worktree current` for in-place edits. Only one edit task can run at a given workspace path by default; pass `--allow-shared-edit` only when deliberately partitioning disjoint modules/files (e.g., frontend and backend) across parallel workers on the same checkout. In-place edits outside Git also require `--allow-in-place-no-git`.
- **Partner sessions**: Use `--name <partner>` (e.g., `coder`, `reviewer`) for stable per-repository addressing. Pass `--reuse` to resume an existing dormant partner session or create it if absent. `wait`, `send`, `retry`, `diff`, and `close` accept either `task_id` or partner `name` (pass `--cwd <dir>` when addressing a name from outside its repository).

### Waiting, bounded reports, and takeover

- `wait` accepts dispatch IDs, task IDs, or partner names (`forkeep wait coder reviewer --any --json`). Pass `--any` to return as soon as any dispatch settles while parallel workers keep running.
- Its soft budget defaults to `180` seconds (pass `--budget-sec 600` for deep tasks). If `all_settled` is `false`, call `wait` again on only the remaining running IDs. Workers continue until completion, a manual `stop`, or their wall/idle timeout.
- Check `exec_status` (process execution result) and `work_outcome` (worker's reported outcome) separately. Workers end their response with an `OUTCOME:` line:
  - `done`: requested implementation or verification is complete. This is also the default when `exec_status` is `completed` and the final message is non-empty but has no recognized `OUTCOME:` line.
  - `findings_reported`: read-only review or research finished and findings were returned.
  - `needs_clarification`: worker stopped with a `QUESTION:` line; answer it with `forkeep send`.
  - `blocked`: worker could not proceed due to missing prerequisites, permissions, or conflicting requirements.
  - `unreported`: returned when `exec_status` is `running`, `timed_out`, `stopped`, `crashed`, or `start_failed`. A `completed` dispatch also returns `unreported` if the final message is empty. This includes cases where `forkeep` skips a stdout event larger than 16 MiB after the last parsed message.
- Responses whose summary exceeds 4 KiB are archived in full to `final_message.md` (`final_message_path` is included when the archive is written and verified), and `changed_files` in `WorkerReport` is capped at 30 entries (`changed_files_total` is included when truncated; use `forkeep diff --task <id|name> --stat --json` for the complete `changed_files` list, while patch output from `forkeep diff` is capped at 64 KiB).
- `ps --json` is compact by default (omitting embedded `report` payloads while including live `recent_actions` for running workers). Pass `--verbose` to include full latest reports, or call `forkeep wait <name> --json` to inspect one task's latest report.
- `wait` and `ps --json` include `resume_command` once a task is `dormant` (with no active dispatch), its workspace exists, and a session is bound, so a human can open it in the native interactive CLI. While a task is still running, wait for it to settle or run `forkeep stop <dispatch_id>` (checking `confirmed=true`) before taking over.

### Steering, promoting, and retrying

- For `needs_clarification`, answer the `QUESTION:` using `send`.
- Use `send --task <id|name> --interrupt --body-file <file>` to stop an in-flight turn (waiting for process-group termination) and resume the same session; if relaunch fails after the stop completes, inspect `forkeep ps --cwd . --open --json` and `next_steps`.
- Use `send --task <id|name> --promote-edit --body-file <file>` to upgrade a `readonly` Git task to `edit` (`workspace_write`) while reusing the same session in its existing workspace (for a repo-root read-only task, this edits the primary checkout in place rather than creating a new worktree).
- A resumed worker receives a notice if the previous turn was interrupted or the task was promoted. In Git workspaces, automatic change notices rely on a best-effort comparison of Git snapshots (`HEAD` and a hash of dirty files covering up to the first 1 MiB of each file).
- `retry` starts a fresh session in the same workspace while preserving the task's sandbox policy. After 3 consecutive infrastructure failures, `retry` halts with `retry_circuit_open` until logs are inspected and `--force` is passed explicitly. Both `send` and `retry` return a new dispatch ID.
- For a fresh Codex session (CLI `0.180.0+`), use `--service-tier <id>` on `spawn` or `retry`. Forkeep accepts `default`, `fast`, `priority`, `flex` and any additional tier ID advertised for the selected `--model`. Check `supported_service_tiers` with `forkeep models --agent codex --refresh --json`. Forkeep reports the override as `resolved_service_tier`.
- Omit the flag on a new task to use the Codex configuration. A same-agent `retry` inherits the previous dispatch's tier override, even if you change models. After one or more `send` follow-ups, `retry` inherits the override set when the session began. Use `--service-tier default` to request the default tier explicitly. Switching agents clears the override. `send` and `spawn --reuse` with a bound session cannot set a tier because `codex exec resume` does not accept the flag.

## Inspecting logs

```bash
forkeep logs "$dispatch_id" --cursor 0 --limit 50 --json
forkeep logs "$dispatch_id" --raw
forkeep logs "$dispatch_id" -f --json
```

A page contains normalized events or, with `--raw`, raw stdout lines. Advance using `result.next_cursor` while `result.has_more` is `true`. Default page size is `50` (maximum `200`). Following with `-f` replays normalized events and streams new ones until the dispatch settles. In follow mode, `--json` emits one event per line; other JSON commands return an `ok` envelope with `result` or `error`.

## Recovery and cleanup

```bash
forkeep ps --cwd . --open
forkeep stop "$dispatch_id"
forkeep retry --task coder --spec-file /tmp/retry.md --json
forkeep close --task coder --cleanup-worktree
forkeep close --older-than 24h --cwd . --readonly-only --dry-run
forkeep close --missing-workspace --dry-run
forkeep gc --dry-run
forkeep gc --artifacts --older-than 7d --dry-run
forkeep daemon status
```

- `stop` targets a dispatch's POSIX process group and exits non-zero if `confirmed` is `false`. Check `confirmed` before reusing the workspace, and wait for the last dispatch to settle before closing.
- Closing is permanent. `--cleanup-worktree` refuses dirty worktrees and unmerged commits by default.
- By default, bulk `close` permanently closes `dormant` in-place (`--worktree current`) tasks across all repositories (both `readonly` and `edit`). `--cwd .` scopes `--older-than` to the current repository, and combining `--older-than` with `--missing-workspace` requires both conditions to match.
- Review `forkeep gc --dry-run` before running `gc`. Close `current` tasks with `close --older-than` and `new_worktree` tasks with `close` or worktree `gc`.
- `forkeep gc --artifacts [--older-than <dur>] [--dry-run]` removes `raw.stdout.log`, `raw.stderr.log`, and `events.ndjson` for terminal dispatches of `closed` tasks across all repositories (default `24h` since dispatch completion, independent of `worktree_ttl_hours`; use `0` or `0s`/`0m`/`0h`/`0d` for immediate cleanup).
- Artifact cleanup preserves `final_message.md` and `prompt.txt`, but raw logs cannot be recovered once deleted (including truncated stderr pointers and dispatches without `final_message.md`, such as `>16 MiB` stdout events). Automation should inspect `result.items[].action` under `--json` even on exit `0`.

## Local state and configuration

`FORKEEP_HOME` defaults to `~/.forkeep` and contains `config.json` (optional), `state.db`, `worktrees/`, and `dispatches/<dispatch_id>/` (prompt, stdout, stderr, normalized events, and archived `final_message.md`). Use `FORKEEP_SOCK` to override the Unix socket path. Worker nesting starts at depth `0`, and nested spawns read `FORKEEP_DEPTH` from the environment.

### Default `config.json`

```json
{
  "max_depth": 2,
  "wall_timeout_sec": 2400,
  "idle_timeout_sec": 300,
  "default_wait_budget_sec": 180,
  "daemon_idle_shutdown_sec": 1800,
  "worktree_ttl_hours": 24,
  "model_cache_ttl_sec": 3600,
  "allow_full_access": false,
  "writable_dirs": [],
  "agents": {
    "codex": { "binary": "codex", "disable_mcp": true },
    "agy": { "binary": "agy" },
    "claude": { "binary": "claude" },
    "cursor": { "binary": "agent" }
  }
}
```

### Configuration fields

| Field | Default | Description |
| --- | --- | --- |
| `max_depth` | `2` | Maximum allowed worker nesting depth (`FORKEEP_DEPTH`). |
| `wall_timeout_sec` | `2400` | Awake time limit in seconds from worker launch to turn completion, followed by a separate 30-second teardown grace period. |
| `idle_timeout_sec` | `300` | Maximum awake time without activity in seconds (`0` disables idle checks, minimum non-zero value is `10`). |
| `default_wait_budget_sec` | `180` | Default soft wait budget for `forkeep wait`. |
| `daemon_idle_shutdown_sec` | `1800` | Idle seconds before the background daemon shuts down automatically. |
| `worktree_ttl_hours` | `24` | Expiration threshold in hours used by worktree `forkeep gc` (`1` to `87600`; `null` and values below `1` are rejected). |
| `model_cache_ttl_sec` | `3600` | In-memory model cache lifetime in seconds. `--refresh` bypasses the cache to re-probe providers that support live model discovery. Claude returns static aliases. If a live refresh fails and cached models exist, `forkeep` returns them with `result.warnings`. |
| `allow_full_access` | `false` | Gate for permitting `full_access` sandbox mode. |
| `writable_dirs` | `[]` | Extra host build/cache directories granted write access under `workspace_write`. |
| `agents.<id>.binary` | provider default | Command on `PATH`, absolute path, or `~/`-prefixed path for that provider CLI. |
| `agents.codex.disable_mcp` | `true` | Disable plugins, apps, and workspace MCP servers on Codex turns. |

### `writable_dirs` and protected host trees

Set `writable_dirs` to narrow build or cache directories (such as `~/.m2/repository`, `~/.cargo/registry`, `~/.cargo/git`, `~/Library/Caches/go-build`, or `~/.gradle` for Gradle wrapper/cache builds when a tool home also stores credentials or scripts).

- `codex`, `agy`, and `cursor` receive existing directories only under `workspace_write`; missing directories are skipped (`claude` does not consume `writable_dirs`).
- On fresh and resumed Codex `workspace_write` turns, `forkeep` explicitly sets `sandbox_workspace_write.writable_roots` (including `[]` when empty), overriding `writable_roots` in `~/.codex/config.toml` so changes and removals take effect on resume.
- `forkeep` rejects `/` and `$HOME`, and protects custom `FORKEEP_HOME` / `CODEX_HOME`, config symlink targets, and host/agent trees including `~/.forkeep`, `~/.codex`, `~/.gemini`, `~/.claude`, `~/.cursor`, `~/.ssh`, `~/.gnupg`, and `~/.aws`.

### `idle_timeout_sec` and tool-aware watchdog

- Both timeouts use the monotonic clock on macOS and Linux. OS sleep does not count toward either timeout or reset the idle window.
- `ps` and `wait` use Unix wall-clock timestamps for elapsed and idle time (`elapsed_sec`, `last_activity_age_sec` in `wait --json`), so the display may include OS sleep and miss watchdog idle resets from raw pipe reads that produce no normalized events.
- Set `idle_timeout_sec` to `0` to disable idle timeouts, or to at least `10` seconds (default `300`). Override per dispatch with `--idle-timeout` on `spawn`, `send`, or `retry`.
- `forkeep` pauses idle checks while tracked Codex or agy tool calls run and starts a fresh idle window when the last tool call finishes. Wall timeout and manual `stop` remain active.
- **Upgrade note**: `idle_timeout_sec: 0` and `--idle-timeout 0` disable idle checks instead of falling back to `300` / inheriting config, and values between `1` and `9` (or negative values) are rejected.

### Per-agent binaries and Codex MCP pruning

- `agents.<id>.binary` accepts a command on `PATH`, an absolute path, or a path starting with `~/`.
- By default, `agents.codex.disable_mcp` is `true`: `forkeep` disables plugins and apps, lists MCP servers in the task workspace via `codex mcp list --json`, and disables each server for that turn. If the probe fails, the turn cannot start. Set `disable_mcp` to `false` if you need MCP or use an older Codex CLI without `codex mcp list --json`.

### Applying changes

After upgrading the binary or editing `~/.forkeep/config.json`, run:

```bash
forkeep daemon restart
forkeep doctor
```
