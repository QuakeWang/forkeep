# Forkeep Reference: Operations and Configuration

- [Versions and diagnostics](#versions-and-diagnostics)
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

## Versions and diagnostics

`forkeep version`, `forkeep --version`, and `forkeep -v` print the CLI version without contacting the daemon. Use `forkeep version --json` for `result.version`. A link-time `-X github.com/QuakeWang/forkeep/internal/version.Version=...` override takes precedence over the Go module version. The module version, including Go 1.24+ pseudo-versions and any `+dirty` suffix, takes precedence over the VCS revision. Only when the module version is empty or `(devel)` does Forkeep use `0.1.0-dev+<revision>` (up to 12 revision characters) with a `-dirty` suffix for local changes. Without a revision it falls back to `0.1.0`.

`forkeep daemon status` checks the socket without starting the daemon. When the socket is absent or refuses connections it reports `stopped`; on permission, timeout, or protocol/health errors it exits non-zero and reports `unreachable` instead of `stopped`. `forkeep doctor` starts it on demand and checks agent CLIs and writable directories. Both commands compare `cli_version` with the running `daemon_version`. A mismatch sets `version_mismatch` to `true` and adds a restart hint to `next_steps`. Wait for active dispatches to finish, then run `forkeep daemon restart`. A version check never restarts the daemon automatically.

`forkeep doctor --json` includes a read-only `result.storage` summary across repositories. It checks only the log files eligible for the default 24-hour [artifact cleanup](#recovery-and-cleanup), without walking worktrees or dependency directories.

| Storage field | Meaning | Suggested preview in `next_steps` |
| --- | --- | --- |
| `dormant_tasks` | All dormant tasks, including edit tasks and isolated worktrees | At 20 or more, `forkeep close --older-than 24h --readonly-only --dry-run` previews a subset |
| `reclaimable_artifact_dispatches` | Dispatches with eligible logs on closed tasks | Included in the log cleanup preview |
| `reclaimable_artifact_bytes` | Combined size of those log files | At 50 MiB or more, `forkeep gc --artifacts --dry-run` |

## Task lifecycle and delegation

Write a brief with the goal, editable scope, constraints, and verification steps to an absolute path. `send`, `retry`, `diff`, and `close` address a task by `task_id` or partner name; `wait` accepts dispatch IDs, task IDs, or partner names; `logs` and `stop` take a `dispatch_id`:

```bash
forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
forkeep wait coder --json
forkeep diff --task coder
forkeep send --task coder --body-file /tmp/fix.md --json
```

If a natural-language model query contains conflicting effort tokens or a token conflicts with `--effort`, the command returns `effort_conflict` with `error.data.conflicting_efforts`. For an exact or parameterized model ID, an unsupported `--effort` returns `invalid_effort`. Check `error.data.supported_efforts` when available or run `forkeep models --agent <id> --json` to choose a supported effort.

### Worktrees, naming, and edit guards

- **Defaults**: Tasks default to `--mode readonly` at the Git repository root (current directory outside Git). Read-only tasks stay in the current workspace even with `--worktree new`. For strict readonly sandboxes, inline needed diffs, file lists, or search indexes in the brief. Do not assume shell or IDE search is available. Only `--mode edit` can create a new worktree and defaults to `--worktree new` branched from `HEAD`.
- **Base ref and setup** apply only to new isolated edit worktrees. Both `--base-ref <ref>` and `--setup-cmd "<cmd>"` are rejected for `--worktree current` or `--mode readonly`. Setup runs in the new checkout with `FORKEEP_SOURCE_ROOT` (original checkout), `FORKEEP_WORKTREE_PATH` (new checkout), `FORKEEP_TASK_ID` and `FORKEEP_BASE_COMMIT` (resolved commit ID). A failure reports the last 512 bytes of combined output. If rollback cannot verify ownership, it preserves the directory and reports its path. Uncommitted changes stay in the original checkout. Because linked worktree metadata points back to the source repository, strict sandboxes may block Git access. Run host-side Git preparation via `--setup-cmd` and keep commits and Git-dependent tests in the coordinator when needed.
- **Cleanup** preserves worktrees with ignored `.env` or `.env.*` files, or when that check fails. The scan excludes `node_modules` and `target`. Inspect the checkout before using `close --cleanup-worktree --discard-changes`. Even with discard, a nested registered worktree blocks removal. If a branch moves during deletion, inspect the retained branch after `partial_cleanup`.
- **Pending process cleanup** appears as `cleanup_pending` in `wait` and `ps`. A terminal report can arrive before all worker processes exit. Wait until the flag clears before starting another edit in that checkout.
- **In-place edits**: Use `--mode edit --worktree current` for in-place edits. Only one edit task can run at a given workspace path by default; pass `--allow-shared-edit` only when deliberately partitioning disjoint modules/files (e.g., frontend and backend) across parallel workers on the same checkout. In-place edits outside Git also require `--allow-in-place-no-git`.
- **Partner sessions**: Use `--name <partner>` (e.g., `coder`, `reviewer`) for stable per-repository addressing. Pass `--reuse` to resume an existing dormant partner session or create it if absent. `wait`, `send`, `retry`, `diff`, and `close` accept either `task_id` or partner `name` (pass `--cwd <dir>` when addressing a name from outside its repository).

### Waiting, bounded reports, and takeover

- `wait` accepts dispatch IDs, task IDs, or partner names (`forkeep wait coder reviewer --any --json`). Pass `--any` to return as soon as any dispatch settles while parallel workers keep running.
- Its soft budget defaults to `180` seconds (pass `--budget-sec 600` for deep tasks). If `all_settled` is `false`, call `wait` again on only the remaining running IDs. Workers continue until completion, a manual `stop`, or their wall/idle timeout.
- `wait --json` returns `wait_reason` as `all_settled` when all dispatches finish, `any_settled` when `--any` returns with some still running, or `budget_exhausted` when the wait budget expires first.
- On execution failures, `wait --json` and `ps --json` include `failure_kind` and `retryable`. The kinds `start_failed`, `timed_out`, and `process_crashed` count toward the retry limit. For `safety_policy` or `permission_denied`, `retryable` is false. Review the prompt or permissions before trying again.
- Check `exec_status` (process execution result) and `work_outcome` (worker's reported outcome) separately. Workers end their response with an `OUTCOME:` line (`outcome_source` records `explicit` vs `inferred`):
  - `done`: requested implementation or verification is complete. Forkeep infers `done` (`outcome_source: "inferred"`) when `exec_status` is `completed` and a real final answer lacks a recognized `OUTCOME:` line. Check the summary for early exit before accepting inferred `done`.
  - `findings_reported`: read-only review or research finished and findings were returned.
  - `needs_clarification`: worker stopped with a `QUESTION:` line; answer it with `forkeep send`.
  - `blocked`: worker could not proceed due to missing prerequisites, permissions, or conflicting requirements.
  - `unreported`: returned when `exec_status` is `running`, `timed_out`, `stopped`, `crashed`, or `start_failed`. A `completed` dispatch also returns `unreported` if the final message is empty, if the worker exited after emitting only progress/commentary text without a final answer or turn completion (partial text is preserved in `final_message.md`), if stdin delivery was truncated without clean completion, or if `forkeep` skipped an [oversized stdout line or normalized event](#inspecting-logs) after the last parsed message.
- Responses whose summary exceeds 4 KiB (or whose `QUESTION:` exceeds 1 KiB) are archived in full to `final_message.md` (`final_message_path` is included when the archive is written and verified), and `changed_files` in `WorkerReport` is capped at 30 entries (`changed_files_total` is included when truncated; use `forkeep diff --task <id|name> --stat --json` for the complete `changed_files` list, while patch output from `forkeep diff` is capped at 64 KiB).
- Edit reports include diff attribution and workspace diff status: `diff_scope` (`workspace_since_task_base` when computed against the task base, which includes pre-existing dirty files in a shared workspace), `diff_state` (`ok`, `partial`, `unavailable`, or `skipped`), `tool_edited_files` / `tool_edited_files_total` (repo-relative paths observed from structured provider file-change events, such as Codex `file_change` or Agy `edit_file`/`write_file`), and `edit_evidence` (`provider_events`, `partial`, or `unavailable`).
- `WorkerReport` and running `wait --json` items (where applicable) include `awake_duration_sec` (monotonic awake seconds excluding OS sleep), `stderr_lines`, `stall_warning_count`, `exit_signal`, and `output_incomplete`. Normalized events update live activity in `ps` (`latest_dispatch.last_activity_at`) and `wait` (`last_activity_age_sec`). Raw stdout/stderr reads and tool completions also update it, at most once per second.
- `ps --json` is compact by default (skipping `report` decoding while including bounded live `recent_actions` — up to 5 recent actions, <= 256 bytes each, <= 1 KiB serialized total — for running workers, also surfaced in `wait --json`). Pass `--verbose` to include full latest reports, or call `forkeep wait <name> --json` to inspect one task's latest report.
- `wait` and `ps --json` include `resume_command` once a task is `dormant` (with no active dispatch), its workspace exists, and a session is bound, so a human can open it in the native interactive CLI. While a task is still running, wait for it to settle or run `forkeep stop <dispatch_id>` (checking `confirmed=true`) before taking over.

### Steering, promoting, and retrying

- For `needs_clarification`, answer the `QUESTION:` using `send`.
- Use `send --task <id|name> --interrupt [--if-dispatch <dispatch_id>] --body-file <file>` to stop an in-flight turn (waiting for process-group termination) and resume the same session in a new dispatch—this is stop-and-resume, not live in-turn steering. Pass `--if-dispatch <dispatch_id>` to verify under the daemon's lifecycle lock that the task's active/latest dispatch still matches before stopping anything; if the dispatch already changed, `send` rejects with `active_dispatch_changed` (including the current dispatch ID in `error.data` and `next_steps`) without interrupting it. When an active dispatch is interrupted, the response includes `interrupted_dispatch_id`. If relaunch fails after the stop completes, inspect `forkeep ps --cwd . --open --json` and `next_steps`.
- Use `send --task <id|name> --promote-edit --body-file <file>` to upgrade a `readonly` Git task to `edit` (`workspace_write`) while reusing the same session in its existing workspace (for a repo-root read-only task, this edits the primary checkout in place rather than creating a new worktree).
- A resumed worker receives a notice if the previous turn was interrupted or the task was promoted. In Git workspaces, automatic change notices rely on a best-effort comparison of Git snapshots (`HEAD` and a bounded hash of up to 200 dirty files / 16 MiB total, covering up to the first 1 MiB of each file; capped snapshots invalidate conservatively so edits beyond the budget are not silently missed).
- `retry` starts a fresh session in the same workspace while preserving the task's sandbox policy. After 3 consecutive infrastructure failures, `retry` halts with `retry_circuit_open` until logs are inspected and `--force` is passed explicitly. Both `send` and `retry` return a new dispatch ID.
- For a fresh Codex session (CLI `0.180.0+`), use `--service-tier <id>` on `spawn` or `retry`. Forkeep accepts `default`, `fast`, `priority`, `flex` and any additional tier ID advertised for the selected `--model`. Check `supported_service_tiers` with `forkeep models --agent codex --refresh --json`. Forkeep reports the override as `resolved_service_tier`.
- Omit the flag on a new task to use the Codex configuration. A same-agent `retry` inherits the previous dispatch's tier override, even if you change models. After one or more `send` follow-ups, `retry` inherits the override set when the session began. Use `--service-tier default` to request the default tier explicitly. Switching agents clears the override. `send` and `spawn --reuse` with a bound session cannot set a tier because `codex exec resume` does not accept the flag.

## Inspecting logs

```bash
forkeep logs "$dispatch_id" --cursor 0 --limit 50 --json
forkeep logs "$dispatch_id" --raw
forkeep logs "$dispatch_id" --stderr
forkeep logs "$dispatch_id" -f --json
```

A page contains normalized events or, with `--raw` / `--stderr`, raw stdout / stderr lines (`--raw`, `--stderr`, and `-f` are mutually exclusive). Advance using `result.next_cursor` while `result.has_more` is `true`. Default page size is `50` (maximum `200`). Malformed lines in `events.ndjson` count toward the cursor and `malformed_lines`, so a page can advance without returning events.

Structured pages have a serialized event budget of about 64 KiB. If the first event exceeds the budget, the page advances past it and returns a preview with `preview_truncated: true` on the page and `truncated: true` on the event.

Forkeep parses stdout lines up to 16 MiB and allows up to 20 MiB per normalized event to accommodate metadata and JSON escaping. Larger inputs remain in `raw.stdout.log` but are skipped in both live output and `events.ndjson`. Existing archive lines larger than 20 MiB count as malformed.

For `--raw` and `--stderr`, each line and the combined line content per page are limited to 2 MiB after invalid UTF-8 is replaced. Oversized lines include a truncation notice and set `preview_truncated: true` on the page. The full stdout and stderr archives remain intact in `artifact_dir`.

When `incomplete_tail` is `true`, the cursor stops before a partial line. Retry from `next_cursor` even if `has_more` is `false`. Once the dispatch is terminal and its log writer has closed, the final line is consumed once even without a newline. Following with `-f` replays and streams full normalized events until the writer finishes. In follow mode, `--json` emits one event per line. Other JSON commands return an `ok` envelope with `result` or `error`.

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

- `stop` targets a dispatch's POSIX process group and exits non-zero if `confirmed` is `false`. When process exit is unconfirmed, text output reports `Stop requested; process exit unconfirmed ...` and both text and JSON include recovery `next_steps`. Check `confirmed` before reusing the workspace, and wait for the last dispatch to settle before closing.
- Closing is permanent. `--cleanup-worktree` refuses dirty worktrees and unmerged commits by default.
- By default, bulk `close` permanently closes `dormant` in-place (`--worktree current`) tasks across all repositories (both `readonly` and `edit`). `--cwd .` scopes `--older-than` to the current repository, and combining `--older-than` with `--missing-workspace` requires both conditions to match.
- Review `forkeep gc --dry-run` before running `gc`. Worktree age starts at the latest update to any task using the same physical worktree path, including `current` tasks and symlink aliases. Close `current` tasks with `close --older-than` and `new_worktree` tasks with `close` or worktree `gc`.
- `forkeep gc --artifacts [--older-than <dur>] [--dry-run]` removes `raw.stdout.log`, `raw.stderr.log`, and `events.ndjson` for terminal dispatches of `closed` tasks across all repositories (default `24h` since dispatch completion, independent of `worktree_ttl_hours`; use `0` or `0s`/`0m`/`0h`/`0d` for immediate cleanup).
- Artifact cleanup preserves `final_message.md` and `prompt.txt`, but raw logs cannot be recovered once deleted (including truncated stderr pointers and dispatches without `final_message.md`, such as `>16 MiB` stdout events). Automation should inspect `result.items[].action` under `--json` even on exit `0`.

## Local state and configuration

`FORKEEP_HOME` defaults to `~/.forkeep` and contains `config.json` (optional), `state.db`, `worktrees/`, and `dispatches/<dispatch_id>/` (prompt, stdout, stderr, normalized events, and archived `final_message.md`). Use `FORKEEP_SOCK` to override the Unix socket path. Worker nesting starts at depth `0`, and nested spawns read `FORKEEP_DEPTH` from the environment.

`state.db` uses SQLite schema version 1 (`v0.1.0+`). Opening a database created by a newer schema version fails closed and requires upgrading the Forkeep binary; pre-`v0.1.0` schema databases are unsupported and require a fresh `FORKEEP_HOME`.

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

Omit fields to keep their defaults. Forkeep rejects unknown keys, trailing JSON, and numeric fields outside the inclusive bounds below. Numeric fields must be integers and cannot be `null`, including `worktree_ttl_hours` and `idle_timeout_sec`.

| Field | Default | Description |
| --- | --- | --- |
| `max_depth` | `2` | Maximum worker nesting depth (`FORKEEP_DEPTH`), 1–10. |
| `wall_timeout_sec` | `2400` | 10–9223372036 awake seconds from launch to turn completion, followed by a separate 30-second teardown grace period. |
| `idle_timeout_sec` | `300` | 10–9223372036 awake seconds without activity, or 0 to disable idle checks. |
| `default_wait_budget_sec` | `180` | Soft budget for `forkeep wait`, 5–3600 seconds. |
| `daemon_idle_shutdown_sec` | `1800` | 10–9223372036 idle seconds before automatic daemon shutdown, or 0 to disable it. |
| `worktree_ttl_hours` | `24` | Worktree expiration threshold for `forkeep gc`, 1–87600 hours. |
| `model_cache_ttl_sec` | `3600` | In-memory model cache lifetime, 1–9223372036 seconds. `--refresh` bypasses the cache to re-probe providers that support live model discovery. Claude returns static aliases. Incomplete or failed probes never overwrite a cached catalog; if a live refresh fails and cached models exist, `forkeep` returns them with `result.warnings`. When no cached catalog is available and live discovery fails, model resolution returns `model_catalog_unavailable` instead of `model_not_found`. |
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
- `ps` and `wait` use Unix wall time for [live activity](#waiting-bounded-reports-and-takeover), as does `wait --json` for `elapsed_sec`. Both may include OS sleep.
- `spawn`, `send`, and `retry` accept per-dispatch `--wall-timeout` and `--idle-timeout` values in seconds. An explicit `--idle-timeout` takes precedence over configuration. Both `--idle-timeout 0` and `idle_timeout_sec` set to `0` disable idle checks.
- With `persistent` effort, an idle configuration of 300 seconds, and no `--idle-timeout`, the supervisor logs a `stall_warning` after 300 idle seconds and stops the worker after 900. It warns once per idle period. A different configured timeout or any explicit override, including `--idle-timeout 300`, bypasses both special defaults.
- The supervisor logs the applied limits at launch. `ps --json` exposes `effective_wall_timeout_sec` and `effective_idle_timeout_sec` on each `latest_dispatch`, and `wait --json` includes them in `dispatches[]`. An idle value of `0` means disabled. Older records omit unknown limits.
- `forkeep` pauses idle checks while tracked Codex or agy tool calls run and starts a fresh idle window when the last tool call finishes. Wall timeout and manual `stop` remain active.

### Per-agent binaries and Codex MCP pruning

- `agents.<id>.binary` accepts a command on `PATH`, an absolute path, or a path starting with `~/`.
- By default, `agents.codex.disable_mcp` is `true`: `forkeep` disables plugins and apps, lists MCP servers in the task workspace via `codex mcp list --json`, and disables each server for that turn. If the probe fails, the turn cannot start. Set `disable_mcp` to `false` if you need MCP or use an older Codex CLI without `codex mcp list --json`.

### Applying changes

After upgrading the binary or editing `~/.forkeep/config.json`, run:

```bash
forkeep daemon restart
forkeep doctor
```
