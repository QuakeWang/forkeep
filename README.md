# forkeep

Fork local CLI coding agents, keep their sessions and workspaces under control.

Forkeep is a lightweight, headless Go daemon and CLI for coordinating local `codex`, `agy`, `claude`, and `cursor` CLI workers over a Unix domain socket. A task owns a workspace and a resumable provider session; each turn creates a dispatch with its own process group, structured status, diff inspection, and logs.

## Scope & non-goals

Forkeep focuses on **CLI-first, single-machine, agent-to-agent delegation**:

- **In scope**: asynchronous `spawn` / `wait` / `send` / `diff` / `logs` / `close` orchestration, persistent per-repo partner sessions (`--name` + `--reuse`) with workspace delta notices, Git worktree isolation (`--worktree new`), bounded reports for LLM coordinators, and version-matched skill installation (`install-skill`).
- **Non-goals**: no desktop GUI, no interactive PTY terminal multiplexer, no cross-host SSH/WSL routing, no pre-warmed worktree pool, and no Windows support.

## Prerequisites

- **Platform**: macOS or Linux (Unix domain sockets, POSIX process groups, and `flock`; Windows is not supported).
- **Toolchain**: Go `1.22.2+` (pure Go build, no CGO), Git, and at least one authenticated agent CLI in `PATH`.
- **Provider status**: `codex` (CLI `v0.147.0+`, using `--approve-for-me`) and `agy` are end-to-end verified; `claude` and `cursor` (`agent`) drivers are experimental. Sandbox modes (`readonly`, `workspace_write`, `full_access`) are enforced by each provider CLI; `--worktree new` isolates Git checkouts while `--setup-cmd` runs locally via `sh -c` (pass only trusted commands).

## Install and inspect

Build from source (or install with `go install github.com/QuakeWang/forkeep/cmd/forkeep@latest` once tagged):

```bash
go build -o ./bin/forkeep ./cmd/forkeep
export PATH="$PWD/bin:$PATH"
forkeep guide
forkeep doctor
forkeep models --agent codex --json
forkeep install-skill --dry-run
```

The daemon starts on demand over a local Unix socket. Model discovery caches results in memory for one hour by default. Use `--refresh` to query the provider again. A failed refresh returns the cached catalog with a warning when available.

## Run a task

Write a brief with the goal, scope, and verification steps to a file. Use absolute paths for brief files. Save the returned task and dispatch IDs as `task_id` and `dispatch_id` below.

```bash
forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
forkeep wait "$dispatch_id" --json
forkeep diff --task coder
forkeep send --task coder --body-file /tmp/fix.md --json
```

- The default is a read-only worker in the current Git repository root (or current directory outside Git). Edit tasks default to a new Git worktree from `HEAD`. Use `--base-ref` to choose a different base and `--setup-cmd "<cmd>"` to initialize a newly created worktree (failed setup rolls back the worktree and branch). Uncommitted changes stay in the original checkout.
- Use `--name <partner>` for stable per-repository partner addressing (`coder`, `reviewer`). Pass `--reuse` to resume an existing dormant partner session or create it if absent; `wait`, `send`, `retry`, `diff`, and `close` accept either `task_id` or partner `name` (pass `--cwd <dir>` when addressing a name from outside its repository).
- Use `--mode edit --worktree current` for in-place edits. Only one edit task can run at a given workspace path by default; pass `--allow-shared-edit` only when deliberately partitioning disjoint modules/files (e.g., frontend + backend) across parallel workers on the same checkout. In-place edits outside Git also require `--allow-in-place-no-git`.
- `wait` accepts dispatch IDs, task IDs, or partner names (`forkeep wait coder reviewer --any --json`). Pass `--any` to return as soon as any dispatch settles while parallel workers keep running. Its soft budget defaults to 180 seconds (pass `--budget-sec 600` for deep tasks). If `all_settled` is false, call it again. The worker continues until completion, a stop, or its wall or idle timeout.
- Check both `exec_status` and `work_outcome`. Workers end their response with an `OUTCOME:` line. Responses over 4 KiB are automatically archived in full to `final_message.md` (`final_message_path`), and `changed_files` in `WorkerReport` is capped at 30 entries (`changed_files_total` records the full count; use `forkeep diff --task <id|name> --stat` for the complete list). For `needs_clarification`, answer the `QUESTION:` using `send`. Use `send --task <id|name> --interrupt --body-file <file>` to atomically stop an in-flight turn and steer the same session, or `--promote-edit` to upgrade a `readonly` git task to `edit` (`workspace_write`) while reusing the same session. A resumed worker receives a notice if the workspace changed, was interrupted, or was promoted.
- `ps --json` is compact by default (omitting embedded `report` payloads while including live `recent_actions` for running workers); pass `--verbose` to include full latest reports, or call `forkeep wait <name> --json` to inspect one task's latest report. `wait` and `ps --json` include `resume_command` (for open tasks with an existing workspace and bound session) so a human can jump straight into the native interactive CLI when needed.
- `retry` starts a fresh session in the same workspace while preserving the task's sandbox policy. After 3 consecutive infrastructure failures, `retry` halts with `retry_circuit_open` until logs are inspected and `--force` is passed explicitly. Both `send` and `retry` return a new dispatch ID.

## Inspect logs

```bash
forkeep logs "$dispatch_id" --cursor 0 --limit 50 --json
forkeep logs "$dispatch_id" --raw
forkeep logs "$dispatch_id" -f --json
```

A page contains normalized events or, with `--raw`, stdout lines. Use `result.next_cursor` while `result.has_more` is true. The default page size is 50, with a maximum of 200. Following with `-f` replays normalized events and streams new ones until the dispatch settles. In follow mode `--json` emits one event per line. Other JSON responses use an `ok` envelope with `result` or `error`.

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

Stop targets a dispatch's process group. Check `confirmed` before reusing the workspace. Wait for the last dispatch to settle before closing. Closing is permanent. Cleanup refuses dirty worktrees and unmerged commits by default. Review `gc --dry-run` before running `gc`.

By default, bulk `close` permanently closes `dormant` in-place (`--worktree current`) tasks across all repositories (both `readonly` and `edit`), `--cwd .` scopes `--older-than` to the current repository, and combining `--older-than` with `--missing-workspace` requires both conditions to match.

`forkeep gc --artifacts [--older-than <dur>] [--dry-run]` removes `raw.stdout.log`, `raw.stderr.log`, and `events.ndjson` for terminal dispatches of `closed` tasks across all repositories (default 24h since dispatch completion, independent of `worktree_ttl_hours`; use `0` or `0s`/`0m`/`0h`/`0d` for immediate cleanup). Close `current` tasks with `close --older-than` and `new_worktree` tasks with `close` or worktree `gc`.

Preview first. Cleanup preserves `final_message.md` and `prompt.txt`, but raw logs cannot be recovered once deleted (including truncated stderr pointers and dispatches without `final_message.md`, such as >16 MiB stdout events). Automation should inspect `result.items[].action` under `--json` even on exit 0.

## Local state

`FORKEEP_HOME` defaults to `~/.forkeep`. It contains `config.json` (optional), `state.db`, `worktrees/`, and `dispatches/<dispatch_id>/` with the prompt, stdout, stderr, and normalized events. Use `FORKEEP_SOCK` to override the socket path.

Worker nesting starts at depth zero. The CLI reads `FORKEEP_DEPTH` from the worker environment for nested spawns. Default settings are shown below.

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

Set `writable_dirs` to specific build or cache directories (prefer narrow cache subdirs such as `~/.m2/repository`, `~/.cargo/registry`, `~/.cargo/git`, `~/Library/Caches/go-build`, or `~/.gradle` for Gradle wrapper/cache builds when a tool home also stores credentials or scripts). Codex and agy receive existing directories only under `workspace_write`. Missing directories are skipped. On fresh and resumed Codex `workspace_write` turns, Forkeep explicitly sets `sandbox_workspace_write.writable_roots` (including `[]` when empty), overriding `writable_roots` in `~/.codex/config.toml` so changes and removals take effect on resume. Forkeep rejects `/` and `$HOME`, and protects host and agent trees including `~/.forkeep`, `~/.codex`, `~/.gemini`, `~/.claude`, `~/.cursor`, `~/.ssh`, `~/.gnupg` and `~/.aws`.

Set `idle_timeout_sec` to `0` to disable the idle timeout, or to at least 10 seconds (default 300). Override it per dispatch with `--idle-timeout` on `spawn`, `send`, or `retry`. Forkeep pauses idle checks while tracked Codex commands run and starts a fresh idle window when the last command finishes. The wall timeout and manual stop remain active. Note when upgrading from earlier versions: `idle_timeout_sec: 0` and `--idle-timeout 0` now disable idle checks instead of falling back to 300s / inheriting config, and values between 1 and 9 (or negative values) are now rejected instead of falling back or being accepted.

When upgrading, check five settings in `config.json`. Forkeep now rejects explicit `null` and out-of-range values. Omit a setting to use its default. Set `max_depth` to 1–10, `wall_timeout_sec` to at least 10 seconds, `default_wait_budget_sec` to 5–3600 seconds, `daemon_idle_shutdown_sec` to 0 (disabled) or at least 10 seconds, and `model_cache_ttl_sec` to at least 1 second.

Set `agents.<id>.binary` to a command on `PATH`, an absolute path or a path starting with `~/`. By default, `agents.codex.disable_mcp` is `true`. Forkeep disables plugins and apps, lists MCP servers in the task workspace and disables each server for that turn. If the probe fails, the turn cannot start. Set this option to `false` if you need MCP or use an older Codex CLI without `codex mcp list --json`.

After upgrading the binary or editing `~/.forkeep/config.json`, run `forkeep daemon restart` to apply changes and `forkeep doctor` to verify them.
