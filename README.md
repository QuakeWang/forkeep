<div align="center">

# forkeep

### Let your coding agent delegate to another.

`forkeep` is a lightweight local CLI and daemon for Claude Code, OpenAI Codex CLI, Antigravity (`agy`), and Cursor CLI. Agents work in the background in resumable sessions. Each edit task gets its own Git worktree by default. You can review the diff, steer a running task, or take over in the native CLI once the worker finishes or stops.

[![CI](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml/badge.svg)](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.22.2%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

**[How it works](#how-it-works)** &nbsp;&middot;&nbsp; **[Quick start](#quick-start)** &nbsp;&middot;&nbsp; **[Reference](docs/reference.md)** &nbsp;&middot;&nbsp; **[Skill](skills/forkeep/SKILL.md)** &nbsp;&middot;&nbsp; **English** &middot; [简体中文](README.zh-CN.md)

</div>

## How it works

From a Claude Code session, use `forkeep` to start two background tasks in parallel: Codex implements and tests a feature in an isolated Git worktree, while Antigravity reviews your current branch in read-only mode. When they finish, `forkeep` returns Codex's summary and changed files alongside Antigravity's review findings back to Claude Code. Run `forkeep diff` to inspect the patch.

```mermaid
flowchart LR
    You["You"] -->|"Delegate tasks"| Main["Main agent (e.g. Claude Code)"]
    Main --> FK["forkeep"]
    subgraph Edit["Isolated Git worktree"]
        Coder["Codex - implement and test changes"]
    end
    subgraph Review["Current workspace (read-only)"]
        Reviewer["Antigravity / Codex - review current branch"]
    end
    FK --> Coder
    FK --> Reviewer
    Coder -. "Summary and diff" .-> Main
    Reviewer -. "Review findings" .-> Main
    You -. "Follow up or take over" .-> Coder
```

## Why use forkeep?

- **Choose the agent for each task.** Delegation works across providers. If you usually work in Codex, you can ask Claude Code for a second opinion without leaving Codex.
- **Leave unfinished work in place.** Edit tasks start in a new Git worktree by default, so your local changes stay out of the patch. Read-only tasks always use the current workspace and can see those changes.
- **Pick up where you left off.** Name a session `coder` or `reviewer` and send follow-ups by name. Use `send --interrupt` to steer a running task. Once the worker finishes or stops, use `resume_command` to take over in the native CLI.
- **Keep logs out of your conversation.** Your agent gets a short report, plus a list of changed files for edit tasks. `forkeep` saves replies over 4 KiB in full on disk. It also disables workspace MCP servers by default on each Codex turn for faster startup and better isolation.

## Quick start

**For AI agents**

Paste this prompt into Claude Code, Codex, or Antigravity.

```text
Install forkeep using `curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh`
(or `go install github.com/QuakeWang/forkeep/cmd/forkeep@latest`).
Ensure `~/.local/bin` is on PATH. For `go install`, use `$(go env GOBIN)` if set,
otherwise `$(go env GOPATH)/bin`.
Then run `forkeep doctor` and `forkeep install-skill` so you can delegate tasks with forkeep.
```

### Install the CLI

**Quick install (macOS & Linux, recommended)**

Downloads the prebuilt release archive for your platform (`darwin`/`linux`, `arm64`/`amd64`), verifies its SHA-256 checksum against `checksums.txt`, and installs `forkeep` into `~/.local/bin` (no Go toolchain required, no shell rc edits).

```bash
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh
```

Optional flags:

```bash
# Pin a release version or choose a different bin directory
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --version v0.1.0 --dir /usr/local/bin

# Uninstall the binary (keeps ~/.forkeep data). For a custom directory, pass the same --dir.
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --uninstall
```

**With Go or GitHub Releases**

With Go `1.22.2+`, add `$(go env GOBIN)` to your `PATH` if set, or `$(go env GOPATH)/bin` otherwise.

```bash
go install github.com/QuakeWang/forkeep/cmd/forkeep@latest
```

You can also download archives from [GitHub Releases](https://github.com/QuakeWang/forkeep/releases) or build from a clone with `go build -o ./bin/forkeep ./cmd/forkeep`. After building, add the repository's `./bin` directory to your `PATH` or run `./bin/forkeep` directly.

**Verify the installation**

```bash
forkeep version                     # also --version or -v, no daemon required
forkeep doctor                      # verify daemon, storage, and installed CLIs
forkeep models --agent codex --json # inspect available models (add --refresh to probe live)
```

The local daemon starts on demand. When upgrading an existing install, let active dispatches finish and run `forkeep daemon restart && forkeep doctor`.

### Connect your coding agent

Preview and install the [forkeep skill](skills/forkeep/SKILL.md) for Claude Code, Codex, and Antigravity.

```bash
forkeep install-skill --dry-run
forkeep install-skill
```

Try either request in your usual conversation.

- "Use forkeep to have Codex implement an LRU cache in a new Git worktree. Review the diff and tell me which tests passed."
- "Use forkeep to ask Antigravity for a read-only review of my uncommitted changes. Look for regressions."

### Check progress and take over

Run `forkeep ps --cwd . --open --json` to see live actions. Once a task finishes into `dormant` (or after `forkeep stop <dispatch_id>` confirms `confirmed=true`), `wait` and `ps --json` include its `resume_command` so you can open the session in the native CLI. For a task named `coder`, you can also inspect the diff and follow the logs.

```bash
forkeep ps --cwd . --open --json              # see active workers, live actions, and resume commands
forkeep diff --task coder                     # review changes in the isolated worktree
forkeep logs <dispatch_id> -f                 # stream live events from a running worker
forkeep close --task coder --cleanup-worktree # after merging changes, close and remove the worktree
```

<details>
<summary><b>Delegate tasks from a terminal or script</b></summary>

Write a brief for each task with its goal, scope, constraints, and verification steps. Pass absolute paths to the brief files. This example uses Codex for both tasks.

```bash
# Spawn an edit worker in an isolated Git worktree and a read-only reviewer in parallel
forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
forkeep spawn --agent codex --name reviewer --mode readonly --spec-file /tmp/review.md --json

# If all_settled is false, wait again for the remaining tasks before following up.
forkeep wait coder reviewer --json
forkeep send --task coder --body-file /tmp/fix.md --json # add --interrupt to steer an active run
```

Here's a trimmed result from `forkeep wait coder --json`.

```json
{
  "ok": true,
  "result": {
    "all_settled": true,
    "wait_reason": "all_settled",
    "dispatches": [
      {
        "task_name": "coder",
        "agent_id": "codex",
        "exec_status": "completed",
        "work_outcome": "done",
        "effective_wall_timeout_sec": 2400,
        "effective_idle_timeout_sec": 300,
        "branch_name": "forkeep/task_7b4648d4417d",
        "resume_command": "cd /Users/you/.forkeep/worktrees/... && codex resume 0195...",
        "report": {
          "outcome": "done",
          "summary": "Implemented LRU cache and added unit tests (go test ./... passed).",
          "changed_files": ["internal/cache/lru.go", "internal/cache/lru_test.go"]
        }
      }
    ]
  }
}
```

`wait_reason` explains why the wait returned. Workers may still be running after `budget_exhausted`. Check `failure_kind` and `retryable` before retrying a failed dispatch. For `effort_conflict`, use the exact model ID with one supported `--effort`.

`ps --json` and `wait --json` report the timeouts applied to each dispatch. With `persistent` effort and the default 300-second idle setting, the daemon logs a `stall_warning` at 300 idle seconds and stops the worker at 900. Pass `--idle-timeout 300` to keep the shorter limit or `--idle-timeout 0` to disable idle checks.

</details>

Run `forkeep --help` to list commands or `forkeep guide` to read the delegation guide your agent uses.

## Supported coding agents and requirements

`forkeep` runs on macOS and Linux. It relies on Unix domain sockets, POSIX process groups, and `flock`. Windows is unsupported.

You'll need Git (`2.36+` for `--worktree new`) and at least one authenticated agent CLI on your `PATH`. Installing with `go install` or building from source requires Go `1.22.2+` with no CGO dependency.

| Agent ID | Provider CLI | Default Binary | Notes |
| --- | --- | --- | --- |
| `codex` | OpenAI Codex CLI | `codex` | Requires `v0.147.0+` for `--approve-for-me` and `v0.180.0+` for optional `--service-tier` on fresh `spawn` or `retry` sessions. Disables workspace MCP servers per turn by default for faster startup and better isolation. |
| `agy` | Antigravity CLI | `agy` | Runs headlessly and tracks token usage and live actions. |
| `claude` | Claude Code CLI | `claude` | Runs headlessly. |
| `cursor` | Cursor CLI | `agent` | Discovers models live and parses `stream-json` output. |

The default mode is `readonly`, which always uses the current workspace. Edit tasks default to `--mode edit --worktree new`. Each CLI enforces its own sandbox settings (`readonly`, `workspace_write`, `full_access`). Use only trusted commands with `--setup-cmd` because it runs locally via `sh -c`.

For Codex, fresh `workspace_write` sessions use `--approve-for-me`. Resuming one uses `-c sandbox_mode="workspace-write" -c approval_policy="never"`. Fresh `readonly` sessions use `-s read-only -c approval_policy="never"`.

## Configuration and CLI reference

`forkeep` stores local state in `~/.forkeep`. Set `FORKEEP_HOME` to change that directory or `FORKEEP_SOCK` to override the socket path.

`forkeep doctor` and `forkeep daemon status` compare CLI and daemon versions. After upgrading `forkeep`, editing `config.json`, or seeing `version_mismatch: true`, let active dispatches finish, then run `forkeep daemon restart && forkeep doctor`.

In `forkeep doctor --json`, `storage` counts dormant tasks, dispatches with reclaimable logs, and reclaimable bytes. At 20 dormant tasks or 50 MiB of reclaimable logs, `next_steps` suggests the corresponding cleanup preview.

Configuration rejects unknown keys, out-of-range values, and `null` for numeric fields. Omit a key to use its default. `worktree_ttl_hours` accepts 1–87600 and `idle_timeout_sec` accepts 0 or 10–9223372036. See [configuration fields](docs/reference.md#configuration-fields) for all bounds.

| Topic | What it covers |
| --- | --- |
| [Tasks and Git worktrees](docs/reference.md#task-lifecycle-and-delegation) | Base refs, setup hooks, concurrent edits, and named sessions |
| [Reports and follow-ups](docs/reference.md#waiting-bounded-reports-and-takeover) | Task outcomes, report archives, interrupts, switching a review to in-place editing, and retry limits |
| [Logs](docs/reference.md#inspecting-logs) and [cleanup](docs/reference.md#recovery-and-cleanup) | Streaming events, stopping tasks, closing sessions, and removing worktrees and logs |
| [Local configuration](docs/reference.md#local-state-and-configuration) | Default settings, writable directories, idle timeouts, and Codex MCP pruning |

## License

Apache License 2.0. See [LICENSE](LICENSE).

If you find `forkeep` useful, consider starring the repository.
