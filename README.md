<p align="center">
  <img src="docs/forkeep.svg" alt="forkeep" width="280">
</p>

<h2 align="center">One conversation.<br/>
One AI dev team.</h2>

<div align="center">

**[Quick start](#quick-start)** &nbsp;&middot;&nbsp; **[How it works](#how-it-works)** &nbsp;&middot;&nbsp; **[Reference](docs/reference.md)** &nbsp;&middot;&nbsp; **[Releases](https://github.com/QuakeWang/forkeep/releases)** &nbsp;&middot;&nbsp; **English** &middot; [简体中文](README.zh-CN.md)

[![Release](https://img.shields.io/github/v/release/QuakeWang/forkeep)](https://github.com/QuakeWang/forkeep/releases/latest)
[![CI](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml/badge.svg)](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

</div>

## Introduction

**forkeep** lets you delegate coding, testing, and code review to other AI agents from one conversation. Your main agent coordinates the work and brings the results back to you.

The forkeep CLI and local daemon run agents in the background. You can follow up by task name or take over a session in the agent’s own CLI.

## How it works

Your app queries the database once per order to load its items. You discuss a fix with Antigravity and ask it to split the work.

> Use forkeep to start two Codex sessions in separate Git worktrees. Have `coder` fetch all order items for the page in one query. Have `tester` write regression tests for query counts and empty pages.

![Antigravity delegates development and testing through forkeep. Both Codex sessions report back to the same conversation.](docs/workflow.svg)

The tasks run in parallel, each with its own changes. Once both finish, continue in the same conversation.

> Apply the patch from `coder` to the worktree for `tester`. Ask `tester` to run the tests. How many queries does it take to load the items for 20 orders?

You get the change summary and test results in Antigravity. Run `forkeep diff --task coder` to inspect the implementation.

## Quick start

You'll need macOS or Linux, Git, and at least one authenticated [agent CLI](#supported-agents) on your `PATH`. New worktrees require Git 2.36 or later.

**Ask your agent to install forkeep.** Paste this into Claude Code, Codex, or Antigravity.

> Install forkeep using `curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh`. Make sure `~/.local/bin` is on PATH, then run `forkeep doctor` and `forkeep install-skill`.

**Or install it yourself.** The installer verifies the release archive’s SHA-256 checksum and installs the binary in `~/.local/bin`. It leaves your shell configuration unchanged.

```bash
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
forkeep doctor
forkeep install-skill
```

**Try a read-only task.** Open a repository in your agent. You can replace Codex with any supported agent you have installed.

> Use forkeep to have Codex look for database queries inside loops. Keep the review read-only. Report any matches with file names and line numbers.

You should see a report in the same conversation. Run `forkeep ps --cwd . --open --json` in the repository to check progress.

<details>
<summary>Other installation options and upgrades</summary>

- Download a binary from [GitHub Releases](https://github.com/QuakeWang/forkeep/releases) for macOS or Linux on amd64 or arm64.
- With Go 1.22.2+, run `go install github.com/QuakeWang/forkeep/cmd/forkeep@latest`. Add `$(go env GOBIN)` to `PATH` if set, otherwise use `$(go env GOPATH)/bin`.
- To build from a checkout, run `go build -o ./bin/forkeep ./cmd/forkeep`.
- After upgrading, wait for active tasks to finish, then run `forkeep daemon restart && forkeep doctor`.

The [installer](install.sh) also supports `--version`, `--dir`, and `--uninstall`. Uninstalling the binary keeps your data in `~/.forkeep`.

</details>

## Why use forkeep?

- **Mix agents.** Ask Claude Code to review a change while you keep working in Codex.
- **Work in parallel.** Independent edit tasks get separate Git worktrees by default, leaving your uncommitted changes in place.
- **Keep the conversation focused.** Your agent gets a short report. Detailed logs stay on disk.
- **Pick up where you left off.** Follow up by task name or take over in the native CLI once the task finishes or stops.

## Supported agents

All four CLIs can run delegated tasks. The last column shows where `forkeep install-skill` can install the [delegation skill](skills/forkeep/SKILL.md).

| Agent | `--agent` | CLI command | Skill installer |
| --- | --- | --- | :---: |
| OpenAI Codex | `codex` | `codex` | Yes |
| Claude Code | `claude` | `claude` | Yes |
| Antigravity | `agy` | `agy` | Yes |
| Cursor | `cursor` | `agent` | — |

Run `forkeep install-skill --dry-run` to preview the installation paths. The default edit mode for Codex requires Codex CLI v0.147.0+.

## Workspaces and permissions

- **Read-only** is the default. A read-only task always uses the current workspace and can see uncommitted changes there.
- **Edit** tasks start from `HEAD` in a new worktree by default. To edit the current checkout, use `--mode edit --worktree current`.
- Each agent CLI enforces its own sandbox. The optional `--setup-cmd` runs locally through `sh -c`, so use only trusted commands.

## CLI and configuration

<details>
<summary>Run the read-only review from a terminal</summary>

```bash
brief=$(mktemp)
printf '%s\n' 'Find database queries inside loops. Report file names and line numbers.' > "$brief"
forkeep spawn --agent codex --name reviewer --mode readonly --spec-file "$brief" --json
forkeep wait reviewer --json
```

If `all_settled` is `false`, run `forkeep wait reviewer --json` again. Check `exec_status` for the process status and `work_outcome` for the review result.

Use `forkeep send --task reviewer --body-file /path/to/follow-up.md` to continue the session. Adding `--interrupt` stops the active run and resumes the session with your new instructions.

To take over, run `forkeep ps --open --json` and execute the returned `resume_command`. It appears when the task is `dormant`, the workspace still exists, and the agent has a session to resume.

</details>

Run `forkeep --help` for commands or `forkeep guide` for the delegation guide. Local state lives in `~/.forkeep` by default.

[Worktrees](docs/reference.md#worktrees-naming-and-edit-guards) · [Reports and takeover](docs/reference.md#waiting-bounded-reports-and-takeover) · [Logs](docs/reference.md#inspecting-logs) · [Cleanup](docs/reference.md#recovery-and-cleanup) · [Configuration](docs/reference.md#local-state-and-configuration)

## Contributing

[Open an issue](https://github.com/QuakeWang/forkeep/issues) to report a bug or suggest a feature. For code changes, see the [design notes](DESIGN.md) and [contributor guidelines](AGENTS.md).

If you find forkeep useful, consider starring the repository.

## License

[Apache License 2.0](LICENSE).
