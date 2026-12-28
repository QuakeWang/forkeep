<div align="center">

# forkeep

### 让一个 Coding Agent 把任务交给另一个。

`forkeep` 是一个轻量的本地命令行工具，支持 Claude Code、OpenAI Codex CLI、Antigravity（`agy`）和 Cursor CLI。守护进程让 Coding Agent 在后台运行，并保留会话。编辑任务默认使用独立的 Git worktree。你可以查看 diff、中途调整方向，也可以等任务完成或停止后，在原生 CLI 里接手。

[![CI](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml/badge.svg)](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/badge/Go-1.22.2%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

**[工作方式](#工作方式)** &nbsp;&middot;&nbsp; **[快速开始](#快速开始)** &nbsp;&middot;&nbsp; **[完整参考（英文）](docs/reference.md)** &nbsp;&middot;&nbsp; **[Skill](skills/forkeep/SKILL.md)** &nbsp;&middot;&nbsp; [English](README.md) &middot; **简体中文**

</div>

## 工作方式

以 Claude Code 为例，你可以让它通过 `forkeep` 同时派发两个任务：Codex 在独立的 Git worktree 中写代码并跑测试，Antigravity 以只读方式审查当前分支。任务完成后，`forkeep` 会把结果返回给 Claude Code，Codex 附上改动摘要和文件列表，Antigravity 给出审查意见；想看具体改动，运行 `forkeep diff` 即可。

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

## 为什么用 forkeep

- **按任务选 Agent。** 不同厂商的工具可以搭配使用。比如你平时用 Codex 写代码，想听听 Claude Code 的意见，直接在 Codex 里提就行。
- **手头的改动原样保留。** 编辑任务默认在新的 Git worktree 里改代码，不会碰你尚未提交的改动。只读任务始终在当前工作区运行，正好能审查这些改动。
- **给会话起个名字，下次接着聊。** 把任务命名为 `coder` 或 `reviewer`，后续就能按名称追加要求。任务还在跑时，可以用 `send --interrupt` 调整指令。等任务完成或停止后，再执行 `resume_command` 在原生 CLI 里接手。
- **终端日志不占用主会话的上下文。** 主会话会收到一份简短的报告，编辑任务还会附上改动文件清单。超过 4 KiB 的回复会全文保存在本地。`forkeep` 默认在 Codex 每轮运行时禁用工作区的 MCP 服务，缩短启动时间，也避免无关工具干扰任务。

## 快速开始

**交给 Agent 安装**

把下面这段提示词粘贴到 Claude Code、Codex 或 Antigravity 中。

```text
Install forkeep using `curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh`
(or `go install github.com/QuakeWang/forkeep/cmd/forkeep@latest`).
Ensure `~/.local/bin` is on PATH. For `go install`, use `$(go env GOBIN)` if set,
otherwise `$(go env GOPATH)/bin`.
Then run `forkeep doctor` and `forkeep install-skill` so you can delegate tasks with forkeep.
```

### 安装 CLI

**一键安装（macOS & Linux，推荐）**

自动检测平台（`darwin`/`linux`、`arm64`/`amd64`），下载 GitHub Releases 预编译包并校验 `checksums.txt` 的 SHA-256，原子安装到 `~/.local/bin`（无需 Go 环境，不修改 `~/.zshrc` / `~/.bashrc`）。

```bash
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh
```

常用参数：

```bash
# Pin a release version or choose a different bin directory
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --version v0.1.0 --dir /usr/local/bin

# Uninstall the binary (keeps ~/.forkeep data). For a custom directory, pass the same --dir.
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh -s -- --uninstall
```

**通过 Go 或 GitHub Releases 安装**

使用 Go `1.22.2+` 时，若已设置 `GOBIN`，将 `$(go env GOBIN)` 加入 `PATH`，否则将 `$(go env GOPATH)/bin` 加入 `PATH`。

```bash
go install github.com/QuakeWang/forkeep/cmd/forkeep@latest
```

也可以从 [GitHub Releases](https://github.com/QuakeWang/forkeep/releases) 手动下载预编译压缩包，或克隆仓库后运行 `go build -o ./bin/forkeep ./cmd/forkeep`。构建完成后，将仓库的 `./bin` 目录加入 `PATH`，或直接运行 `./bin/forkeep`。

**验证安装**

```bash
forkeep version                     # also --version or -v, no daemon required
forkeep doctor                      # verify daemon, storage, and installed CLIs
forkeep models --agent codex --json # inspect available models (add --refresh to probe live)
```

本地守护进程会按需自动启动。升级已有安装时，请等待运行中的任务完成后执行 `forkeep daemon restart && forkeep doctor`。

### 接入 Coding Agent

先预览安装位置，再为 Claude Code、Codex 和 Antigravity 安装 [forkeep Skill](skills/forkeep/SKILL.md)。

```bash
forkeep install-skill --dry-run
forkeep install-skill
```

安装后，在平时的对话里就可以这样说。

- “用 forkeep 让 Codex 在新的 Git worktree 里实现 LRU 缓存。帮我看一下 diff，告诉我哪些测试通过了。”
- “用 forkeep 请 Antigravity 以只读方式审查我还没提交的改动，重点看看有没有引入回归。”

### 查看进度和接手任务

运行 `forkeep ps --cwd . --open --json` 可以看到每个任务正在做什么。任务完成进入 `dormant`（或通过 `forkeep stop <dispatch_id>` 确认返回 `confirmed=true`）后，`wait` 和 `ps --json` 会提供 `resume_command`，执行它就能在原生 CLI 里接手。以名为 `coder` 的任务为例，还可以查看 diff 和实时日志。

```bash
forkeep ps --cwd . --open --json              # see active workers, live actions, and resume commands
forkeep diff --task coder                     # review changes in the isolated worktree
forkeep logs <dispatch_id> -f                 # stream live events from a running worker
forkeep close --task coder --cleanup-worktree # after merging changes, close and remove the worktree
```

<details>
<summary><b>在终端或脚本中委派任务</b></summary>

给每个任务写一份说明，列出目标、改动范围、约束和验证步骤，传入文件的绝对路径。这个例子里，两个任务都交给 Codex。

```bash
# Spawn an edit worker in an isolated Git worktree and a read-only reviewer in parallel
forkeep spawn --agent codex --name coder --reuse --mode edit --worktree new --spec-file /tmp/brief.md --json
forkeep spawn --agent codex --name reviewer --mode readonly --spec-file /tmp/review.md --json

# If all_settled is false, wait again for the remaining tasks before following up.
forkeep wait coder reviewer --json
forkeep send --task coder --body-file /tmp/fix.md --json # add --interrupt to steer an active run
```

下面是 `forkeep wait coder --json` 的部分输出。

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

`wait_reason` 说明这次等待为何返回。如果结果是 `budget_exhausted`，工作进程仍可能在运行。遇到执行失败，先查看 `failure_kind` 和 `retryable`。遇到 `effort_conflict`，请使用准确的模型 ID，并只指定一个支持的 `--effort`。

`ps --json` 和 `wait --json` 会显示每次派发实际生效的超时值。使用 `persistent` 且沿用默认的 300 秒空闲配置时，守护进程在空闲 300 秒后记录 `stall_warning`，到 900 秒才终止任务。显式传入 `--idle-timeout 300` 可保留 300 秒限制，传入 `0` 可禁用空闲检查。

</details>

运行 `forkeep --help` 查看全部子命令，或用 `forkeep guide` 阅读 Agent 使用的任务委派指南。

## 支持的 Coding Agent 和运行环境

`forkeep` 支持 macOS 和 Linux，依赖 Unix domain socket、POSIX 进程组和 `flock`，不支持 Windows。

需要安装 Git（使用 `--worktree new` 需要 Git `2.36+`），并确保 `PATH` 中至少有一个已完成认证的 Coding Agent CLI。通过 `go install` 安装或从源码构建需要 Go `1.22.2+`，无需 CGO。

| Agent ID | Provider CLI | 默认命令 | 说明 |
| --- | --- | --- | --- |
| `codex` | OpenAI Codex CLI | `codex` | `--approve-for-me` 需要 `v0.147.0+`。用 `spawn` 或 `retry` 新建会话时，可在 `v0.180.0+` 上通过 `--service-tier` 指定服务档位。每轮默认禁用工作区的 MCP 服务，缩短启动时间并隔离无关工具。 |
| `agy` | Antigravity CLI | `agy` | 支持无头运行、统计 token 用量和实时跟踪操作。 |
| `claude` | Claude Code CLI | `claude` | 支持无头运行。 |
| `cursor` | Cursor CLI | `agent` | 实时查询可用模型，解析 `stream-json` 输出。 |

默认模式是 `readonly`，只读任务始终在当前工作区运行。编辑任务默认使用 `--mode edit --worktree new`。各 CLI 自行执行沙箱策略（`readonly`、`workspace_write`、`full_access`）。`--setup-cmd` 会在本机通过 `sh -c` 执行，请只传入可信命令。

Codex 新建 `workspace_write` 会话时使用 `--approve-for-me`，恢复该会话时使用 `-c sandbox_mode="workspace-write" -c approval_policy="never"`。新建 `readonly` 会话时使用 `-s read-only -c approval_policy="never"`。

## 配置和命令参考

`forkeep` 默认把本地状态保存在 `~/.forkeep`。可以用 `FORKEEP_HOME` 更改存储目录，用 `FORKEEP_SOCK` 指定 socket 路径。

`forkeep doctor` 和 `forkeep daemon status` 会比较 CLI 与守护进程的版本。升级 `forkeep`、修改 `config.json` 或看到 `version_mismatch: true` 后，请等正在执行的任务结束，再运行 `forkeep daemon restart && forkeep doctor`。

`forkeep doctor --json` 的 `storage` 汇总休眠任务数、日志可回收的派发次数和可回收字节数。休眠任务达到 20 个或可回收日志达到 50 MiB 时，`next_steps` 会给出相应的清理预览命令。

配置文件会拒绝未知字段、越界数值和数值字段的 `null`。省略字段即可使用默认值。`worktree_ttl_hours` 的范围为 1–87600，`idle_timeout_sec` 可设为 0 或 10–9223372036。其他限制见[配置字段](docs/reference.md#configuration-fields)。

| 主题（英文） | 内容 |
| --- | --- |
| [任务和 Git worktree](docs/reference.md#task-lifecycle-and-delegation) | 基准版本、初始化脚本、并发编辑限制和命名会话 |
| [任务报告和后续操作](docs/reference.md#waiting-bounded-reports-and-takeover) | 任务结果、报告归档、中途调整指令、从只读审查切换到原地编辑，以及重试限制 |
| [查看日志](docs/reference.md#inspecting-logs)和[清理任务](docs/reference.md#recovery-and-cleanup) | 实时跟踪事件、停止任务、关闭会话、清理 worktree 和日志 |
| [本地配置](docs/reference.md#local-state-and-configuration) | 默认配置、可写目录、空闲超时和 Codex MCP 裁剪 |

## 开源协议

Apache License 2.0，详见 [LICENSE](LICENSE)。

如果 `forkeep` 对你有帮助，欢迎点一颗 Star。
