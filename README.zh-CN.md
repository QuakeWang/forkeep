<p align="center">
  <img src="docs/forkeep.svg" alt="forkeep" width="280">
</p>

<h2 align="center">一个会话，<br/>
一支 AI 开发团队。</h2>

<div align="center">

**[快速开始](#快速开始)** &nbsp;&middot;&nbsp; **[工作方式](#工作方式)** &nbsp;&middot;&nbsp; **[命令参考](docs/reference.md)** &nbsp;&middot;&nbsp; **[版本发布](https://github.com/QuakeWang/forkeep/releases)** &nbsp;&middot;&nbsp; [English](README.md) &middot; **简体中文**

[![Release](https://img.shields.io/github/v/release/QuakeWang/forkeep)](https://github.com/QuakeWang/forkeep/releases/latest)
[![CI](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml/badge.svg)](https://github.com/QuakeWang/forkeep/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

</div>

## 简介

**forkeep** 让你在一个会话里，把开发、测试和代码审查交给不同的 AI Agent。你只需和主 Agent 沟通，由它分派任务、汇总结果。

forkeep 通过本地 CLI 和守护进程在后台运行这些 Agent。你可以按任务名追加要求，也可以在原生 CLI 中接手会话。

## 工作方式

订单列表每显示一笔订单，就要单独查询一次明细。你和 Antigravity 商量好优化方案后，让它安排开发和测试。

> 用 forkeep 启动两个 Codex 会话，各用一个独立的 Git 工作树。让 `coder` 用一次查询取回整页订单的明细，让 `tester` 编写回归测试，检查查询次数和空页处理。

![Antigravity 通过 forkeep 调度两个 Codex 会话，分别负责开发和测试，结果都回到主会话。](docs/workflow.zh-CN.svg)

两个任务并行执行，工作树里的改动彼此独立。等两个任务都完成后，在原会话里接着说。

> 把 `coder` 的补丁应用到 `tester` 的工作树，让 `tester` 运行测试。一页有 20 笔订单时，加载明细需要查几次数据库？

Antigravity 会在原会话里汇总改动和测试结果。想看具体实现，可以运行 `forkeep diff --task coder`。

## 快速开始

需要 macOS 或 Linux、Git，以及至少一个已登录且能从 `PATH` 找到的 [Agent CLI](#支持的-agent)。创建新工作树需要 Git 2.36 或更高版本。

**交给 Agent 安装。** 在 Claude Code、Codex 或 Antigravity 中发送这段话。

> 用 `curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh` 安装 forkeep。确认 `~/.local/bin` 已加入 PATH，再运行 `forkeep doctor` 和 `forkeep install-skill`。

**也可以手动安装。** 安装脚本会校验发布包的 SHA-256，将程序安装到 `~/.local/bin`，不会修改你的 Shell 配置。

```bash
curl -fsSL https://raw.githubusercontent.com/QuakeWang/forkeep/main/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
forkeep doctor
forkeep install-skill
```

**试试只读审查。** 用 Agent 打开一个代码仓库。下面的 Codex 可以换成你已安装的其他受支持的 Agent。

> 用 forkeep 请 Codex 只读审查代码，看看有没有在循环里查询数据库的地方。如果有，请列出文件名和行号。

审查报告会回到原会话。想查看进度，可以在仓库里运行 `forkeep ps --cwd . --open --json`。

<details>
<summary>其他安装方式和升级说明</summary>

- 从 [GitHub Releases](https://github.com/QuakeWang/forkeep/releases) 下载适用于 macOS 或 Linux 的 amd64 或 arm64 预编译包。
- 使用 Go 1.22.2+ 时，运行 `go install github.com/QuakeWang/forkeep/cmd/forkeep@latest`。将 `$(go env GOBIN)` 加入 `PATH`，如果未设置，则使用 `$(go env GOPATH)/bin`。
- 从源码构建时，在仓库根目录运行 `go build -o ./bin/forkeep ./cmd/forkeep`。
- 升级后，等运行中的任务结束，再执行 `forkeep daemon restart && forkeep doctor`。

[安装脚本](install.sh) 也支持 `--version`、`--dir` 和 `--uninstall`。卸载程序会保留 `~/.forkeep` 中的数据。

</details>

## 为什么用 forkeep

- **搭配不同的 Agent。** 在 Codex 里继续开发的同时，可以请 Claude Code 审查代码。
- **并行开发。** 编辑任务默认各用一个独立的 Git 工作树，保留当前工作区里尚未提交的改动。
- **让对话聚焦结果。** 主 Agent 收到简短报告，详细日志保存在本地。
- **继续跟进。** 按任务名追加要求，或在任务完成或停止后用原生 CLI 接手。

## 支持的 Agent

以下四种 CLI 都能接收任务。最后一列表示能否用 `forkeep install-skill` 安装[任务委派 Skill](skills/forkeep/SKILL.md)。

| Agent | `--agent` | CLI 命令 | 自动安装 Skill |
| --- | --- | --- | :---: |
| OpenAI Codex | `codex` | `codex` | 支持 |
| Claude Code | `claude` | `claude` | 支持 |
| Antigravity | `agy` | `agy` | 支持 |
| Cursor | `cursor` | `agent` | — |

运行 `forkeep install-skill --dry-run` 可预览安装路径。使用 Codex 执行默认配置的编辑任务需要 Codex CLI v0.147.0 或更高版本。

## 工作区与权限

- **只读任务**是默认模式，始终在当前工作区运行，可以看到其中尚未提交的改动。
- **编辑任务**默认从 `HEAD` 创建独立工作树。要直接修改当前工作区，使用 `--mode edit --worktree current`。
- 各 Agent CLI 自行执行沙箱策略。可选参数 `--setup-cmd` 通过本机的 `sh -c` 执行，请只传入可信命令。

## 命令与配置

<details>
<summary>从终端发起上面的只读审查</summary>

```bash
brief=$(mktemp)
printf '%s\n' 'Find database queries inside loops. Report file names and line numbers.' > "$brief"
forkeep spawn --agent codex --name reviewer --mode readonly --spec-file "$brief" --json
forkeep wait reviewer --json
```

如果 `all_settled` 为 `false`，再运行一次 `forkeep wait reviewer --json`。`exec_status` 表示进程的执行状态，`work_outcome` 表示审查结果。

用 `forkeep send --task reviewer --body-file /path/to/follow-up.md` 继续会话。加上 `--interrupt` 会先停止当前执行，再带着新指令恢复会话。

要手动接手，请执行 `forkeep ps --open --json` 返回的 `resume_command`。当任务处于休眠状态（`dormant`）、工作区仍存在且已绑定可恢复的会话时，才会提供这条命令。

</details>

运行 `forkeep --help` 查看命令，或用 `forkeep guide` 阅读任务委派指南。本地状态默认保存在 `~/.forkeep`。

[工作树](docs/reference.md#worktrees-naming-and-edit-guards) · [报告与接手](docs/reference.md#waiting-bounded-reports-and-takeover) · [日志](docs/reference.md#inspecting-logs) · [清理](docs/reference.md#recovery-and-cleanup) · [配置](docs/reference.md#local-state-and-configuration)

## 参与贡献

欢迎[提交 Issue](https://github.com/QuakeWang/forkeep/issues) 反馈问题或提出建议。提交代码前可以阅读[设计文档](DESIGN.md)和[贡献指南](AGENTS.md)。

如果 forkeep 对你有帮助，欢迎点一颗 Star。

## 开源协议

[Apache License 2.0](LICENSE)。
