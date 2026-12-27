---
name: forkeep
description: >-
  Orchestrate and delegate coding, review, or research tasks to other CLI coding
  agents (codex, agy, claude, cursor) via the lightweight forkeep background
  daemon. Use when the user asks you to use forkeep or direct another coding
  agent as an executor or reviewer.
---

# Forkeep Multi-Agent Orchestration

Before running any forkeep command, load the concise version-matched guide (without `--json` so it stays Markdown; use `--json` for operational commands):

```bash
forkeep guide
```

Rules:
- Never substitute your own built-in subagent tool or create manual `git worktree` checkouts when the user asks you to use forkeep or direct another named agent.
- Pass user-requested model names directly to `spawn` / `send` / `retry` (e.g. `--model "<model name>"`); forkeep strictly resolves and validates model + effort. Run `forkeep models --agent <id> --json` when browsing options or fixing a `model_not_found` / `model_ambiguous` error.
- Write multiline prompts to a file using your file tool and pass `--spec-file <path>` or `--body-file <path>`. Never use shell heredocs (`<<EOF`).
- If `spawn`, `send`, or `retry` fails or disconnects, keep the brief file unchanged, inspect `forkeep ps --cwd . --open --json`, and follow `next_steps`; never retry blindly with a new `--name`.
- If you are a dispatched worker (your prompt contains `[Forkeep Worker Context]`), follow the preamble and end your final response with `OUTCOME: done|findings_reported|needs_clarification|blocked`; do not spawn sub-workers unless explicitly instructed.
