# Architectural Design Guidelines

This document defines the architectural axioms, conflict-resolution priorities, and capability boundaries for `forkeep`. Repository workflow and engineering disciplines live in [AGENTS.md](AGENTS.md); operational CLI reference lives in [docs/reference.md](docs/reference.md).

## System Definition

`forkeep` is a local, POSIX-only, single-writer orchestration kernel for CLI coding agents. It serves a dual control plane -- high-semantic, low-discipline LLM coordinators and human operators -- while supervising fast-evolving, heterogeneous external CLI processes across five non-transactional local state stores.

## Architectural Axioms

### 1. Scope and Dual Control Plane: Thin on Planning, Thick on Guardrails

- Do not embed semantic planning, task decomposition, static DAG schedulers, asynchronous mailbox/approval routing, auto-merge, multi-account credential switching, or cross-host federation. Leave planning and multi-step orchestration to the host agent or human operator.
- Enforce deterministic safety and stability guardrails directly in the kernel rather than relying on prompt compliance: nesting depth caps (`MaxDepth`), consecutive infrastructure failure circuit breaking, optimistic dispatch guards (`--if-dispatch`), stdin heredoc rejection, and read-only worker access to `config.json`.
- Treat both control surfaces as first-class: structured `--json` envelopes for LLM coordinators and readable inspection plus native CLI takeover (`resume_command`) for human operators. Keep `next_steps` concise and templated rather than growing provider-specific troubleshooting trees inside the kernel.

### 2. State and Concurrency: Single-Writer Control Plane and 5-State Seam Integrity

- Serialize state transitions, task-name reservation, and overlapping workspace write leases through the `flock`-exclusive singleton daemon, single-writer SQLite store, and lifecycle lock. Reject conflicting writes, stale dispatch targets, or incompatible daemon capabilities explicitly rather than racing silently.
- Treat the seams across five non-transactional local resources as the primary consistency boundary:
  1. SQLite state (`state.db`),
  2. OS process groups (`PID`/`PGID`),
  3. Git worktrees, branches, and workspace files,
  4. On-disk dispatch logs and archived artifacts,
  5. External provider local session stores behind `provider_session_id`.
- Uphold strict transition invariants across these five states: confirm process-group exit before releasing a task write lease (enforced on `stop` today; unifying natural-exit/timeout settlement under the same exit-proof invariant is tracked separately); keep `stop`, `close`, and `gc` idempotent and re-entrant; prefer tighter state representations over stacked defensive glue.

### 3. Local Security Boundary: Least Privilege and Fail-Closed Defaults

- Default to least privilege: `readonly` mode, isolated Git worktrees for edits, `allow_full_access=false`, isolated Codex MCP by default, and worker-immutable configuration.
- Fail closed whenever a security or destructive-cleanup boundary cannot be verified: `writable_dirs` authorization, symlink-chain traversal, worktree/branch removal, artifact deletion, and credential-bearing probe outputs.
- Protect known local credential and agent home trees (such as `~/.ssh`, `~/.gnupg`, `~/.aws`, `~/.forkeep`, `~/.codex`, `~/.claude`, `~/.cursor`, `~/.gemini`) regardless of which drivers are currently active.

### 4. Inbound Boundary: Anti-Corruption Driver Layer and Promotion Gate

- Keep core scheduling and resolution packages (`protocol`, `store`, `workspace`, `supervisor`, `engine`, `catalog`) free of ad-hoc provider-name branching. Absorb CLI flags, stream-json formats, model/effort syntax, active-tool pairing, and error classification inside `internal/driver` behind cohesive contracts (a declarative `Capabilities` struct plus policy methods) rather than proliferating single-method micro-interfaces.
- Normalize provider semantics (such as tool lifecycle phases and message phase/scope) at write/ingest time; keep `FailureKind` classification deterministic from persisted dispatch fields until a future schema bump persists it directly, and avoid adding new provider-name branches outside `internal/driver`.
- Keep `BuildCommand` pure (no filesystem probing or subprocesses); isolate all external CLI probes inside `context.Context`-aware, bounded `PrepareLaunch` or catalog discovery paths.
- Promote a provider-specific feature into first-class kernel schema or RPC fields only when at least one holds and driver-local handling is insufficient:
  1. It requires kernel-managed cross-turn persistence or inheritance (e.g., `service_tier` across `retry`),
  2. It directly governs host security or resource isolation (e.g., `writable_dirs`, `disable_mcp`), or
  3. It expresses cross-provider domain semantics (e.g., `TokenUsage`, `FailureKind`, `ToolLifecycle`).

### 5. Outbound Boundary: Bounded and Honest Attribution

- Keep process execution status (`exec_status`) strictly orthogonal to semantic work outcome (`work_outcome`).
- Bound every default coordinator-facing payload (reports, summaries, changed-file lists, diff stats/patches, single-line stream buffers, and CLI probes) while preserving full worker outputs and archived final messages on disk (explicit inspection commands such as `forkeep diff` and `forkeep logs --raw` still apply protective preview limits).
- Never fabricate a false-positive `done`: surface explicit diagnostics for forced pipe closes (`output_incomplete`), and settle as `unreported` rather than silently inferring success when only child-agent or pre-tool commentary text was observed, stdin delivery was truncated without confirmed turn completion, or an oversized stdout event was skipped with no subsequent final message.

## Conflict Resolution Priority

When design goals conflict, resolve them in this order:

1. **Local security and fail-closed boundaries** (Axiom 3)
2. **5-state consistency and honest non-false-positive attribution** (Axioms 2 and 5)
3. **Anti-corruption isolation and driver capability parity** (Axiom 4)
4. **Scope restraint and code conciseness** (Axiom 1 and engineering disciplines)

Security and consistency invariants always take precedence over deduplication or line-count reduction.

## Intentional Boundaries and Non-Guarantees

Explicitly out-of-scope or accepted tradeoffs (do not add defensive glue or platform-specific heuristics to chase these):

- **Single-user local trust model**: The daemon and Unix socket assume a trusted local user and do not defend against hostile same-UID processes; `MaxDepth` (`FORKEEP_DEPTH`) is a cooperative recursion cap, not a hostile-caller security boundary.
- **Conservative POSIX process-group exit checks**: `ProcessGroupGone` uses strict `kill(-pgid, 0) == ESRCH` without Linux `/proc` scanning. Staying conservative when exit confirmation fails in non-reaping PID-1 containers is an intentional tradeoff over risking premature write-lease release.
- **Startup PID window and cross-restart identity**: A hard `SIGKILL` between `cmd.Start()` and SQLite PID persistence leaves `(pid=0, pgid=0)`, and startup reconciliation does not verify OS process birth timestamps across platforms.
- **Bounded dirty-snapshot hashing**: External-edit delta detection hashes up to 1 MiB per regular file (plus file size) within a 16 MiB / 200-file budget; same-size modifications beyond 1 MiB of a single file are an accepted tradeoff for bounded follow-up latency.
- **Explicit cleanup authority**: `close`, `gc`, and `gc --artifacts` are operator- or coordinator-initiated; the daemon does not silently delete worktrees or archived dispatch logs in the background.

## Driver Capability Matrix

Track promoted capabilities explicitly so gaps remain visible across providers (`Supported`, `Partial`, `Gap`, or `Unsupported`):

| Capability | `codex` | `agy` | `claude` | `cursor` |
| --- | --- | --- | --- | --- |
| `ToolLifecycle` (idle-timeout pause) | Partial (`command_execution`) | Supported | Gap | Gap |
| `TokenUsage` | Supported | Supported | Gap | Supported |
| `WritableDirs` (`workspace_write`) | Supported | Supported | Gap | Supported |
| `DisableMCP` | Supported | Unsupported | Gap | Unsupported |
| `StructuredFileChanges` | Supported | Supported | Gap | Gap |
| `LiveModelDiscovery` | Supported | Supported | Gap | Supported |
| `ServiceTier` (fresh sessions) | Supported | Unsupported | Unsupported | Unsupported |
| `FailureClassification` (derived from persisted fields) | Partial | Partial | Partial | Partial |

Update this matrix whenever a driver closes a gap or a new capability crosses the Axiom 4 promotion gate.
